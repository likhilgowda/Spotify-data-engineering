"""AWS Lambda function for extracting Top 50 Global music chart data.

Supports two extraction modes controlled by EXTRACTION_SOURCE (default: "auto"):
  - "spotify": Uses Spotipy Client Credentials Flow against the Spotify Web API.
  - "public_api": Uses free public APIs (Deezer Top Worldwide chart + ReccoBeats
    Spotify-compatible audio features) without requiring Spotify Premium.
  - "auto": Attempts Spotify Web API first when credentials are configured, and
    falls back to the free public API pipeline on HTTP 403 (e.g., Premium-gated
    Spotify Developer accounts or restricted endpoints).

Writes raw JSON payloads partitioned by ingestion date to Amazon S3 or local disk.
"""

from __future__ import annotations

import json
import logging
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import requests
import spotipy
from spotipy.cache_handler import MemoryCacheHandler
from spotipy.exceptions import SpotifyException
from spotipy.oauth2 import SpotifyClientCredentials

LOGGER = logging.getLogger(__name__)
if not LOGGER.handlers:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

T = TypeVar("T")

TRACK_BATCH_SIZE = 100
AUDIO_FEATURES_BATCH_SIZE = 100
ARTIST_BATCH_SIZE = 50
PUBLIC_BATCH_SIZE = 40
DEFAULT_MAX_RETRIES = 5
DEFAULT_BASE_BACKOFF_SECONDS = 1.0
DEFAULT_DEEZER_PLAYLIST_ID = "3155776842"  # Deezer "Top Worldwide" global chart
DEEZER_API_BASE = "https://api.deezer.com"
RECCOBEATS_API_BASE = "https://api.reccobeats.com/v1"


class SpotifyExtractorError(RuntimeError):
    """Raised when extraction or upload to S3 fails."""


def _chunked(items: list[str], size: int) -> list[list[str]]:
    """Split a list of IDs into fixed-size batches."""
    if size <= 0:
        raise ValueError("Batch size must be positive")
    return [items[i : i + size] for i in range(0, len(items), size)]


def create_spotify_client(
    client_id: str,
    client_secret: str,
    requests_timeout: int = 15,
) -> spotipy.Spotify:
    """Create an authenticated Spotipy client using Client Credentials Flow.

    Uses MemoryCacheHandler so AWS Lambda (read-only filesystem outside /tmp)
    never fails writing local cache files, while Spotipy automatically refreshes
    expired access tokens before making API calls.
    """
    if not client_id or not client_secret:
        raise ValueError("SPOTIFY_CLIENT_ID and SPOTIFY_CLIENT_SECRET must be set")

    auth_manager = SpotifyClientCredentials(
        client_id=client_id,
        client_secret=client_secret,
        cache_handler=MemoryCacheHandler(),
    )
    auth_manager.get_access_token(as_dict=False)
    return spotipy.Spotify(
        auth_manager=auth_manager,
        requests_timeout=requests_timeout,
        retries=0,
    )


def refresh_spotify_token(sp: spotipy.Spotify) -> None:
    """Force refresh of the Spotipy Client Credentials token."""
    auth_manager = getattr(sp, "auth_manager", None)
    if auth_manager is None:
        return
    cache_handler = getattr(auth_manager, "cache_handler", None)
    if cache_handler is not None and hasattr(cache_handler, "token_info"):
        cache_handler.token_info = None
    auth_manager.get_access_token(as_dict=False)
    LOGGER.info("Successfully refreshed Spotify access token")


def call_with_backoff(
    func: Callable[..., T],
    *args: Any,
    sp: spotipy.Spotify | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
    base_backoff: float = DEFAULT_BASE_BACKOFF_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    **kwargs: Any,
) -> T:
    """Invoke a Spotipy call with 429 Retry-After, 401 refresh, and exponential backoff."""
    attempt = 0
    while True:
        try:
            return func(*args, **kwargs)
        except SpotifyException as exc:
            status = getattr(exc, "http_status", None)
            headers = getattr(exc, "headers", None) or {}

            if status == 401 and sp is not None and attempt < max_retries:
                attempt += 1
                LOGGER.warning(
                    "Received 401 Unauthorized from Spotify (attempt %d/%d); refreshing token",
                    attempt,
                    max_retries,
                )
                refresh_spotify_token(sp)
                continue

            is_rate_limit = status == 429
            is_transient_server = status is not None and 500 <= status < 600

            if not (is_rate_limit or is_transient_server) or attempt >= max_retries:
                LOGGER.error(
                    "Spotify API call failed permanently (status=%s, attempts=%d): %s",
                    status,
                    attempt,
                    exc,
                )
                raise

            attempt += 1
            if is_rate_limit:
                retry_after_raw = headers.get("Retry-After") or headers.get("retry-after")
                try:
                    retry_after = float(retry_after_raw) if retry_after_raw is not None else 0.0
                except (TypeError, ValueError):
                    retry_after = 0.0
                exp_wait = base_backoff * (2 ** (attempt - 1))
                jitter = random.uniform(0.1, 0.5)
                delay = max(retry_after, exp_wait) + jitter
                LOGGER.warning(
                    "Spotify rate limit (429) hit. Retry-After=%s. Sleeping %.2fs (attempt %d/%d)",
                    retry_after_raw,
                    delay,
                    attempt,
                    max_retries,
                )
            else:
                jitter = random.uniform(0.0, 0.5)
                delay = base_backoff * (2 ** (attempt - 1)) + jitter
                LOGGER.warning(
                    "Spotify transient error (%s). Sleeping %.2fs (attempt %d/%d)",
                    status,
                    delay,
                    attempt,
                    max_retries,
                )

            sleep_fn(delay)


def _http_get_json(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    max_retries: int = 4,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Perform an HTTP GET with 429 Retry-After and transient 5xx backoff."""
    attempt = 0
    while True:
        resp = session.get(url, params=params, timeout=15)
        if resp.status_code == 429 or 500 <= resp.status_code < 600:
            if attempt >= max_retries:
                resp.raise_for_status()
            attempt += 1
            retry_after_raw = resp.headers.get("Retry-After")
            try:
                retry_after = float(retry_after_raw) if retry_after_raw else 0.0
            except ValueError:
                retry_after = 0.0
            delay = max(retry_after, 0.8 * (2 ** (attempt - 1))) + random.uniform(0.05, 0.3)
            LOGGER.warning(
                "HTTP %s from %s; retrying in %.2fs (attempt %d/%d)",
                resp.status_code,
                url,
                delay,
                attempt,
                max_retries,
            )
            sleep_fn(delay)
            continue
        resp.raise_for_status()
        payload = resp.json()
        # Deezer signals rate/quota throttling with HTTP 200 + {"error": {"code": 4}}.
        if isinstance(payload, dict) and (payload.get("error") or {}).get("code") == 4:
            if attempt >= max_retries:
                raise SpotifyExtractorError(f"Public API quota limit exceeded on {url}")
            attempt += 1
            delay = 0.8 * (2 ** (attempt - 1)) + random.uniform(0.1, 0.3)
            LOGGER.warning("Deezer quota limit on %s; retrying in %.2fs", url, delay)
            sleep_fn(delay)
            continue
        return payload


def fetch_playlist_metadata(sp: spotipy.Spotify, playlist_id: str) -> dict[str, Any]:
    """Fetch playlist-level metadata matching the required pipeline schema."""
    playlist = call_with_backoff(
        sp.playlist,
        playlist_id,
        fields="id,name,snapshot_id,tracks(total),external_urls",
        sp=sp,
    )
    return {
        "playlist_id": playlist.get("id", playlist_id),
        "playlist_name": playlist.get("name", ""),
        "total_tracks": (playlist.get("tracks") or {}).get("total", 0),
        "snapshot_id": playlist.get("snapshot_id", ""),
        "playlist_url": (playlist.get("external_urls") or {}).get("spotify", ""),
    }


def fetch_playlist_tracks(
    sp: spotipy.Spotify,
    playlist_id: str,
    playlist_meta: dict[str, Any],
    fetched_at: str,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Paginate through playlist tracks in batches of 100."""
    tracks: list[dict[str, Any]] = []
    track_ids_seen: set[str] = set()
    track_ids_ordered: list[str] = []
    artist_ids_seen: set[str] = set()
    artist_ids_ordered: list[str] = []

    offset = 0
    while True:
        page = call_with_backoff(
            sp.playlist_items,
            playlist_id,
            limit=TRACK_BATCH_SIZE,
            offset=offset,
            additional_types=("track",),
            sp=sp,
        )
        items = page.get("items") or []
        LOGGER.info(
            "Fetched playlist page offset=%d count=%d total=%s",
            offset,
            len(items),
            page.get("total"),
        )

        for position, item in enumerate(items, start=offset + 1):
            track = item.get("track")
            if not track or track.get("is_local"):
                continue

            track_id = track.get("id")
            if not track_id:
                continue

            album = track.get("album") or {}
            artists = track.get("artists") or []
            artist_names = [a.get("name", "") for a in artists if a.get("name")]
            artist_ids = [a.get("id") for a in artists if a.get("id")]

            for aid in artist_ids:
                if aid not in artist_ids_seen:
                    artist_ids_seen.add(aid)
                    artist_ids_ordered.append(aid)

            if track_id not in track_ids_seen:
                track_ids_seen.add(track_id)
                track_ids_ordered.append(track_id)

            tracks.append(
                {
                    "track_id": track_id,
                    "track_name": track.get("name"),
                    "artist_names": artist_names,
                    "artist_ids": artist_ids,
                    "artists": [
                        {
                            "id": a.get("id"),
                            "name": a.get("name"),
                            "external_urls": a.get("external_urls") or {},
                        }
                        for a in artists
                    ],
                    "album_id": album.get("id"),
                    "album_name": album.get("name"),
                    "album": {
                        "id": album.get("id"),
                        "name": album.get("name"),
                        "release_date": album.get("release_date"),
                        "release_date_precision": album.get("release_date_precision"),
                        "total_tracks": album.get("total_tracks"),
                    },
                    "release_date": album.get("release_date"),
                    "popularity": track.get("popularity"),
                    "duration_ms": track.get("duration_ms"),
                    "explicit": bool(track.get("explicit", False)),
                    "track_url": (track.get("external_urls") or {}).get("spotify", ""),
                    "playlist_position": position,
                    "added_at": item.get("added_at"),
                    "playlist_id": playlist_meta.get("playlist_id"),
                    "playlist_name": playlist_meta.get("playlist_name"),
                    "playlist_total_tracks": playlist_meta.get("total_tracks"),
                    "snapshot_id": playlist_meta.get("snapshot_id"),
                    "fetched_at": fetched_at,
                }
            )

        if not page.get("next") or len(items) == 0:
            break
        offset += TRACK_BATCH_SIZE

    return tracks, track_ids_ordered, artist_ids_ordered


def fetch_artists(
    sp: spotipy.Spotify,
    artist_ids: list[str],
    fetched_at: str,
) -> list[dict[str, Any]]:
    """Fetch full artist profiles in batches of 50 (Spotify /artists API limit)."""
    artists_output: list[dict[str, Any]] = []
    for batch in _chunked(artist_ids, ARTIST_BATCH_SIZE):
        response = call_with_backoff(sp.artists, batch, sp=sp)
        for artist in response.get("artists") or []:
            if not artist:
                continue
            followers = artist.get("followers") or {}
            artists_output.append(
                {
                    "artist_id": artist.get("id"),
                    "artist_name": artist.get("name"),
                    "genres": artist.get("genres") or [],
                    "followers": followers.get("total", 0),
                    "followers_obj": followers,
                    "popularity": artist.get("popularity"),
                    "external_urls": artist.get("external_urls") or {},
                    "fetched_at": fetched_at,
                }
            )
    LOGGER.info("Fetched %d unique artists", len(artists_output))
    return artists_output


def fetch_audio_features(
    sp: spotipy.Spotify,
    track_ids: list[str],
    fetched_at: str,
) -> list[dict[str, Any]]:
    """Fetch track audio features in batches of 100 (Spotify API max)."""
    features_output: list[dict[str, Any]] = []
    for batch in _chunked(track_ids, AUDIO_FEATURES_BATCH_SIZE):
        response = call_with_backoff(sp.audio_features, batch, sp=sp)
        for feature in response or []:
            if not feature:
                continue
            features_output.append(
                {
                    "track_id": feature.get("id"),
                    "danceability": feature.get("danceability"),
                    "energy": feature.get("energy"),
                    "key": feature.get("key"),
                    "loudness": feature.get("loudness"),
                    "mode": feature.get("mode"),
                    "speechiness": feature.get("speechiness"),
                    "acousticness": feature.get("acousticness"),
                    "instrumentalness": feature.get("instrumentalness"),
                    "liveness": feature.get("liveness"),
                    "valence": feature.get("valence"),
                    "tempo": feature.get("tempo"),
                    "time_signature": feature.get("time_signature"),
                    "duration_ms": feature.get("duration_ms"),
                    "fetched_at": fetched_at,
                }
            )
    LOGGER.info("Fetched audio features for %d tracks", len(features_output))
    return features_output


def _spotify_id_from_href(href: str | None) -> str | None:
    """Extract Spotify entity ID from an open.spotify.com URL."""
    if not href:
        return None
    clean = href.rstrip("/").split("?")[0]
    parts = clean.split("/")
    return parts[-1] if parts and parts[-1] else None


def _rank_to_popularity(rank: int | None, position: int) -> int:
    """Convert Deezer chart rank/position into a 0-100 popularity score."""
    if rank and rank > 0:
        # Deezer ranks for Top Worldwide typically range from ~300k to ~1,000,000.
        scaled = int(round(min(100.0, max(50.0, (rank / 1_000_000.0) * 100.0))))
        return max(0, min(100, scaled))
    return max(50, min(100, 100 - position))


def fetch_from_public_apis(
    fetched_at: str,
    deezer_playlist_id: str = DEFAULT_DEEZER_PLAYLIST_ID,
    target_track_count: int = 50,
    http_session: requests.Session | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch real Global Top 50 tracks, artists, and audio features from free public APIs.

    Uses Deezer's public Top Worldwide playlist API for chart order, tracks,
    albums, genres, and artist follower counts, and ReccoBeats' free API to
    enrich tracks with Spotify-compatible audio features (danceability, energy,
    valence, tempo, loudness, etc.) matched by ISRC.
    """
    session = http_session or requests.Session()
    session.headers.setdefault("User-Agent", "spotify-etl-pipeline/1.0")

    pl_data = _http_get_json(session, f"{DEEZER_API_BASE}/playlist/{deezer_playlist_id}")
    tracks_page = _http_get_json(
        session,
        f"{DEEZER_API_BASE}/playlist/{deezer_playlist_id}/tracks",
        params={"limit": 100},
    )
    raw_items = tracks_page.get("data") or []
    LOGGER.info(
        "Fetched %d chart tracks from Deezer playlist '%s' (id=%s)",
        len(raw_items),
        pl_data.get("title"),
        deezer_playlist_id,
    )

    playlist_meta = {
        "playlist_id": str(pl_data.get("id", deezer_playlist_id)),
        "playlist_name": pl_data.get("title") or "Top Worldwide",
        "total_tracks": min(target_track_count, len(raw_items)),
        "snapshot_id": pl_data.get("checksum") or fetched_at,
        "playlist_url": pl_data.get("link") or f"https://www.deezer.com/playlist/{deezer_playlist_id}",
        "source": "deezer+reccobeats",
    }

    # Fetch up to 75 chart entries in parallel (50 target + buffer for missing ISRCs).
    candidate_items = [item for item in raw_items[:75] if item.get("id")]

    def _fetch_track_detail(idx_item: tuple[int, dict[str, Any]]) -> dict[str, Any]:
        idx, item = idx_item
        td = _http_get_json(session, f"{DEEZER_API_BASE}/track/{item['id']}")
        return {"position": idx, "track": td}

    with ThreadPoolExecutor(max_workers=6) as pool:
        detailed_tracks = list(pool.map(_fetch_track_detail, enumerate(candidate_items, start=1)))

    unique_album_ids: list[str] = []
    unique_artist_ids: list[str] = []
    isrcs: list[str] = []
    seen_albums: set[str] = set()
    seen_artists: set[str] = set()

    for entry in detailed_tracks:
        td = entry["track"]
        album_id = str((td.get("album") or {}).get("id") or "")
        if album_id and album_id not in seen_albums:
            seen_albums.add(album_id)
            unique_album_ids.append(album_id)
        contributors = td.get("contributors") or ([td["artist"]] if td.get("artist") else [])
        for contrib in contributors:
            aid = str(contrib.get("id") or "")
            if aid and aid not in seen_artists:
                seen_artists.add(aid)
                unique_artist_ids.append(aid)
        isrc = (td.get("isrc") or "").strip()
        if isrc:
            isrcs.append(isrc)

    def _fetch_album(aid: str) -> tuple[str, dict[str, Any]]:
        return aid, _http_get_json(session, f"{DEEZER_API_BASE}/album/{aid}")

    def _fetch_artist(aid: str) -> tuple[str, dict[str, Any]]:
        return aid, _http_get_json(session, f"{DEEZER_API_BASE}/artist/{aid}")

    with ThreadPoolExecutor(max_workers=6) as pool:
        album_cache = dict(pool.map(_fetch_album, unique_album_ids))
        artist_cache = dict(pool.map(_fetch_artist, unique_artist_ids))

    # Query ReccoBeats tracks by ISRC in batches to resolve ReccoBeats IDs & Spotify links.
    rb_by_isrc: dict[str, dict[str, Any]] = {}
    for batch in _chunked(list(dict.fromkeys(isrcs)), PUBLIC_BATCH_SIZE):
        rb_resp = _http_get_json(
            session,
            f"{RECCOBEATS_API_BASE}/track",
            params={"ids": ",".join(batch)},
        )
        for entry in rb_resp.get("content") or []:
            entry_isrc = (entry.get("isrc") or "").strip()
            if entry_isrc and entry_isrc not in rb_by_isrc:
                rb_by_isrc[entry_isrc] = entry

    rb_ids = [entry["id"] for entry in rb_by_isrc.values() if entry.get("id")]
    af_by_rb_id: dict[str, dict[str, Any]] = {}
    for batch in _chunked(rb_ids, PUBLIC_BATCH_SIZE):
        af_resp = _http_get_json(
            session,
            f"{RECCOBEATS_API_BASE}/audio-features",
            params={"ids": ",".join(batch)},
        )
        for af in af_resp.get("content") or []:
            if af.get("id"):
                af_by_rb_id[af["id"]] = af

    tracks_out: list[dict[str, Any]] = []
    audio_features_out: list[dict[str, Any]] = []
    used_artist_ids: set[str] = set()
    track_ids_seen: set[str] = set()

    for item in detailed_tracks:
        if len(tracks_out) >= target_track_count:
            break
        td = item["track"]
        pos = item["position"]
        isrc = (td.get("isrc") or "").strip()
        rb_entry = rb_by_isrc.get(isrc)
        af_entry = af_by_rb_id.get(rb_entry["id"]) if rb_entry else None

        # Only include tracks that have complete audio features from ReccoBeats.
        if not af_entry or af_entry.get("danceability") is None:
            continue

        spotify_tid = _spotify_id_from_href((af_entry or {}).get("href") or (rb_entry or {}).get("href"))
        track_id = spotify_tid or f"dz_{td['id']}"
        if track_id in track_ids_seen:
            continue
        track_ids_seen.add(track_id)

        album_raw = td.get("album") or {}
        album_id = str(album_raw.get("id") or "")
        album_full = album_cache.get(album_id, {})
        release_date = td.get("release_date") or album_full.get("release_date") or "2024-01-01"

        contributors = td.get("contributors") or ([td["artist"]] if td.get("artist") else [])
        artist_ids = [str(c["id"]) for c in contributors if c.get("id")]
        artist_names = [c.get("name", "") for c in contributors if c.get("name")]
        used_artist_ids.update(artist_ids)

        popularity = _rank_to_popularity(td.get("rank"), pos)
        duration_ms = int((td.get("duration") or 0) * 1000)

        tracks_out.append(
            {
                "track_id": track_id,
                "track_name": td.get("title"),
                "artist_names": artist_names,
                "artist_ids": artist_ids,
                "artists": [
                    {
                        "id": str(c.get("id")),
                        "name": c.get("name"),
                        "external_urls": {"deezer": c.get("link", "")},
                    }
                    for c in contributors
                    if c.get("id")
                ],
                "album_id": f"dz_alb_{album_id}" if album_id else None,
                "album_name": album_full.get("title") or album_raw.get("title"),
                "album": {
                    "id": f"dz_alb_{album_id}" if album_id else None,
                    "name": album_full.get("title") or album_raw.get("title"),
                    "release_date": release_date,
                    "release_date_precision": "day",
                    "total_tracks": album_full.get("nb_tracks") or 1,
                },
                "release_date": release_date,
                "popularity": popularity,
                "duration_ms": duration_ms,
                "explicit": bool(td.get("explicit_lyrics", False)),
                "track_url": af_entry.get("href") or td.get("link") or "",
                "playlist_position": pos,
                "added_at": fetched_at,
                "playlist_id": playlist_meta["playlist_id"],
                "playlist_name": playlist_meta["playlist_name"],
                "playlist_total_tracks": playlist_meta["total_tracks"],
                "snapshot_id": playlist_meta["snapshot_id"],
                "fetched_at": fetched_at,
            }
        )

        audio_features_out.append(
            {
                "track_id": track_id,
                "danceability": af_entry.get("danceability"),
                "energy": af_entry.get("energy"),
                "key": af_entry.get("key"),
                "loudness": af_entry.get("loudness"),
                "mode": af_entry.get("mode"),
                "speechiness": af_entry.get("speechiness"),
                "acousticness": af_entry.get("acousticness"),
                "instrumentalness": af_entry.get("instrumentalness"),
                "liveness": af_entry.get("liveness"),
                "valence": af_entry.get("valence"),
                "tempo": af_entry.get("tempo"),
                "time_signature": 4,
                "duration_ms": duration_ms,
                "fetched_at": fetched_at,
            }
        )

    # Derive artist genres from album genres seen across their tracks.
    artist_genres_map: dict[str, set[str]] = {aid: set() for aid in used_artist_ids}
    artist_pop_map: dict[str, list[int]] = {aid: [] for aid in used_artist_ids}
    for trk, item in zip(tracks_out, detailed_tracks):
        _ = item
        alb_raw_id = (trk.get("album_id") or "").replace("dz_alb_", "")
        alb_genres = [
            g.get("name", "").lower()
            for g in ((album_cache.get(alb_raw_id, {}).get("genres") or {}).get("data") or [])
            if g.get("name")
        ]
        for aid in trk["artist_ids"]:
            if aid in artist_genres_map:
                artist_genres_map[aid].update(alb_genres or ["pop"])
                artist_pop_map[aid].append(int(trk["popularity"]))

    artists_out: list[dict[str, Any]] = []
    for aid in sorted(used_artist_ids):
        art = artist_cache.get(aid, {})
        pops = artist_pop_map.get(aid) or [75]
        avg_pop = int(round(sum(pops) / len(pops)))
        followers_total = int(art.get("nb_fan") or 0)
        artists_out.append(
            {
                "artist_id": aid,
                "artist_name": art.get("name") or f"Artist {aid}",
                "genres": sorted(artist_genres_map.get(aid) or {"pop"}),
                "followers": followers_total,
                "followers_obj": {"total": followers_total},
                "popularity": avg_pop,
                "external_urls": {"deezer": art.get("link", "")},
                "fetched_at": fetched_at,
            }
        )

    playlist_meta["total_tracks"] = len(tracks_out)
    LOGGER.info(
        "Public API extraction yielded %d tracks, %d artists, %d audio_features",
        len(tracks_out),
        len(artists_out),
        len(audio_features_out),
    )
    return playlist_meta, tracks_out, artists_out, audio_features_out


def build_s3_key(prefix: str, filename: str, execution_time: datetime) -> str:
    """Build Hive-style partitioned S3 object key: raw/year=YYYY/month=MM/day=DD/<file>."""
    clean_prefix = prefix.strip("/")
    date_part = (
        f"year={execution_time.strftime('%Y')}/"
        f"month={execution_time.strftime('%m')}/"
        f"day={execution_time.strftime('%d')}"
    )
    return f"{clean_prefix}/{date_part}/{filename}" if clean_prefix else f"{date_part}/{filename}"


def upload_json_to_s3(
    s3_client: Any,
    bucket: str,
    key: str,
    payload: Any,
) -> str:
    """Serialize payload as UTF-8 JSON and upload to S3 with AES256 encryption."""
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )
    s3_uri = f"s3://{bucket}/{key}"
    LOGGER.info("Uploaded %d bytes to %s", len(body), s3_uri)
    return s3_uri


def write_json_locally(output_dir: str | Path, key: str, payload: Any) -> str:
    """Write JSON payload to local filesystem mirroring the S3 partitioned path."""
    target_path = Path(output_dir) / key
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    LOGGER.info("Wrote local JSON file to %s", target_path)
    return str(target_path)


def extract_and_store(
    *,
    client_id: str = "",
    client_secret: str = "",
    playlist_id: str = "37i9dQZEVXbMDoHDwVN2tF",
    s3_bucket: str | None = None,
    s3_prefix: str = "raw",
    local_output_dir: str | None = None,
    execution_time: datetime | None = None,
    sp_client: spotipy.Spotify | None = None,
    s3_client: Any | None = None,
    extraction_source: str = "auto",
    deezer_playlist_id: str = DEFAULT_DEEZER_PLAYLIST_ID,
    http_session: requests.Session | None = None,
) -> dict[str, Any]:
    """Execute the extraction pipeline and persist raw JSON payloads."""
    now = execution_time or datetime.now(timezone.utc)
    fetched_at = now.isoformat()
    mode = extraction_source.lower().strip()

    use_public = mode == "public_api"
    if not use_public and (sp_client is not None or (client_id and client_secret)):
        try:
            sp = sp_client or create_spotify_client(client_id, client_secret)
            playlist_meta = fetch_playlist_metadata(sp, playlist_id)
            tracks, track_ids, artist_ids = fetch_playlist_tracks(
                sp,
                playlist_id,
                playlist_meta,
                fetched_at,
            )
            artists = fetch_artists(sp, artist_ids, fetched_at) if artist_ids else []
            audio_features = fetch_audio_features(sp, track_ids, fetched_at) if track_ids else []
        except SpotifyException as exc:
            if mode == "auto" and getattr(exc, "http_status", None) == 403:
                LOGGER.warning(
                    "Spotify API returned 403 (%s). Falling back to free public APIs (Deezer + ReccoBeats).",
                    exc,
                )
                use_public = True
            else:
                raise
    elif mode == "auto":
        LOGGER.info("Spotify credentials missing; using free public APIs (Deezer + ReccoBeats).")
        use_public = True
    else:
        raise ValueError("SPOTIFY_CLIENT_ID and SPOTIFY_CLIENT_SECRET must be set in spotify mode")

    if use_public:
        playlist_meta, tracks, artists, audio_features = fetch_from_public_apis(
            fetched_at=fetched_at,
            deezer_playlist_id=deezer_playlist_id,
            http_session=http_session,
        )

    tracks_payload = {
        "playlist_metadata": playlist_meta,
        "fetched_at": fetched_at,
        "record_count": len(tracks),
        "tracks": tracks,
    }
    artists_payload = {
        "fetched_at": fetched_at,
        "record_count": len(artists),
        "artists": artists,
    }
    audio_features_payload = {
        "fetched_at": fetched_at,
        "record_count": len(audio_features),
        "audio_features": audio_features,
    }

    artifacts = {
        "tracks_raw.json": tracks_payload,
        "artists_raw.json": artists_payload,
        "audio_features_raw.json": audio_features_payload,
    }

    stored_locations: dict[str, str] = {}
    if local_output_dir:
        for filename, payload in artifacts.items():
            key = build_s3_key(s3_prefix, filename, now)
            stored_locations[filename] = write_json_locally(local_output_dir, key, payload)
    elif s3_bucket:
        client = s3_client or boto3.client(
            "s3",
            config=Config(
                retries={"total_max_attempts": 3, "mode": "adaptive"},
                connect_timeout=5,
                read_timeout=15,
            ),
        )
        for filename, payload in artifacts.items():
            key = build_s3_key(s3_prefix, filename, now)
            stored_locations[filename] = upload_json_to_s3(client, s3_bucket, key, payload)
    else:
        raise SpotifyExtractorError(
            "Either RAW_S3_BUCKET or LOCAL_OUTPUT_DIR must be configured"
        )

    return {
        "status": "success",
        "source": "public_api" if use_public else "spotify",
        "fetched_at": fetched_at,
        "playlist": playlist_meta,
        "counts": {
            "tracks": len(tracks),
            "artists": len(artists),
            "audio_features": len(audio_features),
        },
        "locations": stored_locations,
    }


def lambda_handler(event: dict[str, Any] | None, context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint triggered daily by EventBridge."""
    LOGGER.info("Starting music extraction Lambda. Event: %s", json.dumps(event or {}))

    client_id = os.getenv("SPOTIFY_CLIENT_ID", "")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET", "")
    playlist_id = (event or {}).get("playlist_id") or os.getenv(
        "SPOTIFY_PLAYLIST_ID", "37i9dQZEVXbMDoHDwVN2tF"
    )
    extraction_source = (event or {}).get("extraction_source") or os.getenv(
        "EXTRACTION_SOURCE", "auto"
    )
    deezer_playlist_id = os.getenv("DEEZER_PLAYLIST_ID", DEFAULT_DEEZER_PLAYLIST_ID)
    s3_bucket = os.getenv("RAW_S3_BUCKET") or os.getenv("S3_BUCKET_NAME")
    s3_prefix = os.getenv("RAW_S3_PREFIX", "raw")
    local_output_dir = os.getenv("LOCAL_OUTPUT_DIR")

    result = extract_and_store(
        client_id=client_id,
        client_secret=client_secret,
        playlist_id=playlist_id,
        s3_bucket=s3_bucket,
        s3_prefix=s3_prefix,
        local_output_dir=local_output_dir,
        extraction_source=extraction_source,
        deezer_playlist_id=deezer_playlist_id,
    )
    LOGGER.info("Extraction complete: %s", json.dumps(result["counts"]))
    return {"statusCode": 200, "body": result}


def main() -> int:
    """CLI entrypoint for local testing with optional .env loading."""
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass

    try:
        response = lambda_handler({}, None)
        print(json.dumps(response, indent=2))
        return 0
    except (
        KeyError,
        ValueError,
        SpotifyException,
        SpotifyExtractorError,
        ClientError,
        requests.RequestException,
    ) as exc:
        LOGGER.error("Extractor failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
