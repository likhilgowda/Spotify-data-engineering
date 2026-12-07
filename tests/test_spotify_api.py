"""Unit tests for the Spotify Web API Lambda extractor (mocking Spotipy and S3)."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from spotipy.exceptions import SpotifyException

MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "lambda" / "spotify_extract.py"
SPEC = importlib.util.spec_from_file_location("spotify_extract", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
spotify_extract = importlib.util.module_from_spec(SPEC)
sys.modules["spotify_extract"] = spotify_extract
SPEC.loader.exec_module(spotify_extract)


def _sample_playlist_meta_response() -> dict:
    return {
        "id": "37i9dQZEVXbMDoHDwVN2tF",
        "name": "Top 50 - Global",
        "snapshot_id": "snap_001",
        "tracks": {"total": 2},
        "external_urls": {"spotify": "https://open.spotify.com/playlist/37i9dQZEVXbMDoHDwVN2tF"},
    }


def _make_track_item(idx: int) -> dict:
    return {
        "added_at": "2026-01-01T00:00:00Z",
        "track": {
            "id": f"trk_{idx}",
            "name": f"Song {idx}",
            "is_local": False,
            "popularity": 85 + (idx % 10),
            "duration_ms": 210000 + idx * 1000,
            "explicit": idx % 2 == 0,
            "external_urls": {"spotify": f"https://open.spotify.com/track/trk_{idx}"},
            "album": {
                "id": f"alb_{idx}",
                "name": f"Album {idx}",
                "release_date": "2025-06-15",
                "release_date_precision": "day",
                "total_tracks": 12,
            },
            "artists": [
                {
                    "id": f"art_{idx}",
                    "name": f"Artist {idx}",
                    "external_urls": {"spotify": f"https://open.spotify.com/artist/art_{idx}"},
                }
            ],
        },
    }


def test_fetch_playlist_tracks_pagination_and_batches() -> None:
    """Ensure playlist pagination fetches across 100-item pages and artist/audio batches."""
    sp = MagicMock()
    page_1_items = [_make_track_item(i) for i in range(100)]
    page_2_items = [_make_track_item(i) for i in range(100, 115)]

    sp.playlist_items.side_effect = [
        {"items": page_1_items, "total": 115, "next": "https://api.spotify.com/page2"},
        {"items": page_2_items, "total": 115, "next": None},
    ]

    playlist_meta = {
        "playlist_id": "37i9dQZEVXbMDoHDwVN2tF",
        "playlist_name": "Top 50 - Global",
        "total_tracks": 115,
        "snapshot_id": "snap_115",
    }
    tracks, track_ids, artist_ids = spotify_extract.fetch_playlist_tracks(
        sp, "37i9dQZEVXbMDoHDwVN2tF", playlist_meta, "2026-01-01T01:00:00+00:00"
    )

    assert len(tracks) == 115
    assert len(track_ids) == 115
    assert len(artist_ids) == 115
    assert sp.playlist_items.call_count == 2
    assert sp.playlist_items.call_args_list[0].kwargs["offset"] == 0
    assert sp.playlist_items.call_args_list[1].kwargs["offset"] == 100

    # Verify artists chunking (50 max) and audio features chunking (100 max)
    sp.artists.side_effect = lambda batch: {
        "artists": [
            {
                "id": aid,
                "name": f"Name {aid}",
                "genres": ["pop"],
                "followers": {"total": 1000},
                "popularity": 80,
                "external_urls": {},
            }
            for aid in batch
        ]
    }
    sp.audio_features.side_effect = lambda batch: [
        {"id": tid, "danceability": 0.7, "energy": 0.8, "tempo": 120.0} for tid in batch
    ]

    artists = spotify_extract.fetch_artists(sp, artist_ids, "2026-01-01T01:00:00+00:00")
    features = spotify_extract.fetch_audio_features(sp, track_ids, "2026-01-01T01:00:00+00:00")

    assert len(artists) == 115
    assert sp.artists.call_count == 3  # 50 + 50 + 15
    assert len(features) == 115
    assert sp.audio_features.call_count == 2  # 100 + 15


def test_call_with_backoff_handles_429_retry_after() -> None:
    """Verify HTTP 429 respects Retry-After header and retries cleanly."""
    rate_limit_exc = SpotifyException(
        http_status=429,
        code=-1,
        msg="Rate limit exceeded",
        headers={"Retry-After": "3"},
    )
    fn = MagicMock(side_effect=[rate_limit_exc, {"ok": True}])
    sleep_calls: list[float] = []

    result = spotify_extract.call_with_backoff(
        fn,
        sleep_fn=sleep_calls.append,
        max_retries=3,
        base_backoff=1.0,
    )

    assert result == {"ok": True}
    assert fn.call_count == 2
    assert len(sleep_calls) == 1
    assert sleep_calls[0] >= 3.0


def test_call_with_backoff_refreshes_token_on_401() -> None:
    """Verify HTTP 401 triggers token refresh and retries without sleeping."""
    unauth_exc = SpotifyException(http_status=401, code=-1, msg="The access token expired")
    sp = MagicMock()
    sp.auth_manager = MagicMock()
    sp.auth_manager.cache_handler = MagicMock()
    sp.auth_manager.cache_handler.token_info = {"access_token": "expired"}

    fn = MagicMock(side_effect=[unauth_exc, {"data": "fresh"}])
    result = spotify_extract.call_with_backoff(fn, sp=sp, max_retries=2)

    assert result == {"data": "fresh"}
    assert fn.call_count == 2
    assert sp.auth_manager.cache_handler.token_info is None
    sp.auth_manager.get_access_token.assert_called_once_with(as_dict=False)


def test_extract_and_store_writes_partitioned_s3_keys() -> None:
    """Verify S3 upload keys match raw/year=YYYY/month=MM/day=DD/<file>."""
    sp = MagicMock()
    sp.playlist.return_value = _sample_playlist_meta_response()
    sp.playlist_items.return_value = {
        "items": [_make_track_item(1), _make_track_item(2)],
        "total": 2,
        "next": None,
    }
    sp.artists.return_value = {
        "artists": [
            {
                "id": "art_1",
                "name": "Artist 1",
                "genres": ["pop"],
                "followers": {"total": 500000},
                "popularity": 90,
                "external_urls": {},
            },
            {
                "id": "art_2",
                "name": "Artist 2",
                "genres": ["hip hop"],
                "followers": {"total": 300000},
                "popularity": 82,
                "external_urls": {},
            },
        ]
    }
    sp.audio_features.return_value = [
        {
            "id": "trk_1",
            "danceability": 0.75,
            "energy": 0.80,
            "key": 5,
            "loudness": -4.2,
            "mode": 1,
            "speechiness": 0.05,
            "acousticness": 0.12,
            "instrumentalness": 0.0,
            "liveness": 0.11,
            "valence": 0.68,
            "tempo": 122.5,
            "time_signature": 4,
            "duration_ms": 211000,
        },
        {
            "id": "trk_2",
            "danceability": 0.62,
            "energy": 0.48,
            "key": 2,
            "loudness": -7.1,
            "mode": 0,
            "speechiness": 0.18,
            "acousticness": 0.35,
            "instrumentalness": 0.0,
            "liveness": 0.15,
            "valence": 0.25,
            "tempo": 95.0,
            "time_signature": 4,
            "duration_ms": 212000,
        },
    ]

    s3_client = MagicMock()
    exec_time = datetime(2026, 4, 7, 1, 0, 0, tzinfo=timezone.utc)

    result = spotify_extract.extract_and_store(
        client_id="cid",
        client_secret="csec",
        playlist_id="37i9dQZEVXbMDoHDwVN2tF",
        s3_bucket="my-raw-bucket",
        execution_time=exec_time,
        sp_client=sp,
        s3_client=s3_client,
    )

    assert result["counts"] == {"tracks": 2, "artists": 2, "audio_features": 2}
    uploaded_keys = [call.kwargs["Key"] for call in s3_client.put_object.call_args_list]
    assert uploaded_keys == [
        "raw/year=2026/month=04/day=07/tracks_raw.json",
        "raw/year=2026/month=04/day=07/artists_raw.json",
        "raw/year=2026/month=04/day=07/audio_features_raw.json",
    ]
    tracks_body = json.loads(s3_client.put_object.call_args_list[0].kwargs["Body"].decode("utf-8"))
    assert tracks_body["playlist_metadata"]["snapshot_id"] == "snap_001"
    assert tracks_body["tracks"][0]["track_url"] == "https://open.spotify.com/track/trk_1"


def test_lambda_handler_reads_env_and_writes_local(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify lambda_handler reads env vars and delegates to extract_and_store."""
    monkeypatch.setenv("SPOTIFY_CLIENT_ID", "test_id")
    monkeypatch.setenv("SPOTIFY_CLIENT_SECRET", "test_secret")
    monkeypatch.setenv("SPOTIFY_PLAYLIST_ID", "37i9dQZEVXbMDoHDwVN2tF")
    monkeypatch.setenv("LOCAL_OUTPUT_DIR", str(tmp_path))

    with patch.object(spotify_extract, "create_spotify_client") as mock_create:
        sp = MagicMock()
        sp.playlist.return_value = _sample_playlist_meta_response()
        sp.playlist_items.return_value = {"items": [_make_track_item(1)], "total": 1, "next": None}
        sp.artists.return_value = {
            "artists": [
                {
                    "id": "art_1",
                    "name": "Artist 1",
                    "genres": ["pop"],
                    "followers": {"total": 100},
                    "popularity": 75,
                    "external_urls": {},
                }
            ]
        }
        sp.audio_features.return_value = [{"id": "trk_1", "danceability": 0.7, "energy": 0.8}]
        mock_create.return_value = sp

        response = spotify_extract.lambda_handler({}, None)

    assert response["statusCode"] == 200
    assert response["body"]["counts"]["tracks"] == 1
    assert Path(response["body"]["locations"]["tracks_raw.json"]).exists()


def test_auto_mode_falls_back_to_public_api_on_403(tmp_path: Path) -> None:
    """Verify HTTP 403 from Spotify automatically triggers public API fallback."""
    sp = MagicMock()
    sp.playlist.side_effect = SpotifyException(
        http_status=403,
        code=-1,
        msg="Active premium subscription required",
    )

    mock_session = MagicMock()

    def _fake_get(url: str, params: dict | None = None, timeout: int = 15) -> MagicMock:
        resp = MagicMock()
        resp.status_code = 200
        resp.headers = {}
        if url.endswith("/playlist/3155776842"):
            resp.json.return_value = {
                "id": 3155776842,
                "title": "Top Worldwide",
                "checksum": "chk_1",
                "link": "https://www.deezer.com/playlist/3155776842",
            }
        elif url.endswith("/playlist/3155776842/tracks"):
            resp.json.return_value = {"data": [{"id": 101}]}
        elif url.endswith("/track/101"):
            resp.json.return_value = {
                "id": 101,
                "title": "Public Chart Song",
                "isrc": "US1234567890",
                "duration": 200,
                "rank": 950000,
                "explicit_lyrics": False,
                "release_date": "2025-05-01",
                "link": "https://www.deezer.com/track/101",
                "album": {"id": 201, "title": "Public Album"},
                "artist": {"id": 301, "name": "Public Artist", "link": "https://www.deezer.com/artist/301"},
                "contributors": [{"id": 301, "name": "Public Artist", "link": "https://www.deezer.com/artist/301"}],
            }
        elif url.endswith("/album/201"):
            resp.json.return_value = {
                "id": 201,
                "title": "Public Album",
                "release_date": "2025-05-01",
                "nb_tracks": 10,
                "genres": {"data": [{"name": "Pop"}]},
            }
        elif url.endswith("/artist/301"):
            resp.json.return_value = {
                "id": 301,
                "name": "Public Artist",
                "nb_fan": 500000,
                "link": "https://www.deezer.com/artist/301",
            }
        elif url.endswith("/v1/track"):
            resp.json.return_value = {
                "content": [
                    {
                        "id": "rb_1",
                        "isrc": "US1234567890",
                        "href": "https://open.spotify.com/track/sp_trk_1",
                    }
                ]
            }
        elif url.endswith("/v1/audio-features"):
            resp.json.return_value = {
                "content": [
                    {
                        "id": "rb_1",
                        "href": "https://open.spotify.com/track/sp_trk_1",
                        "danceability": 0.78,
                        "energy": 0.81,
                        "key": 5,
                        "loudness": -4.1,
                        "mode": 1,
                        "speechiness": 0.05,
                        "acousticness": 0.12,
                        "instrumentalness": 0.0,
                        "liveness": 0.14,
                        "valence": 0.72,
                        "tempo": 122.0,
                    }
                ]
            }
        return resp

    mock_session.get.side_effect = _fake_get

    result = spotify_extract.extract_and_store(
        client_id="cid",
        client_secret="csec",
        local_output_dir=str(tmp_path),
        sp_client=sp,
        extraction_source="auto",
        http_session=mock_session,
    )

    assert result["source"] == "public_api"
    assert result["counts"] == {"tracks": 1, "artists": 1, "audio_features": 1}
    assert Path(result["locations"]["tracks_raw.json"]).exists()
