"""AWS Lambda transformer (Pandas + PyArrow) for the Spotify ETL pipeline.

Triggered automatically when raw extraction lands audio_features_raw.json in S3
(and on a backup daily EventBridge schedule). Reads raw JSON files from S3,
flattens nested fields, deduplicates keeping latest fetched_at, runs data
quality checks (<=5% rejected), builds the star schema Parquet tables
partitioned by release_year, writes them to the processed S3 bucket, and
repairs Amazon Athena partitions.
"""

from __future__ import annotations

import io
import json
import logging
import os
import re
import time
from datetime import date
from typing import Any

import boto3
from botocore.config import Config
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger(__name__)
if not LOGGER.handlers:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

MAX_BAD_ROW_RATIO = 0.05
PARTITIONED_TABLES = ("fact_listening_features", "dim_track", "dim_album")


class DataQualityError(RuntimeError):
    """Raised when bad records exceed the configured quality threshold."""


def _parse_release_date(value: Any) -> date | None:
    """Normalize Spotify variable-precision release_date (YYYY, YYYY-MM, YYYY-MM-DD)."""
    if value is None:
        return None
    text = str(value).strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return date.fromisoformat(text)
    if re.fullmatch(r"\d{4}-\d{2}", text):
        return date.fromisoformat(f"{text}-01")
    if re.fullmatch(r"\d{4}", text):
        return date.fromisoformat(f"{text}-01-01")
    return None


def _read_s3_raw_records(
    s3_client: Any,
    bucket: str,
    prefix: str,
    suffix: str,
    array_key: str,
) -> list[dict[str, Any]]:
    """Read and merge raw JSON records matching prefix/.../suffix from S3."""
    paginator = s3_client.get_paginator("list_objects_v2")
    records: list[dict[str, Any]] = []
    clean_prefix = prefix.strip("/") + "/"

    for page in paginator.paginate(Bucket=bucket, Prefix=clean_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(suffix):
                continue
            with s3_client.get_object(Bucket=bucket, Key=key)["Body"] as body:
                payload = json.loads(body.read().decode("utf-8"))
            if isinstance(payload, dict) and isinstance(payload.get(array_key), list):
                records.extend(payload[array_key])
            elif isinstance(payload, list):
                records.extend(payload)

    LOGGER.info("Loaded %d raw records for %s from s3://%s/%s", len(records), suffix, bucket, clean_prefix)
    return records


def flatten_tracks_df(raw_tracks: list[dict[str, Any]]) -> pd.DataFrame:
    """Flatten raw track JSON records into canonical columns."""
    rows: list[dict[str, Any]] = []
    for item in raw_tracks:
        album = item.get("album") if isinstance(item.get("album"), dict) else {}
        artists = item.get("artists") if isinstance(item.get("artists"), list) else []
        artist_ids = item.get("artist_ids")
        if not isinstance(artist_ids, list):
            artist_ids = [str(a["id"]) for a in artists if isinstance(a, dict) and a.get("id")]
        else:
            artist_ids = [str(a) for a in artist_ids if a]

        rel_date = _parse_release_date(item.get("release_date") or album.get("release_date"))
        rel_year = rel_date.year if rel_date else None
        duration_ms = item.get("duration_ms")
        duration_min = (float(duration_ms) / 60000.0) if duration_ms is not None else None

        rows.append(
            {
                "track_id": item.get("track_id") or item.get("id"),
                "track_name": item.get("track_name") or item.get("name"),
                "album_id": item.get("album_id") or album.get("id"),
                "album_name": item.get("album_name") or album.get("name"),
                "release_date": rel_date,
                "release_year": rel_year,
                "album_total_tracks": album.get("total_tracks") or item.get("total_tracks") or 1,
                "popularity": item.get("popularity"),
                "duration_min": duration_min,
                "explicit": bool(item.get("explicit", False)),
                "artist_ids": artist_ids,
                "fetched_at": str(item.get("fetched_at") or ""),
            }
        )
    return pd.DataFrame(rows)


def flatten_artists_df(raw_artists: list[dict[str, Any]]) -> pd.DataFrame:
    """Flatten raw artist JSON records into canonical columns."""
    rows: list[dict[str, Any]] = []
    for item in raw_artists:
        followers = item.get("followers")
        followers_obj = item.get("followers_obj")
        if isinstance(followers, dict):
            followers_total = followers.get("total", 0)
        elif followers is not None:
            followers_total = followers
        elif isinstance(followers_obj, dict):
            followers_total = followers_obj.get("total", 0)
        else:
            followers_total = 0

        genres = item.get("genres") if isinstance(item.get("genres"), list) else []
        genres = [str(g) for g in genres]
        rows.append(
            {
                "artist_id": item.get("artist_id") or item.get("id"),
                "artist_name": item.get("artist_name") or item.get("name"),
                "genres": genres,
                "genre_count": len(genres),
                "followers_total": int(followers_total or 0),
                "popularity": item.get("artist_popularity")
                if item.get("artist_popularity") is not None
                else item.get("popularity"),
                "fetched_at": str(item.get("fetched_at") or ""),
            }
        )
    return pd.DataFrame(rows)


def flatten_audio_features_df(raw_features: list[dict[str, Any]]) -> pd.DataFrame:
    """Flatten raw audio features JSON records into canonical columns."""
    rows: list[dict[str, Any]] = []
    for item in raw_features:
        rows.append(
            {
                "track_id": item.get("track_id") or item.get("id"),
                "danceability": item.get("danceability"),
                "energy": item.get("energy"),
                "key": item.get("key"),
                "loudness": item.get("loudness"),
                "mode": item.get("mode"),
                "speechiness": item.get("speechiness"),
                "acousticness": item.get("acousticness"),
                "instrumentalness": item.get("instrumentalness"),
                "liveness": item.get("liveness"),
                "valence": item.get("valence"),
                "tempo": item.get("tempo"),
                "time_signature": item.get("time_signature"),
                "fetched_at": str(item.get("fetched_at") or ""),
            }
        )
    return pd.DataFrame(rows)


def deduplicate_latest(df: pd.DataFrame, key_col: str, order_col: str = "fetched_at") -> pd.DataFrame:
    """Deduplicate DataFrame by key_col, keeping the row with the latest order_col."""
    if df.empty:
        return df
    sorted_df = df.sort_values(by=order_col, ascending=False, na_position="last")
    null_rows = sorted_df[sorted_df[key_col].isna()]
    non_null = sorted_df[sorted_df[key_col].notna()].drop_duplicates(subset=[key_col], keep="first")
    return pd.concat([non_null, null_rows], ignore_index=True)


def run_data_quality_checks(
    df: pd.DataFrame,
    max_bad_ratio: float = MAX_BAD_ROW_RATIO,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Validate track_id, popularity [0, 100], and danceability [0, 1]."""
    total_rows = len(df)
    if total_rows == 0:
        raise DataQualityError("Data quality check failed: 0 rows available to process")

    track_ok = df["track_id"].notna() & (df["track_id"].astype(str).str.strip() != "")
    pop_num = pd.to_numeric(df["popularity"], errors="coerce")
    pop_ok = pop_num.notna() & (pop_num >= 0) & (pop_num <= 100)
    dance_num = pd.to_numeric(df["danceability"], errors="coerce")
    dance_ok = dance_num.notna() & (dance_num >= 0.0) & (dance_num <= 1.0)

    valid_mask = track_ok & pop_ok & dance_ok
    valid_df = df[valid_mask].copy()
    rejected_df = df[~valid_mask]
    rejected_count = len(rejected_df)
    bad_ratio = rejected_count / total_rows

    if rejected_count > 0:
        LOGGER.warning(
            "Data quality rejected %d of %d rows (%.2f%%). Sample: %s",
            rejected_count,
            total_rows,
            bad_ratio * 100.0,
            rejected_df[["track_id", "popularity", "danceability"]].head(10).to_dict("records"),
        )

    if bad_ratio > max_bad_ratio:
        raise DataQualityError(
            f"Data quality check failed: {rejected_count}/{total_rows} rows "
            f"({bad_ratio:.2%}) exceeded threshold ({max_bad_ratio:.2%})"
        )

    metrics = {
        "total_rows": total_rows,
        "valid_rows": len(valid_df),
        "rejected_rows": rejected_count,
        "bad_ratio": bad_ratio,
    }
    LOGGER.info("Data quality passed: %s", metrics)
    return valid_df, metrics


def add_derived_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add energy_category, mood, and is_hit columns matching Glue Spark logic."""
    out = df.copy()
    out["energy_category"] = out["energy"].apply(
        lambda e: "High" if pd.notna(e) and e > 0.7 else ("Medium" if pd.notna(e) and e > 0.4 else "Low")
    )
    out["mood"] = out.apply(
        lambda r: "Happy"
        if pd.notna(r["valence"]) and pd.notna(r["energy"]) and r["valence"] > 0.6 and r["energy"] > 0.6
        else ("Sad" if pd.notna(r["valence"]) and r["valence"] < 0.3 else "Chill"),
        axis=1,
    )
    out["is_hit"] = pd.to_numeric(out["popularity"], errors="coerce") > 80
    return out


def build_star_schema(
    raw_tracks: list[dict[str, Any]],
    raw_artists: list[dict[str, Any]],
    raw_features: list[dict[str, Any]],
) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
    """Transform raw lists into star schema DataFrames matching Glue schema."""
    tracks_df = deduplicate_latest(flatten_tracks_df(raw_tracks), "track_id")
    artists_df = deduplicate_latest(flatten_artists_df(raw_artists), "artist_id")
    features_df = deduplicate_latest(flatten_audio_features_df(raw_features), "track_id")

    joined = tracks_df.merge(features_df.drop(columns=["fetched_at"], errors="ignore"), on="track_id", how="left")
    clean_tracks, dq_metrics = run_data_quality_checks(joined)
    enriched = add_derived_columns(clean_tracks)
    enriched["date_id"] = enriched["release_date"].apply(
        lambda d: int(d.strftime("%Y%m%d")) if pd.notna(d) and d is not None else None
    )

    dim_artist = artists_df[artists_df["artist_id"].notna()][
        ["artist_id", "artist_name", "genres", "genre_count", "followers_total", "popularity"]
    ].copy()

    dim_album = (
        enriched[enriched["album_id"].notna()][
            ["album_id", "album_name", "release_date", "album_total_tracks", "release_year"]
        ]
        .rename(columns={"album_total_tracks": "total_tracks"})
        .drop_duplicates(subset=["album_id"])
    )

    dim_track = enriched[
        ["track_id", "track_name", "album_id", "duration_min", "explicit", "popularity", "release_year"]
    ].drop_duplicates(subset=["track_id"])

    valid_dates = enriched[enriched["release_date"].notna()].drop_duplicates(subset=["date_id"]).copy()
    dim_date = pd.DataFrame(
        {
            "date_id": valid_dates["date_id"],
            "full_date": valid_dates["release_date"],
            "day": valid_dates["release_date"].apply(lambda d: d.day),
            "month": valid_dates["release_date"].apply(lambda d: d.month),
            "year": valid_dates["release_date"].apply(lambda d: d.year),
            "weekday": valid_dates["release_date"].apply(lambda d: d.strftime("%A")),
        }
    )

    bridge_rows: list[dict[str, Any]] = []
    for _, row in enriched.iterrows():
        for order, aid in enumerate(row["artist_ids"] or [], start=1):
            if aid:
                bridge_rows.append({"track_id": row["track_id"], "artist_id": aid, "artist_order": order})
    track_artist_bridge = pd.DataFrame(bridge_rows).drop_duplicates(subset=["track_id", "artist_id"])

    fact_listening_features = enriched.assign(
        artist_id=enriched["artist_ids"].apply(lambda ids: ids[0] if ids else None)
    )[
        [
            "track_id",
            "artist_id",
            "album_id",
            "date_id",
            "danceability",
            "energy",
            "valence",
            "tempo",
            "loudness",
            "acousticness",
            "speechiness",
            "instrumentalness",
            "liveness",
            "popularity",
            "duration_min",
            "energy_category",
            "mood",
            "is_hit",
            "release_year",
        ]
    ].copy()

    tables = {
        "dim_artist": dim_artist,
        "dim_album": dim_album,
        "dim_track": dim_track,
        "dim_date": dim_date,
        "track_artist_bridge": track_artist_bridge,
        "fact_listening_features": fact_listening_features,
    }
    return tables, dq_metrics


TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "dim_artist": pa.schema(
        [
            ("artist_id", pa.string()),
            ("artist_name", pa.string()),
            ("genres", pa.list_(pa.string())),
            ("genre_count", pa.int32()),
            ("followers_total", pa.int64()),
            ("popularity", pa.int32()),
        ]
    ),
    "dim_album": pa.schema(
        [
            ("album_id", pa.string()),
            ("album_name", pa.string()),
            ("release_date", pa.date32()),
            ("total_tracks", pa.int32()),
        ]
    ),
    "dim_track": pa.schema(
        [
            ("track_id", pa.string()),
            ("track_name", pa.string()),
            ("album_id", pa.string()),
            ("duration_min", pa.float64()),
            ("explicit", pa.bool_()),
            ("popularity", pa.int32()),
        ]
    ),
    "dim_date": pa.schema(
        [
            ("date_id", pa.int32()),
            ("full_date", pa.date32()),
            ("day", pa.int32()),
            ("month", pa.int32()),
            ("year", pa.int32()),
            ("weekday", pa.string()),
        ]
    ),
    "track_artist_bridge": pa.schema(
        [
            ("track_id", pa.string()),
            ("artist_id", pa.string()),
            ("artist_order", pa.int32()),
        ]
    ),
    "fact_listening_features": pa.schema(
        [
            ("track_id", pa.string()),
            ("artist_id", pa.string()),
            ("album_id", pa.string()),
            ("date_id", pa.int32()),
            ("danceability", pa.float64()),
            ("energy", pa.float64()),
            ("valence", pa.float64()),
            ("tempo", pa.float64()),
            ("loudness", pa.float64()),
            ("acousticness", pa.float64()),
            ("speechiness", pa.float64()),
            ("instrumentalness", pa.float64()),
            ("liveness", pa.float64()),
            ("popularity", pa.int32()),
            ("duration_min", pa.float64()),
            ("energy_category", pa.string()),
            ("mood", pa.string()),
            ("is_hit", pa.bool_()),
        ]
    ),
}


def _to_parquet_bytes(df: pd.DataFrame, schema: pa.Schema) -> bytes:
    """Serialize a DataFrame to Snappy-compressed Parquet bytes with explicit schema."""
    table = pa.Table.from_pandas(df[schema.names], schema=schema, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def write_tables_to_s3(
    s3_client: Any,
    bucket: str,
    prefix: str,
    tables: dict[str, pd.DataFrame],
) -> dict[str, int]:
    """Overwrite star-schema Parquet files in S3 partitioned by release_year."""
    clean_prefix = prefix.strip("/")
    written_files: dict[str, int] = {}

    for table_name, df in tables.items():
        table_prefix = f"{clean_prefix}/{table_name}/"
        # Clean existing objects under table prefix before writing fresh snapshot.
        paginator = s3_client.get_paginator("list_objects_v2")
        to_delete: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=table_prefix):
            for obj in page.get("Contents", []):
                to_delete.append({"Key": obj["Key"]})
        for i in range(0, len(to_delete), 1000):
            s3_client.delete_objects(Bucket=bucket, Delete={"Objects": to_delete[i : i + 1000]})

        schema = TABLE_SCHEMAS[table_name]
        count = 0
        if table_name in PARTITIONED_TABLES and "release_year" in df.columns:
            for year_val, part_df in df.groupby("release_year", dropna=True):
                key = f"{table_prefix}release_year={int(year_val)}/part-00000.snappy.parquet"
                s3_client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=_to_parquet_bytes(part_df, schema),
                    ServerSideEncryption="AES256",
                )
                count += 1
        else:
            key = f"{table_prefix}part-00000.snappy.parquet"
            s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=_to_parquet_bytes(df, schema),
                ServerSideEncryption="AES256",
            )
            count += 1

        written_files[table_name] = count
        LOGGER.info("Wrote %d Parquet file(s) for %s to s3://%s/%s", count, table_name, bucket, table_prefix)

    return written_files


def repair_athena_partitions(athena_client: Any, database: str, workgroup: str) -> None:
    """Repair Athena partitions for partitioned tables so new years appear automatically."""
    for tbl in PARTITIONED_TABLES:
        q = athena_client.start_query_execution(
            QueryString=f"MSCK REPAIR TABLE {database}.{tbl}",
            QueryExecutionContext={"Database": database},
            WorkGroup=workgroup,
        )
        qid = q["QueryExecutionId"]
        for _ in range(30):
            st = athena_client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
            if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                if st["State"] != "SUCCEEDED":
                    LOGGER.warning("MSCK REPAIR TABLE %s.%s ended with %s", database, tbl, st)
                break
            time.sleep(1)


def lambda_handler(event: dict[str, Any] | None, context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint triggered by S3 upload or EventBridge schedule."""
    LOGGER.info("Starting Lambda Parquet transformation. Event: %s", json.dumps(event or {}))
    raw_bucket = os.environ["RAW_S3_BUCKET"]
    raw_prefix = os.getenv("RAW_S3_PREFIX", "raw")
    processed_bucket = os.environ["PROCESSED_S3_BUCKET"]
    processed_prefix = os.getenv("PROCESSED_S3_PREFIX", "processed")
    athena_db = os.getenv("ATHENA_DATABASE", "spotify_analytics")
    athena_wg = os.getenv("ATHENA_WORKGROUP", "")

    cfg = Config(retries={"total_max_attempts": 3, "mode": "adaptive"})
    s3 = boto3.client("s3", config=cfg)

    raw_tracks = _read_s3_raw_records(s3, raw_bucket, raw_prefix, "tracks_raw.json", "tracks")
    raw_artists = _read_s3_raw_records(s3, raw_bucket, raw_prefix, "artists_raw.json", "artists")
    raw_features = _read_s3_raw_records(s3, raw_bucket, raw_prefix, "audio_features_raw.json", "audio_features")

    tables, dq_metrics = build_star_schema(raw_tracks, raw_artists, raw_features)
    files_written = write_tables_to_s3(s3, processed_bucket, processed_prefix, tables)

    if athena_wg:
        athena = boto3.client("athena", config=cfg)
        repair_athena_partitions(athena, athena_db, athena_wg)

    summary = {
        "status": "success",
        "data_quality": dq_metrics,
        "row_counts": {name: len(df) for name, df in tables.items()},
        "parquet_files_written": files_written,
    }
    LOGGER.info("Transformation complete: %s", json.dumps(summary))
    return {"statusCode": 200, "body": summary}
