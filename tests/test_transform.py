"""Unit tests for the PySpark Glue transformation module (src/glue/transform_spotify.py)."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date
import os
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import DataFrame, SparkSession

os.environ.setdefault("SPARK_USER", "spark")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "glue" / "transform_spotify.py"
SPEC = importlib.util.spec_from_file_location("transform_spotify", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
transform_spotify = importlib.util.module_from_spec(SPEC)
sys.modules["transform_spotify"] = transform_spotify
SPEC.loader.exec_module(transform_spotify)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    """Create a local SparkSession shared across transformation unit tests."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("SpotifyTransformTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    yield session
    session.stop()


def _arrow_df(spark: SparkSession, rows: list[tuple], columns: list[str]) -> DataFrame:
    """Create a Spark DataFrame via Arrow/Pandas to avoid Windows Python worker crashes."""
    return spark.createDataFrame(pd.DataFrame(rows, columns=columns))


def test_flatten_tracks_and_duration_conversion(spark: SparkSession, tmp_path: Path) -> None:
    """Verify nested track flattening, release_year parsing, boolean explicit, and duration_min."""
    payload = {
        "playlist_metadata": {"playlist_id": "pl_1", "playlist_name": "Top 50", "total_tracks": 2},
        "tracks": [
            {
                "id": "t1",
                "name": "Track One",
                "album": {
                    "id": "alb_1",
                    "name": "Album One",
                    "release_date": "2024-05-10",
                    "total_tracks": 10,
                },
                "artists": [{"id": "a1", "name": "A1"}, {"id": "a2", "name": "A2"}],
                "popularity": 92,
                "duration_ms": 180000,
                "explicit": True,
                "fetched_at": "2026-01-01T01:00:00Z",
            },
            {
                "id": "t2",
                "name": "Track Two",
                "album": {
                    "id": "alb_2",
                    "name": "Album Two",
                    "release_date": "1999",
                    "total_tracks": 14,
                },
                "artists": [{"id": "a3", "name": "A3"}],
                "popularity": 75,
                "duration_ms": 240000,
                "explicit": False,
                "fetched_at": "2026-01-01T01:00:00Z",
            },
        ],
    }
    raw_file = tmp_path / "tracks.json"
    raw_file.write_text(json.dumps(payload), encoding="utf-8")

    raw_df = spark.read.option("multiLine", "true").json(str(raw_file))
    flat = transform_spotify.flatten_tracks(raw_df).orderBy("track_id").collect()

    assert len(flat) == 2
    assert flat[0]["track_id"] == "t1"
    assert flat[0]["duration_min"] == pytest.approx(3.0)
    assert flat[0]["explicit"] is True
    assert flat[0]["release_year"] == 2024
    assert flat[0]["artist_ids"] == ["a1", "a2"]

    assert flat[1]["track_id"] == "t2"
    assert flat[1]["release_year"] == 1999
    assert flat[1]["release_date"] == date(1999, 1, 1)
    assert flat[1]["duration_min"] == pytest.approx(4.0)
    assert flat[1]["explicit"] is False


def test_flatten_artists_genre_count(spark: SparkSession, tmp_path: Path) -> None:
    """Verify artist flattening handles genres array, genre_count, and followers_total."""
    payload = {
        "artists": [
            {
                "artist_id": "a1",
                "artist_name": "Artist One",
                "genres": ["pop", "dance pop"],
                "followers_obj": {"total": 1234567},
                "popularity": 88,
                "fetched_at": "2026-01-01T01:00:00Z",
            },
            {
                "id": "a2",
                "name": "Artist Two",
                "genres": [],
                "followers": {"total": 500},
                "popularity": 60,
                "fetched_at": "2026-01-01T01:00:00Z",
            },
        ]
    }
    raw_file = tmp_path / "artists.json"
    raw_file.write_text(json.dumps(payload), encoding="utf-8")

    raw_df = spark.read.option("multiLine", "true").json(str(raw_file))
    flat = transform_spotify.flatten_artists(raw_df).orderBy("artist_id").collect()

    assert flat[0]["artist_id"] == "a1"
    assert flat[0]["genre_count"] == 2
    assert flat[0]["followers_total"] == 1234567
    assert flat[0]["artist_popularity"] == 88
    assert flat[1]["genre_count"] == 0


def test_derived_columns_mood_energy_and_hit(spark: SparkSession) -> None:
    """Verify energy_category, mood, and is_hit derivation rules."""
    rows = [
        ("t_happy", 0.85, 0.75, 91),  # High energy, Happy, hit
        ("t_sad", 0.55, 0.20, 80),    # Medium energy, Sad, NOT hit (<=80)
        ("t_chill", 0.30, 0.50, 65),  # Low energy, Chill, NOT hit
        ("t_edge", 0.70, 0.65, 81),   # energy==0.7 -> Medium (not >0.7), energy<=0.6? no 0.7>0.6 & val>0.6 -> Happy, hit
    ]
    df = _arrow_df(spark, rows, ["track_id", "energy", "valence", "popularity"])
    result = {r["track_id"]: r for r in transform_spotify.add_derived_columns(df).collect()}

    assert result["t_happy"]["energy_category"] == "High"
    assert result["t_happy"]["mood"] == "Happy"
    assert result["t_happy"]["is_hit"] is True

    assert result["t_sad"]["energy_category"] == "Medium"
    assert result["t_sad"]["mood"] == "Sad"
    assert result["t_sad"]["is_hit"] is False

    assert result["t_chill"]["energy_category"] == "Low"
    assert result["t_chill"]["mood"] == "Chill"
    assert result["t_chill"]["is_hit"] is False

    assert result["t_edge"]["energy_category"] == "Medium"
    assert result["t_edge"]["mood"] == "Happy"
    assert result["t_edge"]["is_hit"] is True


def test_deduplicate_latest_keeps_newest_fetched_at(spark: SparkSession) -> None:
    """Verify deduplicate_latest retains the most recent fetched_at per track_id."""
    rows = [
        ("t1", 70, "2026-01-01T01:00:00+00:00"),
        ("t1", 92, "2026-01-02T01:00:00+00:00"),
        ("t2", 84, "2026-01-01T01:00:00+00:00"),
    ]
    df = _arrow_df(spark, rows, ["track_id", "popularity", "fetched_at"])
    deduped = {
        r["track_id"]: r["popularity"]
        for r in transform_spotify.deduplicate_latest(df, "track_id").collect()
    }

    assert deduped == {"t1": 92, "t2": 84}


def test_data_quality_checks_pass_and_fail_thresholds(spark: SparkSession) -> None:
    """Verify DQ drops <=5% bad rows and raises DataQualityError when >5% rows fail."""
    # 1 bad row out of 25 = 4% -> passes and drops the 1 bad row
    valid_rows = [(f"t_{i}", 80, 0.7) for i in range(24)]
    valid_rows.append(("t_bad", 120, 0.7))  # popularity > 100
    df_pass = _arrow_df(spark, valid_rows, ["track_id", "popularity", "danceability"])

    cleaned, metrics = transform_spotify.run_data_quality_checks(df_pass)
    assert metrics["total_rows"] == 25
    assert metrics["rejected_rows"] == 1
    assert cleaned.count() == 24

    # 2 bad rows out of 20 = 10% -> fails (>5%)
    bad_rows = [(f"t_{i}", 80, 0.7) for i in range(18)]
    bad_rows.append((None, 80, 0.7))    # null track_id
    bad_rows.append(("t_bad2", 80, 1.5))  # danceability > 1.0
    df_fail = _arrow_df(spark, bad_rows, ["track_id", "popularity", "danceability"])

    with pytest.raises(transform_spotify.DataQualityError):
        transform_spotify.run_data_quality_checks(df_fail)


def test_build_star_schema_and_many_to_many_bridge(spark: SparkSession, tmp_path: Path) -> None:
    """Verify star schema assembly and M:N artist explosion into track_artist_bridge."""
    tracks_json = {
        "tracks": [
            {
                "track_id": "t1",
                "track_name": "Collab Hit",
                "album_id": "alb1",
                "album_name": "Hits Vol 1",
                "album": {"id": "alb1", "name": "Hits Vol 1", "release_date": "2025-02-14", "total_tracks": 8},
                "release_date": "2025-02-14",
                "popularity": 95,
                "duration_ms": 195000,
                "explicit": True,
                "artist_ids": ["a1", "a2"],
                "fetched_at": "2026-01-02T01:00:00Z",
            }
        ]
    }
    artists_json = {
        "artists": [
            {
                "artist_id": "a1",
                "artist_name": "Lead Artist",
                "genres": ["pop"],
                "followers": 1000000,
                "popularity": 91,
                "fetched_at": "2026-01-02T01:00:00Z",
            },
            {
                "artist_id": "a2",
                "artist_name": "Featured Artist",
                "genres": ["rap", "trap"],
                "followers": 800000,
                "popularity": 87,
                "fetched_at": "2026-01-02T01:00:00Z",
            },
        ]
    }
    features_json = {
        "audio_features": [
            {
                "track_id": "t1",
                "danceability": 0.82,
                "energy": 0.78,
                "key": 1,
                "loudness": -4.5,
                "mode": 1,
                "speechiness": 0.08,
                "acousticness": 0.05,
                "instrumentalness": 0.0,
                "liveness": 0.12,
                "valence": 0.74,
                "tempo": 124.0,
                "time_signature": 4,
                "fetched_at": "2026-01-02T01:00:00Z",
            }
        ]
    }

    (tmp_path / "tracks_raw.json").write_text(json.dumps(tracks_json), encoding="utf-8")
    (tmp_path / "artists_raw.json").write_text(json.dumps(artists_json), encoding="utf-8")
    (tmp_path / "audio_features_raw.json").write_text(json.dumps(features_json), encoding="utf-8")

    tracks_df = transform_spotify.flatten_tracks(
        spark.read.option("multiLine", "true").json(str(tmp_path / "tracks_raw.json"))
    )
    artists_df = transform_spotify.flatten_artists(
        spark.read.option("multiLine", "true").json(str(tmp_path / "artists_raw.json"))
    )
    features_df = transform_spotify.flatten_audio_features(
        spark.read.option("multiLine", "true").json(str(tmp_path / "audio_features_raw.json"))
    )

    tables, dq_metrics = transform_spotify.build_star_schema(tracks_df, artists_df, features_df)

    assert dq_metrics["valid_rows"] == 1
    assert tables["fact_listening_features"].count() == 1
    assert tables["dim_track"].count() == 1
    assert tables["dim_album"].count() == 1
    assert tables["dim_artist"].count() == 2
    assert tables["dim_date"].count() == 1

    bridge_rows = tables["track_artist_bridge"].orderBy("artist_order").collect()
    assert [(r["track_id"], r["artist_id"], r["artist_order"]) for r in bridge_rows] == [
        ("t1", "a1", 1),
        ("t1", "a2", 2),
    ]

    fact_row = tables["fact_listening_features"].collect()[0]
    assert fact_row["mood"] == "Happy"
    assert fact_row["energy_category"] == "High"
    assert fact_row["is_hit"] is True
    assert fact_row["date_id"] == 20250214
