"""Unit tests for the Pandas/PyArrow AWS Lambda transformer (src/lambda/transform_lambda.py)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "lambda" / "transform_lambda.py"
SPEC = importlib.util.spec_from_file_location("transform_lambda", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
transform_lambda = importlib.util.module_from_spec(SPEC)
sys.modules["transform_lambda"] = transform_lambda
SPEC.loader.exec_module(transform_lambda)


def test_build_star_schema_dedup_derived_and_bridge() -> None:
    """Verify dedup by fetched_at, derived mood/energy/is_hit, and M:N bridge."""
    raw_tracks = [
        {
            "track_id": "t1",
            "track_name": "Older",
            "album_id": "a1",
            "album_name": "Alb",
            "release_date": "2024-06",
            "popularity": 70,
            "duration_ms": 180000,
            "explicit": False,
            "artist_ids": ["ar1", "ar2"],
            "fetched_at": "2026-12-06T01:00:00Z",
        },
        {
            "track_id": "t1",
            "track_name": "Newer Hit",
            "album_id": "a1",
            "album_name": "Alb",
            "release_date": "2024-06",
            "popularity": 92,
            "duration_ms": 180000,
            "explicit": True,
            "artist_ids": ["ar1", "ar2"],
            "fetched_at": "2026-12-07T01:00:00Z",
        },
    ]
    raw_artists = [
        {"artist_id": "ar1", "artist_name": "Art 1", "genres": ["pop"], "followers": 1000, "popularity": 90, "fetched_at": "2026-12-07T01:00:00Z"},
        {"artist_id": "ar2", "artist_name": "Art 2", "genres": ["dance"], "followers": 500, "popularity": 80, "fetched_at": "2026-12-07T01:00:00Z"},
    ]
    raw_features = [
        {
            "track_id": "t1",
            "danceability": 0.8,
            "energy": 0.75,
            "valence": 0.7,
            "tempo": 120.0,
            "loudness": -4.0,
            "acousticness": 0.1,
            "speechiness": 0.05,
            "instrumentalness": 0.0,
            "liveness": 0.1,
            "fetched_at": "2026-12-07T01:00:00Z",
        }
    ]

    tables, dq = transform_lambda.build_star_schema(raw_tracks, raw_artists, raw_features)
    assert dq["valid_rows"] == 1
    fact = tables["fact_listening_features"].iloc[0]
    assert fact["popularity"] == 92
    assert fact["energy_category"] == "High"
    assert fact["mood"] == "Happy"
    assert bool(fact["is_hit"]) is True
    assert fact["release_year"] == 2024
    assert fact["date_id"] == 20240601
    assert len(tables["track_artist_bridge"]) == 2

    # Ensure Parquet serialization succeeds against strict PyArrow schemas
    for name, df in tables.items():
        raw_bytes = transform_lambda._to_parquet_bytes(df, transform_lambda.TABLE_SCHEMAS[name])
        assert len(raw_bytes) > 0


def test_transform_lambda_dq_fails_above_5_percent() -> None:
    """Verify DataQualityError is raised when >5% of rows fail checks."""
    bad_tracks = [
        {
            "track_id": f"t{i}",
            "track_name": f"Song {i}",
            "album_id": "a1",
            "album_name": "Alb",
            "release_date": "2025-01-01",
            "popularity": 150 if i == 0 else 80,
            "duration_ms": 180000,
            "artist_ids": ["ar1"],
            "fetched_at": "2026-12-07T01:00:00Z",
        }
        for i in range(10)
    ]
    raw_artists = [{"artist_id": "ar1", "artist_name": "Art 1", "genres": ["pop"], "followers": 100, "popularity": 80, "fetched_at": "2026-12-07T01:00:00Z"}]
    raw_features = [{"track_id": f"t{i}", "danceability": 0.7, "energy": 0.7, "valence": 0.7, "fetched_at": "2026-12-07T01:00:00Z"} for i in range(10)]

    with pytest.raises(transform_lambda.DataQualityError):
        transform_lambda.build_star_schema(bad_tracks, raw_artists, raw_features)
