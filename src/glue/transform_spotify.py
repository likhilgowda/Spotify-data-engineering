"""AWS Glue PySpark transformation job for the Spotify ETL pipeline.

Reads raw JSON payloads (tracks, artists, audio features) from S3 (or local
filesystem for development/testing), flattens nested structures, applies data
quality checks, deduplicates by track_id keeping the latest fetched_at,
derives analytical columns, builds a star schema with a many-to-many artist
bridge table, and writes Parquet outputs partitioned by release_year.
"""

from __future__ import annotations

import argparse
import glob
import logging
import os
import shutil
import sys
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOGGER = logging.getLogger("spotify_glue_transform")
if not LOGGER.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

MAX_BAD_ROW_RATIO = 0.05


class DataQualityError(RuntimeError):
    """Raised when bad records exceed the configured quality threshold."""


def create_spark_session(app_name: str = "SpotifyETLTransform") -> SparkSession:
    """Create or retrieve a SparkSession configured for Parquet and Glue compatibility."""
    os.environ.setdefault("SPARK_USER", os.getenv("USERNAME") or os.getenv("USER") or "spark")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )


def _extract_array_records(raw_df: DataFrame, array_field: str) -> DataFrame:
    """Handle both wrapped object JSON (`{array_field: [...]}`) and flat JSON arrays."""
    if array_field in raw_df.columns:
        return raw_df.select(F.explode(F.col(array_field)).alias("record")).select("record.*")
    return raw_df


def _parse_release_date_col(release_date_col: F.Column) -> F.Column:
    """Normalize Spotify variable-precision release_date (YYYY, YYYY-MM, YYYY-MM-DD) to DateType."""
    trimmed = F.trim(release_date_col.cast(T.StringType()))
    normalized = (
        F.when(trimmed.rlike(r"^\d{4}-\d{2}-\d{2}$"), trimmed)
        .when(trimmed.rlike(r"^\d{4}-\d{2}$"), F.concat(trimmed, F.lit("-01")))
        .when(trimmed.rlike(r"^\d{4}$"), F.concat(trimmed, F.lit("-01-01")))
        .otherwise(F.lit(None).cast(T.StringType()))
    )
    return F.to_date(normalized, "yyyy-MM-dd")


def flatten_tracks(raw_tracks_df: DataFrame) -> DataFrame:
    """Flatten raw Spotify track JSON into canonical track columns."""
    df = _extract_array_records(raw_tracks_df, "tracks")
    cols = set(df.columns)

    track_id_expr = (
        F.coalesce(F.col("track_id"), F.col("id"))
        if {"track_id", "id"}.issubset(cols)
        else (F.col("track_id") if "track_id" in cols else F.col("id"))
    )
    track_name_expr = (
        F.coalesce(F.col("track_name"), F.col("name"))
        if {"track_name", "name"}.issubset(cols)
        else (F.col("track_name") if "track_name" in cols else F.col("name"))
    )

    if "album" in cols:
        album_id_expr = (
            F.coalesce(F.col("album_id"), F.col("album.id"))
            if "album_id" in cols
            else F.col("album.id")
        )
        album_name_expr = (
            F.coalesce(F.col("album_name"), F.col("album.name"))
            if "album_name" in cols
            else F.col("album.name")
        )
        release_date_raw_expr = (
            F.coalesce(F.col("release_date"), F.col("album.release_date"))
            if "release_date" in cols
            else F.col("album.release_date")
        )
        album_total_tracks_expr = F.col("album.total_tracks").cast(T.IntegerType())
    else:
        album_id_expr = F.col("album_id")
        album_name_expr = F.col("album_name")
        release_date_raw_expr = F.col("release_date")
        album_total_tracks_expr = (
            F.col("total_tracks").cast(T.IntegerType())
            if "total_tracks" in cols
            else F.lit(1).cast(T.IntegerType())
        )

    if "artist_ids" in cols:
        artist_ids_expr = F.col("artist_ids").cast(T.ArrayType(T.StringType()))
    elif "artists" in cols:
        artist_ids_expr = F.expr("transform(artists, x -> x.id)").cast(
            T.ArrayType(T.StringType())
        )
    else:
        artist_ids_expr = F.array().cast(T.ArrayType(T.StringType()))

    fetched_at_expr = (
        F.col("fetched_at").cast(T.StringType())
        if "fetched_at" in cols
        else F.current_timestamp().cast(T.StringType())
    )

    parsed_date_col = _parse_release_date_col(release_date_raw_expr)
    release_year_col = F.year(parsed_date_col).cast(T.IntegerType())

    return df.select(
        track_id_expr.cast(T.StringType()).alias("track_id"),
        track_name_expr.cast(T.StringType()).alias("track_name"),
        album_id_expr.cast(T.StringType()).alias("album_id"),
        album_name_expr.cast(T.StringType()).alias("album_name"),
        parsed_date_col.alias("release_date"),
        release_year_col.alias("release_year"),
        album_total_tracks_expr.alias("album_total_tracks"),
        F.col("popularity").cast(T.IntegerType()).alias("popularity"),
        (F.col("duration_ms").cast(T.DoubleType()) / F.lit(60000.0)).alias("duration_min"),
        F.coalesce(F.col("explicit").cast(T.BooleanType()), F.lit(False)).alias("explicit"),
        artist_ids_expr.alias("artist_ids"),
        fetched_at_expr.alias("fetched_at"),
    )


def flatten_artists(raw_artists_df: DataFrame) -> DataFrame:
    """Flatten raw Spotify artist JSON into canonical artist dimension fields."""
    df = _extract_array_records(raw_artists_df, "artists")
    cols = set(df.columns)

    artist_id_expr = (
        F.coalesce(F.col("artist_id"), F.col("id"))
        if {"artist_id", "id"}.issubset(cols)
        else (F.col("artist_id") if "artist_id" in cols else F.col("id"))
    )
    artist_name_expr = (
        F.coalesce(F.col("artist_name"), F.col("name"))
        if {"artist_name", "name"}.issubset(cols)
        else (F.col("artist_name") if "artist_name" in cols else F.col("name"))
    )

    followers_candidates: list[F.Column] = []
    if "followers" in cols:
        if isinstance(df.schema["followers"].dataType, T.StructType):
            followers_candidates.append(F.col("followers.total").cast(T.LongType()))
        else:
            followers_candidates.append(F.col("followers").cast(T.LongType()))
    if "followers_obj" in cols:
        followers_candidates.append(F.col("followers_obj.total").cast(T.LongType()))
    followers_candidates.append(F.lit(0).cast(T.LongType()))
    followers_expr = F.coalesce(*followers_candidates)

    popularity_expr = (
        F.coalesce(F.col("artist_popularity"), F.col("popularity"))
        if {"artist_popularity", "popularity"}.issubset(cols)
        else (
            F.col("artist_popularity")
            if "artist_popularity" in cols
            else F.col("popularity")
        )
    )
    genres_expr = (
        F.coalesce(F.col("genres").cast(T.ArrayType(T.StringType())), F.array())
        if "genres" in cols
        else F.array().cast(T.ArrayType(T.StringType()))
    )
    fetched_at_expr = (
        F.col("fetched_at").cast(T.StringType())
        if "fetched_at" in cols
        else F.current_timestamp().cast(T.StringType())
    )

    flattened = df.select(
        artist_id_expr.cast(T.StringType()).alias("artist_id"),
        artist_name_expr.cast(T.StringType()).alias("artist_name"),
        genres_expr.alias("genres"),
        followers_expr.alias("followers_total"),
        popularity_expr.cast(T.IntegerType()).alias("artist_popularity"),
        fetched_at_expr.alias("fetched_at"),
    )
    return flattened.withColumn("genre_count", F.size(F.col("genres")))


def flatten_audio_features(raw_features_df: DataFrame) -> DataFrame:
    """Flatten raw Spotify audio features JSON into typed numerical columns."""
    df = _extract_array_records(raw_features_df, "audio_features")
    cols = set(df.columns)

    track_id_expr = (
        F.coalesce(F.col("track_id"), F.col("id"))
        if {"track_id", "id"}.issubset(cols)
        else (F.col("track_id") if "track_id" in cols else F.col("id"))
    )
    fetched_at_expr = (
        F.col("fetched_at").cast(T.StringType())
        if "fetched_at" in cols
        else F.current_timestamp().cast(T.StringType())
    )

    return df.select(
        track_id_expr.cast(T.StringType()).alias("track_id"),
        F.col("danceability").cast(T.DoubleType()).alias("danceability"),
        F.col("energy").cast(T.DoubleType()).alias("energy"),
        F.col("key").cast(T.IntegerType()).alias("key"),
        F.col("loudness").cast(T.DoubleType()).alias("loudness"),
        F.col("mode").cast(T.IntegerType()).alias("mode"),
        F.col("speechiness").cast(T.DoubleType()).alias("speechiness"),
        F.col("acousticness").cast(T.DoubleType()).alias("acousticness"),
        F.col("instrumentalness").cast(T.DoubleType()).alias("instrumentalness"),
        F.col("liveness").cast(T.DoubleType()).alias("liveness"),
        F.col("valence").cast(T.DoubleType()).alias("valence"),
        F.col("tempo").cast(T.DoubleType()).alias("tempo"),
        F.col("time_signature").cast(T.IntegerType()).alias("time_signature"),
        fetched_at_expr.alias("fetched_at"),
    )


def deduplicate_latest(df: DataFrame, key_col: str, order_col: str = "fetched_at") -> DataFrame:
    """Deduplicate records by key_col, retaining the row with the latest order_col."""
    null_keys = df.filter(F.col(key_col).isNull())
    non_null = df.filter(F.col(key_col).isNotNull())

    window_spec = Window.partitionBy(F.col(key_col)).orderBy(
        F.to_timestamp(F.col(order_col)).desc_nulls_last(),
        F.col(order_col).desc_nulls_last(),
    )
    deduped = (
        non_null.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return deduped.unionByName(null_keys)


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add energy_category, mood, and is_hit analytical columns."""
    energy_category = (
        F.when(F.col("energy") > F.lit(0.7), F.lit("High"))
        .when(F.col("energy") > F.lit(0.4), F.lit("Medium"))
        .otherwise(F.lit("Low"))
    )
    mood = (
        F.when((F.col("valence") > F.lit(0.6)) & (F.col("energy") > F.lit(0.6)), F.lit("Happy"))
        .when(F.col("valence") < F.lit(0.3), F.lit("Sad"))
        .otherwise(F.lit("Chill"))
    )
    is_hit = (F.col("popularity") > F.lit(80)).cast(T.BooleanType())

    return (
        df.withColumn("energy_category", energy_category)
        .withColumn("mood", mood)
        .withColumn("is_hit", is_hit)
    )


def run_data_quality_checks(
    df: DataFrame,
    max_bad_ratio: float = MAX_BAD_ROW_RATIO,
) -> tuple[DataFrame, dict[str, Any]]:
    """Validate required fields and value bounds; fail if bad rows exceed threshold.

    Checks enforced:
      - track_id IS NOT NULL and non-empty
      - popularity BETWEEN 0 AND 100
      - danceability BETWEEN 0.0 AND 1.0
    """
    valid_condition = (
        F.col("track_id").isNotNull()
        & (F.trim(F.col("track_id")) != F.lit(""))
        & F.col("popularity").isNotNull()
        & (F.col("popularity") >= F.lit(0))
        & (F.col("popularity") <= F.lit(100))
        & F.col("danceability").isNotNull()
        & (F.col("danceability") >= F.lit(0.0))
        & (F.col("danceability") <= F.lit(1.0))
    )

    flagged = df.withColumn("_is_valid", valid_condition).cache()
    total_rows = flagged.count()
    valid_df = flagged.filter(F.col("_is_valid")).drop("_is_valid")
    rejected_df = flagged.filter(~F.col("_is_valid")).drop("_is_valid")
    rejected_count = rejected_df.count()
    valid_count = total_rows - rejected_count

    if rejected_count > 0:
        sample_bad = [
            row.asDict(recursive=True)
            for row in rejected_df.select("track_id", "popularity", "danceability").limit(10).collect()
        ]
        LOGGER.warning(
            "Data quality rejected %d of %d rows (%.2f%%). Sample rejected rows: %s",
            rejected_count,
            total_rows,
            (rejected_count / total_rows * 100.0) if total_rows else 0.0,
            sample_bad,
        )

    bad_ratio = (rejected_count / total_rows) if total_rows > 0 else 0.0
    metrics = {
        "total_rows": total_rows,
        "valid_rows": valid_count,
        "rejected_rows": rejected_count,
        "bad_ratio": bad_ratio,
    }
    flagged.unpersist()

    if total_rows == 0:
        raise DataQualityError("Data quality check failed: 0 rows available to process")

    if bad_ratio > max_bad_ratio:
        raise DataQualityError(
            f"Data quality check failed: {rejected_count}/{total_rows} rows "
            f"({bad_ratio:.2%}) exceeded threshold ({max_bad_ratio:.2%})"
        )

    LOGGER.info(
        "Data quality passed: %d valid, %d rejected (%.2f%%)",
        valid_count,
        rejected_count,
        bad_ratio * 100.0,
    )
    return valid_df, metrics


def build_star_schema(
    tracks_df: DataFrame,
    artists_df: DataFrame,
    audio_features_df: DataFrame,
) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    """Transform flattened dataframes into star schema tables plus bridge table."""
    dedup_tracks = deduplicate_latest(tracks_df, "track_id")
    dedup_artists = deduplicate_latest(artists_df, "artist_id")
    dedup_features = deduplicate_latest(audio_features_df, "track_id")

    # Join tracks with audio features for unified quality checks & fact assembly.
    joined_tracks = dedup_tracks.join(
        dedup_features.drop("fetched_at"),
        on="track_id",
        how="left",
    )

    clean_tracks, dq_metrics = run_data_quality_checks(joined_tracks)
    enriched_tracks = add_derived_columns(clean_tracks).withColumn(
        "date_id",
        F.date_format(F.col("release_date"), "yyyyMMdd").cast(T.IntegerType()),
    )

    dim_artist = dedup_artists.filter(F.col("artist_id").isNotNull()).select(
        F.col("artist_id"),
        F.col("artist_name"),
        F.col("genres"),
        F.col("genre_count"),
        F.col("followers_total"),
        F.col("artist_popularity").alias("popularity"),
    )

    dim_album = (
        enriched_tracks.filter(F.col("album_id").isNotNull())
        .select(
            F.col("album_id"),
            F.col("album_name"),
            F.col("release_date"),
            F.col("release_year"),
            F.col("album_total_tracks").alias("total_tracks"),
        )
        .dropDuplicates(["album_id"])
    )

    dim_track = enriched_tracks.select(
        F.col("track_id"),
        F.col("track_name"),
        F.col("album_id"),
        F.col("duration_min"),
        F.col("explicit"),
        F.col("popularity"),
        F.col("release_year"),
    ).dropDuplicates(["track_id"])

    dim_date = (
        enriched_tracks.filter(F.col("release_date").isNotNull())
        .select(
            F.col("date_id"),
            F.col("release_date").alias("full_date"),
            F.dayofmonth(F.col("release_date")).alias("day"),
            F.month(F.col("release_date")).alias("month"),
            F.year(F.col("release_date")).alias("year"),
            F.date_format(F.col("release_date"), "EEEE").alias("weekday"),
        )
        .dropDuplicates(["date_id"])
    )

    track_artist_bridge = (
        enriched_tracks.select(
            F.col("track_id"),
            F.posexplode_outer(F.col("artist_ids")).alias("artist_order", "artist_id"),
        )
        .filter(F.col("artist_id").isNotNull())
        .select(
            F.col("track_id"),
            F.col("artist_id"),
            (F.col("artist_order") + F.lit(1)).alias("artist_order"),
        )
        .dropDuplicates(["track_id", "artist_id"])
    )

    fact_listening_features = enriched_tracks.select(
        F.col("track_id"),
        F.element_at(F.col("artist_ids"), 1).alias("artist_id"),
        F.col("album_id"),
        F.col("date_id"),
        F.col("danceability"),
        F.col("energy"),
        F.col("valence"),
        F.col("tempo"),
        F.col("loudness"),
        F.col("acousticness"),
        F.col("speechiness"),
        F.col("instrumentalness"),
        F.col("liveness"),
        F.col("popularity"),
        F.col("duration_min"),
        F.col("energy_category"),
        F.col("mood"),
        F.col("is_hit"),
        F.col("release_year"),
    )

    tables = {
        "dim_artist": dim_artist,
        "dim_album": dim_album,
        "dim_track": dim_track,
        "dim_date": dim_date,
        "track_artist_bridge": track_artist_bridge,
        "fact_listening_features": fact_listening_features,
    }
    return tables, dq_metrics


def _write_local_parquet_pyarrow(
    df: DataFrame,
    target_dir: str,
    partition_col: str | None = None,
) -> None:
    """Fallback local Parquet writer using PyArrow when Windows lacks winutils.exe."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    target_path = Path(target_dir)
    if target_path.exists():
        shutil.rmtree(target_path)
    target_path.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    table = pa.Table.from_pandas(pdf, preserve_index=False)
    if partition_col and partition_col in pdf.columns:
        pq.write_to_dataset(
            table,
            root_path=str(target_path),
            partition_cols=[partition_col],
            compression="snappy",
        )
    else:
        pq.write_table(table, target_path / "part-00000.snappy.parquet", compression="snappy")


def write_star_schema_parquet(tables: dict[str, DataFrame], output_base_path: str) -> None:
    """Write star schema DataFrames as Parquet, partitioning year-bearing tables by release_year."""
    base = output_base_path.rstrip("/")
    partitioned_tables = {"fact_listening_features", "dim_track", "dim_album"}
    is_remote = base.startswith(("s3://", "s3a://", "hdfs://", "gs://", "abfs://"))

    for table_name, df in tables.items():
        target = f"{base}/{table_name}"
        partition_col = (
            "release_year"
            if table_name in partitioned_tables and "release_year" in df.columns
            else None
        )
        try:
            writer = df.write.mode("overwrite")
            if partition_col:
                writer = writer.partitionBy(partition_col)
            writer.parquet(target)
        except Exception as exc:
            if os.name == "nt" and not is_remote and "winutils" in str(exc).lower():
                LOGGER.warning(
                    "Hadoop winutils.exe not configured on Windows; writing %s via PyArrow",
                    table_name,
                )
                _write_local_parquet_pyarrow(df, target, partition_col)
            else:
                raise
        LOGGER.info("Wrote Parquet table %s to %s", table_name, target)


def _read_raw_json(spark: SparkSession, path_pattern: str) -> DataFrame:
    """Read multiLine JSON from S3 or local paths (resolving local globs in Python for Windows)."""
    if path_pattern.startswith(("s3://", "s3a://", "hdfs://", "gs://", "abfs://")):
        return spark.read.option("multiLine", "true").json(path_pattern)
    matched = sorted(glob.glob(path_pattern))
    if not matched:
        raise FileNotFoundError(f"No raw JSON files matched pattern: {path_pattern}")
    return spark.read.option("multiLine", "true").json(matched)


def run_etl(
    spark: SparkSession,
    raw_input_path: str,
    processed_output_path: str,
) -> dict[str, Any]:
    """Read raw JSON files from raw_input_path, transform, and write Parquet outputs."""
    base_in = raw_input_path.rstrip("/")
    LOGGER.info("Reading raw Spotify JSON inputs from %s", base_in)

    raw_tracks_df = _read_raw_json(spark, f"{base_in}/tracks_raw.json")
    raw_artists_df = _read_raw_json(spark, f"{base_in}/artists_raw.json")
    raw_features_df = _read_raw_json(spark, f"{base_in}/audio_features_raw.json")

    tracks_df = flatten_tracks(raw_tracks_df)
    artists_df = flatten_artists(raw_artists_df)
    features_df = flatten_audio_features(raw_features_df)

    tables, dq_metrics = build_star_schema(tracks_df, artists_df, features_df)
    write_star_schema_parquet(tables, processed_output_path)

    return {
        "data_quality": dq_metrics,
        "tables": {name: df.count() for name, df in tables.items()},
    }


def _resolve_args(argv: list[str] | None = None) -> tuple[str, str]:
    """Resolve raw input and processed output paths from AWS Glue args or CLI flags."""
    try:
        from awsglue.utils import getResolvedOptions  # type: ignore

        args = getResolvedOptions(sys.argv, ["RAW_S3_BUCKET", "PROCESSED_S3_BUCKET"])
        raw_path = f"s3://{args['RAW_S3_BUCKET']}/raw/year=*/month=*/day=*"
        processed_path = f"s3://{args['PROCESSED_S3_BUCKET']}/processed"
        return raw_path, processed_path
    except Exception:
        parser = argparse.ArgumentParser(description="Spotify Glue PySpark ETL")
        parser.add_argument(
            "--raw-path",
            required=True,
            help="Input directory or S3 glob containing tracks_raw.json, artists_raw.json, audio_features_raw.json",
        )
        parser.add_argument(
            "--processed-path",
            required=True,
            help="Output directory or S3 URI for processed Parquet star schema tables",
        )
        parsed = parser.parse_args(argv)
        return parsed.raw_path, parsed.processed_path


def main() -> int:
    """Entrypoint for AWS Glue Job and local PySpark execution."""
    raw_path, processed_path = _resolve_args()
    spark = create_spark_session()
    try:
        summary = run_etl(spark, raw_path, processed_path)
        LOGGER.info("ETL finished successfully: %s", summary)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
