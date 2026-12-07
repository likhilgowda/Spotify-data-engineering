"""Local Streamlit analytics dashboard for the Spotify ETL pipeline.

Reads the Parquet star schema produced by src/glue/transform_spotify.py from
either a local processed directory or Amazon S3 and renders all 7 QuickSight
dashboard visuals with interactive filters (genre, mood, release_year, explicit).
"""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Any

import boto3
from dotenv import load_dotenv
import pandas as pd
import plotly.express as px
import pyarrow.parquet as pq
import streamlit as st

load_dotenv()

TABLE_NAMES = (
    "fact_listening_features",
    "dim_track",
    "dim_artist",
    "dim_album",
    "dim_date",
    "track_artist_bridge",
)


def _get_config(key: str, default: str = "") -> str:
    """Resolve config from environment variables first, then Streamlit secrets."""
    env_val = os.getenv(key)
    if env_val:
        return env_val
    try:
        secret_val = st.secrets.get(key)
        if secret_val is not None:
            return str(secret_val)
    except Exception:
        pass
    return default


def _build_s3_client() -> Any:
    """Create an S3 client using Streamlit secrets when present, else default AWS chain."""
    access_key = _get_config("AWS_ACCESS_KEY_ID")
    secret_key = _get_config("AWS_SECRET_ACCESS_KEY")
    region = _get_config("AWS_DEFAULT_REGION") or _get_config("AWS_REGION") or "us-east-1"
    if access_key and secret_key:
        return boto3.client(
            "s3",
            region_name=region,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        )
    return boto3.client("s3", region_name=region)


def _read_parquet_local(base_dir: Path, table_name: str) -> pd.DataFrame:
    table_path = base_dir / table_name
    if not table_path.exists():
        raise FileNotFoundError(f"Parquet table directory not found: {table_path}")
    return pd.read_parquet(table_path)


def _read_parquet_s3(bucket: str, prefix: str, table_name: str) -> pd.DataFrame:
    s3 = _build_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    table_prefix = f"{prefix.strip('/')}/{table_name}/"

    frames: list[pd.DataFrame] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=table_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue
            with s3.get_object(Bucket=bucket, Key=key)["Body"] as body:
                data = body.read()
            table = pq.read_table(io.BytesIO(data))
            df = table.to_pandas()

            # Preserve Hive partition column (e.g. release_year=2024) from S3 key.
            for part in key.split("/"):
                if "=" in part:
                    col_name, col_val = part.split("=", 1)
                    if col_name not in df.columns:
                        df[col_name] = int(col_val) if col_val.isdigit() else col_val
            frames.append(df)

    if not frames:
        raise FileNotFoundError(f"No Parquet objects found at s3://{bucket}/{table_prefix}")
    return pd.concat(frames, ignore_index=True)


@st.cache_data(ttl=300)
def load_star_schema(source_mode: str, location: str, s3_prefix: str = "processed") -> dict[str, pd.DataFrame]:
    """Load all star schema Parquet tables from local disk or S3."""
    tables: dict[str, pd.DataFrame] = {}
    if source_mode == "Local Parquet":
        base_dir = Path(location)
        for name in TABLE_NAMES:
            tables[name] = _read_parquet_local(base_dir, name)
    else:
        for name in TABLE_NAMES:
            tables[name] = _read_parquet_s3(location, s3_prefix, name)
    return tables


def build_analytics_dataframe(tables: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Join star schema tables into a unified analytics frame and a genre-exploded frame."""
    fact = tables["fact_listening_features"].copy()
    dim_track = tables["dim_track"].drop(columns=["release_year"], errors="ignore")
    dim_album = tables["dim_album"].drop(columns=["release_year"], errors="ignore")
    dim_artist = tables["dim_artist"]
    dim_date = tables["dim_date"]
    bridge = tables["track_artist_bridge"]

    df = (
        fact.merge(dim_track, on="track_id", how="left", suffixes=("", "_track"))
        .merge(dim_album, on="album_id", how="left")
        .merge(
            dim_artist.rename(
                columns={
                    "artist_id": "primary_artist_id",
                    "artist_name": "primary_artist_name",
                    "followers_total": "artist_followers",
                    "popularity": "artist_popularity",
                    "genres": "primary_artist_genres",
                }
            ),
            left_on="artist_id",
            right_on="primary_artist_id",
            how="left",
        )
        .merge(dim_date, on="date_id", how="left")
    )

    if "release_year" in df.columns:
        df["release_year"] = pd.to_numeric(df["release_year"], errors="coerce").astype("Int64")

    df["explicit_label"] = df["explicit"].map(lambda x: "Explicit" if bool(x) else "Non-Explicit")
    df["primary_genre"] = df["primary_artist_genres"].apply(
        lambda g: g[0] if isinstance(g, (list, tuple)) and len(g) > 0 else (
            g.tolist()[0] if hasattr(g, "tolist") and len(g.tolist()) > 0 else "unclassified"
        )
    )

    # Exploded artist + genre frame for accurate genre and artist aggregations.
    artist_bridge = bridge.merge(dim_artist, on="artist_id", how="inner")
    artist_bridge = artist_bridge.merge(
        fact[
            [
                "track_id",
                "popularity",
                "danceability",
                "energy",
                "valence",
                "tempo",
                "loudness",
                "mood",
                "energy_category",
                "release_year",
            ]
        ],
        on="track_id",
        how="inner",
    )
    artist_bridge["genres_list"] = artist_bridge["genres"].apply(
        lambda g: list(g) if hasattr(g, "__iter__") and not isinstance(g, str) else []
    )
    genre_df = artist_bridge.explode("genres_list").rename(columns={"genres_list": "genre"})
    genre_df = genre_df[genre_df["genre"].notna() & (genre_df["genre"].astype(str).str.strip() != "")]
    return df, genre_df


def render_dashboard() -> None:
    """Render the Streamlit application."""
    st.set_page_config(
        page_title="Spotify Top 50 Global Analytics",
        layout="wide",
    )
    st.title("Spotify Top 50 Global — Audio & Chart Analytics")
    st.caption("Free local alternative to Amazon QuickSight backed by the Parquet star schema")

    configured_local = _get_config("LOCAL_PROCESSED_DIR")
    if configured_local and Path(configured_local).exists():
        default_local_dir = configured_local
    elif Path("./local_processed_output").exists():
        default_local_dir = "./local_processed_output"
    else:
        default_local_dir = "./data/processed"

    default_s3_bucket = _get_config("PROCESSED_S3_BUCKET")

    with st.sidebar:
        st.header("Data Source")
        source_mode = st.radio("Source", ["Local Parquet", "Amazon S3"], index=0)
        if source_mode == "Local Parquet":
            location = st.text_input("Processed Parquet Directory", value=default_local_dir)
            s3_prefix = "processed"
        else:
            location = st.text_input(
                "Processed S3 Bucket",
                value=default_s3_bucket,
                placeholder="spotify-etl-dev-processed-<account_id>",
            )
            s3_prefix = st.text_input("S3 Prefix", value="processed")

    if not location:
        if source_mode == "Amazon S3":
            st.info(
                "Enter your S3 bucket name in the sidebar (e.g. `spotify-etl-dev-processed-755329540298`) "
                "and configure `PROCESSED_S3_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and "
                "`AWS_DEFAULT_REGION` in Streamlit **App Settings -> Secrets** (or local `.env`). "
                "To view the dashboard immediately without AWS credentials, select **Local Parquet** in the sidebar."
            )
        else:
            st.info("Provide a local processed Parquet directory in the sidebar.")
        return

    try:
        tables = load_star_schema(source_mode, location, s3_prefix)
    except Exception as exc:
        st.error(f"Could not load Parquet tables: {exc}")
        st.info(
            "Run the Lambda extractor (`python src/lambda/spotify_extract.py`) and "
            "PySpark transform (`python src/glue/transform_spotify.py --raw-path ... --processed-path ...`) "
            "to populate the Parquet star schema."
        )
        return

    df, genre_df = build_analytics_dataframe(tables)
    dim_artist = tables["dim_artist"]

    # Sidebar Analytical Filters
    with st.sidebar:
        st.header("Filters")
        available_genres = sorted(
            {str(g) for g in genre_df["genre"].dropna().unique().tolist()}
            | set(df["primary_genre"].dropna().astype(str).unique().tolist())
        )
        selected_genres = st.multiselect("Genre", available_genres)

        available_moods = sorted(df["mood"].dropna().unique().tolist())
        selected_moods = st.multiselect("Mood", available_moods, default=available_moods)

        years = sorted(df["release_year"].dropna().astype(int).unique().tolist())
        selected_years = st.multiselect("Release Year", years, default=years)

        explicit_options = ["Explicit", "Non-Explicit"]
        selected_explicit = st.multiselect("Content Rating", explicit_options, default=explicit_options)

    filtered = df.copy()
    if selected_moods:
        filtered = filtered[filtered["mood"].isin(selected_moods)]
    if selected_years:
        filtered = filtered[filtered["release_year"].isin(selected_years)]
    if selected_explicit:
        filtered = filtered[filtered["explicit_label"].isin(selected_explicit)]
    if selected_genres:
        matching_tracks = set(
            genre_df[genre_df["genre"].isin(selected_genres)]["track_id"].unique().tolist()
        )
        filtered = filtered[
            filtered["track_id"].isin(matching_tracks)
            | filtered["primary_genre"].isin(selected_genres)
        ]

    if filtered.empty:
        st.warning("No tracks match the current filter selection.")
        return

    # Top KPI Row + Visual 6: Explicit vs Non-Explicit Avg Popularity
    explicit_pop = filtered.loc[filtered["explicit"] == True, "popularity"].mean()  # noqa: E712
    non_explicit_pop = filtered.loc[filtered["explicit"] == False, "popularity"].mean()  # noqa: E712
    pop_delta = (
        f"{explicit_pop - non_explicit_pop:+.1f} vs Non-Explicit"
        if pd.notna(explicit_pop) and pd.notna(non_explicit_pop)
        else None
    )

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Tracks Analyzed", int(filtered["track_id"].nunique()))
    k2.metric("Hit Tracks (Popularity > 80)", int(filtered["is_hit"].sum()))
    k3.metric(
        "Explicit Avg Popularity (KPI)",
        f"{explicit_pop:.1f}" if pd.notna(explicit_pop) else "N/A",
        delta=pop_delta,
    )
    k4.metric(
        "Non-Explicit Avg Popularity",
        f"{non_explicit_pop:.1f}" if pd.notna(non_explicit_pop) else "N/A",
    )

    # Row 1: Visual 1 & Visual 2
    col1, col2 = st.columns(2)
    with col1:
        top_tracks = filtered.sort_values("popularity", ascending=False).head(10)
        fig1 = px.bar(
            top_tracks.sort_values("popularity", ascending=True),
            x="popularity",
            y="track_name",
            orientation="h",
            color="mood",
            hover_data=["primary_artist_name", "album_name", "duration_min"],
            title="1. Top 10 Tracks by Popularity",
        )
        st.plotly_chart(fig1, use_container_width=True)

    with col2:
        active_artist_ids = filtered["artist_id"].dropna().unique().tolist()
        top_artists = (
            dim_artist[dim_artist["artist_id"].isin(active_artist_ids)]
            .sort_values("followers_total", ascending=False)
            .head(10)
        )
        fig2 = px.bar(
            top_artists.sort_values("followers_total", ascending=True),
            x="followers_total",
            y="artist_name",
            orientation="h",
            hover_data=["popularity", "genre_count"],
            title="2. Top Artists by Followers",
        )
        st.plotly_chart(fig2, use_container_width=True)

    # Row 2: Visual 3 & Visual 4
    col3, col4 = st.columns(2)
    with col3:
        fig3 = px.scatter(
            filtered,
            x="danceability",
            y="energy",
            color="mood",
            size="popularity",
            hover_name="track_name",
            hover_data=["primary_artist_name", "tempo", "valence"],
            title="3. Danceability vs Energy (Colored by Mood)",
        )
        st.plotly_chart(fig3, use_container_width=True)

    with col4:
        filtered_genre_df = genre_df[genre_df["track_id"].isin(filtered["track_id"])]
        if selected_genres:
            filtered_genre_df = filtered_genre_df[filtered_genre_df["genre"].isin(selected_genres)]
        valence_by_genre = (
            filtered_genre_df.groupby("genre", as_index=False)["valence"]
            .mean()
            .sort_values("valence", ascending=False)
            .head(15)
        )
        fig4 = px.bar(
            valence_by_genre,
            x="genre",
            y="valence",
            title="4. Average Valence by Genre",
        )
        st.plotly_chart(fig4, use_container_width=True)

    # Row 3: Visual 5 & Visual 7
    col5, col6 = st.columns(2)
    with col5:
        fig5 = px.histogram(
            filtered,
            x="popularity",
            nbins=10,
            color="explicit_label",
            title="5. Popularity Distribution Histogram",
        )
        st.plotly_chart(fig5, use_container_width=True)

    with col6:
        fig7 = px.scatter(
            filtered,
            x="tempo",
            y="loudness",
            color="energy_category",
            hover_name="track_name",
            hover_data=["primary_artist_name", "popularity"],
            title="7. Tempo (BPM) vs Loudness (dB)",
        )
        st.plotly_chart(fig7, use_container_width=True)

    with st.expander("Explore fact_listening_features Sample Table"):
        st.dataframe(filtered.head(20), use_container_width=True)


if __name__ == "__main__":
    render_dashboard()
