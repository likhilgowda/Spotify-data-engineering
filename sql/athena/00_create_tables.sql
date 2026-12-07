-- Optional Manual DDL for Amazon Athena (database: spotify_analytics)
-- Use this when registering Parquet tables directly without AWS Glue Crawler.
-- Replace <PROCESSED_BUCKET> with your processed S3 bucket name before running manually.

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.dim_artist (
    artist_id       STRING,
    artist_name     STRING,
    genres          ARRAY<STRING>,
    genre_count     INT,
    followers_total BIGINT,
    popularity      INT
)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/dim_artist/';

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.dim_album (
    album_id     STRING,
    album_name   STRING,
    release_date DATE,
    total_tracks INT
)
PARTITIONED BY (release_year INT)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/dim_album/';

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.dim_track (
    track_id     STRING,
    track_name   STRING,
    album_id     STRING,
    duration_min DOUBLE,
    explicit     BOOLEAN,
    popularity   INT
)
PARTITIONED BY (release_year INT)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/dim_track/';

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.dim_date (
    date_id   INT,
    full_date DATE,
    day       INT,
    month     INT,
    year      INT,
    weekday   STRING
)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/dim_date/';

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.track_artist_bridge (
    track_id     STRING,
    artist_id    STRING,
    artist_order INT
)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/track_artist_bridge/';

CREATE EXTERNAL TABLE IF NOT EXISTS spotify_analytics.fact_listening_features (
    track_id         STRING,
    artist_id        STRING,
    album_id         STRING,
    date_id          INT,
    danceability     DOUBLE,
    energy           DOUBLE,
    valence          DOUBLE,
    tempo            DOUBLE,
    loudness         DOUBLE,
    acousticness     DOUBLE,
    speechiness      DOUBLE,
    instrumentalness DOUBLE,
    liveness         DOUBLE,
    popularity       INT,
    duration_min     DOUBLE,
    energy_category  STRING,
    mood             STRING,
    is_hit           BOOLEAN
)
PARTITIONED BY (release_year INT)
STORED AS PARQUET
LOCATION 's3://<PROCESSED_BUCKET>/processed/fact_listening_features/';

MSCK REPAIR TABLE spotify_analytics.dim_album;
MSCK REPAIR TABLE spotify_analytics.dim_track;
MSCK REPAIR TABLE spotify_analytics.fact_listening_features;
