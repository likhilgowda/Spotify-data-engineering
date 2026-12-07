# Spotify ETL Data Model (Star Schema)

## 1. Star Schema Diagram

```text
                        +-----------------------------+
                        |         dim_artist          |
                        +-----------------------------+
                        | PK  artist_id (string)      |
                        |     artist_name (string)    |
                        |     genres (array<string>)  |
                        |     genre_count (int)       |
                        |     followers_total (long)  |
                        |     popularity (int)        |
                        +--------------+--------------+
                                       |
                                       | 1:N
                                       v
+-----------------------+   M:N   +-----------------------------+
|       dim_track       |<------->|     track_artist_bridge     |
+-----------------------+         +-----------------------------+
| PK  track_id (string) |         | PK,FK track_id (string)     |
|     track_name        |         | PK,FK artist_id (string)    |
| FK  album_id          |         |       artist_order (int)    |
|     duration_min      |         +-----------------------------+
|     explicit (bool)   |
|     popularity (int)  |
| P   release_year (int)|
+-----------+-----------+
            |
            | 1:1
            v
+---------------------------------------+         +-----------------------------+
|       fact_listening_features         |         |          dim_album          |
+---------------------------------------+   N:1   +-----------------------------+
| PK,FK track_id (string)               |-------->| PK  album_id (string)       |
| FK    artist_id (string, primary)     |         |     album_name (string)     |
| FK    album_id (string)               |         |     release_date (date)     |
| FK    date_id (int, yyyyMMdd)         |         |     total_tracks (int)      |
|       danceability (double)           |         | P   release_year (int)      |
|       energy (double)                 |         +-----------------------------+
|       valence (double)                |
|       tempo (double)                  |         +-----------------------------+
|       loudness (double)               |         |          dim_date           |
|       acousticness (double)           |   N:1   +-----------------------------+
|       speechiness (double)            |-------->| PK  date_id (int, yyyyMMdd) |
|       instrumentalness (double)       |         |     full_date (date)        |
|       liveness (double)               |         |     day (int)               |
|       popularity (int)                |         |     month (int)             |
|       duration_min (double)           |         |     year (int)              |
|       energy_category (string)        |         |     weekday (string)        |
|       mood (string)                   |         +-----------------------------+
|       is_hit (boolean)                |
| P     release_year (int)              |
+---------------------------------------+

Legend: PK = Primary Key, FK = Foreign Key, P = Parquet Partition Key
```

---

## 2. Table Specifications

### `fact_listening_features` (Partitioned by `release_year`)
- **Grain:** One row per unique `track_id` (deduplicated by latest `fetched_at`).
- **Measures & Audio Features:** `danceability`, `energy`, `valence`, `tempo`, `loudness`, `acousticness`, `speechiness`, `instrumentalness`, `liveness`, `popularity`, `duration_min`.
- **Derived Analytics Columns:**
  - `energy_category`: `"High"` (`energy > 0.7`), `"Medium"` (`energy > 0.4`), `"Low"` otherwise.
  - `mood`: `"Happy"` (`valence > 0.6` and `energy > 0.6`), `"Sad"` (`valence < 0.3`), `"Chill"` otherwise.
  - `is_hit`: `popularity > 80`.

### `track_artist_bridge`
- **Grain:** One row per `(track_id, artist_id)` pair exploded from `artist_ids`.
- **Purpose:** Resolves the many-to-many relationship between tracks (collaborations/features) and artists without duplicating fact rows during track-level aggregations.

### Dimension Tables
- **`dim_artist`**: Artist attributes including `genres` array, `genre_count`, `followers_total`, and `popularity`.
- **`dim_album`**: Album metadata (`album_id`, `album_name`, `release_date`, `total_tracks`, partitioned by `release_year`).
- **`dim_track`**: Track descriptors (`track_id`, `track_name`, `album_id`, `duration_min`, `explicit`, `popularity`, partitioned by `release_year`).
- **`dim_date`**: Calendar attributes (`date_id`, `full_date`, `day`, `month`, `year`, `weekday`) derived from normalized `release_date`.

---

## 3. Data Quality & Deduplication Rules
1. **Deduplication:** Records in tracks, artists, and audio features are deduplicated on their primary key (`track_id` or `artist_id`) keeping the row with the latest `fetched_at` timestamp.
2. **Quality Gates:**
   - `track_id` must be non-null and non-empty.
   - `popularity` must be in `[0, 100]`.
   - `danceability` must be in `[0.0, 1.0]`.
3. **Failure Threshold:** Rejected rows are logged with sample identifiers and drop counts; if more than **5%** of rows fail validation, the Glue job raises `DataQualityError` and aborts before writing Parquet outputs.
