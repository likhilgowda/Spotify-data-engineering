# Amazon QuickSight Dashboard Specification

## 1. Overview
This specification defines the **Spotify Top 50 Global Analytics** dashboard in Amazon QuickSight, backed by the `spotify_analytics` AWS Glue Data Catalog database and Amazon Athena workgroup provisioned by Terraform.

---

## 2. Dataset Definition

### Data Source
- **Type:** Amazon Athena
- **Data Source Name:** `spotify-athena-datasource`
- **Athena Workgroup:** `spotify-etl-dev-workgroup`
- **Glue Database:** `spotify_analytics`
- **Storage Mode:** SPICE (scheduled daily refresh at 02:30 UTC after the Glue Crawler completes)

### Custom SQL Dataset (`spotify_top50_analytics_ds`)
Use the following Athena SQL query when creating the QuickSight dataset so all 7 visuals share one denormalized star-schema analytical table:

```sql
SELECT
    f.track_id,
    t.track_name,
    f.artist_id AS primary_artist_id,
    a.artist_name AS primary_artist_name,
    a.followers_total AS artist_followers,
    a.popularity AS artist_popularity,
    COALESCE(ELEMENT_AT(a.genres, 1), 'unclassified') AS primary_genre,
    ARRAY_JOIN(a.genres, ', ') AS artist_genres,
    f.album_id,
    al.album_name,
    al.release_date,
    f.release_year,
    f.date_id,
    d.weekday AS release_weekday,
    f.popularity,
    f.duration_min,
    t.explicit,
    f.danceability,
    f.energy,
    f.valence,
    f.tempo,
    f.loudness,
    f.acousticness,
    f.speechiness,
    f.energy_category,
    f.mood,
    f.is_hit
FROM spotify_analytics.fact_listening_features AS f
INNER JOIN spotify_analytics.dim_track AS t
    ON f.track_id = t.track_id
INNER JOIN spotify_analytics.dim_album AS al
    ON f.album_id = al.album_id
LEFT JOIN spotify_analytics.dim_artist AS a
    ON f.artist_id = a.artist_id
LEFT JOIN spotify_analytics.dim_date AS d
    ON f.date_id = d.date_id;
```

---

## 3. Calculated Fields

| Calculated Field Name | Expression | Purpose |
|---|---|---|
| `explicit_label` | `ifelse({explicit} = 1, 'Explicit', 'Non-Explicit')` | Human-readable label for KPI and filter controls |
| `release_decade` | `concat(toString(floor({release_year} / 10) * 10), 's')` | Decade grouping for historical tracks |
| `explicit_avg_popularity` | `avgIf({popularity}, {explicit} = 1)` | KPI numerator for Explicit tracks |
| `non_explicit_avg_popularity` | `avgIf({popularity}, {explicit} = 0)` | KPI comparison for Non-Explicit tracks |
| `popularity_tier` | `ifelse({popularity} >= 90, 'Mega Hit (90+)', ifelse({popularity} >= 80, 'Hit (80-89)', 'Charting (<80)'))` | Segmentation in tooltips and breakdown charts |

---

## 4. Interactive Dashboard Filters

Add the following sheet-level controls pinned to the top filter bar:
1. **`primary_genre`** — Multi-select dropdown (`All` default)
2. **`mood`** — Multi-select dropdown (`Happy`, `Sad`, `Chill`)
3. **`release_year`** — Slider / Multi-select list
4. **`explicit_label`** — Single/Multi-select toggle (`Explicit`, `Non-Explicit`)

---

## 5. Visuals (7 Panels)

1. **Top 10 Tracks by Popularity** (`HORIZONTAL_BAR_CHART`)
   - Y-Axis: `track_name` (Top 10 by `popularity`)
   - Value: `max(popularity)`
   - Color / Tooltip: `primary_artist_name`, `mood`, `duration_min`
2. **Top Artists by Followers** (`HORIZONTAL_BAR_CHART`)
   - Y-Axis: `primary_artist_name` (Top 15 by `artist_followers`)
   - Value: `max(artist_followers)`
   - Tooltip: `primary_genre`, `artist_popularity`
3. **Danceability vs Energy Scatter** (`SCATTER_PLOT`)
   - X-Axis: `danceability`
   - Y-Axis: `energy`
   - Group / Color: `mood` (`Happy` = `#1DB954`, `Chill` = `#4EA8DE`, `Sad` = `#9B5DE5`)
   - Size: `popularity`
4. **Avg Valence by Genre** (`BAR_CHART`)
   - X-Axis: `primary_genre`
   - Value: `avg(valence)`
   - Sort: Descending by `avg(valence)`
5. **Popularity Distribution Histogram** (`HISTOGRAM`)
   - Value: `popularity`
   - Bin Count: `10` (range 0-100)
6. **Explicit vs Non-Explicit Avg Popularity** (`KPI`)
   - Primary Value: `explicit_avg_popularity` (Explicit Avg Popularity)
   - Comparison Value: `non_explicit_avg_popularity` (vs Non-Explicit Avg Popularity)
   - Format: Decimal (1 decimal place) + delta percentage
7. **Tempo vs Loudness Scatter** (`SCATTER_PLOT`)
   - X-Axis: `tempo` (BPM)
   - Y-Axis: `loudness` (dB)
   - Group / Color: `energy_category`
   - Tooltip: `track_name`, `primary_artist_name`, `popularity`

---

## 6. Step-by-Step Import Instructions for Amazon QuickSight

1. **Grant QuickSight Permissions to S3 & Athena:**
   - Open **Amazon QuickSight** -> **Manage QuickSight** -> **Security & permissions**.
   - Click **Manage** under *QuickSight access to AWS services*.
   - Enable **Amazon Athena** and **Amazon S3**, and select both the **processed** bucket (`spotify-etl-dev-processed-<account_id>`) and the **Athena results** bucket (`spotify-etl-dev-athena-results-<account_id>`).
2. **Create Athena Data Source:**
   - Go to **Datasets** -> **New dataset** -> **Athena**.
   - Data source name: `spotify-athena-datasource`.
   - Workgroup: `spotify-etl-dev-workgroup` (output from `terraform output athena_workgroup_name`).
   - Click **Create data source**.
3. **Configure Custom SQL Dataset:**
   - Select database `spotify_analytics` and click **Use custom SQL**.
   - Paste the Custom SQL query from Section 2 above and name it `spotify_top50_analytics_ds`.
   - Choose **Import to SPICE for quicker analytics**, then click **Visualize**.
   - Under dataset settings, add a **Daily** SPICE refresh schedule at `02:30 UTC`.
4. **Add Calculated Fields:**
   - In the Analysis editor, click **+ Add** -> **Add calculated field** for each formula in Section 3.
5. **Configure Filters & Controls:**
   - Click **Filter** in the left rail, add filters for `primary_genre`, `mood`, `release_year`, and `explicit_label`, and choose **Add to sheet** for each control.
6. **Build the 7 Visuals (or Import JSON Definition):**
   - Create each visual following Section 5 and `dashboards/quicksight/dashboard_spec.json`, or deploy programmatically via the AWS CLI (`create-data-set`, `create-analysis`, `create-dashboard`) using the structured schema in `dashboard_spec.json`.
7. **Publish Dashboard:**
   - Click **Share** -> **Publish dashboard** -> name it `Spotify Top 50 Global Analytics`.
