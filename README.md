<p align="center">
  <img src="docs/images/banner.png" alt="Spotify Data Engineering" width="460" />
</p>

<h1 align="center">Spotify End-to-End AWS Data Engineering Pipeline</h1>

<p align="center">
  <strong>Automated ingestion, PySpark star-schema modeling, Athena SQL analytics, and interactive QuickSight &amp; Streamlit dashboards built on AWS and Terraform.</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python 3.11" />
  <img src="https://img.shields.io/badge/AWS-Lambda%20%7C%20S3%20%7C%20Glue%20%7C%20Athena-FF9900?logo=amazonwebservices&logoColor=white" alt="AWS" />
  <img src="https://img.shields.io/badge/PySpark-Glue%204.0-E25A1C?logo=apachespark&logoColor=white" alt="PySpark" />
  <img src="https://img.shields.io/badge/Terraform-IaC-7B42BC?logo=terraform&logoColor=white" alt="Terraform" />
  <img src="https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit" />
</p>

---

## Overview

This project implements a complete, production-grade data engineering pipeline that tracks **Top 50 Global** chart music, artist profiles, and track audio features (`danceability`, `energy`, `valence`, `tempo`, `loudness`, `acousticness`, `speechiness`, and more):

- **Resilient Ingestion (`AWS Lambda`):** Uses Spotipy (`Client Credentials Flow`) with `429 Retry-After` exponential backoff, automatic token refresh, and batched pagination (`100` tracks/features, `50` artists). When Spotify returns `403` (for example on non-Premium Developer Mode accounts), `EXTRACTION_SOURCE=auto` automatically falls back to free public APIs (**Deezer Top Worldwide** + **ReccoBeats audio features**) using the exact same raw JSON schema.
- **Medallion Storage (`Amazon S3`):** Lands Hive-partitioned raw JSON (`raw/year=YYYY/month=MM/day=DD/`) with a **90-day Glacier lifecycle rule** and stores Snappy-compressed star-schema Parquet tables partitioned by `release_year` under `processed/`.
- **PySpark Transformation & Data Quality (`AWS Glue 4.0`):** Flattens nested payloads, deduplicates by `track_id` (latest `fetched_at`), enforces schema and range checks (aborting if `>5%` of records fail), derives `energy_category`, `mood`, and `is_hit`, and explodes many-to-many track-artist links into `track_artist_bridge`.
- **SQL Analytics & Visualization (`Athena`, `QuickSight`, `Streamlit`):** Registers tables in the `spotify_analytics` Glue Catalog for Trino/Athena SQL queries, provides a full Amazon QuickSight dashboard spec, and ships a live Streamlit + Plotly dashboard ready for local use or **Streamlit Community Cloud**.

---

## Architecture

<p align="center">
  <img src="docs/images/architecture.jpg" alt="Spotify Data Engineering Pipeline Architecture" width="100%" />
</p>

<details>
<summary>Text Architecture Diagram (ASCII)</summary>

```text
+-----------------------+      Daily 01:00 UTC      +-----------------------------+
|  Amazon EventBridge   |-------------------------->|    AWS Lambda (Python 3.11) |
|  cron(0 1 * * ? *)    |                           |  src/lambda/spotify_extract |
+-----------------------+                           |  - Spotipy Client Creds     |
                                                    |  - Auto fallback: Public API|
                                                    |  - 429 Retry-After Backoff  |
                                                    +--------------+--------------+
                                                                   |
                                                                   v
+-----------------------+                           +-----------------------------+
|  Spotify Web API /    |<-- HTTPS (OAuth2 / REST) -|  S3 Raw Bucket              |
|  Deezer + ReccoBeats  |                           |  raw/year=YYYY/month=MM/    |
|  - Playlist Tracks    |                           |      day=DD/*_raw.json      |
|  - Artists & Features |                           |  Lifecycle: 90d -> Glacier  |
+-----------------------+                           +--------------+--------------+
                                                                   |
                                                                   v
+-----------------------+      Parquet (Snappy)     +-----------------------------+
|  S3 Processed Bucket  |<--------------------------|  AWS Glue 4.0 (PySpark)     |
|  processed/           |   Partitioned by          |  src/glue/transform_spotify |
|  - fact_listening_    |   release_year            |  - Flatten, Dedup, DQ <=5%  |
|    features/          |                           |  - Derived mood & energy    |
|  - dim_* / bridge/    |                           |  - M:N track_artist_bridge  |
+-----------+-----------+                           +-----------------------------+
            |
            | Daily 02:00 UTC (or Athena DDL)
            v
+-----------------------+                           +-----------------------------+
|  AWS Glue Crawler     |-------------------------->|  AWS Glue Data Catalog      |
|  Updates partitions   |                           |  Database: spotify_analytics|
+-----------------------+                           +--------------+--------------+
                                                                   |
                                       +---------------------------+---------------------------+
                                       |                                                       |
                                       v                                                       v
                        +-----------------------------+                         +-----------------------------+
                        |  Amazon Athena              |                         |  Amazon QuickSight /        |
                        |  sql/athena/*.sql           |------------------------>|  Streamlit + Plotly         |
                        |  Workgroup + S3 Results     |                         |  dashboards/quicksight/     |
                        +-----------------------------+                         |  src/dashboard/app.py       |
                                                                                +-----------------------------+
```

</details>

---

## Star Schema Data Model

Full schema definitions, primary/foreign keys, partition keys, and data quality gates are documented in [docs/data_model.md](docs/data_model.md):

- **Fact Table:** `fact_listening_features` (partitioned by `release_year`; includes `danceability`, `energy`, `valence`, `tempo`, `loudness`, `acousticness`, `speechiness`, `popularity`, `duration_min`, `energy_category`, `mood`, `is_hit`)
- **Dimension Tables:** `dim_artist`, `dim_album` (partitioned by `release_year`), `dim_track` (partitioned by `release_year`), `dim_date`
- **Bridge Table:** `track_artist_bridge` (resolves many-to-many track-to-artist collaborations)

---

## Project Structure

```text
.
├── .streamlit/
│   ├── config.toml                         # Streamlit dark theme & server settings
│   └── secrets.toml.example                # Template for Streamlit Community Cloud S3 secrets
├── dashboards/
│   └── quicksight/
│       ├── dashboard_spec.json             # QuickSight dataset, filters & 7-visual JSON spec
│       └── dashboard_spec.md               # Step-by-step QuickSight setup guide
├── data/
│   └── processed/                          # Partitioned Parquet snapshot for Streamlit Cloud
├── docs/
│   ├── data_model.md                       # Star schema diagram, grain & DQ rules
│   └── images/
│       ├── architecture.jpg                # Pipeline architecture visual
│       └── banner.png                      # Project banner
├── sql/
│   └── athena/
│       ├── 00_create_tables.sql            # External table DDL + MSCK REPAIR TABLE
│       ├── avg_audio_features_by_genre.sql
│       ├── energy_vs_danceability_by_mood.sql
│       ├── explicit_vs_non_explicit_popularity.sql
│       ├── tempo_distribution_by_decade.sql
│       ├── top_10_most_popular_tracks.sql
│       └── top_artists_by_avg_popularity.sql
├── src/
│   ├── dashboard/
│   │   ├── app.py                          # Streamlit + Plotly dashboard (Local & S3 modes)
│   │   └── requirements.txt                # Lightweight dashboard dependencies
│   ├── glue/
│   │   └── transform_spotify.py            # PySpark ETL, DQ checks, dedup & star schema
│   └── lambda/
│       └── spotify_extract.py              # Spotipy + free public API extractor
├── terraform/
│   ├── main.tf                             # S3, lifecycle, IAM, Lambda, EventBridge, Glue, Athena
│   ├── outputs.tf                          # Bucket names, ARNs & resource outputs
│   ├── terraform.tfvars.example
│   ├── variables.tf
│   └── versions.tf
├── tests/
│   ├── test_spotify_api.py                 # Unit tests for pagination, 429/401/403 & S3 keys
│   └── test_transform.py                   # PySpark unit tests for flattening, DQ & bridge
├── .env.example
├── .gitignore
├── README.md
├── requirements-etl.txt                    # PySpark & pytest for local ETL/testing
└── requirements.txt                        # Core runtime & Streamlit Cloud dependencies
```

---

## Setup & Prerequisites

- **Python 3.11+** and **Java 11 or 17** (required locally for PySpark; tested with Java 17)
- **Terraform >= 1.5** and **AWS CLI v2** (`aws configure`)
- **Spotify Developer App** (optional when using `EXTRACTION_SOURCE=auto` or `public_api`)

```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS/Linux:
# source .venv/bin/activate

pip install -r requirements.txt -r requirements-etl.txt
cp .env.example .env
```

---

## Obtaining Spotify API Credentials & Playlist ID

### 1. Create a Spotify Developer App
1. Sign in to the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard) *(note: Spotify requires an active Premium subscription for new developer apps)*.
2. Click **Create app**, set **Redirect URI** to `http://127.0.0.1:8888/callback`, enable **Web API**, and save.
3. Under **Settings**, copy **Client ID** and **Client Secret** into `.env` (`SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET`).

### 2. Get the Playlist ID from Spotify Charts
1. Open [Spotify Charts](https://charts.spotify.com/) -> **Global** -> **Open in Spotify** (or search **Top 50 - Global**).
2. Click **... -> Share -> Copy link to playlist** (`https://open.spotify.com/playlist/37i9dQZEVXbMDoHDwVN2tF?...`).
3. Set `SPOTIFY_PLAYLIST_ID=37i9dQZEVXbMDoHDwVN2tF` in `.env`.

> **Free Mode (`EXTRACTION_SOURCE=auto` / `public_api`):** If your Spotify account is on the free tier (`403 Active premium subscription required`), `src/lambda/spotify_extract.py` automatically falls back to Deezer's public **Top Worldwide** API and **ReccoBeats** audio features at `$0` cost.

---

## Running Locally

### 1. Extract Raw JSON
```powershell
$env:LOCAL_OUTPUT_DIR = "./local_raw_output"
python src/lambda/spotify_extract.py
```

### 2. Transform with PySpark
```powershell
# Windows: ensure JAVA_HOME points to Java 11 or 17
$env:SPARK_USER = "spark"
python src/glue/transform_spotify.py `
  --raw-path "./local_raw_output/raw/year=*/month=*/day=*" `
  --processed-path "./local_processed_output"
```

### 3. Run Unit Tests (`pytest`)
```powershell
pytest -v
```

---

## Deploying to AWS with Terraform

### 1. Package the Lambda Extractor
```powershell
New-Item -ItemType Directory -Force build/lambda_package | Out-Null
Copy-Item src/lambda/spotify_extract.py build/lambda_package/
pip install spotipy requests -t build/lambda_package/
```

### 2. Provision AWS Infrastructure
```powershell
cd terraform
terraform init
terraform apply `
  -var="spotify_client_id=$env:SPOTIFY_CLIENT_ID" `
  -var="spotify_client_secret=$env:SPOTIFY_CLIENT_SECRET" `
  -var="lambda_source_dir=../build/lambda_package"

terraform output
```

### 3. Run the AWS Pipeline & Query in Athena
```powershell
# Trigger extraction Lambda
aws lambda invoke --function-name spotify-etl-dev-extract lambda_out.json

# Run Glue PySpark ETL & Crawler (requires Glue enabled on your AWS account)
aws glue start-job-run --job-name spotify-etl-dev-transform
aws glue start-crawler --name spotify-etl-dev-processed-crawler
```

If your AWS account restricts Glue compute/crawlers, you can still populate `processed/` directly in S3 and register all 6 tables for Athena using [sql/athena/00_create_tables.sql](sql/athena/00_create_tables.sql), then run the 6 analytics queries in `sql/athena/` under workgroup `spotify-etl-dev-workgroup` and database `spotify_analytics`.

---

## Viewing & Deploying the Dashboards

### Option A: Local Streamlit Dashboard
```powershell
streamlit run src/dashboard/app.py
```
Open `http://localhost:8501` and choose **Local Parquet** (`./local_processed_output` or `./data/processed`) or **Amazon S3**.

### Option B: Streamlit Community Cloud (Free Public Hosting)
1. Open [Streamlit Community Cloud](https://share.streamlit.io/) -> **New app**.
2. Set **Repository** to `likhilgowda/Spotify-data-engineering`, **Branch** to `main`, and **Main file path** to `src/dashboard/app.py`.
3. Click **Deploy** (uses root `requirements.txt` and loads `data/processed/` out-of-the-box).
4. *(Optional — Live S3 Mode):* Create a least-privilege IAM user with `s3:ListBucket` (`s3:prefix`: `processed/*`) and `s3:GetObject` on `arn:aws:s3:::<processed-bucket>/processed/*`, and add the keys to **App Settings -> Secrets** using [.streamlit/secrets.toml.example](.streamlit/secrets.toml.example).

### Option C: Amazon QuickSight
Follow [dashboards/quicksight/dashboard_spec.md](dashboards/quicksight/dashboard_spec.md) and [dashboards/quicksight/dashboard_spec.json](dashboards/quicksight/dashboard_spec.json) to build all 7 visuals directly on top of the `spotify_analytics` Athena dataset.

---

## Estimated Monthly AWS Cost

| Service | Usage Assumption (Daily Run) | Estimated Monthly Cost |
|---|---|---|
| **AWS Lambda** | 30 invocations/mo, 256 MB, ~35s | **\$0.00** (AWS Free Tier) |
| **Amazon EventBridge** | 30 scheduled triggers/mo | **\$0.00** |
| **Amazon S3** | <100 MB raw + Parquet, 90d Glacier rule | **< \$0.05** |
| **AWS Glue 4.0 Job** | On-demand, 2x `G.1X` workers (~2 min/day) | **~ \$0.88 – \$1.50** |
| **AWS Glue Crawler** | ~1 min/day (or \$0 using manual Athena DDL) | **\$0.00 – \$0.44** |
| **Amazon Athena** | <5 GB scanned/mo at \$5.00/TB | **< \$0.03** |
| **Dashboard** | Streamlit Cloud (**\$0.00**) / QuickSight (**\$24/mo**) | **\$0.00** (Streamlit) |
