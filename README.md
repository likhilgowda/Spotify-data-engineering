# Spotify End-to-End AWS ETL Pipeline

A production-ready, low-cost data engineering pipeline that extracts **Spotify Top 50 Global** tracks, artist profiles, and audio features from the Spotify Web API, lands partitioned raw JSON in Amazon S3, transforms and validates the data into a Parquet star schema using AWS Glue (PySpark), catalogs tables for Amazon Athena SQL analytics, and visualizes insights in Amazon QuickSight (plus a free local Streamlit dashboard).

---

## 1. Architecture Diagram

```text
+-----------------------+      Daily 01:00 UTC      +-----------------------------+
|  Amazon EventBridge   |-------------------------->|    AWS Lambda (Python 3.11) |
|  cron(0 1 * * ? *)    |                           |  src/lambda/spotify_extract |
+-----------------------+                           |  - Spotipy Client Creds     |
                                                    |  - 429 Retry-After Backoff  |
                                                    |  - Pagination (100/50)      |
                                                    +--------------+--------------+
                                                                   |
                                                                   v
+-----------------------+                           +-----------------------------+
|  Spotify Web API      |<-- HTTPS (OAuth2 Token) --|  S3 Raw Bucket              |
|  - Playlist Tracks    |                           |  raw/year=YYYY/month=MM/    |
|  - Artists (genres)   |                           |      day=DD/*_raw.json      |
|  - Audio Features     |                           |  Lifecycle: 90d -> Glacier  |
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
            | Daily 02:00 UTC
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
                        |  sql/athena/*.sql           |------------------------>|  Local Streamlit Dashboard  |
                        |  Workgroup + S3 Results     |                         |  dashboards/quicksight/     |
                        +-----------------------------+                         |  src/dashboard/app.py       |
                                                                                +-----------------------------+
```

---

## 2. Project Structure

```text
.
├── dashboards/
│   └── quicksight/
│       ├── dashboard_spec.json        # Structured QuickSight dataset, filters & 7 visuals
│       └── dashboard_spec.md          # Step-by-step QuickSight import & setup guide
├── docs/
│   └── data_model.md                  # Star schema diagram, grain, DQ & derived logic
├── sql/
│   └── athena/
│       ├── avg_audio_features_by_genre.sql
│       ├── energy_vs_danceability_by_mood.sql
│       ├── explicit_vs_non_explicit_popularity.sql
│       ├── tempo_distribution_by_decade.sql
│       ├── top_10_most_popular_tracks.sql
│       └── top_artists_by_avg_popularity.sql
├── src/
│   ├── dashboard/
│   │   └── app.py                     # Local Streamlit + Plotly dashboard (free QuickSight alt)
│   ├── glue/
│   │   └── transform_spotify.py       # PySpark ETL, DQ checks, dedup, star schema Parquet
│   └── lambda/
│       └── spotify_extract.py         # Spotipy extractor with rate-limit/token handling
├── terraform/
│   ├── main.tf                        # S3, lifecycle, IAM, Lambda, EventBridge, Glue, Athena
│   ├── outputs.tf                     # Bucket names, ARNs, Lambda/Glue/Athena outputs
│   ├── terraform.tfvars.example
│   ├── variables.tf
│   └── versions.tf
├── tests/
│   ├── test_spotify_api.py            # Mocked Spotipy extraction, 429/401 & S3 tests
│   └── test_transform.py              # PySpark unit tests for ETL transformations & DQ
├── .env.example
├── .gitignore
├── README.md
└── requirements.txt
```

---

## 3. Prerequisites & Local Setup

- **Python 3.11+** and **Java 11+** (Java is required locally for PySpark)
- **Terraform >= 1.5** and **AWS CLI v2** configured (`aws configure`)
- A free **Spotify Developer Account**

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

## 4. How to Create a Spotify Developer App (Client ID & Secret)

1. Go to the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard) and sign in with your Spotify account.
2. Click **Create app**.
3. Enter an **App name** (e.g., `spotify-etl-pipeline`), **App description**, and set **Redirect URI** to `http://127.0.0.1:8888/callback` (required by the form even though Client Credentials Flow does not use interactive redirects).
4. Under *Which API/SDKs are you planning to use?*, check **Web API**, accept the terms, and click **Save**.
5. Open your new app's **Settings** -> copy the **Client ID** and click **View client secret** to copy the **Client Secret**.
6. Paste both into your `.env` file as `SPOTIFY_CLIENT_ID` and `SPOTIFY_CLIENT_SECRET`.

---

## 5. How to Get the Playlist ID from Spotify Charts

1. Open [Spotify](https://open.spotify.com/) and search for **Top 50 - Global** (or visit [Spotify Charts](https://charts.spotify.com/) -> click **Global** -> **Open in Spotify**).
2. Click the three dots (`...`) -> **Share** -> **Copy link to playlist**.
3. The URL looks like:
   `https://open.spotify.com/playlist/37i9dQZEVXbMDoHDwVN2tF?si=...`
4. The string between `/playlist/` and `?` is the Playlist ID:
   `37i9dQZEVXbMDoHDwVN2tF`.
5. Set `SPOTIFY_PLAYLIST_ID=37i9dQZEVXbMDoHDwVN2tF` in `.env` (and `terraform.tfvars`).

---

## 6. Test Lambda Locally

Set `LOCAL_OUTPUT_DIR=./local_raw_output` in `.env` to extract real Spotify data directly to your local filesystem without touching AWS:

```bash
python src/lambda/spotify_extract.py
```

Raw JSON files are written to:
`local_raw_output/raw/year=YYYY/month=MM/day=DD/{tracks_raw,artists_raw,audio_features_raw}.json`

To test uploading directly to an existing S3 bucket, unset `LOCAL_OUTPUT_DIR` and set `RAW_S3_BUCKET=<your-raw-bucket>` in `.env`.

---

## 7. Deploy AWS Infrastructure with Terraform

Because AWS Lambda Python 3.11 does not pre-install `spotipy`, bundle `spotipy` alongside `src/lambda/spotify_extract.py` into a build folder before `terraform apply`:

```bash
mkdir -p build/lambda_package
cp src/lambda/spotify_extract.py build/lambda_package/
pip install spotipy -t build/lambda_package/
```

On Windows PowerShell:

```powershell
New-Item -ItemType Directory -Force build/lambda_package | Out-Null
Copy-Item src/lambda/spotify_extract.py build/lambda_package/
pip install spotipy -t build/lambda_package/
```

Then initialize and apply Terraform:

```bash
cd terraform
terraform init
terraform plan \
  -var="spotify_client_id=$env:SPOTIFY_CLIENT_ID" \
  -var="spotify_client_secret=$env:SPOTIFY_CLIENT_SECRET" \
  -var="lambda_source_dir=../build/lambda_package"

terraform apply \
  -var="spotify_client_id=$env:SPOTIFY_CLIENT_ID" \
  -var="spotify_client_secret=$env:SPOTIFY_CLIENT_SECRET" \
  -var="lambda_source_dir=../build/lambda_package"
```

Capture the outputs (`raw_bucket_name`, `processed_bucket_name`, `athena_results_bucket_name`, `lambda_function_name`, `glue_job_name`, `glue_crawler_name`, `athena_workgroup_name`):

```bash
terraform output
```

---

## 8. Run the Glue ETL Job & Crawler

You can run the transformation either locally with PySpark or on AWS Glue:

### Local PySpark Execution

```bash
python src/glue/transform_spotify.py \
  --raw-path "./local_raw_output/raw/year=*/month=*/day=*" \
  --processed-path "./local_processed_output"
```

### AWS Glue Execution

1. Trigger the Lambda once manually (or wait for the 01:00 UTC EventBridge trigger):
   ```bash
   aws lambda invoke --function-name spotify-etl-dev-extract response.json
   ```
2. Start the Glue PySpark job:
   ```bash
   aws glue start-job-run --job-name spotify-etl-dev-transform
   ```
3. After the job succeeds, run the Glue Crawler (also scheduled daily at 02:00 UTC) to register/update Athena tables:
   ```bash
   aws glue start-crawler --name spotify-etl-dev-processed-crawler
   ```

---

## 9. Query in Amazon Athena

1. Open the **Amazon Athena** console.
2. Select workgroup **`spotify-etl-dev-workgroup`** (automatically wired to the `athena-results` S3 bucket).
3. Select database **`spotify_analytics`**.
4. Run any of the 6 curated queries in `sql/athena/`:
   - `top_10_most_popular_tracks.sql`
   - `top_artists_by_avg_popularity.sql`
   - `avg_audio_features_by_genre.sql`
   - `energy_vs_danceability_by_mood.sql`
   - `explicit_vs_non_explicit_popularity.sql`
   - `tempo_distribution_by_decade.sql`

---

## 10. View the Dashboard

### Option A: Local Streamlit Dashboard (Free)

```bash
streamlit run src/dashboard/app.py
```

Select **Local Parquet** (pointing to `./local_processed_output` or `./data/processed`) or **Amazon S3** (pointing to your `processed_bucket_name`) in the sidebar.

### Option B: Deploy to Streamlit Community Cloud (Free Hosting)

1. Push this repository to GitHub.
2. Open [Streamlit Community Cloud](https://share.streamlit.io/) -> **New app**.
3. Set:
   - **Repository:** `likhilgowda/Spotify-data-engineering`
   - **Branch:** `main`
   - **Main file path:** `src/dashboard/app.py` (automatically uses lightweight `src/dashboard/requirements.txt`)
4. Click **Deploy** — works out-of-the-box using the included `data/processed/` Parquet snapshot, or add AWS read-only keys from `.streamlit/secrets.toml.example` under **App Settings -> Secrets** to query your S3 bucket live.

### Option C: Amazon QuickSight

Follow the step-by-step setup in [dashboards/quicksight/dashboard_spec.md](dashboards/quicksight/dashboard_spec.md) and the structured definition in [dashboards/quicksight/dashboard_spec.json](dashboards/quicksight/dashboard_spec.json).

---

## 11. Estimated Monthly AWS Cost (Low-Volume Daily Run)

| Service | Usage Assumption (Daily Top 50 Global) | Estimated Monthly Cost |
|---|---|---|
| **AWS Lambda** | 30 invocations/mo, 256 MB, ~5s each | **\$0.00** (within AWS Free Tier) |
| **Amazon EventBridge** | 30 scheduled rule invocations/mo | **\$0.00** |
| **Amazon S3** | <100 MB raw + Parquet; 90d Glacier lifecycle | **< \$0.05** |
| **AWS Glue Job (4.0)** | On-demand, 2x `G.1X` workers, ~2 min/day (1 hr/mo * 2 DPU * \$0.44) | **~ \$0.88 - \$1.50** |
| **AWS Glue Crawler** | 2 DPU, ~1 min/day (~0.5 hr/mo * 2 DPU * \$0.44) | **~ \$0.44** |
| **Amazon Athena** | <5 GB scanned/mo at \$5.00/TB | **< \$0.03** |
| **QuickSight / Streamlit** | Streamlit is free locally; QuickSight Author (optional) is \$24/mo | **\$0.00** (Streamlit) / \$24 (QuickSight) |
| **Total (Pipeline + Streamlit)** | | **~ \$1.40 - \$2.00 / month** |

---

## 12. Run Unit Tests

```bash
pytest -v
```
