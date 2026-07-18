# 🚕 NYC Taxi Analytics — End-to-End Data Pipeline

A complete, **100% free-to-run** data engineering project:

```
NYC TLC Parquet  →  PySpark (GitHub Actions)  →  Postgres  →  FastAPI  →  Streamlit
   (raw data)         (compute layer)           (serving DB)   (API)      (dashboard)
```

The clever bit: **Spark runs in GitHub Actions**, not on your web host. CI runners
have ~7 GB RAM (plenty for Spark in local mode), do the heavy crunching on a
schedule, and write small summary tables to Postgres. Your always-on API and
dashboard only ever read those tiny tables — so they stay well within free tiers.

---

## What each piece does

| Folder | What it is | Runs where |
|--------|-----------|------------|
| `pipeline/spark_job.py` | Downloads a month of taxi data, cleans it, aggregates it with **PySpark** | GitHub Actions |
| `pipeline/load_to_db.py` | Loads the aggregated CSVs into **Postgres** | GitHub Actions |
| `backend/main.py` | **FastAPI** — serves the tables as JSON | Render (free) |
| `dashboard/app.py` | **Streamlit** — charts + filters | Streamlit Cloud (free) |
| `.github/workflows/pipeline.yml` | Schedules & runs the pipeline | GitHub Actions |

The pipeline produces five tables: `kpis`, `trips_by_hour`, `trips_by_zone`,
`trips_by_payment`, `trips_by_day`. Every row is tagged with its `month`, so the
dashboard can filter and multiple months accumulate side by side.

---

## Run it locally first (10 minutes)

You need **Python 3.11** and **Java 17+** (Spark needs a JVM: `java -version`).

```bash
# 1. Install deps
pip install -r requirements.txt

# 2. Run the Spark job — downloads Jan 2024 and writes CSVs to data/output/
python pipeline/spark_job.py 2024-01

# 3. Point at a database and load. For a quick local test, SQLite works:
export DATABASE_URL="sqlite:///$(pwd)/data/local.db"
python pipeline/load_to_db.py 2024-01

# 4. Start the API
export DATABASE_URL="sqlite:///$(pwd)/data/local.db"
uvicorn main:app --app-dir backend --reload
#   → open http://localhost:8000/docs

# 5. In another terminal, start the dashboard
export API_URL="http://localhost:8000"
streamlit run dashboard/app.py
#   → open http://localhost:8501
```

> SQLite is only for local convenience. For the deployed version you'll use free
> Postgres (below), because Render and Streamlit Cloud can't share a SQLite file.

---

## Deploy to live URLs (all free) — step by step

### Step 1 — Put the code on GitHub
1. Create a new repo on github.com (public is fine).
2. Push this folder:
   ```bash
   git init && git add . && git commit -m "initial pipeline"
   git branch -M main
   git remote add origin https://github.com/YOU/nyc-taxi-pipeline.git
   git push -u origin main
   ```

### Step 2 — Create a free Postgres (Supabase)
1. Go to supabase.com → **New project**. Pick a region near you, set a DB password.
2. Once it's ready: **Project Settings → Database → Connection string → URI**.
3. Copy the **Session pooler** connection string. It looks like:
   `postgresql://postgres.abcd:PASSWORD@aws-0-region.pooler.supabase.com:5432/postgres`
4. **Change the prefix** to `postgresql+psycopg2://` so SQLAlchemy uses the right driver.
   (Neon works identically if you prefer it over Supabase.)

### Step 3 — Run the pipeline from GitHub Actions
1. In your repo: **Settings → Secrets and variables → Actions → New repository secret**.
   - Name: `DATABASE_URL`
   - Value: the `postgresql+psycopg2://...` string from Step 2.
2. Go to the **Actions** tab → **taxi-pipeline** → **Run workflow** → enter a month
   like `2024-01` → **Run**.
3. Watch it: it sets up Java + Python, runs Spark, and loads Postgres. ~3–5 min.
   After it's green, your Postgres has data. (It also re-runs automatically on the
   1st of each month via the `cron` schedule.)

### Step 4 — Deploy the API (Render)
1. Go to render.com → **New → Web Service** → connect your repo.
2. Render will read `backend/render.yaml`. Confirm: root dir `backend`, free plan.
3. Add an environment variable **`DATABASE_URL`** = the same string from Step 2.
4. Deploy. You'll get a URL like `https://taxi-api.onrender.com`.
   Check `https://taxi-api.onrender.com/docs` — you should see the API.
   > Free Render services sleep after ~15 min idle; the first hit then takes ~30s
   > to wake. That's expected and fine for a demo.

### Step 5 — Deploy the dashboard (Streamlit Community Cloud)
1. Go to share.streamlit.io → **New app** → pick your repo.
2. Main file path: `dashboard/app.py`.
3. **Advanced settings → Secrets**, add:
   ```toml
   API_URL = "https://taxi-api.onrender.com"
   ```
   (The app reads `API_URL`; Streamlit exposes secrets as env vars.)
4. Deploy. You get a public URL like `https://your-app.streamlit.app` — **that's
   your live dashboard.** 🎉

---

## How to demo / extend it

- **Load more months:** re-run the Actions workflow with `2024-02`, `2024-03`, …
  Each appears in the dashboard's month dropdown.
- **Show off Spark:** the interesting logic is the clean + `groupBy` +
  `join` in `spark_job.py`. On a real month that's ~3 million rows.
- **Good next additions:** dbt for the SQL transforms, Great Expectations for a
  data-quality gate in CI, or Delta Lake tables for incremental upserts.

## Data source
Trip data & zone lookup: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (public domain).
