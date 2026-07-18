"""Shared configuration for the pipeline."""
import os

# Public NYC TLC trip-data host (free, no auth).
TLC_BASE = "https://d37ci6vzurychx.cloudfront.net"
TRIP_URL = TLC_BASE + "/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = TLC_BASE + "/misc/taxi_zone_lookup.csv"

# Which month to process, e.g. "2024-01". Overridable from the workflow.
# Default is a known-good month so a fresh clone "just works".
MONTH = os.environ.get("PIPELINE_MONTH", "2024-01")

# Local working dirs (relative to repo root when run from there).
DATA_DIR = os.environ.get("DATA_DIR", "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
OUT_DIR = os.path.join(DATA_DIR, "output")

# Postgres connection string, e.g.
# postgresql+psycopg2://user:pass@host:5432/dbname
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# Human-readable labels for the payment_type code column.
PAYMENT_LABELS = {
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

# The five summary tables the pipeline produces (also the Postgres table names).
TABLES = ["kpis", "trips_by_hour", "trips_by_zone", "trips_by_payment", "trips_by_day"]
