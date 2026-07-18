"""
FastAPI backend: serves the pre-aggregated taxi tables from Postgres as JSON.

This host does NO heavy computation -- Spark already did that in CI. The API
just runs small SELECTs, so it's happy on a free tier that sleeps when idle.
"""
import os

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import create_engine, text

DATABASE_URL = os.environ.get("DATABASE_URL", "")

app = FastAPI(title="NYC Taxi Analytics API", version="1.0.0")

# Allow the Streamlit dashboard (any origin) to call us.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

_engine = None


def engine():
    global _engine
    if _engine is None:
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL not set")
        _engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=2)
    return _engine


def query(sql: str, params: dict | None = None) -> list[dict]:
    with engine().connect() as conn:
        rows = conn.execute(text(sql), params or {}).mappings().all()
        return [dict(r) for r in rows]


@app.get("/")
def root():
    return {"service": "nyc-taxi-analytics", "status": "ok", "docs": "/docs"}


@app.get("/health")
def health():
    try:
        query("SELECT 1")
        return {"status": "healthy"}
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"db unreachable: {e}")


@app.get("/months")
def months():
    """Distinct months available, newest first."""
    try:
        rows = query("SELECT DISTINCT month FROM kpis ORDER BY month DESC")
        return [r["month"] for r in rows]
    except Exception:
        return []


def _table(name: str, month: str | None, order: str = ""):
    where = ""
    params = {}
    if month:
        where = "WHERE month = :m"
        params["m"] = month
    return query(f"SELECT * FROM {name} {where} {order}", params)


@app.get("/kpis")
def kpis(month: str | None = Query(None)):
    rows = _table("kpis", month)
    return rows[0] if rows else {}


@app.get("/by-hour")
def by_hour(month: str | None = Query(None)):
    return _table("trips_by_hour", month, "ORDER BY hour")


@app.get("/by-zone")
def by_zone(month: str | None = Query(None), limit: int = 15):
    rows = _table("trips_by_zone", month, "ORDER BY trips DESC")
    return rows[:limit]


@app.get("/by-payment")
def by_payment(month: str | None = Query(None)):
    return _table("trips_by_payment", month, "ORDER BY trips DESC")


@app.get("/by-day")
def by_day(month: str | None = Query(None)):
    return _table("trips_by_day", month, "ORDER BY date")
