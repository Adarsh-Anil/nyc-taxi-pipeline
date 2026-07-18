"""
Streamlit dashboard for the NYC Taxi analytics pipeline.

Reads everything from the FastAPI backend (set API_URL). No Spark, no DB
credentials here -- just charts over small JSON responses.
"""
import os

import pandas as pd
import requests
import streamlit as st

API_URL = os.environ.get("API_URL", "http://localhost:8000").rstrip("/")

st.set_page_config(page_title="NYC Taxi Analytics", page_icon="🚕", layout="wide")


@st.cache_data(ttl=300)
def get(path: str, **params):
    r = requests.get(f"{API_URL}{path}", params=params, timeout=30)
    r.raise_for_status()
    return r.json()


st.title("🚕 NYC Yellow Taxi Analytics")
st.caption("End-to-end data pipeline · PySpark → Postgres → FastAPI → Streamlit")

# --- Guard: is the backend awake? ---------------------------------------------
try:
    available_months = get("/months")
except Exception as e:  # noqa: BLE001
    st.error(
        f"Couldn't reach the API at {API_URL}. "
        "If it's a free host it may be waking up — wait ~30s and refresh.\n\n"
        f"Details: {e}"
    )
    st.stop()

if not available_months:
    st.warning("The API is up but has no data yet. Run the pipeline first.")
    st.stop()

month = st.sidebar.selectbox("Month", available_months)
st.sidebar.markdown(f"**API:** `{API_URL}`")
st.sidebar.markdown("[API docs](%s/docs)" % API_URL)

# --- KPI row ------------------------------------------------------------------
k = get("/kpis", month=month)
c1, c2, c3, c4 = st.columns(4)
c1.metric("Total trips", f"{int(k.get('total_trips', 0)):,}")
c2.metric("Total revenue", f"${k.get('total_revenue', 0):,.0f}")
c3.metric("Avg fare", f"${k.get('avg_fare', 0):,.2f}")
c4.metric("Avg tip", f"{k.get('avg_tip_pct', 0):.1f}%")

st.divider()

# --- Trips by hour ------------------------------------------------------------
left, right = st.columns(2)
with left:
    st.subheader("Trips by hour of day")
    hour_df = pd.DataFrame(get("/by-hour", month=month))
    if not hour_df.empty:
        st.bar_chart(hour_df.set_index("hour")["trips"])

with right:
    st.subheader("Payment mix")
    pay_df = pd.DataFrame(get("/by-payment", month=month))
    if not pay_df.empty:
        st.bar_chart(pay_df.set_index("payment")["trips"])

# --- Daily trend --------------------------------------------------------------
st.subheader("Daily trip volume")
day_df = pd.DataFrame(get("/by-day", month=month))
if not day_df.empty:
    day_df["date"] = pd.to_datetime(day_df["date"])
    st.line_chart(day_df.set_index("date")["trips"])

# --- Top zones ----------------------------------------------------------------
st.subheader("Busiest pickup zones")
zone_df = pd.DataFrame(get("/by-zone", month=month, limit=15))
if not zone_df.empty:
    st.dataframe(
        zone_df.rename(
            columns={
                "zone": "Zone",
                "borough": "Borough",
                "trips": "Trips",
                "avg_fare": "Avg fare ($)",
                "avg_distance": "Avg dist (mi)",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

st.caption("Data: NYC Taxi & Limousine Commission (public). Refreshed by GitHub Actions.")
