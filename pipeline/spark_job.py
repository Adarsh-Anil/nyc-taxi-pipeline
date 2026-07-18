"""
PySpark batch job: NYC Yellow Taxi analytics.

Flow:
  1. Download one month of TLC trip data (Parquet) + the zone lookup (CSV).
  2. Load into Spark, clean out garbage rows.
  3. Compute 5 small summary tables.
  4. Write them as CSVs into data/output/ for the DB loader to pick up.

Runs in Spark *local mode* (single JVM) so it works fine on a laptop
or a free GitHub Actions runner -- no cluster required.
"""
import os
import sys
import urllib.request

from pyspark.sql import SparkSession, functions as F

# Allow running as `python pipeline/spark_job.py` from the repo root.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import config  # noqa: E402


def download(url: str, dest: str) -> str:
    """Download a file once; skip if we already have it."""
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        print(f"[skip] already have {dest}")
        return dest
    print(f"[get ] {url}")
    urllib.request.urlretrieve(url, dest)
    print(f"[ok  ] -> {dest} ({os.path.getsize(dest) / 1e6:.1f} MB)")
    return dest


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("nyc-taxi-analytics")
        .master("local[*]")
        # Keep memory modest so it fits a free CI runner.
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def payment_label_expr():
    """Build a CASE WHEN column mapping payment_type code -> label."""
    col = F.col("payment_type")
    expr = F
    mapping = config.PAYMENT_LABELS
    out = F.when(col == list(mapping.keys())[0], list(mapping.values())[0])
    for code, label in list(mapping.items())[1:]:
        out = out.when(col == code, label)
    return out.otherwise("Other")


def main(month: str) -> None:
    raw_path = os.path.join(config.RAW_DIR, f"yellow_{month}.parquet")
    zone_path = os.path.join(config.RAW_DIR, "taxi_zone_lookup.csv")
    download(config.TRIP_URL.format(month=month), raw_path)
    download(config.ZONE_URL, zone_path)

    spark = build_spark()
    print("Spark version:", spark.version)

    trips = spark.read.parquet(raw_path)
    zones = (
        spark.read.option("header", True)
        .csv(zone_path)
        .select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Zone").alias("zone"),
            F.col("Borough").alias("borough"),
        )
    )

    # --- Clean ---------------------------------------------------------------
    # Column names differ slightly across years; guard the ones we use.
    pickup = "tpep_pickup_datetime"
    cutoff_lo = f"{month}-01"
    clean = (
        trips.withColumn("pickup_ts", F.col(pickup).cast("timestamp"))
        .filter(F.col("pickup_ts").isNotNull())
        # Keep only rows that actually fall in the target month (files leak a
        # few stray timestamps from neighbouring months).
        .filter(F.date_format("pickup_ts", "yyyy-MM") == month)
        .filter((F.col("trip_distance") > 0) & (F.col("trip_distance") < 200))
        .filter((F.col("fare_amount") > 0) & (F.col("fare_amount") < 1000))
        .filter(F.col("total_amount") > 0)
        .filter(F.col("passenger_count").isNull() | (F.col("passenger_count") >= 0))
        .withColumn("hour", F.hour("pickup_ts"))
        .withColumn("date", F.to_date("pickup_ts"))
        .withColumn(
            "tip_pct",
            F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount") * 100).otherwise(0),
        )
    )
    clean = clean.cache()
    total_trips = clean.count()
    print(f"[clean] {total_trips:,} valid trips for {month}")
    if total_trips == 0:
        raise SystemExit(f"No valid trips for {month}; is the file published yet?")

    os.makedirs(config.OUT_DIR, exist_ok=True)

    def save(df, name):
        pdf = df.toPandas()
        pdf.insert(0, "month", month)  # tag every row with its month
        path = os.path.join(config.OUT_DIR, f"{name}.csv")
        pdf.to_csv(path, index=False)
        print(f"[save] {name}: {len(pdf)} rows -> {path}")

    # --- 1. Headline KPIs (one row) -----------------------------------------
    kpis = clean.agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
        F.round(F.avg("total_amount"), 2).alias("avg_fare"),
        F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        F.round(F.avg("passenger_count"), 2).alias("avg_passengers"),
    )
    save(kpis, "kpis")

    # --- 2. Trips by hour of day --------------------------------------------
    by_hour = (
        clean.groupBy("hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .orderBy("hour")
    )
    save(by_hour, "trips_by_hour")

    # --- 3. Top pickup zones (join to zone names) ---------------------------
    by_zone = (
        clean.groupBy("PULocationID")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
        )
        .join(zones, F.col("PULocationID") == zones.zone_id, "left")
        .select("zone", "borough", "trips", "avg_fare", "avg_distance")
        .orderBy(F.desc("trips"))
        .limit(25)
    )
    save(by_zone, "trips_by_zone")

    # --- 4. Payment type breakdown ------------------------------------------
    by_payment = (
        clean.withColumn("payment", payment_label_expr())
        .groupBy("payment")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .orderBy(F.desc("trips"))
    )
    save(by_payment, "trips_by_payment")

    # --- 5. Daily trend ------------------------------------------------------
    by_day = (
        clean.groupBy("date")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .orderBy("date")
    )
    save(by_day, "trips_by_day")

    clean.unpersist()
    spark.stop()
    print("[done] all summary tables written to", config.OUT_DIR)


if __name__ == "__main__":
    m = sys.argv[1] if len(sys.argv) > 1 else config.MONTH
    main(m)
