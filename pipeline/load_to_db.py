"""
Load the CSV summary tables produced by spark_job.py into Postgres.

Each table is fully replaced for the month being loaded (idempotent re-runs):
we delete existing rows for that month, then insert the fresh ones. That way
re-running a month never creates duplicates, and different months accumulate
side by side.
"""
import os
import sys

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import config  # noqa: E402


def main(month: str) -> None:
    if not config.DATABASE_URL:
        raise SystemExit("DATABASE_URL is not set. Export it or add it as a secret.")

    engine = create_engine(config.DATABASE_URL, pool_pre_ping=True)

    for name in config.TABLES:
        path = os.path.join(config.OUT_DIR, f"{name}.csv")
        if not os.path.exists(path):
            print(f"[warn] missing {path}, skipping")
            continue
        df = pd.read_csv(path)

        with engine.begin() as conn:
            # Create the table on first load by writing 0 rows with the schema.
            df.head(0).to_sql(name, conn, if_exists="append", index=False)
            # Remove any prior rows for this month so re-runs stay clean.
            conn.execute(
                text(f'DELETE FROM {name} WHERE month = :m'), {"m": month}
            )
        df.to_sql(name, engine, if_exists="append", index=False)
        print(f"[load] {name}: {len(df)} rows for {month}")

    engine.dispose()
    print("[done] Postgres updated.")


if __name__ == "__main__":
    m = sys.argv[1] if len(sys.argv) > 1 else config.MONTH
    main(m)
