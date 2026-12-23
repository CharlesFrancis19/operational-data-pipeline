"""Load gold staging into the DuckDB warehouse as dbt source tables.

dbt then builds the star schema (dim_module, dim_date, dim_defect,
fact_production) from these sources. Re-running replaces the staging
tables wholesale, so loads are idempotent.
"""
from __future__ import annotations

import logging

import duckdb
import pandas as pd

from .config import GOLD_DIR, SILVER_DIR, WAREHOUSE_PATH

log = logging.getLogger(__name__)


def load_staging(db_path=None) -> dict[str, int]:
    db_path = str(db_path or WAREHOUSE_PATH)
    fact = pd.read_parquet(GOLD_DIR / "fact_production_staging.parquet")
    defects = pd.read_parquet(SILVER_DIR / "defects.parquet")
    counts = {}
    con = duckdb.connect(db_path)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS staging")
        con.register("fact_df", fact)
        con.execute("CREATE OR REPLACE TABLE staging.fact_production AS "
                    "SELECT * FROM fact_df")
        con.register("defects_df", defects)
        con.execute("CREATE OR REPLACE TABLE staging.defects AS "
                    "SELECT * FROM defects_df")
        for table in ("fact_production", "defects"):
            counts[table] = con.execute(
                f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    finally:
        con.close()
    log.info("warehouse staging loaded: %s", counts)
    return counts


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(load_staging())
