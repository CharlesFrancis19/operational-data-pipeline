"""Bronze stage: ingest raw extracts, stamp provenance, persist as parquet.

Idempotent: outputs are overwritten deterministically from the raw inputs.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import pandas as pd

from .config import BRONZE_DIR, RAW_DIR

log = logging.getLogger(__name__)

TABLES = ("modules", "test_results", "defects")


def ingest(run_ts: datetime | None = None) -> dict[str, int]:
    run_ts = run_ts or datetime.now(timezone.utc)
    counts = {}
    for table in TABLES:
        df = pd.read_csv(RAW_DIR / f"{table}.csv")
        df["_ingested_at"] = run_ts.isoformat()
        df["_source_file"] = f"{table}.csv"
        out = BRONZE_DIR / f"{table}.parquet"
        df.to_parquet(out, index=False)
        counts[table] = len(df)
        log.info("bronze %-12s %6d rows -> %s", table, len(df), out.name)
    return counts


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(ingest())
