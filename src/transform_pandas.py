"""Silver stage (Pandas): clean, validate and conform the bronze data.

Runs the data-quality gates, writes quarantined rows aside with reasons,
casts types, and derives the per-module test summary used downstream.
"""
from __future__ import annotations

import logging

import pandas as pd

from .config import BRONZE_DIR, QUARANTINE_DIR, SILVER_DIR
from .quality import run_quality_gates

log = logging.getLogger(__name__)


def build_silver() -> dict:
    modules = pd.read_parquet(BRONZE_DIR / "modules.parquet")
    tests = pd.read_parquet(BRONZE_DIR / "test_results.parquet")
    defects = pd.read_parquet(BRONZE_DIR / "defects.parquet")

    result = run_quality_gates(modules, tests, defects)
    modules, tests, defects = result["modules"], result["test_results"], result["defects"]

    for name, frame in result["quarantine"].items():
        if len(frame):
            frame.to_csv(QUARANTINE_DIR / f"{name}.csv", index=False)
    log.info("quarantine report: %s", result["report"])

    for frame, col in ((modules, "produced_at"), (tests, "tested_at"),
                       (defects, "detected_at")):
        # Millisecond precision keeps the parquet readable by Spark.
        frame[col] = pd.to_datetime(frame[col], utc=True).astype("datetime64[ms, UTC]")

    modules.to_parquet(SILVER_DIR / "modules.parquet", index=False)
    tests.to_parquet(SILVER_DIR / "test_results.parquet", index=False)
    defects.to_parquet(SILVER_DIR / "defects.parquet", index=False)

    summary = {"modules": len(modules), "test_results": len(tests),
               "defects": len(defects), "quarantine": result["report"]}
    log.info("silver: %s", summary)
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(build_silver())
