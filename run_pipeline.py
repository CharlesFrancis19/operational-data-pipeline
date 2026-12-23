"""Run the full batch pipeline end-to-end without Airflow.

Stages: generate -> bronze ingest -> silver (Pandas + DQ) -> Spark fact
transform -> warehouse staging -> dbt build -> dbt test -> report ->
numerical analysis. Every stage is idempotent, so re-running is safe.
"""
from __future__ import annotations

import logging
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from src import analysis, generate_data, ingest, load_warehouse, report  # noqa: E402
from src.transform_pandas import build_silver  # noqa: E402
from src.transform_spark import build_fact_staging  # noqa: E402

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("pipeline")


def run_dbt(*args: str) -> None:
    dbt_bin = Path(sys.executable).parent / "dbt"
    cmd = [str(dbt_bin), *args, "--profiles-dir", "."]
    log.info("running: %s", " ".join(cmd))
    subprocess.run(cmd, cwd=PROJECT_ROOT / "dbt_project", check=True)


def main() -> None:
    frames = generate_data.generate()
    frames["modules"].to_csv(generate_data.RAW_DIR / "modules.csv", index=False)
    frames["test_results"].to_csv(generate_data.RAW_DIR / "test_results.csv", index=False)
    frames["defects"].to_csv(generate_data.RAW_DIR / "defects.csv", index=False)
    log.info("generated raw extracts")

    print("bronze:", ingest.ingest())
    print("silver:", build_silver())
    print("spark fact rows:", build_fact_staging())
    print("warehouse staging:", load_warehouse.load_staging())
    run_dbt("run")
    run_dbt("test")
    print("report:", report.build_report())
    print("analysis:", analysis.run_analysis())
    log.info("pipeline complete")


if __name__ == "__main__":
    main()
