"""Airflow DAG for the Operational Data Pipeline.

Orchestrates: generate -> ingest (bronze) -> silver (Pandas + data
quality) -> Spark fact transform -> warehouse staging load -> dbt build
-> dbt test -> report -> numerical analysis.

The stage functions are plain Python callables in src/, so the same code
runs under Airflow, from run_pipeline.py, or in tests.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG  # noqa: E402
from airflow.providers.standard.operators.bash import BashOperator  # noqa: E402
from airflow.providers.standard.operators.python import PythonOperator  # noqa: E402

from src import generate_data, ingest, load_warehouse, report, analysis  # noqa: E402
from src.transform_pandas import build_silver  # noqa: E402
from src.transform_spark import build_fact_staging  # noqa: E402


def _generate() -> None:
    frames = generate_data.generate()
    frames["modules"].to_csv(generate_data.RAW_DIR / "modules.csv", index=False)
    frames["test_results"].to_csv(generate_data.RAW_DIR / "test_results.csv", index=False)
    frames["defects"].to_csv(generate_data.RAW_DIR / "defects.csv", index=False)


default_args = {
    "owner": "charles.francis",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="operational_data_pipeline",
    description="Batch ETL for synthetic manufacturing operations data",
    default_args=default_args,
    start_date=datetime(2026, 9, 1),
    schedule="@daily",
    catchup=False,
    tags=["data-engineering", "etl", "portfolio"],
) as dag:

    t_generate = PythonOperator(task_id="generate_source_data", python_callable=_generate)
    t_ingest = PythonOperator(task_id="ingest_bronze", python_callable=ingest.ingest)
    t_silver = PythonOperator(task_id="silver_pandas_quality", python_callable=build_silver)
    t_spark = PythonOperator(task_id="spark_fact_transform", python_callable=build_fact_staging)
    t_load = PythonOperator(task_id="load_warehouse_staging",
                            python_callable=load_warehouse.load_staging)
    _dbt = f"{Path(sys.executable).parent}/dbt"
    t_dbt_run = BashOperator(
        task_id="dbt_build_gold",
        bash_command=f"cd {PROJECT_ROOT}/dbt_project && {_dbt} run --profiles-dir .",
    )
    t_dbt_test = BashOperator(
        task_id="dbt_test_gold",
        bash_command=f"cd {PROJECT_ROOT}/dbt_project && {_dbt} test --profiles-dir .",
    )
    t_report = PythonOperator(task_id="build_report", python_callable=report.build_report)
    t_analysis = PythonOperator(task_id="numerical_analysis",
                                python_callable=analysis.run_analysis)

    (t_generate >> t_ingest >> t_silver >> t_spark >> t_load
     >> t_dbt_run >> t_dbt_test >> t_report >> t_analysis)
