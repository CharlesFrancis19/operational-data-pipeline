# Operational Data Pipeline

An end-to-end data-engineering portfolio project: synthetic manufacturing
operations data (module production, test results, defects) is generated,
ingested, quality-checked, transformed with Pandas **and** PySpark, modelled
into a star-schema warehouse with **dbt** on DuckDB, orchestrated by
**Apache Airflow**, and finished with summary reporting and numerical
analysis. A streaming ingest path (Kafka producer/consumer pattern) lands
events into the same bronze layer.

This is a portfolio project built on synthetic data — it is not connected
to any employer's systems.

## Architecture

```
generate_data ──► data/raw ──► ingest ──► data/bronze
                                              │
                              quality gates (Pandas) ──► data/quarantine
                                              │
                                    data/silver (clean, conformed)
                                              │
                              PySpark transform ──► data/gold (staging parquet)
                                              │
                              load ──► DuckDB warehouse (staging schema)
                                              │
                              dbt build ──► gold star schema
                                  fact_production, dim_module,
                                  dim_date, dim_defect  (+ 18 dbt tests)
                                              │
                              report (Markdown + matplotlib charts)
                              analysis (Pareto, process capability Cpk,
                                        chi-square, SPC p-chart)

streaming: producer ──► topic ops.production.events ──► consumer ──► bronze
```

Orchestration: the Airflow DAG `operational_data_pipeline` runs the nine
stages as tasks in the order above. `run_pipeline.py` runs the same stages
without Airflow.

## What each stage does

| Stage | Code | Notes |
|---|---|---|
| Generate | `src/generate_data.py` | Seeded (42), reproducible. 1,200 modules, 3,600 tests, ~240 defects over 12 weeks, with deliberately injected faults (duplicates, nulls, out-of-range values, orphan records). |
| Ingest | `src/ingest.py` | Raw CSV/JSON → bronze, lightly standardised. |
| Quality + silver | `src/quality.py`, `src/transform_pandas.py` | Schema, null/range and referential-integrity gates; failures go to quarantine with reasons. Clean output: 1,200 modules, 3,590 tests, 236 defects — quarantine counts match the injected faults exactly. |
| Spark transform | `src/transform_spark.py` | PySpark (local mode) joins silver tables into a 1,200-row fact staging parquet. |
| Warehouse load | `src/load_warehouse.py` | Loads staging tables into DuckDB. |
| dbt build + test | `dbt_project/` | Star-schema gold models; 4 models built, 18 tests passing (unique/not-null/relationships/accepted-values). |
| Report | `src/report.py` | `outputs/production_summary.md` + charts. Headline: first-pass yield 86.5%. |
| Analysis | `src/analysis.py` | Pareto of defect types, Cpk per test type, chi-square (line vs defect), SPC p-chart. |
| Streaming | `src/streaming/` | Producer/consumer over the `ops.production.events` topic; consumer lands events to `data/bronze/stream_events.jsonl` with consumer-group offset commits. |

## How to run

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
# Spark needs a JRE 17 (JAVA_HOME) — the Dockerfile bundles one.

.venv/bin/python run_pipeline.py            # whole batch pipeline, no Airflow
.venv/bin/python -m pytest                  # 15 tests

# Airflow (metadata DB + DAG in ./dags)
AIRFLOW_HOME=$PWD/.airflow-home .venv/bin/airflow db migrate
.venv/bin/airflow dags test operational_data_pipeline 2026-12-01
# (or `airflow tasks test operational_data_pipeline <task> 2026-12-01`)

# dbt alone
cd dbt_project && ../.venv/bin/dbt build --profiles-dir .

# Streaming — with a real broker (docker-compose provides Kafka):
docker compose up -d kafka
.venv/bin/python -m src.streaming.producer --transport kafka --events 300
.venv/bin/python -m src.streaming.consumer --transport kafka
# Streaming — no broker available (local log transport, same message logic):
.venv/bin/python -m src.streaming.producer --transport local --events 300
.venv/bin/python -m src.streaming.consumer --transport local

docker compose up                             # full stack: Kafka + pipeline + Airflow UI
```

Re-runs are idempotent: every stage rebuilds its outputs from source, and
the streaming consumer resumes from its committed group offset.

## Containerisation & Kubernetes

- `Dockerfile` — Python 3.12 + Temurin JRE 17 image for the batch pipeline.
- `docker-compose.yml` — Kafka (KRaft), the pipeline, and the Airflow
  webserver.
- `k8s/pipeline-job.yaml` — ConfigMap, nightly CronJob and PVCs for running
  the batch job on Kubernetes. Validated with `kubeconform -strict`
  (5/5 resources valid). **Not applied to a live cluster.**

## Verification notes (honest sandbox record)

Everything above was run end-to-end in a Linux sandbox on 23 Dec 2026:

- Batch pipeline: all stages ran; row counts as tabled above.
- Airflow: all 9 DAG tasks executed via `airflow tasks test`, each ending
  in state `success`.
- dbt: `dbt run` 4/4 models, `dbt test` 18/18 passed.
- pytest: 15/15 passed (data-quality, Spark transform, analysis, streaming).
- Streaming: 400 events produced and 400 landed via the **local transport**
  (100 module + 300 test events); a second consumer run landed 0,
  confirming offset commits. **A JVM Kafka broker could not be run in this
  sandbox**: Kafka 4.1.2 and 3.9.0, in KRaft and ZooKeeper modes, on
  loopback and on the host interface, all failed the same way — the
  broker's own protocol connections break (controller registration channel
  reads a corrupt frame and dies with `OutOfMemoryError` in
  `NetworkReceive.readFrom`), while HTTP, ZooKeeper and Spark traffic on
  the same interfaces work. The Kafka client code path
  (`--transport kafka`, kafka-python) is the same code the docker-compose
  stack runs against a real broker; in this sandbox only the local
  transport could be executed, and the résumé wording reflects that.
- Docker/Kubernetes: no Docker daemon or cluster exists in the sandbox, so
  the Dockerfile and compose file were validated by inspection/YAML parsing
  and the manifests by kubeconform — authored and validated, not run.
- Sandbox quirks worth knowing: PySpark needs
  `spark.python.use.daemon=false` here (the sandbox kills daemon workers),
  and all temp files must stay off the small `/tmp` tmpfs (`TMPDIR`).

## Tech used

Python, Pandas, NumPy, SciPy, PySpark, Apache Airflow, dbt (dbt-duckdb),
DuckDB, Apache Kafka (kafka-python client), matplotlib, pytest, Docker,
Kubernetes manifests.
