"""Shared paths and configuration for the Operational Data Pipeline."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"            # source extracts (as generated)
BRONZE_DIR = DATA_DIR / "bronze"      # ingested, lightly standardised
SILVER_DIR = DATA_DIR / "silver"      # cleaned, validated, conformed
GOLD_DIR = DATA_DIR / "gold"          # warehouse-ready staging for dbt
QUARANTINE_DIR = DATA_DIR / "quarantine"
STREAM_DIR = DATA_DIR / "stream"      # local streaming transport log store

WAREHOUSE_PATH = PROJECT_ROOT / "warehouse" / "ops_warehouse.duckdb"
OUTPUT_DIR = PROJECT_ROOT / "outputs"
LOG_DIR = PROJECT_ROOT / "logs"

for _d in (RAW_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, QUARANTINE_DIR,
           STREAM_DIR, WAREHOUSE_PATH.parent, OUTPUT_DIR, LOG_DIR):
    _d.mkdir(parents=True, exist_ok=True)
