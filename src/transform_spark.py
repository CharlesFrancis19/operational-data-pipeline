"""Silver->gold staging transform (PySpark, local mode).

Builds the per-module production fact dataset: joins modules to their
test and defect history in Spark, computes test/defect aggregates and
first-pass-yield flags, and writes warehouse-ready staging parquet that
the dbt models turn into the star schema.

Runs on a local Spark session - no cluster required.
"""
from __future__ import annotations

import logging
import os

from .config import GOLD_DIR, SILVER_DIR

log = logging.getLogger(__name__)

SEVERITY_RANK = {"Minor": 1, "Major": 2, "Critical": 3}


def build_fact_staging(spark=None) -> int:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    own_session = spark is None
    if own_session:
        spark = (SparkSession.builder
                 .appName("operational-data-pipeline")
                 .master("local[2]")
                 .config("spark.sql.shuffle.partitions", "4")
                 # Direct python workers: the worker daemon is unreliable
                 # in restricted sandboxes/containers.
                 .config("spark.python.use.daemon", "false")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")

    modules = spark.read.parquet(str(SILVER_DIR / "modules.parquet"))
    tests = spark.read.parquet(str(SILVER_DIR / "test_results.parquet"))
    defects = spark.read.parquet(str(SILVER_DIR / "defects.parquet"))

    test_agg = (tests.groupBy("module_id")
                .agg(F.count("*").alias("test_count"),
                     F.sum(F.when(F.col("result") == "Fail", 1).otherwise(0))
                      .alias("failed_test_count"),
                     F.min("tested_at").alias("first_tested_at"),
                     F.max("tested_at").alias("last_tested_at")))

    rank = F.create_map([F.lit(x) for pair in SEVERITY_RANK.items() for x in pair])
    defects = defects.withColumn("severity_rank", rank[F.col("severity")])
    w = Window.partitionBy("module_id").orderBy(F.col("severity_rank").desc())
    primary_defect = (defects.withColumn("rn", F.row_number().over(w))
                      .filter(F.col("rn") == 1)
                      .select("module_id",
                              F.col("defect_type").alias("primary_defect_type"),
                              F.col("severity").alias("primary_defect_severity")))
    defect_agg = (defects.groupBy("module_id")
                  .agg(F.count("*").alias("defect_count"),
                       F.sum(F.when(F.col("severity") == "Critical", 1).otherwise(0))
                        .alias("critical_defect_count")))

    fact = (modules
            .join(test_agg, "module_id", "left")
            .join(defect_agg, "module_id", "left")
            .join(primary_defect, "module_id", "left")
            .fillna({"test_count": 0, "failed_test_count": 0,
                     "defect_count": 0, "critical_defect_count": 0,
                     "primary_defect_type": "None",
                     "primary_defect_severity": "None"})
            .withColumn("first_pass_yield",
                        (F.col("failed_test_count") == 0) & (F.col("defect_count") == 0))
            .withColumn("production_date", F.to_date("produced_at"))
            .select("module_id", "serial_number", "module_type", "production_line",
                    "shift", "operator_id", "produced_at", "production_date",
                    "test_count", "failed_test_count", "first_tested_at",
                    "last_tested_at", "defect_count", "critical_defect_count",
                    "primary_defect_type", "primary_defect_severity",
                    "first_pass_yield"))

    out = GOLD_DIR / "fact_production_staging.parquet"
    fact.coalesce(1).write.mode("overwrite").parquet(str(out))
    count = fact.count()
    log.info("spark fact staging: %d rows -> %s", count, out)

    if own_session:
        spark.stop()
    return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)
    print(build_fact_staging())
