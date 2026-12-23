"""Spark transform tests on small silver fixtures (local Spark session)."""
import pandas as pd
import pytest

pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.appName("test-fact-staging")
               .master("local[2]")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.python.use.daemon", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def silver_dir(tmp_path, monkeypatch):
    import src.transform_spark as ts
    modules = pd.DataFrame({
        "module_id": ["M1", "M2"],
        "serial_number": ["S1", "S2"],
        "module_type": ["Flight Computer", "Battery Pack"],
        "production_line": ["Line B", "Line A"],
        "shift": ["Day", "Night"],
        "operator_id": ["OP-01", "OP-02"],
        "produced_at": pd.to_datetime(["2026-09-01T08:00", "2026-09-02T09:00"], utc=True),
    })
    tests = pd.DataFrame({
        "module_id": ["M1", "M1", "M2"],
        "result": ["Pass", "Fail", "Pass"],
        "tested_at": pd.to_datetime(["2026-09-01T10:00", "2026-09-01T11:00",
                                     "2026-09-02T10:00"], utc=True),
    })
    defects = pd.DataFrame({
        "module_id": ["M1"],
        "defect_type": ["Solder joint"],
        "severity": ["Critical"],
    })
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    silver.mkdir(); gold.mkdir()
    modules.to_parquet(silver / "modules.parquet", index=False)
    tests.to_parquet(silver / "test_results.parquet", index=False)
    defects.to_parquet(silver / "defects.parquet", index=False)
    monkeypatch.setattr(ts, "SILVER_DIR", silver)
    monkeypatch.setattr(ts, "GOLD_DIR", gold)
    return gold


def test_fact_staging_aggregates(spark, silver_dir):
    import src.transform_spark as ts
    count = ts.build_fact_staging(spark=spark)
    assert count == 2
    out = pd.read_parquet(silver_dir / "fact_production_staging.parquet")
    m1 = out.set_index("module_id").loc["M1"]
    m2 = out.set_index("module_id").loc["M2"]
    assert m1.test_count == 2 and m1.failed_test_count == 1
    assert m1.defect_count == 1 and m1.critical_defect_count == 1
    assert m1.primary_defect_type == "Solder joint"
    assert not bool(m1.first_pass_yield)
    assert m2.test_count == 1 and bool(m2.first_pass_yield)
    assert m2.primary_defect_type == "None"
