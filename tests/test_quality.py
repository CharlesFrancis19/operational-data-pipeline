import numpy as np
import pandas as pd
import pytest

from src.generate_data import generate
from src.quality import (DataQualityError, check_result_consistency,
                         run_quality_gates, split_duplicates, split_nulls,
                         split_orphans, split_out_of_spec)


def small_frames():
    modules = pd.DataFrame({
        "module_id": ["M1", "M2", "M2", "M3"],
        "module_type": ["A", "B", "B", "C"],
        "produced_at": pd.to_datetime(["2026-09-01", "2026-09-02",
                                       "2026-09-02", "2026-09-03"]),
    })
    tests = pd.DataFrame({
        "test_id": ["T1", "T2", "T3", "T4"],
        "module_id": ["M1", "M2", "M9", "M3"],
        "measured_value": [100.0, np.nan, 9999.0, 50.0],
        "spec_min": [85.0] * 4, "spec_max": [115.0] * 4,
        "result": ["Pass", "Fail", "Fail", "Fail"],
    })
    defects = pd.DataFrame({
        "defect_id": ["D1", "D2"],
        "module_id": ["M1", "M9"],
        "severity": ["Major", None],
    })
    return modules, tests, defects


def test_split_duplicates():
    df = pd.DataFrame({"id": [1, 1, 2]})
    clean, q = split_duplicates(df, "id")
    assert len(clean) == 2 and len(q) == 1


def test_split_nulls():
    df = pd.DataFrame({"v": [1.0, np.nan, 3.0]})
    clean, q = split_nulls(df, ["v"])
    assert len(clean) == 2 and len(q) == 1


def test_split_orphans():
    df = pd.DataFrame({"k": ["a", "b", "c"]})
    clean, q = split_orphans(df, "k", pd.Series(["a", "c"]))
    assert list(clean.k) == ["a", "c"] and list(q.k) == ["b"]


def test_split_out_of_spec_keeps_genuine_failures():
    df = pd.DataFrame({"measured_value": [50.0, 9999.0, 90.0],
                       "spec_min": [85.0] * 3, "spec_max": [115.0] * 3,
                       "result": ["Fail", "Fail", "Pass"]})
    clean, q = split_out_of_spec(df)
    assert len(q) == 1 and len(clean) == 2  # genuine in-range Fail is kept


def test_consistency_gate_raises_on_impossible_pass():
    df = pd.DataFrame({"measured_value": [10.0], "spec_min": [85.0],
                       "spec_max": [115.0], "result": ["Pass"]})
    with pytest.raises(DataQualityError):
        check_result_consistency(df)


def test_full_gates_on_small_frames():
    modules, tests, defects = small_frames()
    out = run_quality_gates(modules, tests, defects)
    assert len(out["modules"]) == 3
    assert out["report"]["modules_duplicates"] == 1
    assert out["report"]["tests_null_measurement"] == 1
    assert out["report"]["tests_out_of_range"] == 1
    # T3 was both orphan and out-of-range; the range gate runs first.
    assert out["report"]["tests_orphans"] == 0
    assert out["report"]["defects_null_severity"] == 1
    assert out["report"]["defects_orphans"] == 0  # D2 removed by null gate first


def test_generator_is_deterministic():
    a = generate(50, seed=7)
    b = generate(50, seed=7)
    pd.testing.assert_frame_equal(a["modules"].drop(columns=[]),
                                  b["modules"].drop(columns=[]))
    assert len(a["test_results"]) == len(b["test_results"])


def test_generator_faults_are_caught_by_gates():
    frames = generate(200, seed=42)
    out = run_quality_gates(frames["modules"], frames["test_results"],
                            frames["defects"])
    assert out["report"]["modules_duplicates"] == 2
    assert out["report"]["tests_orphans"] == 2
    assert out["report"]["tests_null_measurement"] == 6
    assert out["report"]["tests_out_of_range"] == 4
    assert out["report"]["defects_null_severity"] == 3
    assert len(out["modules"]) == 200
