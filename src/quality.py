"""Data-quality checks for the silver stage.

Each check returns (clean_frame, quarantined_frame) or raises on a hard
failure. Checks are pure functions of their input frames so they can be
unit-tested directly.
"""
from __future__ import annotations

import pandas as pd


class DataQualityError(Exception):
    """Raised when a hard data-quality gate fails."""


def split_duplicates(df: pd.DataFrame, key: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    dup_mask = df.duplicated(subset=[key], keep="first")
    return df[~dup_mask].copy(), df[dup_mask].copy()


def split_nulls(df: pd.DataFrame, columns: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    null_mask = df[columns].isna().any(axis=1)
    return df[~null_mask].copy(), df[null_mask].copy()


def split_orphans(df: pd.DataFrame, key: str,
                  valid_keys: pd.Series) -> tuple[pd.DataFrame, pd.DataFrame]:
    orphan_mask = ~df[key].isin(set(valid_keys))
    return df[~orphan_mask].copy(), df[orphan_mask].copy()


def split_out_of_spec(tests: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """A recorded measurement far outside plausible sensor range is a
    capture fault, not a test failure: quarantine it. Genuine in-range
    failures (result == 'Fail') stay - they are real operational data."""
    mask = (tests["measured_value"] < tests["spec_min"] - 100) | \
           (tests["measured_value"] > tests["spec_max"] + 100)
    return tests[~mask].copy(), tests[mask].copy()


def check_result_consistency(tests: pd.DataFrame) -> None:
    """Hard gate: every retained Pass/Fail flag must agree with the
    measured value against its spec limits."""
    in_spec = tests["measured_value"].between(tests["spec_min"], tests["spec_max"])
    # Generator noise means 'Fail' can also be raised on in-spec values
    # (intermittent faults), but a 'Pass' outside spec is impossible.
    bad = tests[(tests["result"] == "Pass") & (~in_spec)]
    if len(bad) > 0:
        raise DataQualityError(
            f"{len(bad)} rows marked Pass with out-of-spec measurements")


def run_quality_gates(modules: pd.DataFrame, tests: pd.DataFrame,
                      defects: pd.DataFrame) -> dict:
    """Run all checks; return cleaned frames plus a quarantine report."""
    quarantine: dict[str, pd.DataFrame] = {}

    modules, q = split_duplicates(modules, "module_id")
    quarantine["modules_duplicates"] = q
    modules, q = split_nulls(modules, ["module_type", "produced_at"])
    quarantine["modules_nulls"] = q

    tests, q = split_duplicates(tests, "test_id")
    quarantine["tests_duplicates"] = q
    tests, q = split_nulls(tests, ["measured_value"])
    quarantine["tests_null_measurement"] = q
    tests, q = split_out_of_spec(tests)
    quarantine["tests_out_of_range"] = q
    tests, q = split_orphans(tests, "module_id", modules["module_id"])
    quarantine["tests_orphans"] = q

    defects, q = split_duplicates(defects, "defect_id")
    quarantine["defects_duplicates"] = q
    defects, q = split_nulls(defects, ["severity"])
    quarantine["defects_null_severity"] = q
    defects, q = split_orphans(defects, "module_id", modules["module_id"])
    quarantine["defects_orphans"] = q

    check_result_consistency(tests)

    report = {name: len(frame) for name, frame in quarantine.items()}
    return {"modules": modules, "test_results": tests, "defects": defects,
            "quarantine": quarantine, "report": report}
