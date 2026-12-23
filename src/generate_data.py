"""Generate synthetic, reproducible manufacturing / operations data.

Simulates the kind of operational data produced on an electronics
manufacturing floor: module production records, test results and defect
records. This is portfolio data only - it does not describe any real
employer's production.

A small number of deliberate data-quality faults (duplicate keys, orphan
foreign keys, nulls, out-of-range measurements) are injected so the
pipeline's data-quality stage has something real to catch. Fault counts
are printed so runs can be reconciled.

Usage: python -m src.generate_data [--modules 1200]
"""
from __future__ import annotations

import argparse
import json

import numpy as np
import pandas as pd

from .config import RAW_DIR

SEED = 42

MODULE_TYPES = {
    "RF Amplifier": ("Line A", 0.06),
    "Battery Pack": ("Line A", 0.04),
    "Flight Computer": ("Line B", 0.05),
    "Telemetry Unit": ("Line B", 0.07),
    "Power Distribution Unit": ("Line C", 0.05),
    "Actuator Controller": ("Line C", 0.08),
}
TEST_TYPES = {
    "Functional": (100.0, 5.0, 85.0, 115.0),
    "Electrical": (48.0, 1.5, 44.0, 52.0),
    "Thermal": (65.0, 6.0, 45.0, 85.0),
    "Vibration": (12.0, 2.0, 6.0, 18.0),
}
DEFECT_TYPES = ["Solder joint", "Component placement", "Firmware load",
                "Connector seating", "Mechanical fit", "Cosmetic"]
SEVERITIES = ["Minor", "Major", "Critical"]
SEVERITY_WEIGHTS = [0.62, 0.30, 0.08]
STAGES = ["Assembly", "Test", "Inspection", "Rework"]


def generate(n_modules: int = 1200, seed: int = SEED) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2026-09-01")
    days = rng.integers(0, 90, size=n_modules)
    hours = rng.integers(6, 22, size=n_modules)
    produced_at = start + pd.to_timedelta(days, unit="D") + pd.to_timedelta(hours, unit="h")

    type_names = list(MODULE_TYPES)
    chosen = rng.choice(type_names, size=n_modules,
                        p=[0.20, 0.18, 0.17, 0.16, 0.15, 0.14])
    modules = pd.DataFrame({
        "module_id": [f"MOD-{i:05d}" for i in range(1, n_modules + 1)],
        "serial_number": [f"SN-{88000 + i}" for i in range(1, n_modules + 1)],
        "module_type": chosen,
        "production_line": [MODULE_TYPES[t][0] for t in chosen],
        "shift": rng.choice(["Day", "Swing", "Night"], size=n_modules, p=[0.5, 0.3, 0.2]),
        "operator_id": rng.choice([f"OP-{i:02d}" for i in range(1, 26)], size=n_modules),
        "produced_at": produced_at,
    })

    test_rows, defect_rows = [], []
    for i, row in modules.iterrows():
        fail_p = MODULE_TYPES[row.module_type][1]
        n_tests = int(rng.integers(2, 5))
        module_failed = False
        for _ in range(n_tests):
            ttype = str(rng.choice(list(TEST_TYPES)))
            mean, sd, lo, hi = TEST_TYPES[ttype]
            value = float(rng.normal(mean, sd))
            passed = lo <= value <= hi and rng.random() > fail_p / 2
            module_failed |= not passed
            test_rows.append({
                "test_id": f"TST-{len(test_rows) + 1:06d}",
                "module_id": row.module_id,
                "test_type": ttype,
                "measured_value": round(value, 3),
                "spec_min": lo,
                "spec_max": hi,
                "result": "Pass" if passed else "Fail",
                "tested_at": row.produced_at + pd.Timedelta(hours=float(rng.uniform(1, 30))),
            })
        if module_failed or rng.random() < 0.05:
            for _ in range(int(rng.integers(1, 3))):
                defect_rows.append({
                    "defect_id": f"DEF-{len(defect_rows) + 1:06d}",
                    "module_id": row.module_id,
                    "defect_type": str(rng.choice(DEFECT_TYPES)),
                    "severity": str(rng.choice(SEVERITIES, p=SEVERITY_WEIGHTS)),
                    "detected_stage": str(rng.choice(STAGES)),
                    "detected_at": row.produced_at + pd.Timedelta(hours=float(rng.uniform(2, 48))),
                })

    tests = pd.DataFrame(test_rows)
    defects = pd.DataFrame(defect_rows)

    # --- deliberate data-quality faults (documented, counted) -------------
    faults = {}
    dup = modules.iloc[[10 % n_modules, n_modules // 2]]
    modules = pd.concat([modules, dup], ignore_index=True)
    faults["duplicate_module_rows"] = len(dup)

    bad_idx = tests.sample(6, random_state=seed).index
    tests.loc[bad_idx, "measured_value"] = np.nan
    faults["null_measured_values"] = 6

    oor_pool = tests.drop(index=bad_idx)
    oor_idx = oor_pool.sample(4, random_state=seed + 1).index
    tests.loc[oor_idx, "measured_value"] = 9999.0
    faults["out_of_range_values"] = 4

    orphan_tests = tests.iloc[[0, 1]].copy()
    orphan_tests["module_id"] = "MOD-99999"
    orphan_tests["test_id"] = ["TST-900001", "TST-900002"]
    orphan_tests["measured_value"] = [100.0, 48.0]
    tests = pd.concat([tests, orphan_tests], ignore_index=True)
    faults["orphan_test_rows"] = len(orphan_tests)

    bad_def = defects.sample(3, random_state=seed).index
    defects.loc[bad_def, "severity"] = None
    faults["null_severities"] = 3

    return {"modules": modules, "test_results": tests, "defects": defects,
            "faults": faults}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--modules", type=int, default=1200)
    args = parser.parse_args()

    frames = generate(args.modules)
    frames["modules"].to_csv(RAW_DIR / "modules.csv", index=False)
    frames["test_results"].to_csv(RAW_DIR / "test_results.csv", index=False)
    frames["defects"].to_csv(RAW_DIR / "defects.csv", index=False)
    print(json.dumps({k: len(v) for k, v in frames.items() if isinstance(v, pd.DataFrame)},
                     indent=2))
    print("Injected faults:", json.dumps(frames["faults"], indent=2))


if __name__ == "__main__":
    main()
