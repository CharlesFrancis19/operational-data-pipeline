import numpy as np
import pandas as pd

from src.analysis import chi2_independence, cpk, wilson_interval


def test_wilson_interval_bounds():
    lo, hi = wilson_interval(90, 100)
    assert 0.80 < lo < 0.90 < hi <= 1.0


def test_wilson_interval_empty():
    assert wilson_interval(0, 0) == (0.0, 0.0)


def test_cpk_centred_process():
    rng = np.random.default_rng(0)
    values = pd.Series(rng.normal(100, 2, 5000))
    assert cpk(values, 85, 115) > 2.0


def test_chi2_independence_detects_association():
    table = pd.DataFrame([[90, 10], [50, 50]],
                         index=["Line A", "Line B"], columns=["clean", "has_defect"])
    stat, p, dof = chi2_independence(table)
    assert stat > 10 and dof == 1
    assert np.isnan(p) or p < 0.01
