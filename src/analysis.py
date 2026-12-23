"""Numerical analysis over the warehouse gold layer.

Goes beyond reporting: binomial confidence intervals on first-pass yield,
a Pareto analysis of defect types, process-capability (Cpk) estimates for
each test type against its spec limits, a chi-square test of independence
between production line and defect occurrence, and statistical process
control (p-chart) limits for the weekly defect rate.
"""
from __future__ import annotations

import logging

import duckdb
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from .config import OUTPUT_DIR, SILVER_DIR, WAREHOUSE_PATH  # noqa: E402

log = logging.getLogger(__name__)


def wilson_interval(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return (0.0, 0.0)
    p = successes / n
    denom = 1 + z**2 / n
    centre = (p + z**2 / (2 * n)) / denom
    half = z * np.sqrt(p * (1 - p) / n + z**2 / (4 * n**2)) / denom
    return (max(0.0, centre - half), min(1.0, centre + half))


def cpk(values: pd.Series, spec_min: float, spec_max: float) -> float:
    mu, sigma = values.mean(), values.std(ddof=1)
    if sigma == 0 or np.isnan(sigma):
        return float("nan")
    return min((spec_max - mu) / (3 * sigma), (mu - spec_min) / (3 * sigma))


def chi2_independence(table: pd.DataFrame) -> tuple[float, float, int]:
    """Chi-square statistic + p-value (via scipy if present, else the
    statistic only with p reported as NaN)."""
    row_sums = table.sum(axis=1).to_numpy(dtype=float)
    col_sums = table.sum(axis=0).to_numpy(dtype=float)
    total = table.to_numpy(dtype=float).sum()
    expected = np.outer(row_sums, col_sums) / total
    stat = float((((table.to_numpy(dtype=float) - expected) ** 2) / expected).sum())
    dof = (table.shape[0] - 1) * (table.shape[1] - 1)
    try:
        from scipy.stats import chi2
        return stat, float(chi2.sf(stat, dof)), dof
    except ImportError:
        return stat, float("nan"), dof


def run_analysis(db_path=None) -> dict:
    con = duckdb.connect(str(db_path or WAREHOUSE_PATH), read_only=True)
    try:
        fpy = con.execute("""
            SELECT m.module_type, COUNT(*) AS n,
                   SUM(CASE WHEN f.first_pass_yield THEN 1 ELSE 0 END) AS passed
            FROM gold.fact_production f
            JOIN gold.dim_module m USING (module_key)
            GROUP BY m.module_type ORDER BY m.module_type""").fetchdf()
        pareto = con.execute("""
            SELECT defect_type, COUNT(*) AS occurrences
            FROM staging.defects GROUP BY defect_type
            ORDER BY occurrences DESC""").fetchdf()
        line_table = con.execute("""
            SELECT m.production_line,
                   CASE WHEN f.defect_count > 0 THEN 'has_defect' ELSE 'clean' END AS outcome,
                   COUNT(*) AS n
            FROM gold.fact_production f
            JOIN gold.dim_module m USING (module_key)
            GROUP BY m.production_line, outcome""").fetchdf()
        weekly = con.execute("""
            SELECT d.year_week, COUNT(*) AS n,
                   SUM(CASE WHEN f.defect_count > 0 THEN 1 ELSE 0 END) AS with_defects
            FROM gold.fact_production f
            JOIN gold.dim_date d USING (date_key)
            GROUP BY d.year_week ORDER BY d.year_week""").fetchdf()
    finally:
        con.close()

    tests = pd.read_parquet(SILVER_DIR / "test_results.parquet")

    fpy_rows = []
    for _, r in fpy.iterrows():
        lo, hi = wilson_interval(int(r.passed), int(r.n))
        fpy_rows.append({**r.to_dict(), "fpy": r.passed / r.n,
                         "ci_low": round(lo, 3), "ci_high": round(hi, 3)})
    fpy_df = pd.DataFrame(fpy_rows)

    pareto["share"] = pareto["occurrences"] / pareto["occurrences"].sum()
    pareto["cumulative_share"] = pareto["share"].cumsum()

    capability = (tests.groupby("test_type")
                  .apply(lambda g: pd.Series({
                      "n": len(g), "mean": g.measured_value.mean(),
                      "std": g.measured_value.std(),
                      "cpk": cpk(g.measured_value, g.spec_min.iloc[0],
                                 g.spec_max.iloc[0])}),
                      include_groups=False)
                  .reset_index())

    pivot = line_table.pivot(index="production_line", columns="outcome",
                             values="n").fillna(0)
    stat, p_value, dof = chi2_independence(pivot)

    weekly["rate"] = weekly["with_defects"] / weekly["n"]
    p_bar = weekly["with_defects"].sum() / weekly["n"].sum()
    weekly["ucl"] = p_bar + 3 * np.sqrt(p_bar * (1 - p_bar) / weekly["n"])
    weekly["lcl"] = (p_bar - 3 * np.sqrt(p_bar * (1 - p_bar) / weekly["n"])).clip(lower=0)
    out_of_control = weekly[(weekly["rate"] > weekly["ucl"]) |
                            (weekly["rate"] < weekly["lcl"])]

    fig, ax = plt.subplots(figsize=(9, 3.8))
    ax.plot(weekly["year_week"], weekly["rate"], marker="o", label="Weekly defect rate")
    ax.plot(weekly["year_week"], weekly["ucl"], "--", color="red", label="UCL (3σ)")
    ax.plot(weekly["year_week"], weekly["lcl"], "--", color="red", label="LCL (3σ)")
    ax.axhline(p_bar, color="grey", label="Centre line")
    ax.set_title("SPC p-chart: weekly proportion of modules with defects")
    ax.legend(fontsize=8)
    ax.tick_params(axis="x", rotation=45, labelsize=7)
    fig.tight_layout()
    chart = OUTPUT_DIR / "spc_p_chart.png"
    fig.savefig(chart, dpi=130)
    plt.close(fig)

    lines = ["# Operational Data Pipeline - Numerical Analysis", "",
             "## First-pass yield by module type (Wilson 95% CI)", "",
             fpy_df.to_markdown(index=False), "",
             "## Defect Pareto", "",
             pareto.to_markdown(index=False), "",
             "## Process capability by test type (Cpk vs spec limits)", "",
             capability.round(3).to_markdown(index=False), "",
             "## Production line vs defect occurrence (chi-square)", "",
             f"- Chi-square statistic: **{stat:.2f}** (dof {dof}), "
             f"p-value: **{p_value:.4f}**" if not np.isnan(p_value) else
             f"- Chi-square statistic: **{stat:.2f}** (dof {dof}); scipy not "
             "installed, p-value not computed.", "",
             "## SPC p-chart", "",
             f"- Centre line (overall defect rate): **{p_bar:.3f}**",
             f"- Weeks outside control limits: **{len(out_of_control)}** of "
             f"{len(weekly)}", "",
             f"Chart: `{chart.name}`", ""]
    out_path = OUTPUT_DIR / "numerical_analysis.md"
    out_path.write_text("\n".join(lines))
    log.info("analysis -> %s", out_path)
    return {"fpy_by_type": fpy_df.to_dict("records"),
            "top_defect": str(pareto.iloc[0].defect_type),
            "top_defect_share": float(pareto.iloc[0].share),
            "chi2": stat, "chi2_p": p_value,
            "weeks_out_of_control": int(len(out_of_control)),
            "analysis_file": str(out_path)}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(run_analysis())
