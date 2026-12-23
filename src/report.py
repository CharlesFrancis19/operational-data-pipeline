"""Gold reporting: summary report + charts from the warehouse star schema."""
from __future__ import annotations

import logging

import duckdb
import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from .config import OUTPUT_DIR, WAREHOUSE_PATH  # noqa: E402

log = logging.getLogger(__name__)


def build_report(db_path=None) -> dict:
    con = duckdb.connect(str(db_path or WAREHOUSE_PATH), read_only=True)
    try:
        totals = con.execute("""
            SELECT COUNT(*) AS modules,
                   SUM(test_count) AS tests,
                   SUM(failed_test_count) AS failed_tests,
                   SUM(defect_count) AS defects,
                   ROUND(AVG(CASE WHEN first_pass_yield THEN 1.0 ELSE 0.0 END), 4) AS fpy
            FROM gold.fact_production""").fetchdf().iloc[0].to_dict()
        by_type = con.execute("""
            SELECT m.module_type,
                   COUNT(*) AS modules,
                   ROUND(AVG(CASE WHEN f.first_pass_yield THEN 1.0 ELSE 0.0 END), 3) AS fpy,
                   SUM(f.defect_count) AS defects
            FROM gold.fact_production f
            JOIN gold.dim_module m USING (module_key)
            GROUP BY m.module_type ORDER BY defects DESC""").fetchdf()
        by_defect = con.execute("""
            SELECT d.defect_type, d.severity, COUNT(*) AS modules_affected
            FROM gold.fact_production f
            JOIN gold.dim_defect d USING (defect_key)
            WHERE d.defect_type <> 'None'
            GROUP BY d.defect_type, d.severity ORDER BY modules_affected DESC""").fetchdf()
        monthly = con.execute("""
            SELECT d.year_month, COUNT(*) AS modules,
                   ROUND(AVG(CASE WHEN f.first_pass_yield THEN 1.0 ELSE 0.0 END), 3) AS fpy
            FROM gold.fact_production f
            JOIN gold.dim_date d USING (date_key)
            GROUP BY d.year_month ORDER BY d.year_month""").fetchdf()
    finally:
        con.close()

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    by_type.plot.barh(x="module_type", y="defects", ax=axes[0],
                      title="Defects by module type", legend=False, color="#3366aa")
    monthly.plot(x="year_month", y="fpy", ax=axes[1], marker="o",
                 title="First-pass yield by month", legend=False, color="#228833")
    axes[1].set_ylim(0, 1.05)
    fig.tight_layout()
    chart_path = OUTPUT_DIR / "production_summary.png"
    fig.savefig(chart_path, dpi=130)
    plt.close(fig)

    lines = ["# Operational Data Pipeline - Production Summary", "",
             f"- Modules produced: **{int(totals['modules'])}**",
             f"- Tests executed: **{int(totals['tests'])}** "
             f"({int(totals['failed_tests'])} failed)",
             f"- Defects recorded: **{int(totals['defects'])}**",
             f"- Overall first-pass yield: **{totals['fpy']:.1%}**", "",
             "## By module type", "",
             by_type.to_markdown(index=False), "",
             "## Defects by type and severity", "",
             by_defect.to_markdown(index=False), "",
             "## Monthly first-pass yield", "",
             monthly.to_markdown(index=False), "",
             f"Chart: `{chart_path.name}`", ""]
    report_path = OUTPUT_DIR / "production_summary.md"
    report_path.write_text("\n".join(lines))
    log.info("report -> %s ; chart -> %s", report_path, chart_path)
    return {"totals": {k: (float(v) if isinstance(v, float) else int(v))
                        for k, v in totals.items()},
            "report": str(report_path), "chart": str(chart_path)}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(build_report())
