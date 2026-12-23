"""Operational Data API — a small FastAPI service over the pipeline warehouse.

Serves the gold star schema built by the Operational Data Pipeline so that
operational data is easy to index, retrieve and visualise:

- ``GET /health``                       service + warehouse status
- ``GET /api/modules``                  searchable index of production modules
                                        (filters: module_type, production_line,
                                        shift, passed; paging: limit, offset)
- ``GET /api/modules/{module_id}``      full record for one module
- ``GET /api/production/summary``       headline production numbers
- ``GET /api/production/yield``         first-pass yield grouped by line,
                                        module type or shift
- ``GET /api/defects/pareto``           defect counts by type (Pareto order)
- ``GET /dashboard``                    simple HTML visualisation page

The warehouse path can be overridden with the ``OPS_WAREHOUSE_PATH``
environment variable (used by the tests). Connections are opened read-only
per request so the service never locks the warehouse file.

Run locally with::

    uvicorn src.api:app --reload
    # or: python -m src.api
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse

from src.config import OUTPUT_DIR, WAREHOUSE_PATH

app = FastAPI(
    title="Operational Data API",
    description=(
        "Indexing, retrieval and visualisation service for the Operational "
        "Data Pipeline warehouse (DuckDB gold star schema)."
    ),
    version="1.0.0",
)


def _warehouse_path() -> Path:
    return Path(os.environ.get("OPS_WAREHOUSE_PATH", WAREHOUSE_PATH))


def _connect() -> duckdb.DuckDBPyConnection:
    path = _warehouse_path()
    if not path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Warehouse not found at {path}. Run the pipeline first.",
        )
    return duckdb.connect(str(path), read_only=True)


def _rows(con: duckdb.DuckDBPyConnection, sql: str, params: list) -> list[dict]:
    cur = con.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

@app.get("/health")
def health() -> dict:
    con = _connect()
    try:
        count = con.execute("SELECT count(*) FROM gold.fact_production").fetchone()[0]
    finally:
        con.close()
    return {"status": "ok", "warehouse": str(_warehouse_path()), "modules_indexed": count}


# ---------------------------------------------------------------------------
# Module index / retrieval
# ---------------------------------------------------------------------------

_MODULE_SELECT = """
SELECT f.module_id,
       f.serial_number,
       m.module_type,
       m.production_line,
       f.shift,
       f.operator_id,
       CAST(f.produced_at AS VARCHAR) AS produced_at,
       CAST(d.date AS VARCHAR)       AS production_date,
       f.test_count,
       f.failed_test_count,
       f.defect_count,
       f.critical_defect_count,
       def.defect_type  AS primary_defect_type,
       def.severity     AS primary_defect_severity,
       f.first_pass_yield
FROM gold.fact_production f
JOIN gold.dim_module m  ON m.module_key = f.module_key
JOIN gold.dim_date   d  ON d.date_key   = f.date_key
LEFT JOIN gold.dim_defect def ON def.defect_key = f.defect_key
"""


@app.get("/api/modules")
def list_modules(
    module_type: Optional[str] = None,
    production_line: Optional[str] = None,
    shift: Optional[str] = None,
    passed: Optional[bool] = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict:
    clauses, params = [], []
    if module_type:
        clauses.append("m.module_type = ?")
        params.append(module_type)
    if production_line:
        clauses.append("m.production_line = ?")
        params.append(production_line)
    if shift:
        clauses.append("f.shift = ?")
        params.append(shift)
    if passed is not None:
        clauses.append("f.first_pass_yield = ?")
        params.append(passed)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""

    con = _connect()
    try:
        total = con.execute(
            "SELECT count(*) FROM gold.fact_production f "
            "JOIN gold.dim_module m ON m.module_key = f.module_key" + where,
            params,
        ).fetchone()[0]
        items = _rows(
            con,
            _MODULE_SELECT + where + " ORDER BY f.produced_at, f.module_id LIMIT ? OFFSET ?",
            params + [limit, offset],
        )
    finally:
        con.close()
    return {"total": total, "limit": limit, "offset": offset, "items": items}


@app.get("/api/modules/{module_id}")
def get_module(module_id: str) -> dict:
    con = _connect()
    try:
        rows = _rows(con, _MODULE_SELECT + " WHERE f.module_id = ?", [module_id])
    finally:
        con.close()
    if not rows:
        raise HTTPException(status_code=404, detail=f"Module {module_id} not found")
    return rows[0]


# ---------------------------------------------------------------------------
# Production reporting
# ---------------------------------------------------------------------------

@app.get("/api/production/summary")
def production_summary() -> dict:
    con = _connect()
    try:
        row = con.execute(
            """
            SELECT count(*)                                        AS modules_produced,
                   sum(test_count)                                 AS tests_run,
                   sum(failed_test_count)                          AS tests_failed,
                   sum(defect_count)                               AS defects_recorded,
                   sum(critical_defect_count)                      AS critical_defects,
                   round(100.0 * avg(CAST(first_pass_yield AS INT)), 2)
                                                                   AS first_pass_yield_pct,
                   CAST(min(produced_at) AS VARCHAR)               AS first_production_at,
                   CAST(max(produced_at) AS VARCHAR)               AS last_production_at
            FROM gold.fact_production
            """
        ).fetchone()
        cols = [d[0] for d in con.description]
    finally:
        con.close()
    return dict(zip(cols, row))


@app.get("/api/production/yield")
def production_yield(
    group_by: str = Query("production_line", pattern="^(production_line|module_type|shift)$"),
) -> dict:
    con = _connect()
    try:
        rows = _rows(
            con,
            f"""
            SELECT m.{group_by} AS group_value,
                   count(*) AS modules,
                   sum(f.test_count) AS tests_run,
                   round(100.0 * avg(CAST(f.first_pass_yield AS INT)), 2)
                       AS first_pass_yield_pct
            FROM gold.fact_production f
            JOIN gold.dim_module m ON m.module_key = f.module_key
            GROUP BY m.{group_by}
            ORDER BY first_pass_yield_pct DESC
            """
            if group_by != "shift"
            else """
            SELECT f.shift AS group_value,
                   count(*) AS modules,
                   sum(f.test_count) AS tests_run,
                   round(100.0 * avg(CAST(f.first_pass_yield AS INT)), 2)
                       AS first_pass_yield_pct
            FROM gold.fact_production f
            GROUP BY f.shift
            ORDER BY first_pass_yield_pct DESC
            """,
            [],
        )
    finally:
        con.close()
    return {"group_by": group_by, "groups": rows}


@app.get("/api/defects/pareto")
def defect_pareto() -> dict:
    con = _connect()
    try:
        rows = _rows(
            con,
            """
            SELECT defect_type,
                   severity,
                   count(*) AS occurrences,
                   round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct_of_defects
            FROM staging.defects
            GROUP BY defect_type, severity
            ORDER BY occurrences DESC
            """,
            [],
        )
        total = con.execute("SELECT count(*) FROM staging.defects").fetchone()[0]
    finally:
        con.close()
    return {"total_defects": total, "pareto": rows}


# ---------------------------------------------------------------------------
# Visualisation
# ---------------------------------------------------------------------------

@app.get("/outputs/{filename}")
def output_file(filename: str):
    path = (OUTPUT_DIR / filename).resolve()
    if path.parent != OUTPUT_DIR.resolve() or not path.is_file():
        raise HTTPException(status_code=404, detail="Output not found")
    return FileResponse(path)


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    summary = production_summary()
    yield_rows = production_yield(group_by="production_line")["groups"]
    pareto_rows = defect_pareto()["pareto"][:8]

    def _table(headers: list[str], rows: list[list]) -> str:
        head = "".join(f"<th>{h}</th>" for h in headers)
        body = "".join(
            "<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows
        )
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"

    yield_table = _table(
        ["Production line", "Modules", "Tests run", "First-pass yield %"],
        [[r["group_value"], r["modules"], r["tests_run"], r["first_pass_yield_pct"]] for r in yield_rows],
    )
    pareto_table = _table(
        ["Defect type", "Severity", "Occurrences", "% of defects"],
        [[r["defect_type"], r["severity"], r["occurrences"], r["pct_of_defects"]] for r in pareto_rows],
    )
    chart = (
        '<img src="/outputs/production_summary.png" alt="Production summary chart" '
        'style="max-width:100%">'
        if (OUTPUT_DIR / "production_summary.png").exists()
        else "<p><em>Run the pipeline report step to generate charts.</em></p>"
    )
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Operational Data Dashboard</title>
<style>body{{font-family:sans-serif;margin:2rem;color:#1c2733}}
table{{border-collapse:collapse;margin:1rem 0}}td,th{{border:1px solid #c9d6e2;padding:.35rem .7rem}}
th{{background:#0b2a4a;color:#fff}}</style></head>
<body>
<h1>Operational Data Dashboard</h1>
<p>Live view over the pipeline warehouse (gold star schema).</p>
<h2>Production summary</h2>
<p>Modules produced: <strong>{summary['modules_produced']}</strong> &middot;
Tests run: <strong>{summary['tests_run']}</strong> &middot;
First-pass yield: <strong>{summary['first_pass_yield_pct']}%</strong> &middot;
Defects recorded: <strong>{summary['defects_recorded']}</strong>
(critical: {summary['critical_defects']})</p>
{chart}
<h2>First-pass yield by production line</h2>
{yield_table}
<h2>Top defects (Pareto)</h2>
{pareto_table}
<p>Data served by the Operational Data API &mdash; see <a href="/docs">/docs</a>
for the indexing and retrieval endpoints.</p>
</body></html>"""


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8000)
