"""Run the analytics SQL against the Gold layer.

Registers every Delta table as a temp view, then executes the statements in
sql/analytics_queries.sql. Usage:
    python src/query.py          # all queries
    python src/query.py 4 7      # just Q4 and Q7
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common.spark import LH, get_spark  # noqa: E402

VIEWS = {
    "gold": ["dim_date", "dim_equipment", "dim_product", "fact_wafer_step",
             "fact_wafer_yield", "agg_tool_daily", "agg_yield_product_daily",
             "anomaly_tool_sensor_daily"],
    "silver": ["wafer_step", "telemetry", "telemetry_run_stats", "inspection",
               "wafer_yield"],
    "_control": ["pipeline_runs", "dq_results", "watermarks"],
}


def main() -> int:
    wanted = {int(a) for a in sys.argv[1:] if a.isdigit()}
    spark = get_spark("fab-analytics")
    for layer, tables in VIEWS.items():
        for t in tables:
            if LH.exists(spark, layer, t):
                name = t if layer != "silver" else f"silver_{t}"
                LH.read(spark, layer, t).createOrReplaceTempView(name)
    # silver tables also get their plain name when there is no clash
    for t in ("telemetry", "telemetry_run_stats", "inspection"):
        if LH.exists(spark, "silver", t):
            LH.read(spark, "silver", t).createOrReplaceTempView(t)

    sql_file = Path(__file__).resolve().parents[1] / "sql" / "analytics_queries.sql"
    raw = sql_file.read_text()

    # Titles come from the comments, so grab them BEFORE stripping comments.
    titles = re.findall(r"--\s+(Q\d+\.[^\n]*)", raw)

    # Strip every comment line FIRST, then split on ';'.
    # (Splitting first was a bug: a prose semicolon inside a comment -- as in
    #  "Know the difference; interviewers ask" -- cut a statement in half and
    #  produced a ParseException. Comments must never reach the splitter.)
    body = "\n".join(l for l in raw.splitlines() if not l.strip().startswith("--"))
    statements = [s_.strip() for s_ in body.split(";") if s_.strip()]

    n = 0
    for stmt in statements:
        n += 1
        if wanted and n not in wanted:
            continue
        title = titles[n - 1] if n <= len(titles) else f"Query {n}"
        print(f"\n{'='*78}\n  {title}\n{'='*78}")
        try:
            spark.sql(stmt).show(25, truncate=60)
        except Exception as exc:                     # noqa: BLE001
            print(f"  QUERY {n} FAILED: {type(exc).__name__}: {str(exc)[:400]}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
