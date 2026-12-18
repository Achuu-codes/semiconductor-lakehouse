"""
=============================================================================
 PIPELINE ORCHESTRATOR
=============================================================================
 Runs Bronze -> Silver -> Gold -> maintenance -> report, in order, with one
 run_id threaded through every task so the whole run is traceable in
 _control/pipeline_runs.

 WHY A PLAIN PYTHON DRIVER AND NOT AIRFLOW?
 ------------------------------------------
 Because the dependencies here are linear and the whole run takes two
 minutes. Adding a scheduler would add infrastructure without adding
 capability. What matters is that the STRUCTURE maps one-to-one onto a real
 orchestrator, and it does:

     this file                  Databricks Workflows        Azure Data Factory
     ------------------------   -------------------------   ------------------
     run_bronze()               Task 1 (notebook)           Copy activity
     run_silver()               Task 2, depends_on=[1]      Databricks activity
     run_gold()                 Task 3, depends_on=[2]      Databricks activity
     run_id                     job_run_id                  pipeline run ID
     task_run() audit rows      job run history             activity runs
     watermarks table           job state / Auto Loader     watermark in SQL DB
     --full-refresh             job parameter               pipeline parameter
     raise on DQ failure        task failure -> alert       failure dependency

 Say that mapping out loud in the interview. It turns "I ran a script" into
 "I built a pipeline and I know what production would add".

 USAGE
   python src/run_pipeline.py                       # incremental run
   python src/run_pipeline.py --full-refresh        # reprocess everything
   python src/run_pipeline.py --layers silver,gold  # rerun part of it
   python src/run_pipeline.py --skip-maintenance
=============================================================================
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F

from common.spark import CFG, LH, get_spark, new_run_id


def optimize_tables(spark) -> None:
    """DELTA MAINTENANCE -- the part beginners forget, and the part that
    decides whether the lakehouse is still usable in six months.

    THE SMALL FILE PROBLEM
      Every micro-batch writes new Parquet files. After a thousand runs a
      table is a million tiny files. Every query then pays a per-file cost
      (open, read footer, close) that dwarfs the actual scan. OPTIMIZE
      rewrites them into ~1 GB files (bin-packing).

    Z-ORDERING
      Parquet stores min/max statistics per file. If rows for one tool are
      scattered across every file, no file can be skipped and a filter on
      tool_id reads everything. ZORDER physically co-locates rows with
      similar values so the min/max stats become selective and Delta skips
      whole files. Choose Z-ORDER columns by what people FILTER on -- and
      only high-cardinality ones, because low-cardinality columns belong in
      partitionBy instead.

    PARTITION vs Z-ORDER, the one-liner:
      partition by what you filter on with LOW cardinality (a date),
      Z-ORDER by what you filter on with HIGH cardinality (a tool or lot id).

    VACUUM
      Deletes data files no longer referenced by the transaction log, after a
      retention window (default 7 days). The window exists because time
      travel and in-flight readers still need those files. VACUUM with a
      zero-hour retention is how people destroy their own time travel; do not
      do it to look fast in a demo.
    """
    jobs = [
        ("silver", "telemetry", "tool_id, lot_id"),
        ("silver", "wafer_step", "tool_id, lot_id"),
        ("silver", "wafer_yield", "lot_id"),
        ("gold", "fact_wafer_yield", "lot_id"),
        ("gold", "fact_wafer_step", "tool_id"),
    ]
    for layer, table, zorder in jobs:
        if not LH.exists(spark, layer, table):
            continue
        t0 = time.time()
        spark.sql(f"OPTIMIZE {LH.sql_ref(layer, table)} ZORDER BY ({zorder})")
        print(f"    [ok ] OPTIMIZE {layer}.{table:<22} {time.time()-t0:6.1f}s  "
              f"zorder=({zorder})")


def report(spark, run_id: str) -> None:
    print("\n" + "=" * 78)
    print("  RUN REPORT")
    print("=" * 78)

    runs = LH.read(spark, "_control", "pipeline_runs").where(F.col("run_id") == run_id)
    agg = runs.agg(F.sum("duration_sec").alias("secs"),
                   F.sum("rows_out").alias("out"),
                   F.sum("rows_quarantined").alias("q"),
                   F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed")
                   ).collect()[0]
    print(f"  run_id={run_id}  tasks={runs.count()}  failed={agg['failed']}  "
          f"wall={agg['secs']:.0f}s  rows_written={agg['out'] or 0:,}  "
          f"quarantined={agg['q'] or 0:,}")

    print("\n  -- Data quality results (this run) " + "-" * 40)
    dq = LH.read(spark, "_control", "dq_results").where(F.col("run_id") == run_id)
    dq.select("layer", "table_name", "check_name", "status",
              F.round("observed_value", 5).alias("observed"), "detail") \
      .orderBy(F.col("status").desc(), "layer", "table_name").show(60, truncate=70)

    print("  -- Quarantine breakdown by reason " + "-" * 41)
    frames = [df.select(F.lit(name).alias("table"),
                        F.explode("_dq_errors").alias("reason"))
              for name, df in LH.quarantine_tables(spark)]
    if frames:
        q = frames[0]
        for f in frames[1:]:
            q = q.unionByName(f)
        q.groupBy("table", "reason").count().orderBy(F.col("count").desc()).show(30, False)

    print("  -- THE FINDING " + "-" * 60)
    anom = LH.read(spark, "gold", "anomaly_tool_sensor_daily")
    anom.where("is_anomaly").groupBy("tool_id", "sensor_name") \
        .agg(F.count("*").alias("anomaly_days"),
             F.round(F.max("shift_sigma"), 1).alias("max_shift_sigma"),
             F.round(F.avg("breach_rate") * 100, 1).alias("avg_breach_pct"),
             F.min("run_date").alias("first_seen")) \
        .orderBy(F.col("anomaly_days").desc()).show(10, False)

    tool = LH.read(spark, "gold", "agg_tool_daily")
    impact = tool.where("tool_id = 'ETCH_03'").withColumn(
        "period", F.when(F.col("process_date") < "2026-11-18", "before drift")
                   .otherwise("after drift")) \
        .groupBy("period").agg(
            F.round(F.avg("avg_chamber_pressure_mtorr"), 1).alias("avg_pressure_mtorr"),
            F.round(F.avg("avg_downstream_yield_pct"), 2).alias("avg_yield_pct"),
            F.round(F.avg("out_of_spec_rate") * 100, 1).alias("out_of_spec_pct"),
            F.sum("wafers_processed").alias("wafers"))
    impact.orderBy(F.col("period").desc()).show(truncate=False)
    print("=" * 78)


def main() -> int:
    ap = argparse.ArgumentParser(description="Semiconductor manufacturing lakehouse")
    ap.add_argument("--layers", default="bronze,silver,gold")
    ap.add_argument("--full-refresh", action="store_true")
    ap.add_argument("--skip-maintenance", action="store_true")
    ap.add_argument("--skip-report", action="store_true")
    args = ap.parse_args()

    layers = [x.strip() for x in args.layers.split(",") if x.strip()]
    run_id = new_run_id()
    t0 = time.time()

    print("=" * 78)
    print(f"  SEMICONDUCTOR MANUFACTURING LAKEHOUSE   run_id={run_id}")
    print(f"  layers={layers}  full_refresh={args.full_refresh}")
    print(f"  storage={LH.mode}" + (f"  catalog={LH.catalog}" if LH.is_uc else ""))
    print("=" * 78)

    spark = get_spark(f"fab-lakehouse-{run_id}")
    try:
        LH.ensure_namespaces(spark)     # no-op locally; creates schemas on UC
        if "bronze" in layers:
            from bronze import run_bronze
            run_bronze(spark, run_id, full_refresh=args.full_refresh)
        if "silver" in layers:
            from silver import run_silver
            run_silver(spark, run_id)
        if "gold" in layers:
            from gold import run_gold
            run_gold(spark, run_id)
        if not args.skip_maintenance:
            print("\n  MAINTENANCE  (compaction + data skipping)")
            optimize_tables(spark)
        if not args.skip_report:
            report(spark, run_id)
        print(f"\n  TOTAL WALL CLOCK: {time.time() - t0:.1f}s\n")
        return 0
    except Exception as exc:                        # noqa: BLE001
        print(f"\n  PIPELINE FAILED: {type(exc).__name__}: {exc}\n")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
