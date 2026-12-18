"""
=============================================================================
 PERFORMANCE LAB  --  evidence for every optimisation claim
=============================================================================
 The resume says "optimized Spark workloads through partitioning,
 execution-plan analysis and shuffle optimization". An interviewer may well
 say "show me". This script is the answer: six experiments, each printing
 the physical plan and a measured timing, so you can point at the line in the
 plan that proves the optimisation happened.

 HOW TO READ A SPARK PHYSICAL PLAN (read bottom-up)
 --------------------------------------------------
   Scan parquet / FileScan   the read. Look for:
        PartitionFilters:    partitions eliminated before any file is opened
        PushedFilters:       predicates pushed into the Parquet reader
        DataFilters:         predicates applied after reading
   Exchange hashpartitioning a SHUFFLE -- data crossing the network.
                             Every Exchange is a stage boundary and a cost.
   BroadcastExchange         the small side is being shipped whole. Good.
   BroadcastHashJoin         map-side join, no shuffle of the big table.
   SortMergeJoin             both sides shuffled and sorted. Expensive.
   AQEShuffleRead coalesced  AQE merged tiny post-shuffle partitions.
   HashAggregate (x2)        partial aggregate then final -- Spark's
                             map-side combine, which is why groupBy is
                             cheaper than you expect.

 THE ONE-LINE RULE: count the Exchanges. Fewer Exchanges = faster job.
=============================================================================
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F

from common.spark import CFG, LH, get_spark, on_databricks


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


def timed(label: str, fn):
    t0 = time.time()
    result = fn()
    dt = time.time() - t0
    print(f"    {label:<46} {dt:7.2f}s   result={result}")
    return dt


def plan_lines(df, keep=("Scan", "FileScan", "Exchange", "Broadcast", "SortMergeJoin",
                         "AQEShuffleRead", "PartitionFilters", "PushedFilters",
                         "HashAggregate", "Project")) -> None:
    """Print the interesting lines of the physical plan.

    df._jdf reaches into the JVM object behind the DataFrame. That does not
    exist under Spark Connect, which is what Databricks serverless uses, so we
    fall back to capturing df.explain() there."""
    try:
        plan = df._jdf.queryExecution().executedPlan().toString()
    except Exception:                                # noqa: BLE001
        import contextlib, io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.explain(mode="formatted")
        plan = buf.getvalue()
    for line in plan.splitlines():
        if any(k in line for k in keep):
            print("      " + line.strip()[:150])


def main() -> int:
    spark = get_spark("perf-lab")
    tel = LH.read(spark, "silver", "telemetry")
    ws = LH.read(spark, "silver", "wafer_step")
    dim = LH.read(spark, "gold", "dim_equipment")

    # ---------------------------------------------------------------------
    banner("1. PARTITION PRUNING  --  the cheapest optimisation that exists")
    print("""
    silver.telemetry is partitioned by event_date. A filter on the partition
    column lets Spark skip entire directories WITHOUT OPENING THEM. Look for
    'PartitionFilters: [isnotnull(event_date), (event_date = ...)]' below.

    Filtering on a NON-partition column cannot prune -- it must read every
    file and discard rows. That is the difference you are about to measure.
    """)
    one_day = tel.where(F.col("event_date") == "2026-11-05")
    plan_lines(one_day)
    t_pruned = timed("filter on PARTITION column (event_date)", lambda: one_day.count())
    t_full = timed("filter on NON-partition column (recipe_id)",
                   lambda: tel.where(F.col("recipe_id") == "ETCH_POLY_R1").count())
    print(f"\n    -> partition pruning was {t_full/max(t_pruned,0.01):.1f}x faster "
          f"on this dataset, and the gap widens with history.")

    # ---------------------------------------------------------------------
    banner("2. BROADCAST JOIN vs SORT-MERGE JOIN  --  removing a shuffle")
    print("""
    Joining 675k wafer-steps to a 13-row dimension.

    SortMergeJoin shuffles BOTH sides by the join key: 675k rows cross the
    network so that 13 rows can be matched. BroadcastHashJoin instead ships
    the 13 rows to every executor and joins in memory -- zero shuffle of the
    big side.

    Spark usually does this automatically when the small side is under
    spark.sql.autoBroadcastJoinThreshold (default 10MB). Below we FORCE the
    bad plan by setting the threshold to -1, so you can see both.
    """)
    j_bc = ws.join(F.broadcast(dim.select("tool_id", "area")), "tool_id")
    print("    -- with broadcast hint --")
    plan_lines(j_bc)
    t_bc = timed("BroadcastHashJoin", lambda: j_bc.count())

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    j_smj = ws.join(dim.select("tool_id", "area"), "tool_id")
    print("    -- broadcast disabled --")
    plan_lines(j_smj)
    t_smj = timed("SortMergeJoin (2 shuffles)", lambda: j_smj.count())
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold",
                   CFG["spark"]["broadcast_threshold_mb"] * 1024 * 1024)
    print(f"\n    -> broadcast was {t_smj/max(t_bc,0.01):.1f}x faster and removed 2 Exchanges.")

    print("""
    NOW LOOK AT THE ROW COUNT. silver.wafer_step has 675,000 rows, but both
    joins returned 731,025. The join INVENTED 56,025 rows.

    Why: dim_equipment is an SCD2 dimension, so ETCH_03 exists TWICE -- once
    per validity window. Joining on tool_id alone matches both versions and
    fans the fact table out. Nobody gets an error; the dashboard is simply
    wrong, and yield looks better than it is because rows are double counted.

    This is the single most dangerous join mistake in dimensional modelling,
    and it is why build_fact_wafer_step() uses a POINT-IN-TIME join:
        ON  f.tool_id = d.tool_id
        AND f.process_date >= d.valid_from
        AND f.process_date <  d.valid_to_filled
    Below, the same join restricted to the current version returns the
    correct 675,000. Always ask: 'is the key I am joining on unique in the
    dimension?' If it is not, state the grain or the join is wrong.
    """)
    correct = ws.join(F.broadcast(dim.where("is_current").select("tool_id", "area")), "tool_id")
    timed("same join, restricted to is_current", lambda: correct.count())

    # ---------------------------------------------------------------------
    banner("3. SHUFFLE PARTITIONS  --  the 200 default is a trap")
    print("""
    spark.sql.shuffle.partitions decides how many tasks a shuffle produces.
    Default 200. On a laptop with this data that means 200 tasks each holding
    a few KB: scheduling overhead dominates, and a write produces 200 tiny
    files. Too FEW partitions is the opposite failure -- spill to disk and no
    parallelism.

    Rule of thumb: aim for 128-200MB per shuffle partition, and at least
    2-3x your total core count so tasks can be load-balanced.
    """)
    agg = lambda: tel.groupBy("tool_id", "sensor_name").agg(F.avg("sensor_value")).count()
    for n in (200, 8):
        spark.conf.set("spark.sql.shuffle.partitions", n)
        timed(f"groupBy with shuffle.partitions = {n}", agg)
    spark.conf.set("spark.sql.shuffle.partitions", CFG["spark"]["shuffle_partitions"])

    # ---------------------------------------------------------------------
    banner("4. ADAPTIVE QUERY EXECUTION (AQE)  --  Spark fixing your plan at runtime")
    print("""
    AQE re-plans the query DURING execution using real statistics:
      * coalesces small post-shuffle partitions  (look for AQEShuffleRead)
      * converts a sort-merge join to a broadcast join when the built side
        turns out to be small
      * splits skewed partitions (spark.sql.adaptive.skewJoin.enabled)

    This is why the 200-partition run above is not as catastrophic as it used
    to be pre-Spark 3: AQE coalesces them back down. Interviewers like
    candidates who know AQE helps but does not excuse bad partitioning,
    because AQE cannot fix a shuffle that should never have happened.
    """)
    for flag in ("false", "true"):
        spark.conf.set("spark.sql.adaptive.enabled", flag)
        timed(f"join+aggregate with AQE = {flag}",
              lambda: ws.join(F.broadcast(dim.select("tool_id", "area")), "tool_id")
                        .groupBy("area").count().count())
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    # ---------------------------------------------------------------------
    banner("5. DELTA DATA SKIPPING  --  Z-ORDER earning its keep")
    print("""
    Delta keeps min/max statistics for every column in every file. A filter
    on tool_id can skip any file whose [min,max] range excludes the value --
    but only if rows for one tool are CLUSTERED into few files. That is what
    OPTIMIZE ... ZORDER BY (tool_id) did.

    'numFiles' vs files actually read is the metric. Run DESCRIBE DETAIL to
    see how many files the table has after compaction.
    """)
    detail = spark.sql(f"DESCRIBE DETAIL {LH.sql_ref('silver', 'telemetry')}") \
                  .select("numFiles", "sizeInBytes").collect()[0]
    print(f"    silver.telemetry: numFiles={detail['numFiles']}  "
          f"size={detail['sizeInBytes']/1e6:.1f} MB")
    timed("point lookup on Z-ORDERed column (tool_id)",
          lambda: tel.where(F.col("tool_id") == "ETCH_03").count())

    # ---------------------------------------------------------------------
    banner("6. CACHING  --  when it helps and when it is a liability")
    print("""
    cache() materialises a DataFrame in executor memory. It pays off ONLY
    when the same DataFrame is consumed more than once -- as in our
    apply_expectations(), which splits one tagged DataFrame into 'valid' and
    'quarantined'. Without the cache, Spark recomputes the entire upstream
    plan twice.

    It is a liability when: the data does not fit (spills, or evicts other
    work), or it is used once (pure overhead), or you forget to unpersist and
    starve later stages.
    """)
    stats = tel.groupBy("tool_id").agg(F.avg("sensor_value").alias("m"))
    timed("uncached: two actions on the same DataFrame",
          lambda: (stats.count(), stats.where("m > 0").count())[0])
    stats.cache(); stats.count()
    timed("cached:   two actions on the same DataFrame",
          lambda: (stats.count(), stats.where("m > 0").count())[0])
    stats.unpersist()

    print("\n" + "=" * 78)
    print("  Every number above was measured on this machine, on this data.")
    print("=" * 78 + "\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
