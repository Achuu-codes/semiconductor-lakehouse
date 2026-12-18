"""
=============================================================================
 GOLD LAYER  --  dimensional model + business aggregates
=============================================================================
 GOLD IN ONE SENTENCE
 --------------------
 Gold is shaped for the question, not for the source: a star schema plus
 pre-computed aggregates that a BI tool or an analyst can query without
 knowing anything about MES, historians or quarantine tables.

 WHY A STAR SCHEMA AND NOT "just query Silver"?
 ----------------------------------------------
   * Silver is normalised around SOURCE entities. Gold is organised around
     BUSINESS PROCESSES (a wafer being tested, a tool running a recipe).
   * A star schema gives BI tools a predictable join path: every query is
     fact -> dimension, one hop, no chains. Power BI and Spark SQL both
     optimise this shape well (star-schema detection, broadcast of dims).
   * Pre-aggregation moves cost from every dashboard refresh to one nightly
     run. agg_tool_daily turns a 2.2M-row scan into a 700-row scan.

 THE THREE THINGS INTERVIEWERS PROBE IN A GOLD LAYER
 ---------------------------------------------------
 1. SURROGATE KEYS. We hash the business key + valid_from into a BIGINT.
    NOT monotonically_increasing_id(): that is assigned by partition index,
    so it changes on every rebuild and silently repoints every fact row at
    the wrong dimension. A deterministic hash rebuilds to the same value
    forever, which is what makes a full refresh safe.

 2. GRAIN. Every fact table has ONE declared grain, written in a comment and
    enforced by a uniqueness check. "What is the grain of this table?" is the
    single most common data-modelling question, and "one row per wafer per
    process step" is the kind of answer that ends the line of questioning.

 3. POINT-IN-TIME DIMENSION JOINS. A fact must join to the version of the
    dimension that was current WHEN THE EVENT HAPPENED, not the version
    current today. See _join_scd2_point_in_time(). Getting this wrong is how
    reports silently rewrite history.
=============================================================================
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.spark import CFG, LH, log_dq, task_run

FAR_FUTURE = "9999-12-31"


def _silver(spark, t: str) -> DataFrame:
    return LH.read(spark, "silver", t)


def _write(df: DataFrame, table: str, partition_by: str | None = None) -> int:
    """Gold is rebuilt by full overwrite.

    WHY OVERWRITE AND NOT MERGE?  Gold is derived -- it holds no information
    that is not reconstructible from Silver. Rebuilding is simpler, has no
    merge-key bugs, and is fast because Silver is already small and clean.
    You switch to incremental Gold only when the rebuild stops fitting in
    the batch window; doing it earlier is premature optimisation, and saying
    so is a better answer than pretending everything must be incremental."""
    n = df.count()
    LH.save(df, "gold", table, "overwrite", partition_by=partition_by,
            options={"overwriteSchema": "true"})
    return n


def _surrogate(*cols: str):
    """Deterministic 64-bit surrogate key from the natural key columns."""
    return F.xxhash64(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"),
                                                     F.lit("~")) for c in cols]))


def _assert_grain(spark, df: DataFrame, keys: list[str], table: str,
                  run_id: str) -> None:
    """Enforce the declared grain. A fact table that silently duplicates is
    the number-one cause of 'the dashboard double-counts' tickets, and it is
    almost always caused by a join to a dimension whose key is not unique."""
    total = df.count()
    distinct = df.select(*keys).distinct().count()
    ok = total == distinct
    log_dq(spark, run_id, "gold", table, "GRAIN_UNIQUENESS",
           "PASS" if ok else "FAIL", float(total - distinct), 0.0,
           f"grain={keys} rows={total:,} distinct={distinct:,}")
    if not ok:
        raise ValueError(f"{table}: grain {keys} violated, {total-distinct:,} duplicate rows")


# ===========================================================================
# DIMENSIONS
# ===========================================================================
def build_dim_date(spark, run_id: str, stats: dict) -> None:
    """A date dimension is dull and non-negotiable. It lets BI users slice by
    week / month / weekday without writing date functions, and it guarantees
    that a day with zero production still appears on the chart as a gap
    rather than silently disappearing."""
    bounds = (_silver(spark, "wafer_step")
              .agg(F.min("process_date").alias("lo"), F.max("process_date").alias("hi"))
              .collect()[0])
    df = (spark.sql(f"SELECT explode(sequence(to_date('{bounds['lo']}'), "
                    f"to_date('{bounds['hi']}'), interval 1 day)) AS date_day")
          .withColumn("date_key", F.date_format("date_day", "yyyyMMdd").cast("int"))
          .withColumn("year", F.year("date_day"))
          .withColumn("month", F.month("date_day"))
          .withColumn("day_of_month", F.dayofmonth("date_day"))
          .withColumn("week_of_year", F.weekofyear("date_day"))
          .withColumn("day_name", F.date_format("date_day", "EEEE"))
          .withColumn("is_weekend", F.dayofweek("date_day").isin(1, 7)))
    stats["rows_out"] = _write(df, "dim_date")


def build_dim_equipment(spark, run_id: str, stats: dict) -> None:
    """Carries the full SCD2 history into Gold with a surrogate key per
    VERSION. The natural key (tool_id) stays as a column so users can still
    group by tool across all versions."""
    src = _silver(spark, "dim_equipment")
    stats["rows_in"] = src.count()
    df = (src
          .withColumn("equipment_key", _surrogate("tool_id", "valid_from"))
          .withColumn("valid_to_filled",
                      F.coalesce(F.col("valid_to"), F.to_date(F.lit(FAR_FUTURE))))
          .select("equipment_key", "tool_id", "tool_type", "vendor", "fab_id",
                  "area", "chamber_count", "status", "install_date",
                  "valid_from", "valid_to", "valid_to_filled", "is_current"))
    _assert_grain(spark, df, ["equipment_key"], "dim_equipment", run_id)
    stats["rows_out"] = _write(df, "dim_equipment")


def build_dim_product(spark, run_id: str, stats: dict) -> None:
    src = _silver(spark, "dim_product")
    df = src.withColumn("product_key", _surrogate("product_id")).select(
        "product_key", "product_id", "product_name", "tech_node_nm",
        "die_per_wafer", "target_yield_pct")
    _assert_grain(spark, df, ["product_key"], "dim_product", run_id)
    stats["rows_in"] = stats["rows_out"] = _write(df, "dim_product")


# ===========================================================================
# POINT-IN-TIME SCD2 JOIN
# ===========================================================================
def _join_scd2_point_in_time(fact: DataFrame, dim: DataFrame,
                             business_key: str, event_date_col: str) -> DataFrame:
    """Attach the dimension VERSION that was in force on the event date.

        fact.tool_id = dim.tool_id
        AND fact.process_date >= dim.valid_from
        AND fact.process_date <  dim.valid_to_filled

    Two things to say about this in an interview:

    * It is a RANGE join, and range joins are expensive -- Spark cannot hash
      an inequality, so without help it degrades to a broadcast nested loop
      or, worse, a cartesian product. Here the dimension is 13 rows, so we
      broadcast it and the nested loop runs entirely in memory on each
      executor. If the dimension were large you would instead add a 'range
      join hint' (Databricks) or bucket the validity windows by month.

    * The boundary must be half-open: >= valid_from AND < valid_to. If you
      write <= valid_to, a fact on the changeover date matches BOTH versions
      and your fact table doubles. That is the classic SCD2 duplication bug.
    """
    d = dim.select(
        F.col(business_key).alias("_bk"),
        F.col("equipment_key"), F.col("valid_from"), F.col("valid_to_filled"))
    return (fact.join(F.broadcast(d),
                      (F.col(business_key) == F.col("_bk")) &
                      (F.col(event_date_col) >= F.col("valid_from")) &
                      (F.col(event_date_col) < F.col("valid_to_filled")),
                      "left")
            .drop("_bk", "valid_from", "valid_to_filled"))


# ===========================================================================
# FACTS
# ===========================================================================
def build_fact_wafer_step(spark, run_id: str, stats: dict) -> None:
    """GRAIN: one row per wafer per process step."""
    ws = _silver(spark, "wafer_step")
    stats["rows_in"] = ws.count()
    dim_eq = LH.read(spark, "gold", "dim_equipment")
    dim_pr = LH.read(spark, "gold", "dim_product")

    df = _join_scd2_point_in_time(ws, dim_eq, "tool_id", "process_date")
    df = (df.join(F.broadcast(dim_pr.select("product_key", "product_id")),
                  on="product_id", how="left")
          .withColumn("date_key", F.date_format("process_date", "yyyyMMdd").cast("int"))
          .select("wafer_id", "lot_id", "step_seq", "process_step", "equipment_key",
                  "product_key", "date_key", "process_date", "tool_id", "chamber_id",
                  "recipe_id", "start_time", "end_time", "run_duration_min"))
    _assert_grain(spark, df, ["wafer_id", "step_seq"], "fact_wafer_step", run_id)
    stats["rows_out"] = _write(df, "fact_wafer_step", partition_by="process_date")


def build_fact_wafer_yield(spark, run_id: str, stats: dict) -> None:
    """GRAIN: one row per wafer (end-of-line electrical test result)."""
    wy = _silver(spark, "wafer_yield")
    stats["rows_in"] = wy.count()
    dim_pr = LH.read(spark, "gold", "dim_product")

    df = (wy.join(F.broadcast(dim_pr.select("product_key", "product_id",
                                            "target_yield_pct")),
                  on="product_id", how="left")
          .withColumn("date_key", F.date_format("test_date", "yyyyMMdd").cast("int"))
          .withColumn("yield_vs_target_pp", F.col("yield_pct") - F.col("target_yield_pct"))
          .withColumn("is_below_target", F.col("yield_pct") < F.col("target_yield_pct"))
          .select("wafer_id", "lot_id", "product_key", "product_id", "date_key",
                  "test_date", "test_time", "total_die", "good_die", "yield_pct",
                  "target_yield_pct", "yield_vs_target_pp", "is_below_target",
                  "bin_param_fail", "bin_open_short", "test_tool_id", "fab_shift"))
    _assert_grain(spark, df, ["wafer_id"], "fact_wafer_yield", run_id)
    stats["rows_out"] = _write(df, "fact_wafer_yield", partition_by="test_date")


# ===========================================================================
# AGGREGATES
# ===========================================================================
def build_agg_tool_daily(spark, run_id: str, stats: dict) -> None:
    """One row per tool per day: throughput, sensor behaviour, and the yield
    of the wafers that tool touched. This single table answers the fab's
    actual question -- 'which tool is costing me yield?'

    THE JOIN THAT MATTERS: wafer_step -> wafer_yield is many-to-one on
    wafer_id. Every wafer passes six tools, so a wafer's yield is counted
    once per tool. That is intentional (it is an attribution metric, not a
    sum) but it MUST be stated, otherwise summing good_die across this table
    overstates production 6x. Facts at mixed grain are the most common
    modelling error in a Gold layer -- so we only expose AVERAGES here, never
    additive totals of die."""
    ws = _silver(spark, "wafer_step")
    wy = _silver(spark, "wafer_yield").select("wafer_id", "yield_pct")
    rs = _silver(spark, "telemetry_run_stats")
    insp = _silver(spark, "inspection").select("wafer_id", "source_tool_id",
                                               "inspection_date", "is_out_of_spec")
    stats["rows_in"] = ws.count()

    tool_yield = (ws.select("wafer_id", "tool_id", "process_date", "lot_id", "step_seq")
                  .join(wy, on="wafer_id", how="left")
                  .groupBy("tool_id", "process_date")
                  .agg(F.countDistinct("lot_id").alias("lots_processed"),
                       F.countDistinct("wafer_id").alias("wafers_processed"),
                       F.count("*").alias("wafer_steps"),
                       F.avg("yield_pct").alias("avg_downstream_yield_pct"),
                       F.expr("percentile_approx(yield_pct, 0.5)").alias("median_downstream_yield_pct")))

    sensor = (rs.groupBy("tool_id", F.col("run_date").alias("process_date"))
              .agg(F.avg("chamber_pressure_mtorr_mean").alias("avg_chamber_pressure_mtorr"),
                   F.avg("rf_power_w_mean").alias("avg_rf_power_w"),
                   F.avg("gas_flow_sccm_mean").alias("avg_gas_flow_sccm"),
                   F.avg("chamber_temp_c_mean").alias("avg_chamber_temp_c"),
                   F.avg("chamber_pressure_mtorr_sd").alias("avg_pressure_sd")))

    oos = (insp.groupBy(F.col("source_tool_id").alias("tool_id"),
                        F.col("inspection_date").alias("process_date"))
           .agg(F.count("*").alias("inspections"),
                F.sum(F.col("is_out_of_spec").cast("int")).alias("out_of_spec_count")))

    df = (tool_yield
          .join(sensor, ["tool_id", "process_date"], "left")
          .join(oos, ["tool_id", "process_date"], "left")
          .withColumn("out_of_spec_rate",
                      F.when(F.col("inspections") > 0,
                             F.col("out_of_spec_count") / F.col("inspections")).otherwise(F.lit(None)))
          .withColumn("date_key", F.date_format("process_date", "yyyyMMdd").cast("int")))
    _assert_grain(spark, df, ["tool_id", "process_date"], "agg_tool_daily", run_id)
    stats["rows_out"] = _write(df, "agg_tool_daily")


def build_agg_yield_product_daily(spark, run_id: str, stats: dict) -> None:
    """GRAIN: one row per product per test day. Fully additive -- safe to sum."""
    f = LH.read(spark, "gold", "fact_wafer_yield")
    stats["rows_in"] = f.count()
    df = (f.groupBy("product_id", "test_date")
          .agg(F.count("*").alias("wafers_tested"),
               F.sum("total_die").alias("total_die"),
               F.sum("good_die").alias("good_die"),
               F.avg("yield_pct").alias("avg_yield_pct"),
               F.min("yield_pct").alias("min_yield_pct"),
               F.max("yield_pct").alias("max_yield_pct"),
               F.stddev_samp("yield_pct").alias("sd_yield_pct"),
               F.sum(F.col("is_below_target").cast("int")).alias("wafers_below_target"))
          # Recompute the rate from the sums rather than averaging the
          # per-wafer percentages. Averaging an average is wrong whenever the
          # denominators differ -- a classic analytics trap.
          .withColumn("lot_weighted_yield_pct", F.col("good_die") / F.col("total_die") * 100)
          .withColumn("date_key", F.date_format("test_date", "yyyyMMdd").cast("int")))
    _assert_grain(spark, df, ["product_id", "test_date"], "agg_yield_product_daily", run_id)
    stats["rows_out"] = _write(df, "agg_yield_product_daily")


def build_anomaly_tool_sensor_daily(spark, run_id: str, stats: dict) -> None:
    """STATISTICAL PROCESS CONTROL, the fab's native language.

    HOW THIS WORKS
      1. Baseline: for each tool+sensor, take the first N days and compute the
         mean and standard deviation OF THE PER-RUN MEANS.
      2. Control limits: baseline_mean +/- k * baseline_sd  (k = 3, Shewhart).
      3. Score every run. A run outside the limits is "out of control".
      4. A DAY is anomalous only if a sustained FRACTION of that day's runs
         breach -- not a single point.

    THE BUG I HAD TO FIX, AND WHY IT MATTERS (tell this story in interviews)
    -----------------------------------------------------------------------
    Version 1 computed the control limits from DAILY means. It flagged six
    healthy tools with z-scores above 20. The cause is statistical, not a
    coding error: the standard error of a daily average is sigma/sqrt(n), and
    with thousands of readings a day that denominator collapses. The limits
    became so tight that a 0.5% wobble looked like a 20-sigma event.

    The fix has two parts:
      * Put the control limits on RUN-level means, which is the natural unit
        of process variation -- one run is one chamber doing one recipe once.
      * Require a sustained breach RATE (>5% of the day's runs), so one odd
        run does not raise a ticket. This is the same idea as the Western
        Electric rules used on real control charts.
    False positives went from six tools to effectively zero, and the real
    excursion still screams at ~11 sigma.

    WHY BASELINE FROM A FIXED EARLY WINDOW, not all data?
    If the drift is inside the baseline it inflates sigma and hides itself --
    the detector learns the fault as normal.

    WHY NOT AN ML MODEL?
    The fab already trusts control charts, the signal is a mean shift (which
    3-sigma catches perfectly), and a model would add training, drift and
    explainability problems for no gain. Choosing the simpler method, and
    being able to say why, is worth more than bolting on a classifier.
    """
    rs = _silver(spark, "telemetry_run_stats")
    stats["rows_in"] = rs.count()
    sensors = list(CFG["sensor_limits"].keys())
    k = float(CFG["spc"]["sigma_threshold"])
    baseline_days = int(CFG["spc"]["baseline_days"])
    min_rate = float(CFG["spc"].get("min_breach_rate", 0.05))

    # unpivot the wide run-stats table back to long form: one row per run per
    # sensor. stack() is Spark's UNPIVOT -- cheap, no shuffle, no join.
    stack_expr = ", ".join([f"'{s}', `{s}_mean`" for s in sensors])
    runs = (rs.selectExpr("tool_id", "run_date", "lot_id", "chamber_id", "recipe_id",
                          f"stack({len(sensors)}, {stack_expr}) as (sensor_name, run_mean)")
            .where("run_mean IS NOT NULL"))

    start_date = runs.agg(F.min("run_date")).collect()[0][0]
    cutoff = F.date_add(F.lit(start_date), baseline_days)

    baseline = (runs.where(F.col("run_date") < cutoff)
                .groupBy("tool_id", "sensor_name")
                .agg(F.avg("run_mean").alias("baseline_mean"),
                     F.stddev_samp("run_mean").alias("baseline_sd"),
                     F.count("*").alias("baseline_runs")))

    scored = (runs.join(F.broadcast(baseline), ["tool_id", "sensor_name"], "left")
              .withColumn("z_score",
                          F.when(F.col("baseline_sd") > 0,
                                 (F.col("run_mean") - F.col("baseline_mean")) / F.col("baseline_sd")))
              .withColumn("out_of_control", F.abs(F.col("z_score")) > k))

    df = (scored.groupBy("tool_id", "sensor_name", "run_date")
          .agg(F.count("*").alias("runs"),
               F.avg("run_mean").alias("daily_mean"),
               F.sum(F.col("out_of_control").cast("int")).alias("runs_out_of_control"),
               F.max(F.abs(F.col("z_score"))).alias("max_abs_z"),
               F.first("baseline_mean").alias("baseline_mean"),
               F.first("baseline_sd").alias("baseline_sd"))
          .withColumn("breach_rate", F.col("runs_out_of_control") / F.col("runs"))
          .withColumn("ucl", F.col("baseline_mean") + k * F.col("baseline_sd"))
          .withColumn("lcl", F.col("baseline_mean") - k * F.col("baseline_sd"))
          .withColumn("shift_sigma",
                      F.when(F.col("baseline_sd") > 0,
                             (F.col("daily_mean") - F.col("baseline_mean")) / F.col("baseline_sd")))
          .withColumn("in_baseline_window", F.col("run_date") < cutoff)
          .withColumn("is_anomaly",
                      (F.col("breach_rate") > min_rate) & (~F.col("in_baseline_window")))
          .withColumn("date_key", F.date_format("run_date", "yyyyMMdd").cast("int")))

    _assert_grain(spark, df, ["tool_id", "sensor_name", "run_date"],
                  "anomaly_tool_sensor_daily", run_id)
    n_anom = df.where("is_anomaly").count()
    log_dq(spark, run_id, "gold", "anomaly_tool_sensor_daily", "ANOMALY_DAYS_FLAGGED",
           "PASS", float(n_anom), 0.0, f"{n_anom} tool/sensor/day combinations breached SPC limits")
    stats["rows_out"] = _write(df, "anomaly_tool_sensor_daily")


# ===========================================================================
def run_gold(spark, run_id: str) -> None:
    print("\n  GOLD  (star schema + business aggregates)")
    for name, fn in [
        ("dim_date", build_dim_date),
        ("dim_equipment", build_dim_equipment),
        ("dim_product", build_dim_product),
        ("fact_wafer_step", build_fact_wafer_step),
        ("fact_wafer_yield", build_fact_wafer_yield),
        ("agg_tool_daily", build_agg_tool_daily),
        ("agg_yield_product_daily", build_agg_yield_product_daily),
        ("anomaly_tool_sensor_daily", build_anomaly_tool_sensor_daily),
    ]:
        with task_run(spark, run_id, "gold", name) as st:
            fn(spark, run_id, st)
