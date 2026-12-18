"""
=============================================================================
 SILVER LAYER  --  cleaned, conformed, validated, deduplicated, queryable
=============================================================================
 SILVER IN ONE SENTENCE
 ----------------------
 Silver is the first layer a human or a downstream team is allowed to trust:
 one row per real-world thing, correctly typed, keys conformed, bad rows
 quarantined with a reason, and safe to re-run.

 WHAT CHANGES BETWEEN BRONZE AND SILVER
 --------------------------------------
   typing          strings -> timestamp / double / int, with bad casts caught
   key conformance ' etch_03 ', 'ETCH_03', 'Etch_03'  ->  'ETCH_03'
   deduplication   deterministic, keyed, with a tie-break column
   validation      every row passes a named expectation or is quarantined
   enrichment      derived columns (duration, event_date, out-of-spec flag)
   grain           declared explicitly, one row per <key>, and enforced

 THE WRITE STRATEGY, AND WHY IT DIFFERS PER TABLE
 ------------------------------------------------
 This is the engineering decision an interviewer is most likely to push on,
 so the answer is written out per table:

   silver.wafer_step   -> MERGE on (wafer_id, step_seq)
        Records can be corrected and resent by MES, and the table is small
        enough (680k) that a merge is cheap. MERGE gives us upsert semantics
        and exact idempotency.

   silver.telemetry    -> partition overwrite via replaceWhere
        2.2M+ immutable sensor events. A MERGE here would have to join the
        whole target against the whole source -- expensive and pointless,
        because an event is never corrected, only re-sent. replaceWhere
        atomically replaces exactly the date partitions in this batch, so a
        re-run produces the identical table. Same idempotency, a fraction of
        the cost. Choosing MERGE here would be the wrong answer.

   silver.wafer_yield  -> MERGE on wafer_id
        Yield rows arrive LATE (a wafer tested on day 3 can land in the day 9
        file). Append would duplicate; partition overwrite would delete rows
        in a partition we are not fully reloading. MERGE is the only correct
        option.

   silver.dim_equipment -> SCD Type 2
        A dimension whose attributes change and whose history matters.
        See _build_scd2() for the full pattern.

 THE RULE: the write strategy follows the data's behaviour, not your habit.
=============================================================================
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.spark import (CFG, LH, is_empty, log_dq, read_watermark, task_run,
                          write_watermark)
from quality.checks import (Expectation, apply_expectations, clean_key, dedupe,
                            duplicate_count, null_rates, parse_ts, reconcile,
                            referential_orphans, tag_quarantine)


def _bronze(spark, t: str) -> DataFrame:
    return LH.read(spark, "bronze", t)


def _quarantine(spark, bad: DataFrame, table: str, run_id: str) -> int:
    """Persist rejected rows with full context. mergeSchema because different
    batches reject for different reasons and may carry different columns after
    schema drift."""
    if is_empty(bad):
        return 0
    out = tag_quarantine(bad, run_id, f"silver.{table}")
    n = out.count()
    LH.save(out, "silver/_quarantine", table, "append",
            options={"mergeSchema": "true"})
    return n


def _merge(spark, df: DataFrame, table: str, keys: list[str],
           partition_by: str | None = None) -> None:
    """Upsert. First run creates the table; later runs MERGE.

    The ON clause uses ONLY the business key. If you add non-key columns to
    it, unchanged rows look like new rows and the table grows forever."""
    from delta.tables import DeltaTable
    if not LH.exists(spark, "silver", table):
        LH.save(df, "silver", table, "overwrite", partition_by=partition_by,
                options={"overwriteSchema": "true"})
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (LH.delta(spark, "silver", table).alias("t")
     .merge(df.alias("s"), cond)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())


def _replace_where(spark, df: DataFrame, table: str, part_col: str) -> None:
    """Atomic partition replacement -- idempotent append for immutable facts.

    We compute the exact date range in this batch and tell Delta to replace
    only those partitions. Delta validates that every row we write actually
    falls inside the predicate, so a bug cannot smuggle rows into partitions
    we did not intend to touch."""
    bounds = df.agg(F.min(part_col).alias("lo"), F.max(part_col).alias("hi")).collect()[0]
    if bounds["lo"] is None:
        return
    pred = f"{part_col} >= '{bounds['lo']}' AND {part_col} <= '{bounds['hi']}'"
    if LH.exists(spark, "silver", table):
        # NOTE: Delta rejects overwriteSchema together with replaceWhere --
        # a partial overwrite is not allowed to redefine the whole table.
        opts = {"replaceWhere": pred}
    else:
        opts = {"overwriteSchema": "true"}
    LH.save(df, "silver", table, "overwrite", partition_by=part_col, options=opts)


# ===========================================================================
# 1. WAFER-STEP  (the production spine: one row per wafer per process step)
# ===========================================================================
def build_wafer_step(spark, run_id: str, stats: dict) -> None:
    src = _bronze(spark, "mes_lots")
    rows_in = src.count()
    stats["rows_in"] = rows_in

    # --- type + conform --------------------------------------------------
    df = (src
          .withColumn("lot_id", clean_key("lot_id"))
          .withColumn("wafer_id", clean_key("wafer_id"))
          .withColumn("tool_id", clean_key("tool_id"))          # fixes ' etch_03 '
          .withColumn("product_id", clean_key("product_id"))
          .withColumn("step_seq", F.col("step_seq").cast("int"))
          .withColumn("start_time", parse_ts("start_time"))     # 2 formats
          .withColumn("end_time", parse_ts("end_time"))
          )

    # --- deduplicate ------------------------------------------------------
    # Grain: one row per (wafer_id, step_seq). MES re-sends on API retries.
    # Tie-break on _ingest_ts descending = last write wins, deterministically.
    dupes = duplicate_count(df, ["wafer_id", "step_seq"])
    df = dedupe(df, ["wafer_id", "step_seq"], order_by="_ingest_ts")

    # --- derive -----------------------------------------------------------
    df = (df
          .withColumn("run_duration_min",
                      (F.col("end_time").cast("long") - F.col("start_time").cast("long")) / 60.0)
          .withColumn("process_date", F.to_date("start_time"))
          )

    # --- validate ---------------------------------------------------------
    exp = [
        Expectation("NULL_WAFER_ID", F.col("wafer_id").isNotNull()),
        Expectation("NULL_LOT_ID", F.col("lot_id").isNotNull()),
        Expectation("NULL_TOOL_ID", F.col("tool_id").isNotNull()),
        Expectation("UNPARSEABLE_START_TIME", F.col("start_time").isNotNull()),
        Expectation("UNPARSEABLE_END_TIME", F.col("end_time").isNotNull()),
        Expectation("END_BEFORE_START", F.col("end_time") > F.col("start_time")),
        Expectation("IMPLAUSIBLE_DURATION", F.col("run_duration_min").between(0.5, 600)),
        Expectation("BAD_STEP_SEQ", F.col("step_seq").between(10, 60)),
    ]
    good, bad = apply_expectations(df, exp)

    keep = ["lot_id", "wafer_id", "product_id", "step_seq", "process_step", "tool_id",
            "chamber_id", "recipe_id", "start_time", "end_time", "run_duration_min",
            "operator_id", "lot_status", "process_date", "_source_file", "_run_id"]
    good = good.select(*[c for c in keep if c in good.columns])

    n_bad = _quarantine(spark, bad, "wafer_step", run_id)
    n_good = good.count()
    _merge(spark, good, "wafer_step", ["wafer_id", "step_seq"], partition_by="process_date")

    stats["rows_out"], stats["rows_quarantined"] = n_good, n_bad
    ok, msg = reconcile(rows_in, n_good, n_bad, dupes)
    log_dq(spark, run_id, "silver", "wafer_step", "RECONCILIATION",
           "PASS" if ok else "FAIL", float(rows_in - n_good - n_bad - dupes), 0.0, msg)
    for col, rate in null_rates(good, ["tool_id", "product_id", "start_time"]).items():
        log_dq(spark, run_id, "silver", "wafer_step", f"NULL_RATE:{col}",
               "PASS" if rate <= CFG["quality"]["max_null_rate_warn"] else "WARN",
               rate, CFG["quality"]["max_null_rate_warn"])


# ===========================================================================
# 2. TELEMETRY  (high-volume immutable sensor events)
# ===========================================================================
def build_telemetry(spark, run_id: str, stats: dict) -> None:
    src = _bronze(spark, "telemetry")
    rows_in = src.count()
    stats["rows_in"] = rows_in

    df = (src
          .withColumn("tool_id", clean_key("tool_id"))
          .withColumn("lot_id", clean_key("lot_id"))
          .withColumn("sensor_name", F.lower(F.trim(F.col("sensor_name"))))
          .withColumn("event_time", parse_ts("event_time"))
          # cast is safe: a non-numeric string becomes NULL (ansi off) and is
          # then caught by the NULL_SENSOR_VALUE expectation below.
          .withColumn("sensor_value", F.col("sensor_value").cast("double"))
          .withColumn("event_date", F.to_date("event_time"))
          )

    # Grain: one reading per (event_time, tool, chamber, lot, sensor).
    # The historian replays batches after network blips -> real duplicates.
    dupes = duplicate_count(df, ["event_time", "tool_id", "chamber_id", "lot_id", "sensor_name"])
    df = dedupe(df, ["event_time", "tool_id", "chamber_id", "lot_id", "sensor_name"],
                order_by="_ingest_ts")

    # --- physical limits, driven by config, joined in --------------------
    # Broadcast join: the limits table is 5 rows. Broadcasting ships it to
    # every executor and turns a shuffle-heavy join into a map-side lookup.
    # Without the hint Spark would likely broadcast anyway (it is far under
    # autoBroadcastJoinThreshold) but stating it makes the intent explicit
    # and protects against the threshold being lowered later.
    limits = spark.createDataFrame(
        [(k, float(v[0]), float(v[1])) for k, v in CFG["sensor_limits"].items()],
        "sensor_name string, limit_low double, limit_high double")
    df = df.join(F.broadcast(limits), on="sensor_name", how="left")

    exp = [
        Expectation("NULL_SENSOR_VALUE", F.col("sensor_value").isNotNull()),
        Expectation("SENTINEL_MINUS_999", F.col("sensor_value") != -999.0),
        Expectation("UNPARSEABLE_EVENT_TIME", F.col("event_time").isNotNull()),
        Expectation("UNKNOWN_SENSOR", F.col("limit_low").isNotNull()),
        Expectation("OUT_OF_PHYSICAL_RANGE",
                    F.col("sensor_value").between(F.col("limit_low"), F.col("limit_high"))),
        Expectation("NULL_TOOL_ID", F.col("tool_id").isNotNull()),
    ]
    good, bad = apply_expectations(df, exp)

    # --- referential integrity: telemetry must belong to a known lot ------
    # Left anti join against the production spine finds the 'ghost lot' rows.
    wafer_step = LH.read(spark, "silver", "wafer_step")
    lots = wafer_step.select("lot_id").distinct()
    orphans = referential_orphans(good, lots, "lot_id", "lot_id") \
        .withColumn("_dq_errors", F.array(F.lit("ORPHAN_LOT_ID")))
    n_orphans = orphans.count()
    # left_semi keeps rows that HAVE a match, without adding parent columns
    # and without any risk of fan-out. It is the exact complement of the
    # left_anti used above, so good + orphans = everything we started with.
    good = good.join(F.broadcast(lots), on="lot_id", how="left_semi")

    keep = ["event_time", "event_date", "tool_id", "chamber_id", "recipe_id", "lot_id",
            "sensor_name", "sensor_value", "unit", "_source_file", "_run_id"]
    good = good.select(*[c for c in keep if c in good.columns])

    n_bad = _quarantine(spark, bad, "telemetry", run_id)
    n_bad += _quarantine(spark, orphans.drop("limit_low", "limit_high"),
                         "telemetry", run_id)
    n_good = good.count()
    _replace_where(spark, good, "telemetry", "event_date")

    stats["rows_out"], stats["rows_quarantined"] = n_good, n_bad
    ok, msg = reconcile(rows_in, n_good, n_bad, dupes)
    log_dq(spark, run_id, "silver", "telemetry", "RECONCILIATION",
           "PASS" if ok else "FAIL", float(rows_in - n_good - n_bad - dupes), 0.0, msg)
    log_dq(spark, run_id, "silver", "telemetry", "ORPHAN_LOT_ID", "WARN",
           float(n_orphans), 0.0, f"{n_orphans} telemetry rows reference an unknown lot_id")

    qrate = n_bad / rows_in if rows_in else 0.0
    log_dq(spark, run_id, "silver", "telemetry", "QUARANTINE_RATE",
           "PASS" if qrate <= CFG["quality"]["max_quarantine_rate_fail"] else "FAIL",
           qrate, CFG["quality"]["max_quarantine_rate_fail"])


# ===========================================================================
# 3. TELEMETRY RUN STATS  (aggregate 2.2M events -> one row per run+sensor)
# ===========================================================================
def build_telemetry_run_stats(spark, run_id: str, stats: dict) -> None:
    """WHY AGGREGATE AT ALL?
    Gold needs 'how did this tool behave during this run', not 2.2M raw
    points. Aggregating once in Silver means every downstream consumer reads
    ~70k rows instead of 2.2M. This is the single biggest performance lever
    in the whole pipeline, and it costs one groupBy.

    WHY PIVOT HERE AND NOT IN GOLD?
    pivot() needs the distinct sensor list. If you do not pass it explicitly
    Spark runs an extra job just to discover the values. We pass it from
    config -- deterministic, one job, and a new sensor cannot silently widen
    the table and break a BI report."""
    tel = LH.read(spark, "silver", "telemetry")
    stats["rows_in"] = tel.count()

    sensors = list(CFG["sensor_limits"].keys())
    long = (tel.groupBy("lot_id", "tool_id", "chamber_id", "recipe_id",
                        F.col("event_date").alias("run_date"), "sensor_name")
            .agg(F.count("*").alias("n"),
                 F.avg("sensor_value").alias("mean"),
                 F.stddev_samp("sensor_value").alias("sd"),
                 F.min("sensor_value").alias("min"),
                 F.max("sensor_value").alias("max")))

    wide = (long.groupBy("lot_id", "tool_id", "chamber_id", "recipe_id", "run_date")
            .pivot("sensor_name", sensors)      # explicit values: one job, stable schema
            .agg(F.first("mean").alias("mean"),
                 F.first("sd").alias("sd"),
                 F.first("max").alias("max")))
    # pivot produces 'chamber_pressure_mtorr_mean' style names already.
    wide = wide.withColumn("_run_id", F.lit(run_id))

    n = wide.count()
    _replace_where(spark, wide, "telemetry_run_stats", "run_date")
    stats["rows_out"] = n


# ===========================================================================
# 4. INSPECTION / METROLOGY
# ===========================================================================
def build_inspection(spark, run_id: str, stats: dict) -> None:
    src = _bronze(spark, "inspection")
    rows_in = src.count()
    stats["rows_in"] = rows_in

    df = (src
          .withColumn("wafer_id", clean_key("wafer_id"))
          .withColumn("lot_id", clean_key("lot_id"))
          .withColumn("source_tool_id", clean_key("source_tool_id"))
          .withColumn("measured_value", F.col("measured_value").cast("double"))
          .withColumn("spec_low", F.col("spec_low").cast("double"))
          .withColumn("spec_high", F.col("spec_high").cast("double"))
          .withColumn("inspection_time", parse_ts("inspection_time"))
          .withColumn("inspection_date", F.to_date("inspection_time"))
          )
    dupes = duplicate_count(df, ["inspection_id"])
    df = dedupe(df, ["inspection_id"], order_by="_ingest_ts")

    # Derived business flag. Note this is NOT a quality rule: a measurement
    # outside spec is a real, valuable process event, not bad data. Confusing
    # "out of spec" with "invalid" is a classic domain mistake -- quarantining
    # these would delete exactly the signal the fab cares about.
    df = df.withColumn(
        "is_out_of_spec",
        (F.col("measured_value") < F.col("spec_low")) |
        (F.col("measured_value") > F.col("spec_high")))

    exp = [
        Expectation("NULL_INSPECTION_ID", F.col("inspection_id").isNotNull()),
        Expectation("NULL_MEASURED_VALUE", F.col("measured_value").isNotNull()),
        Expectation("UNPARSEABLE_INSPECTION_TIME", F.col("inspection_time").isNotNull()),
        Expectation("SPEC_LIMITS_INVERTED", F.col("spec_low") < F.col("spec_high")),
    ]
    good, bad = apply_expectations(df, exp)
    keep = ["inspection_id", "wafer_id", "lot_id", "process_step", "inspection_type",
            "measured_value", "unit", "spec_low", "spec_high", "is_out_of_spec",
            "inspection_time", "inspection_date", "inspection_tool_id",
            "source_tool_id", "_source_file", "_run_id"]
    good = good.select(*[c for c in keep if c in good.columns])

    n_bad = _quarantine(spark, bad, "inspection", run_id)
    n_good = good.count()
    _merge(spark, good, "inspection", ["inspection_id"], partition_by="inspection_date")

    stats["rows_out"], stats["rows_quarantined"] = n_good, n_bad
    ok, msg = reconcile(rows_in, n_good, n_bad, dupes)
    log_dq(spark, run_id, "silver", "inspection", "RECONCILIATION",
           "PASS" if ok else "FAIL", float(rows_in - n_good - n_bad - dupes), 0.0, msg)


# ===========================================================================
# 5. WAFER YIELD  (late-arriving -> MERGE is mandatory)
# ===========================================================================
def build_wafer_yield(spark, run_id: str, stats: dict) -> None:
    src = _bronze(spark, "wafer_yield")
    rows_in = src.count()
    stats["rows_in"] = rows_in

    df = (src
          .withColumn("wafer_id", clean_key("wafer_id"))
          .withColumn("lot_id", clean_key("lot_id"))
          .withColumn("product_id", clean_key("product_id"))
          .withColumn("total_die", F.col("total_die").cast("int"))
          .withColumn("good_die", F.col("good_die").cast("int"))
          .withColumn("yield_pct", F.col("yield_pct").cast("double"))
          .withColumn("test_time", parse_ts("test_time"))
          .withColumn("test_date", F.to_date("test_time"))
          )
    # fab_shift / test_program_rev only exist from day 15 (schema drift).
    # They arrive as NULL for older rows -- which is correct and expected.
    for c in ("fab_shift", "test_program_rev"):
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))

    dupes = duplicate_count(df, ["wafer_id"])
    df = dedupe(df, ["wafer_id"], order_by="_ingest_ts")

    exp = [
        Expectation("NULL_WAFER_ID", F.col("wafer_id").isNotNull()),
        Expectation("YIELD_OUT_OF_BOUNDS", F.col("yield_pct").between(0, 100)),
        Expectation("NEGATIVE_GOOD_DIE", F.col("good_die") >= 0),
        Expectation("GOOD_DIE_EXCEEDS_TOTAL", F.col("good_die") <= F.col("total_die")),
        Expectation("NULL_TOTAL_DIE", F.col("total_die").isNotNull()),
        Expectation("UNPARSEABLE_TEST_TIME", F.col("test_time").isNotNull()),
    ]
    good, bad = apply_expectations(df, exp)
    keep = ["wafer_id", "lot_id", "product_id", "test_time", "test_date", "total_die",
            "good_die", "yield_pct", "bin_param_fail", "bin_open_short", "test_tool_id",
            "fab_shift", "test_program_rev", "_source_file", "_run_id"]
    good = good.select(*[c for c in keep if c in good.columns])

    n_bad = _quarantine(spark, bad, "wafer_yield", run_id)
    n_good = good.count()
    _merge(spark, good, "wafer_yield", ["wafer_id"], partition_by="test_date")

    stats["rows_out"], stats["rows_quarantined"] = n_good, n_bad
    ok, msg = reconcile(rows_in, n_good, n_bad, dupes)
    log_dq(spark, run_id, "silver", "wafer_yield", "RECONCILIATION",
           "PASS" if ok else "FAIL", float(rows_in - n_good - n_bad - dupes), 0.0, msg)


# ===========================================================================
# 6. SCD TYPE 2 EQUIPMENT DIMENSION
# ===========================================================================
def build_dim_equipment_scd2(spark, run_id: str, stats: dict) -> None:
    """SLOWLY CHANGING DIMENSION, TYPE 2 -- the canonical interview question.

    Type 0: never changes.           Type 1: overwrite, history lost.
    Type 2: new row per change, with valid_from / valid_to / is_current.
    Type 3: keep a 'previous value' column only.

    WHY TYPE 2 HERE?
    ETCH_03 moves from area 'ETCH' to 'ETCH_B' partway through the month. If
    we overwrite (Type 1), every historic wafer suddenly looks like it was
    processed in ETCH_B, and a yield-by-area report silently rewrites the
    past. Type 2 lets a fact row join to the dimension version that was
    current AT THE TIME OF THE EVENT.

    THE IDEMPOTENCY TRAP I HIT (tell this story -- it is a real bug I fixed)
    -----------------------------------------------------------------------
    MERGE-based SCD2 is NOT naturally idempotent. My first version replayed
    every snapshot on every run. On the second run it re-applied the OLD v1
    snapshot against a table whose current row was already v2, decided
    "the attributes differ, so this is a change", closed the live row with a
    valid_to in the past and inserted a duplicate. The dimension grew 13 ->
    15 rows and the grain check in Gold failed -- which is exactly what that
    check is for.

    Two correct fixes:
      (a) Guard with a watermark so each snapshot is applied EXACTLY ONCE.
          That is what the code below does, and it is what you would do when
          snapshots stream in and the dimension is large.
      (b) Rebuild the whole dimension deterministically from the full
          snapshot archive using window functions. Simpler and idempotent by
          construction; correct when the archive is complete and the
          dimension is small.
    The general lesson: "incremental" and "idempotent" are not the same
    property, and MERGE only gives you the first one for free.

    THE MERGE TRICK (worth memorising)
    Delta's MERGE can only take ONE action per matched target row, but an
    SCD2 change needs TWO: close the old row AND insert a new one. The
    standard solution is to union the source with itself:
      * one copy with merge_key = business key  -> matches, closes old row
      * one copy with merge_key = NULL          -> never matches, inserts new
    """
    src = (_bronze(spark, "equipment_master")
           .withColumn("tool_id", clean_key("tool_id"))
           .withColumn("chamber_count", F.col("chamber_count").cast("int"))
           .withColumn("install_date", F.to_date("install_date")))
    stats["rows_in"] = src.count()

    TRACKED = ["tool_type", "vendor", "fab_id", "area", "chamber_count", "status"]

    snapshots = [r["_snapshot"] for r in
                 src.select("_snapshot").distinct().orderBy("_snapshot").collect()]

    # IDEMPOTENCY GUARD: only apply snapshots we have never applied before.
    # Snapshot ids sort chronologically (v1 < v2 < ...), so a string compare
    # is enough here; with real dates you would compare dates.
    applied = read_watermark(spark, "silver.dim_equipment")
    if applied and LH.exists(spark, "silver", "dim_equipment"):
        snapshots = [s_ for s_ in snapshots if s_ > applied]
    if not snapshots:
        stats["rows_out"] = LH.read(spark, "silver", "dim_equipment").count()
        return

    for snap in snapshots:
        snap_date = src.where(F.col("_snapshot") == snap) \
                       .agg(F.min("_ingest_date")).collect()[0][0]
        batch = (src.where(F.col("_snapshot") == snap)
                 .select("tool_id", *TRACKED, "install_date")
                 .withColumn("valid_from", F.to_date(F.lit(snap_date)))
                 .withColumn("valid_to", F.lit(None).cast("date"))
                 .withColumn("is_current", F.lit(True))
                 .withColumn("_run_id", F.lit(run_id)))

        if not LH.exists(spark, "silver", "dim_equipment"):
            LH.save(batch, "silver", "dim_equipment", "overwrite",
                    options={"overwriteSchema": "true"})
            continue

        tgt = LH.delta(spark, "silver", "dim_equipment")
        current = tgt.toDF().where("is_current")
        changed_cond = " OR ".join(
            [f"NOT (s.{c} <=> t.{c})" for c in TRACKED])   # <=> is null-safe equals

        # rows whose tracked attributes actually differ from the current version
        changed = (batch.alias("s")
                   .join(current.alias("t"), "tool_id")
                   .where(changed_cond)
                   .select("s.*"))

        staged = (changed.withColumn("_merge_key", F.lit(None).cast("string"))   # force INSERT
                  .unionByName(batch.withColumn("_merge_key", F.col("tool_id")))) # match->close

        (tgt.alias("t")
         .merge(staged.alias("s"),
                "t.tool_id = s._merge_key AND t.is_current = true")
         .whenMatchedUpdate(
             condition=changed_cond,
             set={"is_current": F.lit(False),
                  "valid_to": F.col("s.valid_from")})
         .whenNotMatchedInsert(values={
             **{c: F.col(f"s.{c}") for c in ["tool_id", *TRACKED, "install_date"]},
             "valid_from": F.col("s.valid_from"),
             "valid_to": F.lit(None).cast("date"),
             "is_current": F.lit(True),
             "_run_id": F.col("s._run_id")})
         .execute())

    write_watermark(spark, "silver.dim_equipment", snapshots[-1])
    stats["rows_out"] = LH.read(spark, "silver", "dim_equipment").count()


def build_dim_product(spark, run_id: str, stats: dict) -> None:
    """Type 1 on purpose: product attributes (die per wafer, target yield)
    are reference data corrected in place, and nobody asks 'what did we
    think die_per_wafer was last Tuesday'. Not every dimension needs SCD2 --
    say that out loud in an interview, it shows judgement."""
    df = (_bronze(spark, "product_master")
          .withColumn("product_id", clean_key("product_id"))
          .withColumn("tech_node_nm", F.col("tech_node_nm").cast("int"))
          .withColumn("die_per_wafer", F.col("die_per_wafer").cast("int"))
          .withColumn("target_yield_pct", F.col("target_yield_pct").cast("double"))
          .select("product_id", "product_name", "tech_node_nm",
                  "die_per_wafer", "target_yield_pct"))
    df = dedupe(df, ["product_id"])
    stats["rows_in"] = stats["rows_out"] = df.count()
    LH.save(df, "silver", "dim_product", "overwrite",
            options={"overwriteSchema": "true"})


# ===========================================================================
def run_silver(spark, run_id: str) -> None:
    print("\n  SILVER  (typed, conformed, deduplicated, validated, quarantined)")
    for name, fn in [
        ("wafer_step", build_wafer_step),
        ("dim_equipment_scd2", build_dim_equipment_scd2),
        ("dim_product", build_dim_product),
        ("telemetry", build_telemetry),
        ("telemetry_run_stats", build_telemetry_run_stats),
        ("inspection", build_inspection),
        ("wafer_yield", build_wafer_yield),
    ]:
        with task_run(spark, run_id, "silver", name) as st:
            fn(spark, run_id, st)
