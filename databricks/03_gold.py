# Databricks notebook source
# MAGIC %md
# MAGIC # 03 &middot; Gold — star schema, aggregates and anomaly detection
# MAGIC
# MAGIC Builds dimensions with deterministic surrogate keys, two fact tables at
# MAGIC declared grains, three aggregates, and the 3-sigma statistical process
# MAGIC control that finds equipment drift. Every table asserts its own grain
# MAGIC and fails the task if it is violated.
# MAGIC
# MAGIC Task 3 of the Workflow. `depends_on: [silver]`.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from common.spark import LH, get_spark, new_run_id
from gold import run_gold

spark = get_spark("fab-gold")

try:
    RUN_ID = dbutils.jobs.taskValues.get(                          # noqa: F821
        taskKey="silver", key="run_id", debugValue=new_run_id())
except Exception:
    RUN_ID = new_run_id()

run_gold(spark, RUN_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Maintenance
# MAGIC `OPTIMIZE` compacts small files; `ZORDER` co-locates rows so Delta's
# MAGIC per-file min/max statistics become selective enough to skip whole files.
# MAGIC
# MAGIC On Unity Catalog managed tables Databricks also runs **predictive
# MAGIC optimization** automatically, so this is belt-and-braces here — but
# MAGIC knowing *why* it is usually unnecessary on UC is a better answer than
# MAGIC running it blindly.

# COMMAND ----------

for layer, table, zorder in [
    ("silver", "telemetry", "tool_id, lot_id"),
    ("silver", "wafer_step", "tool_id, lot_id"),
    ("gold", "fact_wafer_yield", "lot_id"),
]:
    if LH.exists(spark, layer, table):
        try:
            spark.sql(f"OPTIMIZE {LH.sql_ref(layer, table)} ZORDER BY ({zorder})")
            print(f"  optimized {layer}.{table}")
        except Exception as exc:
            print(f"  skipped {layer}.{table}: {type(exc).__name__}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The finding
# MAGIC The pipeline was never told which tool was faulty. This is what it found.

# COMMAND ----------

display(spark.sql(f"""
    SELECT tool_id, sensor_name,
           count(*)                      AS anomaly_days,
           round(max(abs(shift_sigma)),1) AS max_shift_sigma,
           min(run_date)                  AS first_seen
    FROM   {CATALOG}.gold.anomaly_tool_sensor_daily
    WHERE  is_anomaly
    GROUP  BY tool_id, sensor_name
    ORDER  BY anomaly_days DESC
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT process_date,
           round(avg_chamber_pressure_mtorr, 1) AS pressure_mtorr,
           round(avg_downstream_yield_pct, 2)   AS yield_pct,
           round(out_of_spec_rate * 100, 1)     AS out_of_spec_pct,
           wafers_processed
    FROM   {CATALOG}.gold.agg_tool_daily
    WHERE  tool_id = 'ETCH_03'
    ORDER  BY process_date
"""))
