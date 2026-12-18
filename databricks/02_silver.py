# Databricks notebook source
# MAGIC %md
# MAGIC # 02 &middot; Silver — clean, conform, validate, quarantine
# MAGIC
# MAGIC Types every column, conforms keys, deduplicates on a declared grain,
# MAGIC evaluates named expectations in one pass, and writes failing rows to the
# MAGIC quarantine schema with the rules they broke.
# MAGIC
# MAGIC Task 2 of the Workflow. `depends_on: [bronze]`.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from common.spark import LH, get_spark, new_run_id
from silver import run_silver

spark = get_spark("fab-silver")

try:
    RUN_ID = dbutils.jobs.taskValues.get(                          # noqa: F821
        taskKey="bronze", key="run_id", debugValue=new_run_id())
except Exception:
    RUN_ID = new_run_id()

run_silver(spark, RUN_ID)
dbutils.jobs.taskValues.set(key="run_id", value=RUN_ID)            # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quarantine breakdown
# MAGIC Nothing was deleted. Each rejected row carries every rule it broke, so
# MAGIC the counts below sum to more than the number of rows — a null sensor
# MAGIC reading also fails the physical-range check, and that is deliberate.

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'telemetry' AS table_name, explode(_dq_errors) AS reason
    FROM {CATALOG}.quarantine.telemetry
    UNION ALL
    SELECT 'wafer_yield', explode(_dq_errors) FROM {CATALOG}.quarantine.wafer_yield
""").groupBy("table_name", "reason").count().orderBy("count", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliation — did we lose anything?
# MAGIC `rows_in == rows_out + quarantined + deduped` on every table.

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_name, check_name, status, detail
    FROM {CATALOG}.control.dq_results
    WHERE check_name = 'RECONCILIATION' AND run_id = '{RUN_ID}'
"""))
