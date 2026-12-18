# Databricks notebook source
# MAGIC %md
# MAGIC # 01 &middot; Bronze — raw ingest
# MAGIC
# MAGIC Lands every source file as a managed Delta table with audit columns,
# MAGIC absorbing CSV schema drift, and advances the per-source watermark so a
# MAGIC re-run ingests nothing.
# MAGIC
# MAGIC Task 1 of the Workflow. No dependencies.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

try:
    FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"   # noqa: F821
except Exception:
    dbutils.widgets.dropdown("full_refresh", "false", ["true", "false"])  # noqa: F821
    FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"   # noqa: F821

from common.spark import LH, get_spark, new_run_id
from bronze import run_bronze

spark = get_spark("fab-bronze")
LH.ensure_namespaces(spark)

# In a real Workflow the run_id would come from the job: {{job.run_id}}.
try:
    RUN_ID = dbutils.widgets.get("run_id") or new_run_id()        # noqa: F821
except Exception:
    RUN_ID = new_run_id()

run_bronze(spark, RUN_ID, full_refresh=FULL_REFRESH)
dbutils.jobs.taskValues.set(key="run_id", value=RUN_ID)           # noqa: F821

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Proof the audit columns are there
# MAGIC Every Bronze row knows which physical file it came from, when it was
# MAGIC ingested and which run loaded it. This is how you answer "why is this
# MAGIC number wrong" in five minutes instead of five days.

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_file, _ingest_date, _run_id, count(*) AS rows
    FROM {CATALOG}.bronze.telemetry
    GROUP BY ALL ORDER BY _ingest_date LIMIT 10
"""))
