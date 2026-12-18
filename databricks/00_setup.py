# Databricks notebook source
# MAGIC %md
# MAGIC # 00 &middot; Setup — Unity Catalog objects and source data
# MAGIC
# MAGIC Run this **once**. It creates the catalog namespaces and the landing
# MAGIC volume, then generates the simulated fab source files into that volume.
# MAGIC
# MAGIC ## What a Unity Catalog *volume* is, and why the files go there
# MAGIC Unity Catalog governs two kinds of thing: **tables** (structured, queryable
# MAGIC by name) and **volumes** (a governed directory for files that are not yet
# MAGIC tables). Raw CSV and JSONL landing files are exactly the second kind. Using
# MAGIC a volume rather than DBFS means the landing zone has the same owner, grants
# MAGIC and audit trail as the tables built from it.
# MAGIC
# MAGIC This is the cloud equivalent of `data/landing/` on the laptop.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from common.spark import CFG, LH, get_spark

spark = get_spark("fab-setup")

# The landing schema holds the volume; the rest hold tables.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.files")
LH.ensure_namespaces(spark)          # bronze, silver, gold, control, quarantine

print("\nSchemas now present:")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate the source data
# MAGIC `generate_data.py` is plain Python — no Spark — so it runs on the driver
# MAGIC and writes straight into the volume through its FUSE mount. The
# MAGIC Databricks config asks for 12 days rather than 30, because writing CSV
# MAGIC through FUSE is slower than writing to local disk and 12 days is plenty
# MAGIC to demonstrate every behaviour including the planted tool drift.

# COMMAND ----------

import generate_data

print(f"Writing {generate_data.N_DAYS} days to {generate_data.LANDING}\n")
generate_data.generate()

# COMMAND ----------

display(dbutils.fs.ls(f"/Volumes/{CATALOG}/landing/files"))   # noqa: F821
