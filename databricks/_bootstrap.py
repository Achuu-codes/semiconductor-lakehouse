# Databricks notebook source
# MAGIC %md
# MAGIC # Shared bootstrap
# MAGIC Put the repo's `src/` on the import path and point the config at the
# MAGIC Databricks YAML. Every pipeline notebook runs this first with
# MAGIC `%run ./_bootstrap`.
# MAGIC
# MAGIC **Why environment variables and not editing the YAML?** Because a job
# MAGIC parameter becomes an environment variable, which becomes config. That is
# MAGIC the same chain a real Databricks job uses, and it means dev and prod
# MAGIC differ by a parameter rather than by a branch.

# COMMAND ----------

import os
import sys

# In a Databricks Git folder the working directory is the notebook's own
# directory, so the repo root is one level up.
REPO = os.path.abspath("..")
if os.path.join(REPO, "src") not in sys.path:
    sys.path.insert(0, os.path.join(REPO, "src"))

os.environ["FAB_CONFIG"] = os.path.join(REPO, "config", "pipeline_config_databricks.yaml")

# Catalog can be overridden by a job parameter without touching the YAML.
try:
    CATALOG = dbutils.widgets.get("catalog")          # noqa: F821
except Exception:
    dbutils.widgets.text("catalog", "workspace")      # noqa: F821
    CATALOG = dbutils.widgets.get("catalog")          # noqa: F821

os.environ["FAB_STORAGE_MODE"] = "uc"
os.environ["FAB_CATALOG"] = CATALOG
os.environ["FAB_LANDING"] = f"/Volumes/{CATALOG}/landing/files"

print(f"repo     = {REPO}")
print(f"catalog  = {CATALOG}")
print(f"landing  = {os.environ['FAB_LANDING']}")
