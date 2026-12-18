"""
=============================================================================
 SHARED RUNTIME: Spark session, config, storage abstraction, control tables
=============================================================================
 Everything that is not business logic lives here, so bronze/silver/gold stay
 readable.

 THIS FILE IS WHAT LETS ONE CODEBASE RUN IN TWO PLACES
 -----------------------------------------------------
 The same transformation code runs:
   * locally, on a local[*] Spark session, writing path-based Delta tables
     under data/lakehouse/
   * on Databricks, on serverless compute, writing MANAGED UNITY CATALOG
     TABLES named fab.bronze.telemetry and so on.

 Nothing in bronze.py, silver.py or gold.py knows which. They ask the
 Lakehouse object for a table and it decides. That separation is worth
 stating in an interview: "I abstracted the storage layer so the pipeline is
 portable between a laptop and Unity Catalog, and the transformation code
 never changed."

 THE FOUR THINGS AN INTERVIEWER WILL PROBE
 ------------------------------------------
 1. Why Delta and not plain Parquet?
      Parquet gives columnar storage and compression but NO transactions.
      Delta adds a JSON transaction log (_delta_log) on top of Parquet,
      which buys: ACID commits, UPDATE/DELETE/MERGE, schema enforcement and
      evolution, time travel, and concurrent reader isolation. For an
      incremental pipeline that upserts late-arriving rows, MERGE is the
      feature you cannot live without.

 2. Why shuffle_partitions = 8 locally?
      Spark defaults to 200, which assumes a real cluster. On a laptop with
      ~2M rows that is 200 tiny tasks and 200 tiny files per write -- the
      "small file problem". Target ~128MB per partition and 2-3 partitions
      per core. On Databricks serverless, Spark manages this itself, so we
      leave it alone there.

 3. Why force the session timezone to UTC?
      Timestamps without a timezone are the most common silent data bug. A
      fab in Bengaluru feeding a warehouse read from Taiwan will double-count
      a shift boundary. Store UTC everywhere, convert at the presentation
      layer only.

 4. What is the control layer?
      Three Delta tables that make the pipeline operable:
        control.watermarks    -> what has already been processed
        control.pipeline_runs -> one row per task per run (monitoring / SLA)
        control.dq_results    -> every data-quality check result (auditable)
      Without these you have a script. With them you have a pipeline.
=============================================================================
"""
from __future__ import annotations

import os
import platform
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# Where are we running?
# ---------------------------------------------------------------------------
def on_databricks() -> bool:
    """Databricks sets this on every runtime, classic and serverless."""
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


# --- Make Java discoverable before py4j launches the JVM (local only) ------
# Homebrew installs openjdk@17 "keg-only", so it is not on PATH by default.
# Setting it here means `python src/run_pipeline.py` works with no shell setup.
if not on_databricks() and "JAVA_HOME" not in os.environ and platform.system() == "Darwin":
    for candidate in (
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
        "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
    ):
        if Path(candidate).exists():
            os.environ["JAVA_HOME"] = candidate
            break


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
class Config:
    """YAML config with environment-variable overrides.

    FAB_STORAGE_MODE and FAB_CATALOG let a Databricks job flip to Unity
    Catalog without editing the file, which is how you would parameterise a
    real job (job parameters -> env vars -> config)."""

    def __init__(self, path: Path | None = None):
        path = path or Path(os.environ.get("FAB_CONFIG", ROOT / "config" / "pipeline_config.yaml"))
        self._d: dict[str, Any] = yaml.safe_load(Path(path).read_text())
        st = self._d.setdefault("storage", {})
        if os.environ.get("FAB_STORAGE_MODE"):
            st["mode"] = os.environ["FAB_STORAGE_MODE"]
        if os.environ.get("FAB_CATALOG"):
            st["catalog"] = os.environ["FAB_CATALOG"]
        if os.environ.get("FAB_LANDING"):
            self._d["paths"]["landing"] = os.environ["FAB_LANDING"]

    def __getitem__(self, k): return self._d[k]
    def get(self, k, default=None): return self._d.get(k, default)

    @property
    def landing(self) -> Path:
        # pathlib: ROOT / "/Volumes/x" == Path("/Volumes/x"), so an absolute
        # path in config (a Unity Catalog volume) just works.
        return ROOT / self._d["paths"]["landing"]

    @property
    def lakehouse(self) -> Path:
        return ROOT / self._d["paths"]["lakehouse"]


CFG = Config()


# ---------------------------------------------------------------------------
# Storage abstraction
# ---------------------------------------------------------------------------
# A "layer" is a logical grouping. Locally it is a folder; in Unity Catalog it
# is a schema. Unity Catalog names cannot contain '/' or start with '_', hence
# the mapping rather than using the folder name directly.
LAYER_SCHEMA = {
    "bronze": "bronze",
    "silver": "silver",
    "gold": "gold",
    "_control": "control",
    "silver/_quarantine": "quarantine",
}


def _is_truncate_limitation(exc: Exception) -> bool:
    """Is this the specific 'catalog cannot overwrite in place' limitation?

    This matters for SAFETY, not tidiness. The fallback below drops and
    recreates the table. If it fired on ANY exception, then a permission
    error on a real catalog -- "user has no WRITE on fab.gold.x" -- would be
    answered by DROPPING that table. Matching the specific Delta/Spark error
    means an unexpected failure propagates instead of destroying data."""
    msg = str(exc).lower()
    return ("does not support truncate" in msg
            or "unsupportedtruncateinbatchmode" in msg
            or "cannot be replaced" in msg)


class Lakehouse:
    """Resolves a (layer, table) pair to wherever that table actually lives.

    mode = "path"  -> data/lakehouse/<layer>/<table>, a path-based Delta table
    mode = "uc"    -> <catalog>.<schema>.<table>, a managed Unity Catalog table

    WHY MANAGED TABLES ON DATABRICKS AND NOT PATHS?
    Because a path-based table is invisible to the catalog: no grants, no
    lineage, no discovery, and Databricks SQL dashboards cannot query it by
    name. Registering in Unity Catalog is what turns a folder of Parquet into
    a governed object.
    """

    def __init__(self, cfg: Config):
        st = cfg.get("storage") or {}
        self.mode: str = st.get("mode", "path")
        self.catalog: str = st.get("catalog", "fab")
        self.root: Path = cfg.lakehouse
        # Learned once per session: does this catalog support atomic REPLACE?
        # Unity Catalog does; the local Hive metastore does not. Probing once
        # and remembering keeps us from throwing (and logging) on every write.
        self._atomic_replace: bool | None = None

    @property
    def is_uc(self) -> bool:
        return self.mode == "uc"

    def name(self, layer: str, table: str) -> str:
        if self.is_uc:
            schema = LAYER_SCHEMA[layer]
            # An empty catalog means two-part naming, for a plain Hive
            # metastore. Unity Catalog always uses the three-part form.
            return f"{self.catalog}.{schema}.{table}" if self.catalog else f"{schema}.{table}"
        return str(self.root / layer / table)

    def sql_ref(self, layer: str, table: str) -> str:
        """How to name this table inside a SQL statement (OPTIMIZE, DESCRIBE)."""
        if self.is_uc:
            return self.name(layer, table)
        return f"delta.`{self.name(layer, table)}`"

    def exists(self, spark, layer: str, table: str) -> bool:
        if self.is_uc:
            return spark.catalog.tableExists(self.name(layer, table))
        return (Path(self.name(layer, table)) / "_delta_log").exists()

    def read(self, spark, layer: str, table: str):
        if self.is_uc:
            return spark.table(self.name(layer, table))
        return spark.read.format("delta").load(self.name(layer, table))

    def save(self, df, layer: str, table: str, mode: str = "append",
             partition_by: str | None = None, options: dict | None = None) -> None:
        """Write a DataFrame to wherever this table lives.

        PATH MODE is the simple case: DataFrameWriter v1, .save(path).

        CATALOG MODE needs more care, and this is a bug I actually hit.
        `df.write.mode("overwrite").saveAsTable(name)` does NOT mean "replace
        this table" for a catalog table -- the v1 writer asks the catalog to
        TRUNCATE and then append, and Delta refuses with
            "Table X does not support truncate in batch mode"
        The correct idiom for replacing a catalog table is the v2 writer's
        `createOrReplace()`, which is also ATOMIC: readers see either the old
        table or the new one, never an empty one in between. A DROP followed
        by a CREATE would work but leaves a window where the table is missing.

        The exception is a `replaceWhere` overwrite, which is a *partial*
        overwrite of specific partitions and so must stay on the v1 writer.
        """
        opts = dict(options or {})
        if not self.is_uc:
            w = df.write.format("delta").mode(mode)
            for k, v in opts.items():
                w = w.option(k, v)
            if partition_by:
                w = w.partitionBy(partition_by)
            w.save(self.name(layer, table))
            return

        name = self.name(layer, table)
        replace_where = opts.pop("replaceWhere", None)

        def _write_v1(write_mode: str, extra: dict | None = None) -> None:
            w = df.write.format("delta").mode(write_mode)
            for k, v in {**(extra or {}), **opts}.items():
                w = w.option(k, v)
            if partition_by:
                w = w.partitionBy(partition_by)
            w.saveAsTable(name)

        if mode == "append" and replace_where is None:
            _write_v1("append")
            return

        if replace_where is not None:
            # PARTIAL overwrite. On Delta this is ONE atomic commit: the files
            # matching the predicate are removed and the new files added in the
            # same transaction, so a reader never sees the partition missing.
            try:
                _write_v1("overwrite", {"replaceWhere": replace_where})
                return
            except Exception as exc:                 # noqa: BLE001
                if not _is_truncate_limitation(exc):
                    raise          # a real error -- do not paper over it
                # The local Hive metastore rejects any overwrite of an existing
                # table (it asks Delta to TRUNCATE, which Delta refuses). Fall
                # back to DELETE-then-APPEND, which has the same end state but
                # as TWO commits, so it is not atomic. Local rehearsal only --
                # Unity Catalog takes the branch above.
                self.delta(df.sparkSession, layer, table).delete(replace_where)
                _write_v1("append")
                return

        # ---- full overwrite of a catalog table ----------------------------
        # The standard Databricks idiom, and what runs on Unity Catalog:
        #     .mode("overwrite").option("overwriteSchema", true).saveAsTable()
        #
        # The local Hive metastore does NOT support it. Its v1 writer asks the
        # catalog to TRUNCATE then append, and Delta refuses:
        #     "Table X does not support truncate in batch mode"
        # So there is a fallback, and it exists only so the Unity Catalog
        # rehearsal can be run on a laptop. It is NOT the production path.
        spark = df.sparkSession
        try:
            if self._atomic_replace is False:
                raise NotImplementedError("catalog cannot overwrite in place")
            w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            for k, v in opts.items():
                w = w.option(k, v)
            if partition_by:
                w = w.partitionBy(partition_by)
            w.saveAsTable(name)
            self._atomic_replace = True
            return
        except Exception as exc:                     # noqa: BLE001
            if not _is_truncate_limitation(exc):
                raise              # a real error -- never answer it with DROP
            self._atomic_replace = False

        # Fallback: drop and recreate. Not atomic -- there is a brief window
        # where the table does not exist -- and it must clear the data
        # directory first, because dropping a managed table on this metastore
        # can leave files behind that make the next CREATE fail with
        # DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION.
        location = None
        if spark.catalog.tableExists(name):
            try:
                location = (spark.sql(f"DESCRIBE DETAIL {name}")
                            .select("location").collect()[0][0])
            except Exception:                        # noqa: BLE001
                location = None
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        if location and location.startswith("file:"):
            import shutil
            shutil.rmtree(location[len("file:"):], ignore_errors=True)

        view = "_src_" + name.replace(".", "_")
        df.createOrReplaceTempView(view)
        part = f"PARTITIONED BY ({partition_by})" if partition_by else ""
        try:
            spark.sql(f"CREATE TABLE {name} USING DELTA {part} "
                      f"AS SELECT * FROM {view}")
        finally:
            spark.catalog.dropTempView(view)

    def delta(self, spark, layer: str, table: str):
        from delta.tables import DeltaTable
        if self.is_uc:
            return DeltaTable.forName(spark, self.name(layer, table))
        return DeltaTable.forPath(spark, self.name(layer, table))

    def ensure_namespaces(self, spark) -> None:
        """Create the catalog and schemas on first run. No-op locally."""
        if not self.is_uc:
            return
        if self.catalog:
            try:
                spark.sql(f"CREATE CATALOG IF NOT EXISTS {self.catalog}")
            except Exception as exc:                 # noqa: BLE001
                # Free Edition may not permit catalog creation; the workspace
                # default catalog is then expected to already exist.
                print(f"    (catalog {self.catalog} not created: {type(exc).__name__})")
        prefix = f"{self.catalog}." if self.catalog else ""
        for schema in sorted(set(LAYER_SCHEMA.values())):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {prefix}{schema}")

    def quarantine_tables(self, spark) -> list[tuple[str, Any]]:
        """Every quarantine table that currently exists, for the run report."""
        found = []
        if self.is_uc:
            prefix = f"{self.catalog}." if self.catalog else ""
            schema = f"{prefix}{LAYER_SCHEMA['silver/_quarantine']}"
            try:
                rows = spark.sql(f"SHOW TABLES IN {schema}").collect()
            except Exception:                        # noqa: BLE001
                return []
            for r in rows:
                t = r["tableName"]
                found.append((t, spark.table(f"{schema}.{t}")))
        else:
            qroot = self.root / "silver" / "_quarantine"
            for d in sorted(qroot.glob("*")) if qroot.exists() else []:
                if (d / "_delta_log").exists():
                    found.append((d.name, spark.read.format("delta").load(str(d))))
        return found


LH = Lakehouse(CFG)


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def get_spark(app_name: str = "fab-lakehouse"):
    from pyspark.sql import SparkSession

    if on_databricks():
        # Databricks already gave us a configured session with Delta and
        # Unity Catalog wired in. Creating our own would be wrong, and most
        # of the local tuning below is managed by serverless anyway.
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    sp = CFG["spark"]
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", sp["driver_memory"])
        # --- Delta Lake wiring ---------------------------------------------
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # --- performance ----------------------------------------------------
        .config("spark.sql.shuffle.partitions", str(sp["shuffle_partitions"]))
        .config("spark.sql.adaptive.enabled", "true")            # AQE
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold",
                str(sp["broadcast_threshold_mb"] * 1024 * 1024))
        # --- correctness -----------------------------------------------------
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")   # cast overflow -> NULL
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if LH.is_uc:
        # Running in CATALOG mode on a laptop. Spark's default catalog is
        # IN-MEMORY, so table metadata dies with the process while the data
        # directories survive -- the next run then finds a non-empty location
        # with no registered table and fails. Hive support swaps in a Derby
        # metastore under ./metastore_db so the catalog persists between runs.
        #
        # This branch exists only to make the local Unity Catalog rehearsal
        # faithful. On Databricks we return the platform's own session above
        # and never reach here.
        builder = builder.enableHiveSupport()

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
    except Exception:                                # noqa: BLE001
        pass          # not available under Spark Connect
    return spark


def is_empty(df) -> bool:
    """Serverless-safe emptiness test.

    df.rdd.isEmpty() is the usual idiom but the RDD API does not exist under
    Spark Connect, which is what Databricks serverless uses. DataFrame.isEmpty
    exists from Spark 3.3; limit(1).count() is the portable fallback."""
    try:
        return df.isEmpty()
    except Exception:                                # noqa: BLE001
        return df.limit(1).count() == 0


# ---------------------------------------------------------------------------
# Control tables: watermarks, run audit, DQ results
# ---------------------------------------------------------------------------
def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_run_id() -> str:
    return f"{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"


def read_watermark(spark, source: str) -> str | None:
    """Highest value already processed for a source, or None on a cold start.

    This is what makes the pipeline INCREMENTAL: each run reads only files
    newer than the watermark instead of reprocessing history.

    "Why not use the file modified time?" -- because a backfill or a re-copy
    changes it, and because the watermark must advance under the pipeline's
    control, not the filesystem's."""
    if not LH.exists(spark, "_control", "watermarks"):
        return None
    rows = (LH.read(spark, "_control", "watermarks")
            .where(f"source = '{source}'")
            .orderBy("updated_at", ascending=False).limit(1).collect())
    return rows[0]["watermark_value"] if rows else None


def write_watermark(spark, source: str, value: str) -> None:
    new = spark.createDataFrame(
        [(source, value, utcnow())],
        "source string, watermark_value string, updated_at timestamp")
    if not LH.exists(spark, "_control", "watermarks"):
        LH.save(new, "_control", "watermarks", "overwrite")
        return
    # MERGE = idempotent upsert. Re-running the same batch does not duplicate.
    (LH.delta(spark, "_control", "watermarks").alias("t")
     .merge(new.alias("s"), "t.source = s.source")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())


def log_dq(spark, run_id: str, layer: str, table: str, check: str,
           status: str, observed: float, threshold: float, detail: str = "") -> None:
    """Append one data-quality result. Keeping these in a table, not just the
    log file, is what lets you chart 'null rate over time' and prove the data
    got better or worse -- which is what a data-quality programme actually is."""
    row = spark.createDataFrame(
        [(run_id, layer, table, check, status, float(observed),
          float(threshold), detail, utcnow())],
        "run_id string, layer string, table_name string, check_name string, "
        "status string, observed_value double, threshold_value double, "
        "detail string, checked_at timestamp")
    LH.save(row, "_control", "dq_results", "append", options={"mergeSchema": "true"})


@contextmanager
def task_run(spark, run_id: str, layer: str, task: str):
    """Times a task and records the outcome, success or failure, in
    control.pipeline_runs. This is the 'pipeline monitoring' line on the
    resume -- and it is a context manager, not a product."""
    started = utcnow()
    t0 = time.time()
    stats: dict[str, Any] = {"rows_in": 0, "rows_out": 0, "rows_quarantined": 0}
    status, err = "SUCCESS", ""
    try:
        yield stats
    except Exception as exc:                         # noqa: BLE001
        status, err = "FAILED", f"{type(exc).__name__}: {exc}"[:900]
        raise
    finally:
        row = spark.createDataFrame(
            [(run_id, layer, task, status, started, utcnow(),
              round(time.time() - t0, 2), int(stats["rows_in"]),
              int(stats["rows_out"]), int(stats["rows_quarantined"]), err)],
            "run_id string, layer string, task string, status string, "
            "started_at timestamp, ended_at timestamp, duration_sec double, "
            "rows_in long, rows_out long, rows_quarantined long, error string")
        LH.save(row, "_control", "pipeline_runs", "append",
                options={"mergeSchema": "true"})
        flag = "ok " if status == "SUCCESS" else "ERR"
        print(f"    [{flag}] {layer}.{task:<24} {time.time()-t0:6.1f}s  "
              f"in={stats['rows_in']:>9,}  out={stats['rows_out']:>9,}  "
              f"quarantined={stats['rows_quarantined']:>7,}")
