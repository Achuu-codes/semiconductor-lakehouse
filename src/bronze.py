"""
=============================================================================
 BRONZE LAYER  --  raw landing, faithfully preserved
=============================================================================
 BRONZE IN ONE SENTENCE
 ----------------------
 Bronze is an immutable, append-only, exact copy of what the source system
 sent you, plus audit columns that say where each row came from.

 THE RULES (be able to recite these)
 -----------------------------------
 1. NO business logic. No filtering, no renaming, no type casting beyond
    "everything is a string". The moment you clean in Bronze you lose the
    ability to prove what the source actually sent, and you lose the ability
    to replay with corrected logic.
 2. EVERYTHING IS A STRING. If a source sends "abc" in an integer column and
    you typed Bronze as INT, Spark gives you NULL and the evidence is gone
    forever. As a string it survives, and Silver quarantines it with a reason.
 3. APPEND ONLY. Bronze is the system of record for "what arrived". You never
    update it; a correction is a new row with a later _ingest_ts.
 4. AUDIT COLUMNS ON EVERY ROW:
       _ingest_ts    when we loaded it
       _source_file  which physical file it came from  (input_file_name())
       _run_id       which pipeline run loaded it
       _ingest_date  partition column, derived from the file name
    When a business user says "this number is wrong", these four columns are
    how you answer in five minutes instead of five days.

 THE HARD PROBLEM THIS FILE SOLVES: CSV SCHEMA DRIFT
 ---------------------------------------------------
 On day 15 the test floor added two columns to the yield extract. If you
 point spark.read.csv() at a glob of 30 files with two different headers,
 Spark picks ONE schema and either drops the new columns or shifts values
 into the wrong ones -- silently. (With an explicit schema and the default
 enforceSchema=true, Spark maps CSV columns BY POSITION and ignores the
 header entirely. That is how you corrupt a table without an error message.)

 Our fix, in _read_csv_with_drift():
    group the files by their exact header line, read each group separately
    (so each read has one consistent schema), then unionByName with
    allowMissingColumns=True so older files get NULLs for the new columns.
 Then write to Delta with mergeSchema=true so the table itself evolves.
 This is the real-world answer, and it is a strong interview story.

 INCREMENTAL INGESTION
 ---------------------
 We keep a watermark per source (the latest file date already loaded) in
 _control/watermarks and only read files after it. Re-running the pipeline
 therefore ingests nothing and costs seconds, which is what "idempotent"
 means in practice. --full-refresh overrides it for a backfill.
 On Databricks the production version of this is Auto Loader
 (cloudFiles), which does the same file bookkeeping in RocksDB for you.
=============================================================================
"""
from __future__ import annotations

import re
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.spark import (CFG, LH, log_dq, read_watermark, task_run, write_watermark)

FILE_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _file_date(path: Path) -> str:
    m = FILE_DATE_RE.search(path.name)
    return m.group(1) if m else "1970-01-01"


def _select_files(folder: Path, pattern: str, watermark: str | None,
                  full_refresh: bool) -> list[Path]:
    """Incremental file selection: only files whose business date is newer
    than the watermark. Sorted so a replay processes in chronological order
    (which matters for SCD2 and for last-write-wins dedupe)."""
    files = sorted(folder.glob(pattern), key=_file_date)
    if full_refresh or watermark is None:
        return files
    return [f for f in files if _file_date(f) > watermark]


def _header_of(path: Path) -> str:
    with path.open() as fh:
        return fh.readline().rstrip("\n")


def _read_csv_with_drift(spark, files: list[Path]) -> DataFrame:
    """Read CSV files that do NOT all share the same header.

    inferSchema is deliberately OFF: it costs an extra full pass over the
    data, and worse, it is non-deterministic across batches -- a column that
    infers as INT today can infer as STRING tomorrow when one bad value
    arrives, silently changing your table's schema. Bronze is all strings.
    """
    groups: dict[str, list[str]] = {}
    for f in files:
        groups.setdefault(_header_of(f), []).append(str(f))

    dfs = []
    for paths in groups.values():
        dfs.append(spark.read
                   .option("header", "true")
                   .option("inferSchema", "false")
                   .option("mode", "PERMISSIVE")          # keep malformed rows
                   .option("columnNameOfCorruptRecord", "_corrupt_record")
                   .csv(paths))
    out = dfs[0]
    for d in dfs[1:]:
        # allowMissingColumns: files written before the schema change get
        # NULL for the new columns instead of blowing up the union.
        out = out.unionByName(d, allowMissingColumns=True)
    return out


def _read_json(spark, files: list[Path]) -> DataFrame:
    """JSON Lines. primitivesAsString keeps Bronze all-string; the JSON
    reader already merges schemas across files, so drift is free here."""
    return (spark.read
            .option("primitivesAsString", "true")
            .option("mode", "PERMISSIVE")
            .json([str(f) for f in files]))


def _with_audit(df: DataFrame, run_id: str) -> DataFrame:
    return (df
            .withColumn("_source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_ingest_date",
                        F.regexp_extract(F.element_at(F.split(F.input_file_name(), "/"), -1),
                                         r"(\d{4}-\d{2}-\d{2})", 1)))


def _write_bronze(df: DataFrame, table: str, partition_by: str | None) -> int:
    n = df.count()
    # schema evolution: new source columns extend the table instead of failing
    # the write. Delta still ENFORCES types on existing columns, which is the
    # protection you keep.
    LH.save(df, "bronze", table, "append", partition_by=partition_by,
            options={"mergeSchema": "true"})
    return n


# ---------------------------------------------------------------------------
# the ingest tasks
# ---------------------------------------------------------------------------
SOURCES = [
    # (source_name, subfolder, pattern, format, bronze_table, partition_col)
    ("mes_lots",   "mes_lots",   "mes_lots_*.jsonl",   "json", "mes_lots",   "_ingest_date"),
    ("telemetry",  "telemetry",  "telemetry_*.csv",    "csv",  "telemetry",  "_ingest_date"),
    ("inspection", "inspection", "inspection_*.csv",   "csv",  "inspection", "_ingest_date"),
    ("yield",      "yield",      "yield_*.csv",        "csv",  "wafer_yield", "_ingest_date"),
]


def run_bronze(spark, run_id: str, full_refresh: bool = False) -> None:
    print("\n  BRONZE  (raw ingest, append-only, all-string + audit columns)")

    for source, folder, pattern, fmt, table, part in SOURCES:
        with task_run(spark, run_id, "bronze", source) as st:
            wm = read_watermark(spark, f"bronze.{source}")
            files = _select_files(CFG.landing / folder, pattern, wm, full_refresh)
            if not files:
                print(f"    [--] bronze.{source:<24} nothing new (watermark={wm})")
                continue

            df = (_read_json(spark, files) if fmt == "json"
                  else _read_csv_with_drift(spark, files))
            df = _with_audit(df, run_id)
            st["rows_in"] = st["rows_out"] = _write_bronze(df, table, part)
            write_watermark(spark, f"bronze.{source}", _file_date(files[-1]))

    # Reference / master data is small and slowly changing. We OVERWRITE it
    # (a full snapshot each run) rather than append, because Silver turns it
    # into an SCD2 dimension and needs "the state as of now" to compare
    # against. Snapshot-then-SCD2 is the standard pattern for small dims.
    with task_run(spark, run_id, "bronze", "reference") as st:
        ref_dir = CFG.landing / "reference"
        # equipment_master_v2 simulates the next day's snapshot, so we load
        # whichever snapshots exist and tag each with its version.
        total = 0
        for name, tbl in (("equipment_master.csv", "equipment_master"),
                          ("equipment_master_v2.csv", "equipment_master"),
                          ("product_master.csv", "product_master")):
            f = ref_dir / name
            if not f.exists():
                continue
            snap = "v2" if "_v2" in name else "v1"
            df = (spark.read.option("header", "true").option("inferSchema", "false")
                  .csv(str(f))
                  .withColumn("_snapshot", F.lit(snap)))
            df = _with_audit(df, run_id).withColumn(
                "_ingest_date", F.lit("2026-11-01" if snap == "v1" else "2026-11-20"))
            mode = "overwrite" if (snap == "v1" or tbl == "product_master") else "append"
            LH.save(df, "bronze", tbl, mode,
                    options={"mergeSchema": "true", "overwriteSchema": "true"})
            total += df.count()
        st["rows_in"] = st["rows_out"] = total
