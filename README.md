# Semiconductor Manufacturing Lakehouse

An end-to-end batch data pipeline over simulated semiconductor fab data, built with
PySpark and Delta Lake on a medallion (Bronze / Silver / Gold) architecture.

It ingests four source feeds, cleans and validates them, models them into a star
schema, and applies statistical process control to find equipment drift.

**The result:** the pipeline detected that etch tool `ETCH_03` began drifting on
2026-11-18 (chamber pressure 95.0 -> 105.9 mTorr, an 11-sigma shift). Wafers
processed on that tool lost **7.05 percentage points of yield** (91.70% -> 84.65%)
and their out-of-spec rate rose from 1.2% to 7.9%.

---

## Scale

| Dataset | Grain | Rows |
|---|---|---|
| Equipment telemetry | reading per sensor per sample | 2,247,664 |
| MES wafer-step events | wafer x process step | 678,600 |
| Inspection / metrology | wafer x step x measurement | 121,837 |
| Wafer yield (E-test) | wafer | 111,816 |
| **Landing zone** | 30 days, 4 feeds, CSV + JSONL | **460 MB** |

Full run: **~85 seconds** end to end on an M-series MacBook Air (8 cores, local Spark).

---

## Quickstart

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
brew install openjdk@17          # Spark needs a JVM; the code finds it automatically

.venv/bin/python src/generate_data.py      # create 460 MB of source files
.venv/bin/python src/run_pipeline.py --full-refresh
.venv/bin/python src/query.py              # 12 analytics queries
.venv/bin/python src/explain.py            # performance experiments + physical plans
```

Re-run `src/run_pipeline.py` with no flags: it is incremental and idempotent, so it
is a no-op until new files land.

### On Databricks

The same code runs unchanged against Unity Catalog. Only the config differs:

```bash
FAB_STORAGE_MODE=uc FAB_CATALOG=workspace python src/run_pipeline.py --full-refresh
```

See [`databricks/README.md`](databricks/README.md) for the full setup, the
three-task Workflow and the SQL dashboard.

---

## Architecture

```
  SOURCE SYSTEMS            LANDING             LAKEHOUSE (Delta)            CONSUMERS
  ------------------        ---------           ----------------------       -------------
  MES            JSONL  ->                 ->   bronze/   raw, all-string
  Historian      CSV    ->   data/landing  ->   silver/   clean, conformed ->  SQL / BI
  Metrology      CSV    ->   (immutable)   ->   gold/     star schema      ->  dashboards
  E-test         CSV    ->                 ->   _control/ watermarks, DQ   ->  monitoring
```

| Layer | Contract | Write strategy |
|---|---|---|
| **Bronze** | exact copy of source + audit columns, everything string, append-only | append, `mergeSchema` |
| **Silver** | typed, keys conformed, deduplicated, validated, bad rows quarantined | MERGE, or `replaceWhere` for immutable facts |
| **Gold** | star schema + aggregates, grain enforced | full overwrite (derived data) |

### Key design decisions

| Decision | Why | What I rejected |
|---|---|---|
| Delta Lake over plain Parquet | ACID, `MERGE`, schema enforcement, time travel | Parquet alone: no transactions, no upserts |
| Bronze is all-string | a bad value survives as evidence instead of becoming a silent NULL | typed Bronze loses the original on cast failure |
| Quarantine, never filter | dropped rows are unexplainable and unrecoverable | `.filter(valid)` hides data loss |
| `replaceWhere` for telemetry | 2.2M immutable events; MERGE would join the whole target for nothing | MERGE everywhere out of habit |
| MERGE for yield | rows arrive late; append duplicates, partition overwrite deletes | append-only |
| SCD2 for equipment, SCD1 for product | tool attributes change and history matters; product attributes are corrections | SCD2 on everything |
| Deterministic hash surrogate keys | a full rebuild reproduces the same keys | `monotonically_increasing_id()` repoints facts on every rebuild |
| 3-sigma SPC on run-level means | a mean shift is exactly what a control chart detects | an ML model: training, drift and explainability for no gain |

### Portability: one codebase, two platforms

`src/common/spark.py` holds a `Lakehouse` resolver. Nothing in `bronze.py`,
`silver.py` or `gold.py` knows where a table physically lives.

| | `storage.mode: path` | `storage.mode: uc` |
|---|---|---|
| Table name | `data/lakehouse/silver/telemetry` | `workspace.silver.telemetry` |
| Read | `spark.read.format("delta").load(path)` | `spark.table(name)` |
| Write | `.save(path)` | `.saveAsTable(name)` |
| Upsert | `DeltaTable.forPath` | `DeltaTable.forName` |
| SQL ref | ``delta.`path` `` | `catalog.schema.table` |

Three things genuinely differ in the code path, all handled in that one file:

1. `get_spark()` returns the platform's session on Databricks instead of
   building a local one.
2. Writes switch between `save` and `saveAsTable`.
3. **Serverless safety.** Databricks serverless runs on Spark Connect, where
   the RDD API and `DataFrame._jdf` do not exist. `is_empty()` uses
   `DataFrame.isEmpty()` instead of `df.rdd.isEmpty()`, and the performance
   lab falls back to `df.explain()` instead of reaching into the JVM plan.

### Four real bugs found while building

1. **SCD2 was not idempotent.** Re-running replayed the old snapshot against a table
   whose current row was already the new version, closed the live row with a
   `valid_to` in the past and inserted a duplicate. The dimension grew 13 -> 15 and
   the Gold grain check caught it. Fixed with a watermark so each snapshot applies
   exactly once. *Incremental and idempotent are different properties.*
2. **SQL splitter cut statements in half.** The runner split the `.sql` file on `;`
   before stripping comments, so a semicolon inside a prose comment produced a
   `ParseException`. Fixed by stripping comments first.
3. **`mode("overwrite").saveAsTable()` is not "replace the table".** For a
   catalog table the v1 writer asks the catalog to TRUNCATE then append, and
   Delta refuses: *"Table X does not support truncate in batch mode"*. Unity
   Catalog supports the overwrite; the local Hive metastore does not, so there
   is a narrowly-scoped fallback for the laptop rehearsal.
4. **A fallback that could have destroyed data.** That fallback drops and
   recreates the table. As first written it fired on *any* exception — meaning
   a permission error on a real catalog would have been answered by `DROP
   TABLE`. It now matches the specific truncate error and re-raises everything
   else. Worth remembering: a `try/except` broad enough to catch the error you
   expected is usually broad enough to catch one you did not.

---

## Layout

```
config/pipeline_config.yaml   thresholds, sensor limits, Spark tuning
src/generate_data.py          simulates 4 source systems + 11 classes of defect
src/common/spark.py           session, config, watermarks, run audit, DQ log
src/quality/checks.py         reusable DQ framework (expectations, dedupe, reconcile)
src/bronze.py                 raw ingest, CSV schema-drift handling, incremental files
src/silver.py                 typing, conforming, dedupe, validation, SCD2
src/gold.py                   star schema, point-in-time joins, SPC anomaly detection
src/run_pipeline.py           orchestrator, OPTIMIZE/Z-ORDER, run report
src/query.py                  runs sql/analytics_queries.sql
src/explain.py                performance lab: plans and measured timings
```

## Data quality

Eleven defect classes are injected on purpose and handled downstream: duplicates,
nulls, `-999` sentinels, impossible physics, casing and whitespace drift, two
timestamp formats, new columns appearing mid-stream, orphan foreign keys,
late-arriving rows, impossible yields, unknown sensors.

Every layer asserts `rows_in == rows_out + quarantined + deduped`. Results land in
`_control/dq_results`; rejected rows land in `silver/_quarantine/` tagged with the
rule they broke and the `run_id` that rejected them, so they can be replayed.

Last run: 27,496 rows quarantined of 3.16M (0.87%), all reconciliations balanced.
