"""
=============================================================================
 REUSABLE DATA QUALITY FRAMEWORK
=============================================================================
 The resume line is "reusable data quality checks for schema validation,
 deduplication, null handling, reconciliation and invalid-record quarantine".
 This file is that line. Read it until you can rebuild it from memory.

 THE CENTRAL DESIGN DECISION
 ---------------------------
 Most beginners filter bad rows away:
       df = df.filter(col("yield_pct").between(0, 100))
 That is wrong in a production pipeline, for two reasons:
   * The rows vanish silently. Nobody can answer "how much did we drop and
     why?", so nobody notices when 40% of a feed goes bad overnight.
   * You cannot reprocess them once the source file has rotated away.

 Instead we use the QUARANTINE pattern:
   1. Evaluate every rule in ONE pass, tagging each row with the names of the
      rules it broke (an array column, _dq_errors).
   2. Split: rows with an empty array go to Silver; the rest go to a
      quarantine Delta table, WITH the reason and the run_id attached.
   3. Record aggregate pass/fail rates in _control/dq_results.
 Nothing is lost, everything is explainable, and a fix is a re-run of the
 quarantine table rather than a re-pull from the source system.

 WHY ONE PASS AND NOT ONE FILTER PER RULE
 ----------------------------------------
 Ten separate .filter() calls means Spark evaluates the source ten times
 unless it can fuse them. Building a single array of failure labels keeps it
 to one scan and gives you multi-reason rows ("null AND out of range"), which
 single filters cannot express.

 THE FOUR CLASSES OF CHECK (use these words in the interview)
 ------------------------------------------------------------
   Schema       - do the columns and types I expect actually exist?
   Row-level    - is this individual row valid? (null, range, format, FK)
   Aggregate    - is the batch as a whole plausible? (row count, null rate)
   Reconciliation - do the numbers balance?  in = out + quarantined
=============================================================================
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


# ---------------------------------------------------------------------------
# 1. SCHEMA VALIDATION
# ---------------------------------------------------------------------------
def validate_schema(df: DataFrame, required: dict[str, str]) -> list[str]:
    """Return a list of problems: missing columns or unexpected types.

    We validate rather than blindly trust, because Bronze is read with
    schema-on-read. A source system adding or renaming a column must produce
    a loud, early failure -- not a silent column of nulls in Gold three weeks
    later. `required` maps column name -> simpleString type, e.g.
    {"lot_id": "string", "yield_pct": "double"}.
    """
    problems = []
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    for col_name, want in required.items():
        if col_name not in actual:
            problems.append(f"MISSING_COLUMN:{col_name}")
        elif actual[col_name] != want:
            problems.append(f"TYPE_MISMATCH:{col_name}:expected={want}:actual={actual[col_name]}")
    return problems


# ---------------------------------------------------------------------------
# 2. ROW-LEVEL EXPECTATIONS
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Expectation:
    """A named rule. `condition` must evaluate to TRUE for a GOOD row.

    Note the null trap: in SQL three-valued logic, NULL > 0 is NULL, not
    FALSE. A rule written as col('x') > 0 therefore does NOT catch nulls.
    We handle this in `apply_expectations` by treating a non-true result
    (false OR null) as a failure, which is almost always what you want.
    """
    name: str
    condition: Column
    severity: str = "ERROR"          # ERROR -> quarantine, WARN -> keep + flag


def apply_expectations(df: DataFrame,
                       expectations: Iterable[Expectation]) -> tuple[DataFrame, DataFrame]:
    """One pass. Returns (valid_df, quarantined_df).

    quarantined_df carries `_dq_errors`, an array of the rule names it broke.
    """
    expectations = list(expectations)
    errors = [F.when(~F.coalesce(e.condition, F.lit(False)), F.lit(e.name))
              for e in expectations if e.severity == "ERROR"]
    warns = [F.when(~F.coalesce(e.condition, F.lit(False)), F.lit(e.name))
             for e in expectations if e.severity == "WARN"]

    tagged = df.withColumn(
        "_dq_errors",
        F.array_compact(F.array(*errors)) if errors else F.array().cast("array<string>")
    ).withColumn(
        "_dq_warnings",
        F.array_compact(F.array(*warns)) if warns else F.array().cast("array<string>")
    )
    # cache: `tagged` is consumed twice (valid + quarantine). Without this,
    # Spark recomputes the whole upstream plan for each branch.
    tagged = tagged.cache()

    valid = tagged.where(F.size("_dq_errors") == 0).drop("_dq_errors")
    bad = tagged.where(F.size("_dq_errors") > 0).drop("_dq_warnings")
    return valid, bad


# ---------------------------------------------------------------------------
# 3. DEDUPLICATION
# ---------------------------------------------------------------------------
def dedupe(df: DataFrame, keys: list[str], order_by: str | None = None,
           ascending: bool = False) -> DataFrame:
    """Keep ONE row per business key.

    WHY NOT dropDuplicates()?
      dropDuplicates(keys) keeps an ARBITRARY row from each group -- it is
      non-deterministic across runs because it depends on partition order.
      That makes your pipeline irreproducible, which is unacceptable when a
      number has to tie out twice.
      Instead we rank deterministically by a tie-break column (usually the
      source timestamp or ingest time) and keep rank 1. Same input => same
      output, every time.

    WHY row_number() AND NOT rank()?
      rank() emits ties (1,1,3); row_number() always gives exactly one winner.
    """
    if order_by is None:
        return df.dropDuplicates(keys)
    order_col = F.col(order_by).asc() if ascending else F.col(order_by).desc()
    w = Window.partitionBy(*[F.col(k) for k in keys]).orderBy(order_col)
    return (df.withColumn("_rn", F.row_number().over(w))
              .where(F.col("_rn") == 1)
              .drop("_rn"))


def duplicate_count(df: DataFrame, keys: list[str]) -> int:
    """How many rows would dedupe remove? Reported, not hidden."""
    return df.count() - df.select(*keys).distinct().count()


# ---------------------------------------------------------------------------
# 4. AGGREGATE CHECKS
# ---------------------------------------------------------------------------
def null_rates(df: DataFrame, cols: list[str]) -> dict[str, float]:
    """Null rate per column in a single pass over the data."""
    total = df.count()
    if total == 0:
        return {c: 0.0 for c in cols}
    exprs = [F.sum(F.col(c).isNull().cast("long")).alias(c) for c in cols]
    row = df.agg(*exprs).collect()[0]
    return {c: (row[c] or 0) / total for c in cols}


def referential_orphans(child: DataFrame, parent: DataFrame,
                        child_key: str, parent_key: str) -> DataFrame:
    """Rows in `child` whose foreign key has no match in `parent`.

    LEFT ANTI JOIN is the right tool: it returns exactly the unmatched left
    rows, never duplicates them (unlike a LEFT OUTER + filter on null, which
    can fan out if the parent key is not unique), and Spark can push it down.
    """
    return child.join(parent.select(F.col(parent_key).alias("_pk")).distinct(),
                      F.col(child_key) == F.col("_pk"), "left_anti")


# ---------------------------------------------------------------------------
# 5. RECONCILIATION
# ---------------------------------------------------------------------------
def reconcile(rows_in: int, rows_out: int, rows_quarantined: int,
              rows_deduped: int = 0) -> tuple[bool, str]:
    """The balance equation every layer must satisfy:

          rows_in == rows_out + rows_quarantined + rows_deduped

    If it does not balance, you have lost rows somewhere -- typically an
    inner join that silently dropped non-matching keys, or a filter you
    forgot you wrote. This single assertion catches more real bugs than any
    other check in this file.
    """
    expected = rows_out + rows_quarantined + rows_deduped
    ok = (rows_in == expected)
    msg = (f"in={rows_in:,} out={rows_out:,} quarantined={rows_quarantined:,} "
           f"deduped={rows_deduped:,} -> {'BALANCED' if ok else f'DRIFT={rows_in - expected:,}'}")
    return ok, msg


# ---------------------------------------------------------------------------
# 6. QUARANTINE TAGGING
# ---------------------------------------------------------------------------
def tag_quarantine(bad: DataFrame, run_id: str, source_table: str) -> DataFrame:
    """Stamp rejected rows with the context needed to investigate and replay
    them: which run rejected them, which table they were headed for, and when.

    NOTE this function does no IO. It used to write the Delta table itself,
    which meant the quality module had to know where tables live. Pulling the
    write out let the same checks run against local path-based tables and
    against Unity Catalog managed tables with no change -- the caller decides
    where it lands. Keeping transformation and IO separate is also what makes
    this function trivially unit-testable."""
    return (bad.withColumn("_run_id", F.lit(run_id))
               .withColumn("_source_table", F.lit(source_table))
               .withColumn("_quarantined_at", F.current_timestamp()))


# ---------------------------------------------------------------------------
# 7. SHARED COLUMN-LEVEL HELPERS
# ---------------------------------------------------------------------------
def clean_key(c: str) -> Column:
    """Business keys arrive as ' etch_03 ', 'ETCH_03', 'Etch_03'. If you do
    not conform them, your join silently produces three different tools and
    your yield-by-tool report is nonsense. Trim then upper, always, on every
    key column, at the Silver boundary."""
    return F.upper(F.trim(F.col(c)))


def parse_ts(c: str, formats: tuple[str, ...] = ("yyyy-MM-dd HH:mm:ss",
                                                 "yyyy/MM/dd HH:mm:ss",
                                                 "yyyy-MM-dd'T'HH:mm:ss")) -> Column:
    """Source systems emit more than one timestamp format. to_timestamp
    returns NULL on a format mismatch (Spark 3 'CORRECTED' parser policy), so
    coalescing over several candidate formats parses all of them without
    throwing. Anything still NULL afterwards is a genuine bad value and gets
    caught by a not-null expectation."""
    return F.coalesce(*[F.to_timestamp(F.col(c), fmt) for fmt in formats])
