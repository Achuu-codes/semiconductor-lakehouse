# Running this on Databricks

Click-by-click, start to finish. Budget **2 to 3 hours** including signup.
Everything here works on **Databricks Free Edition** — no credit card.

The point of this folder: the pipeline code in `../src/` does not change at all.
Only the config does (`../config/pipeline_config_databricks.yaml`), which flips
storage from local paths to managed Unity Catalog tables.

---

## 1. Create the workspace (10 min)

1. Go to **databricks.com** → *Get started free* → choose **Free Edition**
   (not the 14-day premium trial — Free Edition does not expire).
2. Verify your email, pick a region close to you.
3. You land in a workspace with serverless compute and a default catalog
   called `workspace`. That is all this project needs.

---

## 2. Get the code in (15 min)

**Option A — Git folder (preferred).** Push this repo to GitHub first, then in
Databricks: **Workspace → Create → Git folder**, paste the HTTPS repo URL. This
is the professional path, it keeps the notebooks in version control, and it
gives you a public repo link for your resume.

**Option B — upload.** **Workspace → Users → your email → Create → Folder**
named `data_eng`, then drag in `src/`, `config/` and `databricks/`.

Either way the final layout must be:

```
<workspace folder>/data_eng/
    src/            config/            databricks/
```

`_bootstrap` assumes the notebook sits in `data_eng/databricks/`, so it can
find `../src`. If you put the files elsewhere, fix the `REPO` line there.

---

## 3. Run the setup notebook (20 min)

Open `databricks/00_setup` and **Run all**. It will:

- create schemas `landing`, `bronze`, `silver`, `gold`, `control`, `quarantine`
- create the Unity Catalog **volume** `workspace.landing.files`
- generate 12 days of simulated fab source files into that volume

Generation writes CSV through a FUSE mount, so it is slower than on a laptop —
a few minutes is normal. The Databricks config asks for 12 days instead of 30
for exactly this reason, and 12 days still contains the planted tool drift.

> If `CREATE CATALOG` fails, that is fine and expected on Free Edition — the
> notebook catches it and uses the existing `workspace` catalog.

---

## 4. Run the three layers (15 min)

Run in order, each with **Run all**:

| Notebook | What it proves |
|---|---|
| `01_bronze` | raw ingest, audit columns, schema drift absorbed, watermarks |
| `02_silver` | typing, dedupe, expectations, quarantine, reconciliation |
| `03_gold` | star schema, grain assertions, SPC, and **the finding** |

Then re-run `01_bronze`. It should ingest **nothing** — the watermark says
there is nothing new. That is your idempotency demo, and it is worth showing.

---

## 5. Turn it into a real Workflow (20 min)

This is what makes "Databricks Workflows" true rather than "I ran notebooks".

1. **Workflows → Create job**, name it `fab_lakehouse_daily`.
2. Task 1: `bronze`, type *Notebook*, point at `databricks/01_bronze`.
3. Task 2: `silver`, point at `02_silver`, set **Depends on → bronze**.
4. Task 3: `gold`, point at `03_gold`, set **Depends on → silver**.
5. Add job parameters `catalog` = `workspace` and `full_refresh` = `false`.
6. Add a schedule (daily 02:00), then **pause it** so it does not burn compute.
7. **Run now**. Screenshot the task graph — three boxes with arrows.

`workflow.json` in this folder is the same job as JSON if you prefer to import
it; replace `<YOUR_EMAIL>` first.

---

## 6. Build the dashboard (40 min)

1. **SQL → SQL Editor**. Free Edition gives you a serverless SQL warehouse.
2. Open `04_dashboard_queries.sql` and run query 1 to check the catalog name.
3. **Dashboards → Create dashboard**. Add one visualisation per query:
   - yield trend → **line**
   - yield by tool → **bar**, sorted ascending
   - ETCH_03 control chart → **line** with `daily_mean`, `ucl`, `lcl`
   - data quality results → **table**
   - quarantine by reason → **bar**
4. Screenshot it.

The control chart is the one to lead with. It shows the measured mean walking
out of its limits and staying out — the whole project in one picture.

---

## 7. What you can now say, truthfully

- "Built on **Databricks** with **PySpark** and **Delta Lake**"
- "Organised into **Bronze, Silver and Gold** layers"
- "Orchestrated as a **Databricks Workflow** with task dependencies"
- "Tables governed in **Unity Catalog**; raw files in a UC **volume**"
- "Built **dashboards** over the Gold layer"

Still **not** true after this, so do not claim it:

- Azure Data Factory
- Azure Data Lake Storage Gen2
- Power BI (unless you do the separate Power BI steps)

---

## Differences from the local run, and why

| | Local | Databricks |
|---|---|---|
| Storage | path-based Delta under `data/lakehouse/` | **managed Unity Catalog tables** |
| Landing | `data/landing/` | UC **volume** `workspace.landing.files` |
| Compute | `local[*]`, 8 shuffle partitions | **serverless**, Spark tunes itself |
| Orchestration | `run_pipeline.py` calling layers in turn | **Workflow** with `depends_on` |
| Days of data | 30 | 12 (FUSE writes are slower) |
| `OPTIMIZE` | explicit | mostly redundant — UC runs **predictive optimization** |

Three things genuinely differ in the *code path*, and all three are handled in
`src/common/spark.py`:

1. `get_spark()` returns the existing session instead of building one.
2. `Lakehouse` emits `catalog.schema.table` and uses `saveAsTable`, not `save`.
3. `is_empty()` avoids `.rdd`, and `plan_lines()` avoids `._jdf` — neither
   exists under **Spark Connect**, which is what serverless uses.

That third point is a good thing to mention unprompted. It shows you have
actually run on serverless rather than assumed it behaves like a cluster.
