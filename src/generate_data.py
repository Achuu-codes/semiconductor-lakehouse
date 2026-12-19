"""
=============================================================================
 SYNTHETIC SOURCE DATA GENERATOR  --  Semiconductor Fab
=============================================================================
 WHY THIS FILE EXISTS
 --------------------
 A data engineer almost never owns the source systems. In a real fab you
 would receive:
   * MES  (Manufacturing Execution System)  -> JSON pulled from an API
   * Historian / SCADA                      -> CSV dumps of sensor telemetry
   * Metrology & inspection tools           -> CSV
   * Wafer sort / E-test                    -> CSV
   * Master data (equipment, product)       -> CSV, changes slowly

 This script fakes those five systems so the pipeline has something real to
 chew on. It DELIBERATELY injects the data-quality defects that real source
 systems produce, because the whole point of Bronze/Silver/Gold is surviving
 dirty input. Every defect injected here is handled somewhere downstream --
 see docs/INTERVIEW_DEFENSE.md for the mapping.

 DEFECTS INJECTED (memorise this list, it is interview gold):
   1. Duplicate rows            - historian replays a batch after a network blip
   2. Null critical fields      - sensor offline, value missing
   3. Sentinel values (-999)    - legacy tool writes -999 instead of NULL
   4. Out-of-range physics      - pressure of 1e6 mTorr is impossible
   5. Casing / whitespace drift - "etch_03 " vs "ETCH_03"
   6. Mixed timestamp formats   - ISO vs "YYYY/MM/DD HH:MM:SS"
   7. Schema drift              - a new sensor column appears partway through
   8. Orphan foreign keys       - telemetry for a lot MES never reported
   9. Late-arriving records     - yield for day 3 shows up in the day 9 file
  10. Impossible measures       - yield_pct > 100 or negative good_die
  11. New columns mid-stream   - test floor software adds fab_shift (day 15+)

 SIGNAL PLANTED ON PURPOSE:
   Tool ETCH_03 starts drifting (chamber pressure creeps up) from day 8.
   Wafers processed on ETCH_03 after that date lose ~7% yield. The Gold
   layer must surface this. This is the "so what" of the whole project --
   an interviewer will ask "what did your pipeline actually find?" and this
   is your answer.
=============================================================================
"""
from __future__ import annotations

import csv
import io
import json
import os
import random
import sys
from datetime import datetime, timedelta, date
from pathlib import Path

# --------------------------------------------------------------------------
# Config. Deterministic seed => the same data every run => reproducible demos.
# An interviewer asking "can I see it run?" must get identical numbers.
# --------------------------------------------------------------------------
SEED = 42
START_DATE = date(2026, 11, 1)
WAFERS_PER_LOT = 25         # industry standard cassette size
TELEMETRY_SAMPLES_PER_RUN = 18   # sensor readings per lot-step run
DRIFT_TOOL = "ETCH_03"

# Volume and timing come from config so the same generator can produce 30 days
# locally and a smaller set on Databricks, where files are written through a
# FUSE-mounted volume and 460 MB of CSV is needlessly slow to create.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from common.spark import CFG            # noqa: E402

_G = CFG.get("generator") or {}
N_DAYS = int(_G.get("n_days", 30))
LOTS_PER_DAY = int(_G.get("lots_per_day", 150))
DRIFT_START_DAY = int(_G.get("drift_start_day", 18))
SCHEMA_DRIFT_DAY = int(_G.get("schema_drift_day", 15))

ROOT = Path(__file__).resolve().parents[1]
LANDING = CFG.landing

random.seed(SEED)

# --------------------------------------------------------------------------
# Master data. In a fab this lives in SAP / a config DB and changes rarely.
# It becomes the DIMENSIONS of our star schema in Gold.
# --------------------------------------------------------------------------
TOOL_TYPES = {
    "LITHO": ("ASML", 2),
    "ETCH": ("Lam Research", 4),
    "CVD": ("Applied Materials", 3),
    "CMP": ("Ebara", 2),
    "IMPLANT": ("Axcelis", 1),
}

PROCESS_STEPS = [
    # (step_seq, step_name, tool_type)
    (10, "LITHO_GATE", "LITHO"),
    (20, "ETCH_POLY", "ETCH"),
    (30, "CVD_OXIDE", "CVD"),
    (40, "CMP_PLANARIZE", "CMP"),
    (50, "IMPLANT_SD", "IMPLANT"),
    (60, "ETCH_CONTACT", "ETCH"),
]

SENSORS = {
    "chamber_pressure_mtorr": (95.0, 4.0, "mTorr"),
    "rf_power_w": (1500.0, 40.0, "W"),
    "gas_flow_sccm": (220.0, 8.0, "sccm"),
    "chamber_temp_c": (65.0, 2.0, "C"),
}
# Schema drift: this sensor only starts being reported on day 15 onwards.
LATE_SENSOR = "endpoint_signal_au"


def build_equipment() -> list[dict]:
    rows = []
    for ttype, (vendor, n) in TOOL_TYPES.items():
        for i in range(1, n + 1):
            tool_id = f"{ttype}_{i:02d}"
            rows.append({
                "tool_id": tool_id,
                "tool_type": ttype,
                "vendor": vendor,
                "fab_id": "FAB1",
                "area": {"LITHO": "PHOTO", "ETCH": "ETCH", "CVD": "THINFILM",
                         "CMP": "PLANAR", "IMPLANT": "IMPLANT"}[ttype],
                "chamber_count": random.choice([1, 2, 4]),
                "install_date": (date(2019, 1, 1) + timedelta(days=random.randint(0, 1800))).isoformat(),
                "status": "ACTIVE",
            })
    return rows


def build_products() -> list[dict]:
    return [
        {"product_id": "P7N-A1", "product_name": "MobileSoC A1", "tech_node_nm": 7,
         "die_per_wafer": 620, "target_yield_pct": 88.0},
        {"product_id": "P14-B2", "product_name": "AutoMCU B2", "tech_node_nm": 14,
         "die_per_wafer": 410, "target_yield_pct": 92.0},
        {"product_id": "P28-C3", "product_name": "PowerIC C3", "tech_node_nm": 28,
         "die_per_wafer": 230, "target_yield_pct": 95.0},
    ]


EQUIPMENT = build_equipment()
PRODUCTS = build_products()
TOOLS_BY_TYPE: dict[str, list[str]] = {}
for e in EQUIPMENT:
    TOOLS_BY_TYPE.setdefault(e["tool_type"], []).append(e["tool_id"])


def _mess_up_tool_id(tool_id: str) -> str:
    """Defect #5: casing / whitespace drift from inconsistent source systems."""
    r = random.random()
    if r < 0.03:
        return tool_id.lower()
    if r < 0.05:
        return f" {tool_id} "
    return tool_id


def _fmt_ts(ts: datetime, allow_drift: bool = True) -> str:
    """Defect #6: ~4% of rows use a non-ISO timestamp format."""
    if allow_drift and random.random() < 0.04:
        return ts.strftime("%Y/%m/%d %H:%M:%S")
    return ts.isoformat(sep=" ", timespec="seconds")


# --------------------------------------------------------------------------
# MAIN GENERATION
# --------------------------------------------------------------------------
def generate() -> None:
    for sub in ("mes_lots", "telemetry", "inspection", "yield", "reference"):
        (LANDING / sub).mkdir(parents=True, exist_ok=True)

    # ---- reference / master data -----------------------------------------
    _write_csv(LANDING / "reference" / "equipment_master.csv", EQUIPMENT)
    _write_csv(LANDING / "reference" / "product_master.csv", PRODUCTS)

    # An SCD2 opportunity: ETCH_03 gets relocated to a new area mid-month (effective day 20).
    # Same business key, changed attribute, effective from day 10. The Silver
    # layer must version this rather than overwrite it.
    v2 = [dict(e) for e in EQUIPMENT]
    for e in v2:
        if e["tool_id"] == DRIFT_TOOL:
            e["area"] = "ETCH_B"
            e["status"] = "MAINTENANCE_WATCH"
    _write_csv(LANDING / "reference" / "equipment_master_v2.csv", v2)

    pending_yield: list[dict] = []   # holds late-arriving yield rows

    for day_idx in range(N_DAYS):
        d = START_DATE + timedelta(days=day_idx)
        day_no = day_idx + 1
        ds = d.isoformat()

        lot_rows: list[dict] = []
        tele_rows: list[dict] = []
        insp_rows: list[dict] = []
        yield_rows: list[dict] = []

        for lot_n in range(LOTS_PER_DAY):
            lot_id = f"LOT{d.strftime('%y%m%d')}{lot_n:03d}"
            product = random.choice(PRODUCTS)
            lot_start = datetime.combine(d, datetime.min.time()) + timedelta(
                minutes=random.randint(0, 1200))

            drift_hit = False   # did this lot touch the drifting tool?
            cursor = lot_start

            for seq, step_name, ttype in PROCESS_STEPS:
                tool_id = random.choice(TOOLS_BY_TYPE[ttype])
                chamber = f"CH{random.randint(1, 2)}"
                recipe = f"{step_name}_R{random.randint(1, 3)}"
                run_start = cursor + timedelta(minutes=random.randint(5, 40))
                run_end = run_start + timedelta(minutes=random.randint(20, 55))
                cursor = run_end

                is_drifting = (tool_id == DRIFT_TOOL and day_no >= DRIFT_START_DAY)
                if is_drifting:
                    drift_hit = True

                # ---- MES: one record per WAFER per STEP ------------------
                for w in range(1, WAFERS_PER_LOT + 1):
                    lot_rows.append({
                        "lot_id": lot_id,
                        "wafer_id": f"{lot_id}-W{w:02d}",
                        "product_id": product["product_id"],
                        "step_seq": seq,
                        "process_step": step_name,
                        "tool_id": _mess_up_tool_id(tool_id),
                        "chamber_id": chamber,
                        "recipe_id": recipe,
                        "start_time": _fmt_ts(run_start),
                        "end_time": _fmt_ts(run_end),
                        "operator_id": f"OP{random.randint(100, 140)}",
                        "lot_status": "COMPLETE",
                        "source_system": "MES",
                    })

                # ---- Telemetry: chamber sensors during the run -----------
                tele_rows.extend(_telemetry_for_run(
                    lot_id, tool_id, chamber, recipe, run_start, run_end,
                    day_no, is_drifting))

                # ---- Inspection: only ~18% of wafers get measured --------
                for w in range(1, WAFERS_PER_LOT + 1):
                    if random.random() > 0.18:
                        continue
                    insp_rows.append(_inspection_row(
                        lot_id, w, step_name, tool_id, run_end, is_drifting))

            # ---- Yield / E-test: one row per wafer, at end of line -------
            base = product["target_yield_pct"]
            for w in range(1, WAFERS_PER_LOT + 1):
                y = random.gauss(base, 2.5)
                if drift_hit:
                    y -= random.gauss(7.0, 1.2)      # the planted signal
                y = max(40.0, min(99.9, y))
                total_die = product["die_per_wafer"]
                good = int(round(total_die * y / 100.0))
                row = {
                    "wafer_id": f"{lot_id}-W{w:02d}",
                    "lot_id": lot_id,
                    "product_id": product["product_id"],
                    "test_time": _fmt_ts(datetime.combine(d, datetime.min.time())
                                         + timedelta(hours=random.randint(20, 30))),
                    "total_die": total_die,
                    "good_die": good,
                    "yield_pct": round(good / total_die * 100.0, 3),
                    "bin_param_fail": max(0, total_die - good - random.randint(0, 12)),
                    "bin_open_short": random.randint(0, 12),
                    "test_tool_id": f"ETEST_{random.randint(1, 3):02d}",
                }
                # Defect #7b: REAL schema drift. From day 15 the test floor
                # upgrades its software and starts emitting two extra columns.
                # Bronze must absorb this without failing; Delta mergeSchema
                # handles it, and rows before day 15 simply carry NULLs.
                if day_no >= SCHEMA_DRIFT_DAY:
                    row["fab_shift"] = random.choice(["A", "B", "C"])
                    row["test_program_rev"] = f"TP{random.randint(4, 7)}.{random.randint(0, 9)}"
                # Defect #10: a few physically impossible yield rows.
                if random.random() < 0.004:
                    row["yield_pct"] = round(random.uniform(100.5, 140.0), 3)
                if random.random() < 0.003:
                    row["good_die"] = -abs(random.randint(1, 20))
                # Defect #9: ~5% of rows arrive several days late.
                if random.random() < 0.05:
                    pending_yield.append((day_idx + random.randint(2, 5), row))
                else:
                    yield_rows.append(row)

        # flush any late rows whose "arrival day" is today
        still_pending = []
        for arrive_day, row in pending_yield:
            if arrive_day <= day_idx:
                yield_rows.append(row)
            else:
                still_pending.append((arrive_day, row))
        pending_yield = still_pending

        # Defect #1: duplicate a slice of telemetry (historian replay)
        if tele_rows:
            dupes = random.sample(tele_rows, max(1, len(tele_rows) // 50))
            tele_rows.extend([dict(r) for r in dupes])
        # Duplicate some MES rows too (API pagination bug)
        if lot_rows and random.random() < 0.6:
            lot_rows.extend([dict(r) for r in random.sample(lot_rows, len(lot_rows) // 100 or 1)])

        # ---- write the day's files ---------------------------------------
        _write_jsonl(LANDING / "mes_lots" / f"mes_lots_{ds}.jsonl", lot_rows)
        _write_csv(LANDING / "telemetry" / f"telemetry_{ds}.csv", tele_rows)
        _write_csv(LANDING / "inspection" / f"inspection_{ds}.csv", insp_rows)
        _write_csv(LANDING / "yield" / f"yield_{ds}.csv", yield_rows)

        print(f"  {ds}  mes={len(lot_rows):>7,}  telemetry={len(tele_rows):>7,}  "
              f"inspection={len(insp_rows):>6,}  yield={len(yield_rows):>6,}")

    # Defect #8: orphan telemetry -- a file referencing lots MES never sent.
    orphan_day = START_DATE + timedelta(days=N_DAYS - 1)
    orphans = []
    for i in range(400):
        orphans.append({
            "event_time": _fmt_ts(datetime.combine(orphan_day, datetime.min.time())
                                  + timedelta(minutes=i)),
            "tool_id": "ETCH_01", "chamber_id": "CH1",
            "recipe_id": "ETCH_POLY_R1",
            "lot_id": f"LOTGHOST{i:04d}",          # never present in MES
            "sensor_name": "chamber_pressure_mtorr",
            "sensor_value": round(random.gauss(95, 4), 3),
            "unit": "mTorr",
        })
    _append_csv(LANDING / "telemetry" / f"telemetry_{orphan_day.isoformat()}.csv", orphans)
    print(f"\n  injected {len(orphans)} orphan telemetry rows (unknown lot_id)")


def _telemetry_for_run(lot_id, tool_id, chamber, recipe, run_start, run_end,
                       day_no, is_drifting) -> list[dict]:
    rows = []
    span = (run_end - run_start).total_seconds()
    sensors = dict(SENSORS)
    # Defect #7 / schema drift: a new sensor appears from day 15 onwards.
    if day_no >= SCHEMA_DRIFT_DAY:
        sensors[LATE_SENSOR] = (0.75, 0.05, "au")

    for i in range(TELEMETRY_SAMPLES_PER_RUN):
        ts = run_start + timedelta(seconds=span * i / TELEMETRY_SAMPLES_PER_RUN)
        for sname, (mean, sd, unit) in sensors.items():
            val = random.gauss(mean, sd)
            # the planted drift: pressure creeps up on the bad tool
            if is_drifting and sname == "chamber_pressure_mtorr":
                val += 11.0 + random.gauss(0, 1.5)
            # Defect #3: legacy sentinel instead of NULL
            if random.random() < 0.004:
                val = -999.0
            # Defect #4: impossible physics (bad ADC read)
            elif random.random() < 0.002:
                val = random.uniform(1e5, 1e6)
            rec = {
                "event_time": _fmt_ts(ts),
                "tool_id": _mess_up_tool_id(tool_id),
                "chamber_id": chamber,
                "recipe_id": recipe,
                "lot_id": lot_id,
                "sensor_name": sname,
                "sensor_value": round(val, 3),
                "unit": unit,
            }
            # Defect #2: null value when the sensor dropped out
            if random.random() < 0.006:
                rec["sensor_value"] = ""
            rows.append(rec)
    return rows


def _inspection_row(lot_id, w, step_name, tool_id, run_end, is_drifting) -> dict:
    itype = random.choice(["DEFECT_COUNT", "CD_NM", "THICKNESS_NM", "OVERLAY_NM"])
    spec = {
        "DEFECT_COUNT": (0.0, 25.0, 8.0, 4.0, "count"),
        "CD_NM": (42.0, 48.0, 45.0, 1.1, "nm"),
        "THICKNESS_NM": (190.0, 210.0, 200.0, 4.0, "nm"),
        "OVERLAY_NM": (-6.0, 6.0, 0.0, 2.0, "nm"),
    }[itype]
    lo, hi, mean, sd, unit = spec
    val = random.gauss(mean, sd)
    if is_drifting and itype in ("CD_NM", "DEFECT_COUNT"):
        val += sd * 2.2      # the drift shows up in metrology too
    return {
        "inspection_id": f"INS{random.getrandbits(40):011d}",
        "wafer_id": f"{lot_id}-W{w:02d}",
        "lot_id": lot_id,
        "process_step": step_name,
        "inspection_type": itype,
        "measured_value": round(val, 4),
        "unit": unit,
        "spec_low": lo,
        "spec_high": hi,
        "inspection_time": _fmt_ts(run_end + timedelta(minutes=random.randint(10, 120))),
        "inspection_tool_id": f"INSP_{random.randint(1, 4):02d}",
        "source_tool_id": _mess_up_tool_id(tool_id),
    }


# --------------------------------------------------------------------------
# tiny IO helpers
# --------------------------------------------------------------------------
def _write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        path.write_text("")
        return
    # union of keys, because schema drift means later rows have extra columns
    cols: list[str] = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    with path.open("w", newline="") as f:
        wtr = csv.DictWriter(f, fieldnames=cols, restval="")
        wtr.writeheader()
        wtr.writerows(rows)


def _append_csv(path: Path, rows: list[dict]) -> None:
    """Add rows to an existing CSV by rewriting the file whole.

    This looks wasteful and is deliberate. A Databricks Volume is a FUSE mount
    that supports neither append mode nor seeking, so `open(path, "a")` fails
    with `OSError: [Errno 29] Illegal seek` -- it has to seek to end-of-file
    before it can write. Reading the file and rewriting it costs nothing at
    these sizes (tens of MB) and means one code path works on a local disk and
    on a volume alike, which is the whole point of the storage abstraction.
    """
    # newline="" is load-bearing: read_text() applies universal-newline
    # translation, which would turn the CRLFs csv wrote into bare LFs and
    # silently rewrite every existing line ending.
    with path.open("r", newline="") as f:
        existing = f.read()
    lines = existing.splitlines()
    if not lines:
        return
    header = lines[0].split(",")
    buf = io.StringIO()
    csv.DictWriter(buf, fieldnames=header, restval="",
                   extrasaction="ignore").writerows(rows)
    # csv writes CRLF line endings; make sure we do not glue the new rows onto
    # the last existing one if the file happens not to end with a terminator.
    if not existing.endswith(("\n", "\r")):
        existing += "\r\n"
    with path.open("w", newline="") as f:
        f.write(existing)
        f.write(buf.getvalue())


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    print(f"Generating {N_DAYS} days of fab source data into {LANDING}\n")
    generate()
    total = sum(f.stat().st_size for f in LANDING.rglob("*") if f.is_file())
    print(f"\nDone. Landing zone size: {total/1e6:.1f} MB")
