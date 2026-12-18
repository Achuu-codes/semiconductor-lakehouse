-- ===========================================================================
--  GOLD LAYER ANALYTICS  --  the questions the fab actually asks
-- ===========================================================================
--  Every query here is a business question first and a SQL exercise second.
--  Learn to WRITE these, not just read them: SQL is the part of a data
--  engineering interview that is tested live, and window functions are the
--  single most common area where freshers fall down.
--
--  Run them:  python src/query.py            (runs all, prints results)
--             python src/query.py 7          (runs query 7 only)
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- Q1. Fab-level daily yield trend.
--     Technique: basic aggregate + weighted rate.
--     TRAP: avg(yield_pct) averages per-wafer percentages, which is only
--     correct when every wafer has the same die count. The honest number is
--     sum(good_die)/sum(total_die). Know the difference; interviewers ask.
-- ---------------------------------------------------------------------------
SELECT test_date,
       count(*)                                   AS wafers,
       round(avg(yield_pct), 2)                   AS simple_avg_yield,
       round(100.0 * sum(good_die) / sum(total_die), 2) AS die_weighted_yield
FROM   fact_wafer_yield
GROUP  BY test_date
ORDER  BY test_date;


-- ---------------------------------------------------------------------------
-- Q2. Which tools are costing us yield?
--     Technique: join a fact to an aggregate, rank, filter on a having-style
--     condition. This is the headline result of the whole project.
-- ---------------------------------------------------------------------------
SELECT tool_id,
       sum(wafers_processed)                            AS wafers,
       round(avg(avg_downstream_yield_pct), 2)          AS avg_yield,
       round(avg(out_of_spec_rate) * 100, 2)            AS oos_pct,
       round(avg(avg_chamber_pressure_mtorr), 1)        AS avg_pressure
FROM   agg_tool_daily
GROUP  BY tool_id
HAVING sum(wafers_processed) > 1000
ORDER  BY avg_yield ASC
LIMIT  10;


-- ---------------------------------------------------------------------------
-- Q3. Before/after impact of the ETCH_03 excursion.
--     Technique: CASE-based cohorting inside an aggregate. This is how you
--     quantify an incident in one query.
-- ---------------------------------------------------------------------------
SELECT CASE WHEN process_date < DATE'2026-11-18' THEN '1_before' ELSE '2_after' END AS period,
       count(DISTINCT process_date)              AS days,
       sum(wafers_processed)                     AS wafers,
       round(avg(avg_chamber_pressure_mtorr), 1) AS pressure_mtorr,
       round(avg(avg_downstream_yield_pct), 2)   AS yield_pct,
       round(avg(out_of_spec_rate) * 100, 1)     AS oos_pct
FROM   agg_tool_daily
WHERE  tool_id = 'ETCH_03'
GROUP  BY 1
ORDER  BY 1;


-- ---------------------------------------------------------------------------
-- Q4. 7-day moving average of yield per product.
--     Technique: WINDOW FUNCTION with a ROWS frame.
--     Know the difference cold:
--       ROWS   BETWEEN 6 PRECEDING AND CURRENT ROW -> physical, 7 rows
--       RANGE  BETWEEN ... -> logical, by value; ties are grouped together
--     A missing day silently shortens a ROWS window -- which is exactly why
--     dim_date exists, so you can join to a dense calendar first.
-- ---------------------------------------------------------------------------
SELECT product_id,
       test_date,
       round(avg_yield_pct, 2) AS yield_pct,
       round(avg(avg_yield_pct) OVER (
             PARTITION BY product_id
             ORDER BY test_date
             ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS yield_7d_ma
FROM   agg_yield_product_daily
ORDER  BY product_id, test_date;


-- ---------------------------------------------------------------------------
-- Q5. Day-over-day change, and the biggest single-day yield drops.
--     Technique: LAG. The classic "compare to previous row" question.
-- ---------------------------------------------------------------------------
WITH d AS (
  SELECT tool_id, process_date, avg_downstream_yield_pct AS y,
         lag(avg_downstream_yield_pct) OVER (PARTITION BY tool_id ORDER BY process_date) AS prev_y
  FROM   agg_tool_daily
)
SELECT tool_id, process_date,
       round(y, 2)          AS yield_pct,
       round(prev_y, 2)     AS prev_yield_pct,
       round(y - prev_y, 2) AS delta_pp
FROM   d
WHERE  prev_y IS NOT NULL
ORDER  BY delta_pp ASC
LIMIT  10;


-- ---------------------------------------------------------------------------
-- Q6. Rank tools within each tool_type by yield.
--     Technique: RANK vs DENSE_RANK vs ROW_NUMBER -- the most common SQL
--     interview question that exists.
--       ROW_NUMBER  1,2,3,4  always unique
--       RANK        1,2,2,4  ties share, then a gap
--       DENSE_RANK  1,2,2,3  ties share, no gap
-- ---------------------------------------------------------------------------
WITH t AS (
  SELECT e.tool_type, a.tool_id, avg(a.avg_downstream_yield_pct) AS avg_yield
  FROM   agg_tool_daily a
  JOIN   dim_equipment e ON e.tool_id = a.tool_id AND e.is_current
  GROUP  BY e.tool_type, a.tool_id
)
SELECT tool_type, tool_id, round(avg_yield, 2) AS avg_yield,
       row_number() OVER (PARTITION BY tool_type ORDER BY avg_yield DESC) AS rn,
       rank()       OVER (PARTITION BY tool_type ORDER BY avg_yield DESC) AS rnk,
       dense_rank() OVER (PARTITION BY tool_type ORDER BY avg_yield DESC) AS dense_rnk
FROM   t
ORDER  BY tool_type, rn;


-- ---------------------------------------------------------------------------
-- Q7. Worst-performing wafer in each lot (top-N per group).
--     Technique: ROW_NUMBER in a CTE then filter. You CANNOT filter on a
--     window function in WHERE, because WHERE runs before the window is
--     computed -- hence the subquery. Knowing WHY is the point.
--     Logical order: FROM -> WHERE -> GROUP BY -> HAVING -> WINDOW -> SELECT
--                    -> DISTINCT -> ORDER BY -> LIMIT
-- ---------------------------------------------------------------------------
WITH ranked AS (
  SELECT lot_id, wafer_id, yield_pct,
         row_number() OVER (PARTITION BY lot_id ORDER BY yield_pct ASC) AS rn
  FROM   fact_wafer_yield
)
SELECT lot_id, wafer_id, round(yield_pct, 2) AS yield_pct
FROM   ranked
WHERE  rn = 1
ORDER  BY yield_pct ASC
LIMIT  10;


-- ---------------------------------------------------------------------------
-- Q8. Yield by tool, but only for wafers that touched a drifting tool.
--     Technique: EXISTS / semi-join. Use EXISTS instead of IN when the inner
--     query can return NULLs -- `NOT IN (… NULL …)` returns no rows at all,
--     which is the most notorious silent bug in SQL.
-- ---------------------------------------------------------------------------
SELECT round(avg(y.yield_pct), 2) AS avg_yield_touched_etch03,
       count(*)                   AS wafers
FROM   fact_wafer_yield y
WHERE  EXISTS (SELECT 1
               FROM   fact_wafer_step s
               WHERE  s.wafer_id = y.wafer_id
                 AND  s.tool_id  = 'ETCH_03'
                 AND  s.process_date >= DATE'2026-11-18');


-- ---------------------------------------------------------------------------
-- Q9. SCD Type 2 point-in-time lookup: which AREA was each wafer step in,
--     according to the dimension as it stood ON THAT DAY?
--     Technique: range join on validity window. Note the half-open interval:
--     >= valid_from AND < valid_to. Using <= on both sides double-counts the
--     changeover day.
-- ---------------------------------------------------------------------------
SELECT e.tool_id, e.area, e.valid_from, e.valid_to, e.is_current,
       count(*) AS wafer_steps
FROM   fact_wafer_step s
JOIN   dim_equipment  e
       ON  s.equipment_key = e.equipment_key
WHERE  e.tool_id = 'ETCH_03'
GROUP  BY e.tool_id, e.area, e.valid_from, e.valid_to, e.is_current
ORDER  BY e.valid_from;


-- ---------------------------------------------------------------------------
-- Q10. Data quality trend: quarantine reasons over time.
--      Technique: this is the query that proves your pipeline is observable.
--      Being able to show it is worth more than any amount of talk about
--      "data quality frameworks".
-- ---------------------------------------------------------------------------
SELECT table_name, check_name, status,
       round(observed_value, 5) AS observed, detail
FROM   dq_results
ORDER  BY status DESC, table_name, check_name;


-- ---------------------------------------------------------------------------
-- Q11. Control-chart view: every day ETCH_03 breached its limits.
-- ---------------------------------------------------------------------------
SELECT run_date, sensor_name,
       round(daily_mean, 2)  AS daily_mean,
       round(baseline_mean, 2) AS baseline_mean,
       round(lcl, 2) AS lcl, round(ucl, 2) AS ucl,
       round(shift_sigma, 1) AS shift_sigma,
       round(breach_rate * 100, 1) AS breach_pct,
       is_anomaly
FROM   anomaly_tool_sensor_daily
WHERE  tool_id = 'ETCH_03' AND sensor_name = 'chamber_pressure_mtorr'
ORDER  BY run_date;


-- ---------------------------------------------------------------------------
-- Q12. Pipeline SLA: slowest tasks, to decide where to tune.
-- ---------------------------------------------------------------------------
SELECT layer, task, status,
       round(avg(duration_sec), 1) AS avg_sec,
       max(rows_out)               AS max_rows_out
FROM   pipeline_runs
GROUP  BY layer, task, status
ORDER  BY avg_sec DESC
LIMIT  12;
