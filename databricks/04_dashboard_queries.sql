-- ===========================================================================
--  DASHBOARD QUERIES  --  paste each into a Databricks SQL visualisation
-- ===========================================================================
--  Create a SQL Warehouse (Free Edition gives you a serverless one), then
--  SQL -> Dashboards -> New dashboard, and add one visualisation per query.
--
--  Replace `workspace` below if you used a different catalog.
--
--  Suggested dashboard layout, in this order:
--    1. Yield trend            line chart      (query 1)
--    2. Yield by tool          bar chart       (query 2)
--    3. ETCH_03 control chart  line chart      (query 3)   <- the headline
--    4. Data quality           table           (query 4)
--    5. Pipeline run history   table           (query 5)
-- ===========================================================================


-- 1. FAB YIELD TREND -------------------------------------------------------
--    Line chart. X = test_date, Y = die_weighted_yield.
--    Use the die-weighted number, not the simple average: wafers carry
--    between 230 and 620 die, so averaging percentages weights a small wafer
--    the same as a large one.
SELECT test_date,
       round(100.0 * sum(good_die) / sum(total_die), 2) AS die_weighted_yield,
       count(*)                                         AS wafers_tested
FROM   workspace.gold.fact_wafer_yield
GROUP  BY test_date
ORDER  BY test_date;


-- 2. YIELD BY TOOL ---------------------------------------------------------
--    Horizontal bar chart, sorted ascending so the worst tool is unmissable.
SELECT tool_id,
       round(avg(avg_downstream_yield_pct), 2) AS avg_yield_pct,
       round(avg(out_of_spec_rate) * 100, 2)   AS out_of_spec_pct,
       sum(wafers_processed)                   AS wafers
FROM   workspace.gold.agg_tool_daily
GROUP  BY tool_id
ORDER  BY avg_yield_pct ASC;


-- 3. ETCH_03 CONTROL CHART -------------------------------------------------
--    Line chart. X = run_date. Series: daily_mean, ucl, lcl.
--    This is the picture that tells the whole story: the measured mean walks
--    out of its control limits and stays out.
SELECT run_date,
       round(daily_mean, 2)    AS daily_mean,
       round(ucl, 2)           AS upper_control_limit,
       round(lcl, 2)           AS lower_control_limit,
       round(shift_sigma, 1)   AS shift_sigma,
       is_anomaly
FROM   workspace.gold.anomaly_tool_sensor_daily
WHERE  tool_id = 'ETCH_03'
  AND  sensor_name = 'chamber_pressure_mtorr'
ORDER  BY run_date;


-- 4. DATA QUALITY RESULTS --------------------------------------------------
--    Table. Proves the pipeline checks itself.
SELECT layer, table_name, check_name, status,
       round(observed_value, 5) AS observed, detail
FROM   workspace.control.dq_results
WHERE  run_id = (SELECT max(run_id) FROM workspace.control.dq_results)
ORDER  BY status DESC, layer, table_name;


-- 5. PIPELINE RUN HISTORY --------------------------------------------------
--    Table. Duration per task, so you can see where the time goes.
SELECT layer, task, status,
       round(duration_sec, 1) AS seconds,
       rows_in, rows_out, rows_quarantined
FROM   workspace.control.pipeline_runs
WHERE  run_id = (SELECT max(run_id) FROM workspace.control.pipeline_runs)
ORDER  BY started_at;


-- 6. QUARANTINE BY REASON --------------------------------------------------
--    Bar chart. Every rejected row, grouped by the rule it broke.
SELECT reason, count(*) AS rows_rejected
FROM  (SELECT explode(_dq_errors) AS reason FROM workspace.quarantine.telemetry
       UNION ALL
       SELECT explode(_dq_errors)           FROM workspace.quarantine.wafer_yield)
GROUP BY reason
ORDER BY rows_rejected DESC;
