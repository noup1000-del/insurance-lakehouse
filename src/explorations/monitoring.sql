-- Queries to follow the cost, the runs and the use of the lakehouse (ADR 0008).
--
-- Place in the flow: none. The pipeline does not load this folder. Run one query at a time in the SQL
-- editor, which asks for a value for every :name.
--   :catalog      insurance_dev
--   :group_prefix insurance_dev
--   :pipeline_id  bronze, silver or gold (ADR 0010): from the URL of the pipeline, or
--                 `databricks bundle summary -t dev`
--
-- System tables are made by Databricks and are read-only. They are some hours behind, so they are not
-- meant to follow a run that is busy. For that, use the UI or scripts/report_runs.py.
--
-- Exam §4: system tables (billing, lakeflow, access, query), pipeline event log. Exam §5: cost.

-- 1. DBUs per day and per job, pipeline or other product in the last 7 days, most expensive first.
-- lakeflow.jobs and lakeflow.pipelines hold one row per change of the settings, so QUALIFY keeps the
-- newest. Without it, a job that was changed ten times would count ten times.
-- A job named ssh-server-bootstrap is the connection of VS Code to Databricks compute. It costs DBUs for
-- as long as it is open.
-- Free Genie usage has its own line. It counts tokens and not compute, so the DBU alert leaves it out;
-- here a heavy Genie day stays visible (ADR 0008).
-- To get money instead of DBUs, join system.billing.list_prices on sku_name and the period. That table
-- does not work on Free Edition.
WITH jobs AS (
    SELECT job_id, name FROM system.lakeflow.jobs
    QUALIFY row_number() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) = 1),
pipelines AS (
    SELECT pipeline_id, name FROM system.lakeflow.pipelines
    QUALIFY row_number() OVER (PARTITION BY workspace_id, pipeline_id ORDER BY change_time DESC) = 1)
SELECT usage_date, billing_origin_product AS product,
    CASE WHEN sku_name = 'GENIE_FREE_USAGE' THEN 'free usage, not in the DBU alert'
        ELSE coalesce(jobs.name, pipelines.name, usage_metadata.job_name) END AS name,
    round(sum(usage_quantity), 2) AS dbus
FROM system.billing.usage
LEFT JOIN jobs ON usage_metadata.job_id = jobs.job_id
LEFT JOIN pipelines ON usage_metadata.dlt_pipeline_id = pipelines.pipeline_id
WHERE usage_unit = 'DBU' AND usage_date >= current_date() - INTERVAL 7 DAYS
GROUP BY ALL ORDER BY usage_date DESC, dbus DESC;

-- 2. Runs per task in the last 7 days: how often, how often failed, and how long.
-- A long run has one row per hour, so first add those up per run. result_state is only filled in the
-- last of them.
WITH runs AS (
    SELECT job_id, task_key, run_id, max(result_state) AS result,
        sum(timestampdiff(SECOND, period_start_time, period_end_time)) AS seconds
    FROM system.lakeflow.job_task_run_timeline
    WHERE period_start_time >= current_date() - INTERVAL 7 DAYS
    GROUP BY ALL)
SELECT job_id, task_key, count(*) AS runs, count_if(result NOT IN ('SUCCEEDED', 'SKIPPED')) AS not_succeeded,
    round(avg(seconds)) AS average_seconds, max(seconds) AS longest_seconds
FROM runs GROUP BY ALL ORDER BY job_id, task_key;

-- 3. Who read tables with personal data in the last 7 days. Before compute reads a table, it asks Unity
-- Catalog for temporary access to the files, and that request is in the audit log.
-- Gold is not in the list: it holds no direct personal data (ADR 0006).
-- A reader that is an ID and not an email address is a service. Predictive optimization is one: it reads
-- and writes tables to maintain them, and has the same ID in system.billing.usage.
-- Gotcha: the result holds email addresses. Do not send it by email or put it in the repo.
-- Exam §6: auditing.
SELECT user_identity.email AS who, split_part(request_params.table_full_name, '.', 2) AS schema_name,
    count(DISTINCT request_params.table_full_name) AS tables, count(*) AS requests, max(event_time) AS last_time
FROM system.access.audit
WHERE event_date >= current_date() - INTERVAL 7 DAYS
  AND service_name = 'unityCatalog' AND action_name = 'generateTemporaryTableCredential'
  AND split_part(request_params.table_full_name, '.', 1) = :catalog
  AND split_part(request_params.table_full_name, '.', 2) IN ('bronze', 'quarantine', 'silver', 'governance')
GROUP BY ALL ORDER BY requests DESC;

-- 4. How many rows broke each quality rule, per update of the pipeline. The event log has these counts
-- because of @dp.expect_all in the gate, so use the ID of insurance_bronze. Only the owner of the pipeline can read the event log.
-- `details` is JSON text, and the colon reads a field from it.
SELECT origin.update_id, min(timestamp) AS time, rule.name AS rule,
    sum(rule.passed_records) AS passed, sum(rule.failed_records) AS failed
FROM event_log(:pipeline_id)
LATERAL VIEW explode(from_json(details:flow_progress.data_quality.expectations,
    'array<struct<name: string, passed_records: bigint, failed_records: bigint>>')) AS rule
WHERE event_type = 'flow_progress'
GROUP BY ALL HAVING failed > 0 ORDER BY time DESC, failed DESC;

-- 5. Updates of the pipeline in the last 7 days: who started them, how they ended, and how long.
-- request_id stays the same when Databricks tries an update again, so attempts > 1 means a retry.
SELECT request_id, min(trigger_type) AS started_by, count(DISTINCT update_id) AS attempts,
    max_by(result_state, period_end_time) AS result, min(period_start_time) AS started,
    timestampdiff(SECOND, min(period_start_time), max(period_end_time)) AS seconds
FROM system.lakeflow.pipeline_update_timeline
WHERE pipeline_id = :pipeline_id AND period_start_time >= current_date() - INTERVAL 7 DAYS
GROUP BY request_id ORDER BY started DESC;

-- 6. DBUs per update of the pipeline in the last 7 days: what does one load cost?
-- Gotcha: this is not everything. Part of the DBUs of a pipeline has no update ID, on development days
-- more than half. The last row, without an update, shows how much that was.
-- Exam §5: cost of a workload from system tables.
WITH updates AS (
    SELECT update_id, max(update_type) AS update_type, max(trigger_type) AS started_by,
        min(period_start_time) AS started
    FROM system.lakeflow.pipeline_update_timeline WHERE pipeline_id = :pipeline_id GROUP BY update_id)
SELECT started, started_by, update_type, round(sum(usage_quantity), 2) AS dbus
FROM system.billing.usage
LEFT JOIN updates ON usage_metadata.dlt_update_id = update_id
WHERE usage_unit = 'DBU' AND usage_date >= current_date() - INTERVAL 7 DAYS
  AND usage_metadata.dlt_pipeline_id = :pipeline_id
GROUP BY ALL ORDER BY started DESC NULLS LAST;

-- 7. How long was the SQL warehouse on, and in how many of those minutes did a query run? The rest is
-- paid waiting: a warehouse costs the same whether it is busy or not, until auto stop.
-- A session starts with STARTING and ends with STOPPED. lead() puts the end next to the start; a
-- warehouse that is on now has no end yet.
-- 4 DBUs per hour is for size 2X-Small, the only one on Free Edition.
-- Exam §5: idle compute, auto stop.
WITH sessions AS (
    SELECT event_type, event_time AS started,
        coalesce(lead(event_time) OVER (PARTITION BY warehouse_id ORDER BY event_time),
            current_timestamp()) AS stopped
    FROM system.compute.warehouse_events
    WHERE event_type IN ('STARTING', 'STOPPED') AND event_time >= current_date() - INTERVAL 7 DAYS),
on_time AS (
    SELECT date(started) AS day, sum(timestampdiff(SECOND, started, stopped)) / 60 AS minutes_on
    FROM sessions WHERE event_type = 'STARTING' GROUP BY ALL),
busy_time AS (
    -- One row per minute that a query touches. DISTINCT, because queries can run at the same time.
    SELECT date(minute) AS day, count(DISTINCT minute) AS minutes_busy
    FROM system.query.history
    LATERAL VIEW explode(sequence(date_trunc('MINUTE', start_time), date_trunc('MINUTE', end_time),
        INTERVAL 1 MINUTE)) AS minute
    WHERE compute.warehouse_id IS NOT NULL AND start_time >= current_date() - INTERVAL 7 DAYS
    GROUP BY ALL)
SELECT day, round(minutes_on) AS minutes_on, minutes_busy, round(minutes_on / 60 * 4, 1) AS dbus
FROM on_time LEFT JOIN busy_time USING (day) ORDER BY day DESC;

-- 8. What did Predictive Optimization do in the last 7 days, and what did it cost? It maintains managed
-- tables by itself: ANALYZE (statistics), COMPACTION (small files), CLUSTERING and VACUUM.
-- The operation decides which numbers operation_metrics has, so it is a map and not a set of columns.
-- not_successful must be 0. The status then holds the reason, such as FAILED: TRANSACTION_CONFLICT_ERROR.
-- Gotchas: the table can be 12 hours behind, and the DBUs per operation are an estimate, because several
-- operations share compute. For what was really charged, use query 1.
-- Exam §5: Predictive Optimization, managed tables.
SELECT date(start_time) AS day, operation_type, schema_name,
    count(*) AS operations, count(DISTINCT table_name) AS tables,
    count_if(operation_status <> 'SUCCESSFUL') AS not_successful,
    sum(coalesce(operation_metrics['number_of_compacted_files'],
        operation_metrics['number_of_removed_files'])::BIGINT) AS files_replaced,
    round(sum(usage_quantity), 2) AS estimated_dbus
FROM system.storage.predictive_optimization_operations_history
WHERE catalog_name = :catalog AND start_time >= current_date() - INTERVAL 7 DAYS
GROUP BY ALL ORDER BY day DESC, estimated_dbus DESC;

-- 9. Failed queries and the 20 slowest on the SQL warehouse in the last 7 days: the details behind the
-- alert query_health. Search the statement ID in the query history to see the text and the profile.
-- waiting_seconds: the warehouse was starting or full, so a faster query would not have helped.
-- Gotcha: statement_text is <REDACTED> for most users. An error message can hold values from the data,
-- so this shows only the error class: the part between the first brackets.
-- Exam §4: query history. Exam §8: diagnosing slow queries.
SELECT start_time, statement_id, client_application, statement_type, execution_status,
    round(total_duration_ms / 1000, 1) AS seconds,
    round((coalesce(waiting_for_compute_duration_ms, 0) + coalesce(waiting_at_capacity_duration_ms, 0))
        / 1000, 1) AS waiting_seconds,
    regexp_extract(error_message, '\\[([A-Z0-9_.]+)\\]', 1) AS error_class
FROM system.query.history
WHERE compute.type = 'WAREHOUSE' AND start_time >= current_date() - INTERVAL 7 DAYS
QUALIFY execution_status = 'FAILED' OR row_number() OVER (ORDER BY total_duration_ms DESC) <= 20
ORDER BY execution_status = 'FAILED' DESC, seconds DESC;

-- 10. Who changed the access rules in the last 7 days: the details behind the alert security_changes.
-- parameters holds what was changed, and for a grant also to whom. The search for the names in that text
-- is wider than the alert, so it also finds test schemas.
-- workspace_id is 0 for all of these: they belong to the account and not to a workspace.
-- Gotcha: the result holds email addresses. Do not send it by email or put it in the repo.
-- Exam §4: audit log. Exam §6: auditing.
SELECT event_time, user_identity.email AS who, action_name, response.status_code AS status,
    source_ip_address, to_json(request_params) AS parameters
FROM system.access.audit
WHERE event_date >= current_date() - INTERVAL 7 DAYS
  AND service_name IN ('unityCatalog', 'accounts', 'tagging')
  AND (action_name IN ('updatePermissions', 'createPolicy', 'updatePolicy', 'deletePolicy', 'createFunction',
        'deleteFunction', 'createGroup', 'removeGroup')
    OR action_name RLIKE '^(create|[uU]pdate|delete).*Tag|^(add|remove)Principals?(To|From)Group$'
    OR (action_name IN ('updateCatalog', 'updateSchema', 'updateTables')
        AND map_contains_key(request_params, 'owner') AND NOT map_contains_key(request_params, 'internal')))
  AND (contains(to_json(request_params), :catalog) OR contains(to_json(request_params), :group_prefix)
    OR to_json(request_params) RLIKE 'data_class|row_scope')
ORDER BY event_time DESC;
