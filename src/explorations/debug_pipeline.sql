-- Queries to find out what went wrong in the pipeline (docs/technical-design.md, "How to debug").
--
-- Place in the flow: none. The pipeline does not load this folder. Run one query at a time in the SQL
-- editor, which asks for a value for every :name.
--   :catalog      insurance_dev
--   :pipeline_id  bronze, silver or gold (ADR 0010): from the URL of the pipeline, or
--                 `databricks bundle summary -t dev`
--
-- event_log() reads the event log of one pipeline. Only the owner of the pipeline can use it, and it
-- needs a SQL warehouse or a shared cluster.
--
-- Exam §4: pipeline event log, system tables. Exam §8: debugging.

-- 1. The errors of the last update, oldest first: the first one is usually the cause.
-- `error.exceptions` holds the chain of causes, and the last one is the most precise.
WITH events AS (SELECT * FROM event_log(:pipeline_id)),
last_update AS (
    SELECT max_by(origin.update_id, timestamp) AS id FROM events WHERE event_type = 'create_update')
SELECT timestamp, origin.flow_name, message, element_at(error.exceptions, -1).message AS cause
FROM events, last_update
WHERE origin.update_id = last_update.id AND level = 'ERROR'
ORDER BY timestamp;

-- 2. Time and rows per flow in the last day, slowest first. A flow that suddenly reads far more rows
-- has probably lost its progress, or its source was fully refreshed.
-- task_seconds is the work of all cores together, so it can be more than the elapsed time.
SELECT regexp_extract(statement_text, 'FLOW ([^ ]+)', 1) AS flow, start_time,
    round(total_duration_ms / 1000, 1) AS seconds, round(total_task_duration_ms / 1000, 1) AS task_seconds,
    read_rows, written_rows
FROM system.query.history
WHERE start_time > current_timestamp() - INTERVAL 1 DAY
  AND statement_text LIKE concat('REFRESH%', :catalog, '%')
ORDER BY total_task_duration_ms DESC LIMIT 50;

-- 3. Where is one record? Every row that ever arrived for a business key, and why it was rejected.
-- Shows no payload, because that holds personal data. A row with a blank key cannot be found this
-- way: look in the quarantine table for the file and the day.
SELECT entity, event_type, ingest_date, operation, sequence_ts, _quarantine_reasons, _warnings, _file_path
FROM IDENTIFIER(:catalog || '.bronze.checked_events')
WHERE contains(to_json(payload), concat('"', :record_id, '"'))
ORDER BY ingest_date, sequence_ts;

-- 4. Life days that were refused, because too few keys arrived. Silver waits at the first one.
SELECT * FROM IDENTIFIER(:catalog || '.bronze.snapshot_days') WHERE NOT is_accepted ORDER BY day;

-- 5. Values that silver could not convert. They are null there.
SELECT * FROM IDENTIFIER(:catalog || '.silver.conversion_failures') WHERE failed_rows > 0 ORDER BY day;
