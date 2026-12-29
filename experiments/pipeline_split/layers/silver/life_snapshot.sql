-- AUTO CDC from snapshot with a version query, as in src/silver/transformations/snapshot_tables.sql.
-- Place in the flow: none, a throwaway test (ADR 0010). After the split, snapshot_days is a materialized
-- view of another pipeline, and typed_life_claims reads a table of another pipeline.
-- The pattern is explained in the real file. Exam §1: AUTO CDC from snapshot.

CREATE OR REFRESH STREAMING TABLE life_claims_history;

CREATE FLOW life_claims_history_flow AS AUTO CDC INTO life_claims_history
FROM SNAPSHOT (
    SELECT * EXCEPT (ingest_date) FROM typed_life_claims
    WHERE ingest_date BETWEEN date_sub((SELECT version FROM current_snapshot_version()), 3)
                          AND (SELECT version FROM current_snapshot_version())
    QUALIFY row_number() OVER (PARTITION BY claim_id ORDER BY ingest_date DESC) = 1
)
WITH VERSION (
    SELECT day AS version FROM (
        SELECT day, is_accepted FROM snapshot_days
        WHERE NOT EXISTS (SELECT 1 FROM last_snapshot_version())
            OR day > (SELECT version FROM last_snapshot_version())
        ORDER BY day LIMIT 1)
    WHERE is_accepted
)
KEYS (claim_id)
STORED AS SCD TYPE 2;
