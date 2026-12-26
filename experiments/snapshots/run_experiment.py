"""Run the tests for ADR 0004. Needs the secret scope of experiments/erasure, and in this folder:

    python life.py > snapshot_flows.sql
    databricks bundle deploy
    python run_experiment.py load 2026-01-01 2026-01-28   then: databricks bundle run snapshot_test
    python run_experiment.py load 2026-01-29 2026-01-30   then: databricks bundle run snapshot_test
    python run_experiment.py half                         then: databricks bundle run snapshot_test
    python run_experiment.py rest                         then: databricks bundle run snapshot_test

Use `python run_experiment.py show` after each run. The run after `half` must fail, because of
option B. To see option A being refused:

    databricks bundle deploy --var python_flows=collect   (or lazy)
    databricks bundle run snapshot_test --var python_flows=collect --validate-only
"""

# This script plays the source: it copies Life rows from bronze into its own table, in steps, so
# that new days arrive in the same run in which silver reads them. It never writes to bronze. See
# ADR 0004.
import os
import sys

from databricks.connect import DatabricksSession
from life import TABLES

# The schema of the experiment, the bronze table it copies from, and an extra day that does not
# exist in the real data.
S = "insurance_dev.snapshot_test"
BRONZE = "insurance_dev.bronze.raw_events"
NEXT_DAY = "2026-02-01"

# On Databricks compute these variables point to the local Spark session. Databricks Connect must
# start its own serverless session, so they are removed for this process.
for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
    os.environ.pop(name, None)
spark = DatabricksSession.builder.serverless(True).getOrCreate()


# Copies the given days. The pipeline reads source_rows as a stream, so rows are only ever added.
def load(first_day: str, last_day: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {S}.erasure_log (customer_hash STRING)")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.source_rows
        (ingest_date DATE, event_type STRING, payload VARIANT, file STRING)""")
    spark.sql(f"""INSERT INTO {S}.source_rows
        SELECT ingest_date, event_type, payload, _file_path FROM {BRONZE}
        WHERE entity = 'life' AND event_type IN {tuple(TABLES)}
          AND ingest_date BETWEEN '{first_day}' AND '{last_day}'""")


def add_day(condition: str) -> None:
    """Send part of a new day: a copy of the last real one."""
    keys = ", ".join(f"payload:{key}::string" for key, _, _ in TABLES.values())
    spark.sql(f"""INSERT INTO {S}.source_rows
        SELECT DATE'{NEXT_DAY}', event_type, payload, file FROM {S}.source_rows
        WHERE ingest_date = '2026-01-30' AND crc32(coalesce({keys}, '')) % 2 {condition}""")


# A cut-off delivery. crc32 of the key splits the rows the same way every time, so that `rest`
# delivers exactly the missing ones.
def half() -> None:
    add_day("= 0")


def rest() -> None:
    add_day("= 1")


def show() -> None:
    """Per target: versions, current rows, deleted keys, reopened keys, first and last start."""
    for method in ("sql", "mv"):
        for table, (key, _, _) in TABLES.items():
            row = spark.sql(f"""
                WITH versions AS (
                    SELECT *, lead(__START_AT) OVER (PARTITION BY {key} ORDER BY __START_AT) AS next
                    FROM {S}.{method}_{table})
                SELECT count(*) AS versions, count_if(__END_AT IS NULL) AS current,
                    count_if(__END_AT IS NOT NULL AND next IS NULL) AS deleted,
                    count_if(next <> __END_AT) AS reopened,
                    min(__START_AT)::string AS first, max(__START_AT)::string AS last
                FROM versions""").first()
            print(f"{method}_{table}", row.asDict())
    reasons = f"SELECT explode(reasons) AS reason FROM {S}.quarantine"
    print(spark.sql(f"SELECT reason, count(*) FROM ({reasons}) GROUP BY 1").collect())


if __name__ == "__main__":
    globals()[sys.argv[1]](*sys.argv[2:])
