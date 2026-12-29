"""A small copy of bronze and the quality gate (ADR 0010).

Place in the flow: none, a throwaway test. run_experiment.py fills the table `source_rows`.

    source_rows -> checked_events -> snapshot_days

Table names have no schema here: the default schema of the pipeline is the test schema. So the same
name works for a table of this pipeline and for one of another pipeline.

Exam §1: streaming table or materialized view.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame


@dp.table
def checked_events() -> DataFrame:
    # skipChangeCommits: as in the real gate, so that a delete does not stop the stream.
    return spark.readStream.option("skipChangeCommits", "true").table("source_rows")


# A day is refused when it has less than half of the keys of the day before.
@dp.materialized_view
def snapshot_days() -> DataFrame:
    return spark.sql("""
        SELECT *, coalesce(keys >= 0.5 * lag(keys) OVER (ORDER BY day), true) AS is_accepted
        FROM (SELECT ingest_date AS day, count(DISTINCT claim_id) AS keys
              FROM checked_events WHERE entity = 'life' GROUP BY 1)""")
