"""Silver: every version of every claim with its status, from a change data feed (ADR 0003, §8).

Place in the flow: silver -> silver -> gold. Reads the change data feed of
`silver.<entity>_claims_history`. `gold.claim_status_history` reads the result.

Steps:
1. One view per entity reads the feed: every insert, update and delete in the silver history.
2. One AUTO CDC flow per entity applies the changes to `silver.claim_status_versions`.

Helper module: src/silver/claim_status.py. The list of source tables comes from
src/common/domains.py.

Why a change data feed: a normal stream needs a source that only grows. AUTO CDC updates and deletes
rows in silver, and such a stream would fail, or skip them with skipChangeCommits. The feed gives
those changes as rows. This also works for a consumer outside the pipeline.

Why the history tables and not the current ones: a feed holds the net change per commit. A claim
that moves two steps in one load has one change in the current table, but two versions in the
history.

Why no filter on erasure requests here: a streaming table keeps the rows it already has. A filter
would stop new rows of a person, but not remove the old ones when the request comes later. Gold is a
materialized view and does that at once.

Gotcha: after a full refresh of a claims history, this table reads all versions again. That is safe,
because AUTO CDC recognises the keys (tested in experiments/silver). An append-only table would get
every row twice.

Exam §5: Change Data Feed. Exam §1: AUTO CDC, streaming table or materialized view.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import SourceTable, load_domains
from silver.claim_status import (
    CHANGE,
    COMMENT,
    IS_DELETE,
    IS_WANTED,
    KEYS,
    NAME,
    VERSION,
    claim_tables,
    version_columns,
)

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
SILVER = spark.conf.get("insurance.silver_schema")
TARGET = f"{SILVER}.{NAME}"
SOURCES = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")

# Without a schema: the columns and types follow from the views below.
dp.create_streaming_table(name=TARGET, comment=COMMENT)


def create_status_flow(source: SourceTable) -> None:
    """Define the view and the flow of one entity.

    A flow per entity, and not one flow on a union: each has its own progress, so a new entity does
    not disturb the others. A function, so that changes() keeps its own source: in a plain loop,
    every view would use the last value of the loop.
    """
    view = f"claim_status_{source.entity}"

    # A temporary view stores nothing, so it is no extra copy that an erasure must clean.
    @dp.temporary_view(name=view)
    def changes() -> DataFrame:
        return (
            # readChangeFeed gives changes instead of rows. The first run starts with everything
            # that is in the table now, as inserts. startingVersion would skip that, and miss the
            # claims we already have.
            # The feed works because AUTO CDC switches it on for its targets.
            spark.readStream.option("readChangeFeed", "true")
            .table(f"{SILVER}.{source.name}_history")
            .where(IS_WANTED)
            .selectExpr(*version_columns(source), CHANGE, VERSION)
        )

    dp.create_auto_cdc_flow(
        # No schema in this name, so Databricks adds the default schema of the pipeline, bronze. The
        # checkpoint belongs to the full name: another default schema means reading all again.
        name=view,
        target=TARGET,
        source=view,
        keys=KEYS,
        # The order of the commits in silver. One commit has at most one change per key.
        sequence_by=VERSION,
        # A row that disappears from the history, disappears here. Without this, it would be an
        # update.
        apply_as_deletes=IS_DELETE,
        except_column_list=[CHANGE, VERSION],
        # Type 1, although the table holds history: the versions come from silver, one row each.
        stored_as_scd_type=1,
    )


for claims in claim_tables(SOURCES):
    create_status_flow(claims)
