"""Gold: the status history of every claim, filled from a change data feed (ADR 0003, section 8).

Place in the flow: silver -> gold. Reads the change data feed of `silver.<entity>_claims_history`,
the policies in silver and the erasure requests in `bronze.checked_events`.

Steps:
1. One view per entity reads the feed: every insert, update and delete in the silver history.
2. New and changed rows of erased people are left out. Deletes always pass.
3. One AUTO CDC flow per entity applies the changes to `gold.claim_status_history`.

Helper module: src/gold/claim_status.py. The list of source tables comes from src/common/domains.py.

Why a change data feed: a normal stream needs a source that only grows. AUTO CDC updates and deletes
rows in silver, and such a stream would fail, or skip them with skipChangeCommits. The feed gives
those changes as rows. The rest of gold uses materialized views, which is simpler; this table shows
the other way, which also works for a consumer outside the pipeline.

Why the history tables and not the current ones: a feed holds the net change per commit. A claim
that moves two steps in one load has one change in the current table, but two versions in the
history.

Gotcha: after a full refresh of a claims history in silver, this table reads all versions again.
That is safe, because AUTO CDC recognises the keys (tested in experiments/silver). An append-only
table would get every row twice.

Exam §5: Change Data Feed. Exam §1: AUTO CDC, stream-static join.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.domains import SourceTable, load_domains
from gold.claim_status import (
    CHANGE,
    COMMENT,
    IS_DELETE,
    IS_WANTED,
    KEYS,
    LEAVE_OUT,
    NAME,
    VERSION,
    change_columns,
    claim_tables,
    erased_sql,
    table_schema,
)

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
CHECKED = spark.conf.get("insurance.bronze_schema") + ".checked_events"
SILVER = spark.conf.get("insurance.silver_schema")
TARGET = spark.conf.get("insurance.gold_schema") + f".{NAME}"
SOURCES = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")

dp.create_streaming_table(name=TARGET, comment=COMMENT, schema=table_schema())


def create_status_flow(source: SourceTable) -> None:
    """Define the view and the flow of one entity.

    A flow per entity, and not one flow on a union: each has its own progress, so a new entity does
    not disturb the others. A function, so that changes() keeps its own source (see dimensions.py).
    """
    view = f"claim_status_{source.entity}"

    # A temporary view stores nothing, so it is no extra copy that an erasure must clean.
    @dp.temporary_view(name=view)
    def changes() -> DataFrame:
        feed = (
            # readChangeFeed gives changes instead of rows. The first run starts with everything
            # that is in the table now, as inserts. startingVersion would skip that, and miss the
            # claims we already have.
            # The feed works because AUTO CDC switches it on for its targets.
            spark.readStream.option("readChangeFeed", "true")
            .table(f"{SILVER}.{source.name}_history")
            .where(IS_WANTED)
            .selectExpr(*change_columns(source))
        )
        # A stream-static join: every update reads the requests as they are at that moment. A
        # later request does not remove rows that are already here. The erasure job does.
        erased = spark.sql(erased_sql(SOURCES, SILVER, CHECKED))
        return feed.alias("change").join(erased.alias("erased"), F.expr(LEAVE_OUT), "left_anti")

    dp.create_auto_cdc_flow(
        name=view,
        target=TARGET,
        source=view,
        keys=KEYS,
        # The order of the commits in silver. One commit has at most one change per key.
        sequence_by=VERSION,
        # A row that disappears from silver, disappears here. Without this, it would be an update.
        apply_as_deletes=IS_DELETE,
        except_column_list=[CHANGE, VERSION],
        # Type 1, although the table holds history: the versions come from silver, one row each.
        stored_as_scd_type=1,
    )


for claims in claim_tables(SOURCES):
    create_status_flow(claims)
