"""Silver: typed tables per entity and domain, with the current state and the history (ADR 0005).

Place in the flow: quality gate -> silver -> gold. Reads `bronze.checked_events`.

Steps, for every table that is enabled in config/silver.yml:
1. `typed_<entity>_<domain>` is a temporary view: the good rows with standard names, types and
   codes, without erased people.
2. For a CDC feed, two AUTO CDC flows read that view:
   - `silver.<entity>_<domain>` keeps the current row per key (SCD type 1).
   - `silver.<entity>_<domain>_history` keeps every version (SCD type 2).
   Snapshot feeds (Life) only get the view here. Their flows are in snapshot_tables.sql, because
   they need a version query, which exists only in SQL (ADR 0004).
3. An event feed becomes one table for all entities, such as `silver.claim_events`. It also has a
   typed view and an AUTO CDC flow, but only for the current row, which removes the duplicates.
4. `silver.conversion_failures` counts the values that could not be converted.

Helper module: src/silver/tables.py makes the SQL from config/silver.yml. The list of source tables
comes from src/common/domains.py.

Gotcha: the progress of a flow belongs to its name, which by default is the name of its target. A
renamed table starts again and reads all rows once more.

Gotcha: do not read these tables as a stream. AUTO CDC updates and deletes rows, and a stream
expects a source that only grows. Gold reads them through materialized views (ADR 0003).

Exam §1: AUTO CDC, SCD type 1 and 2. Exam §2: incremental CDC into Delta.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.domains import load_domains
from silver.tables import (
    CONTROL_COLUMNS,
    OPERATION,
    SEQUENCE,
    EventTable,
    SilverTable,
    conversion_failures_sql,
    erasure_hash,
    load_silver,
)

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
CHECKED = spark.conf.get("insurance.bronze_schema") + ".checked_events"
SILVER = spark.conf.get("insurance.silver_schema")
ERASURE_LOG = spark.conf.get("insurance.governance_schema") + ".erasure_log"
SECRET_SCOPE = spark.conf.get("insurance.secret_scope")
CONFIG = Path(spark.conf.get("insurance.config_path"))
CONFIGURED = load_silver(CONFIG, load_domains(CONFIG / "domains.yml"))

# AUTO CDC keeps a hidden marker (tombstone) for each deleted key, so that a late, older row cannot
# bring it back. The default is two days, but our rows can be three days late.
# Exam §1: AUTO CDC (out-of-order data).
KEEP_DELETES = {
    "pipelines.cdc.tombstoneGCThresholdInSeconds": str(CONFIGURED.tombstone_days * 24 * 3600)
}


def not_erased(df: DataFrame, table: SilverTable | EventTable) -> DataFrame:
    """Leave out the rows of people in the erasure log, which holds only keyed hashes (ADR 0003).

    A left anti join keeps only the rows without a match. For a stream this is a stream-static join:
    it needs no state, and every update reads the log as it is at that moment. So a new entry blocks
    only rows that arrive later. The erasure job deletes the rows that silver already has.

    One join per version of the secret, because a hash can only be compared with one made with the
    same key.
    """
    kind, _ = table.erased_by
    for version in CONFIGURED.key_versions:
        log = (
            spark.read.table(ERASURE_LOG)
            .where(F.col("entity").isin(table.entities))
            .where((F.col("key_kind") == kind) & (F.col("key_version") == version))
            .select("key_hash")
        )
        hashed = df.withColumn("key_hash", F.expr(erasure_hash(table, SECRET_SCOPE, version)))
        # broadcast sends the small log to every worker, so the large side needs no shuffle.
        df = hashed.join(F.broadcast(log), "key_hash", "left_anti").drop("key_hash")
    return df


def create_typed_view(table: SilverTable) -> None:
    """Define the view with typed rows.

    A function, not a loop body, so that typed() keeps its own table: Databricks calls it later,
    when a loop variable would already have its last value.
    """

    # A temporary view stores nothing: its query becomes part of every flow that reads it. A table
    # would be one more copy of personal data that an erasure must clean.
    # Exam §1: streaming table, materialized view or temporary view.
    @dp.temporary_view(name=table.view)
    def typed() -> DataFrame:
        if table.source.feed == "cdc":
            # Only the new changes. skipChangeCommits keeps the stream running when an erasure
            # deletes rows from the source (ADR 0003).
            rows = spark.readStream.option("skipChangeCommits", "true").table(CHECKED)
        else:
            # A snapshot flow picks its own day, so it must be able to read all of them.
            rows = spark.read.table(CHECKED)
        return not_erased(rows.where(table.good_rows).selectExpr(*table.select_list), table)


def create_cdc_tables(table: SilverTable) -> None:
    """Define the current table and the history of one CDC feed.

    Each is a target plus a flow. Both flows read the same view, but each has its own progress.
    """
    current, history = f"{SILVER}.{table.name}", f"{SILVER}.{table.name}_history"
    # The same for both flows
    changes = {
        "source": table.view,
        # Rows with the same key are versions of one record.
        "keys": [table.key],
        # The order of the changes at the source. AUTO CDC uses this and not the order of arrival,
        # so a late row ends up in its right place in the history.
        "sequence_by": SEQUENCE,
        # Without this, a delete would be stored as a version with only a key.
        "apply_as_deletes": f"{OPERATION} = 'D'",
        # Needed to apply the change, but not part of the record.
        "except_column_list": CONTROL_COLUMNS,
    }
    dp.create_streaming_table(
        name=current,
        comment=f"Current {table.source.domain} of {table.source.entity}. Contains personal data.",
        table_properties=KEEP_DELETES,
    )
    # Type 1: a change overwrites the row, and a delete removes it.
    dp.create_auto_cdc_flow(target=current, stored_as_scd_type=1, **changes)

    dp.create_streaming_table(
        name=history,
        comment=f"Every version of the {table.source.domain} of {table.source.entity}, valid from "
        "__START_AT until __END_AT (null = current). Contains personal data.",
        table_properties=KEEP_DELETES,
    )
    # Type 2: a change closes the current version (__END_AT) and adds a new one (__START_AT). Both
    # columns get the type of sequence_by.
    dp.create_auto_cdc_flow(
        target=history,
        stored_as_scd_type=2,
        # A change in only these columns updates the current version. Without it, every new
        # updated_at would give a new version, even when nothing else changed.
        track_history_except_column_list=table.untracked,
        **changes,
    )


def create_event_table(table: EventTable) -> None:
    """Define the typed view and the table of one event feed, for all entities together."""

    @dp.temporary_view(name=table.view)
    def typed() -> DataFrame:
        rows = spark.readStream.option("skipChangeCommits", "true").table(CHECKED)
        return not_erased(rows.where(table.good_rows).selectExpr(*table.select_list), table)

    target = f"{SILVER}.{table.name}"
    dp.create_streaming_table(
        name=target,
        comment=f"One row per event of {table.name}, for all entities. Contains personal data.",
    )
    # Why AUTO CDC and not dropDuplicates(): that keeps every key it has seen in the state of the
    # stream, which grows forever. A watermark keeps the state small, but then a very late event is
    # dropped, or comes through twice with dropDuplicatesWithinWatermark(). AUTO CDC compares with
    # the target table instead, so it recognises a duplicate however late it is.
    # There are no deletes, so the table needs no tombstone setting.
    # Exam §1: AUTO CDC, watermarks (deduplication in a stream).
    dp.create_auto_cdc_flow(
        target=target,
        source=table.view,
        keys=[table.key],
        sequence_by=SEQUENCE,
        except_column_list=[SEQUENCE],
        stored_as_scd_type=1,
    )


for table in CONFIGURED.tables:
    create_typed_view(table)
    if table.source.feed == "cdc":
        create_cdc_tables(table)
for events in CONFIGURED.events:
    create_event_table(events)


# A materialized view and not a streaming table: it is an aggregation over all rows, and it stays
# right when an erasure deletes rows from the source.
# Exam §1: streaming table or materialized view.
@dp.materialized_view(
    name=f"{SILVER}.conversion_failures",
    comment="Counts of values that silver could not convert, per table, column and delivery day.",
)
def conversion_failures() -> DataFrame:
    return spark.sql(conversion_failures_sql(CHECKED, [*CONFIGURED.tables, *CONFIGURED.events]))
