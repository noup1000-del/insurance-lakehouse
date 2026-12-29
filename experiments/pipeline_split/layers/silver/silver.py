"""A small copy of the patterns in silver that a split could break (ADR 0010).

Place in the flow: none, a throwaway test. Everything that comes from bronze, comes from another
pipeline after the split.

- typed_life_claims feeds the snapshot SQL in life_snapshot.sql, in batch.
- general_claims and its history use AUTO CDC on a stream.
- claim_status_versions reads the change data feed of both histories.
- claim_events is one table for all entities, with AUTO CDC to remove duplicates.
- probe_append only exists here. It adds every row that its stream reads, so rows that are
  read twice stay visible. AUTO CDC would hide them, because it recognises the keys.

Exam §1: AUTO CDC. Exam §5: Change Data Feed.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

COLUMNS = ["claim_id", "loss_code", "status", "customer_name", "birth_date"]


def checked_stream() -> DataFrame:
    return spark.readStream.option("skipChangeCommits", "true").table("checked_events")


@dp.temporary_view
def typed_life_claims() -> DataFrame:
    # Batch and not a stream: the snapshot flow picks its own day, so it must be able to read all.
    rows = spark.read.table("checked_events").where("entity = 'life'")
    return rows.select(*COLUMNS, "ingest_date")


@dp.temporary_view
def typed_general_claims() -> DataFrame:
    rows = checked_stream().where("entity = 'general'")
    return rows.select(*COLUMNS, "operation", "changed_at")


for target, scd_type in (("general_claims", 1), ("general_claims_history", 2)):
    dp.create_streaming_table(target)
    dp.create_auto_cdc_flow(
        target=target,
        source="typed_general_claims",
        keys=["claim_id"],
        sequence_by="changed_at",
        apply_as_deletes="operation = 'D'",
        except_column_list=["operation", "changed_at"],
        stored_as_scd_type=scd_type,
    )

dp.create_streaming_table("claim_status_versions")


def create_status_flow(entity: str) -> None:
    """The same as src/silver/transformations/claim_status.py."""

    @dp.temporary_view(name=f"{entity}_status")
    def status() -> DataFrame:
        return (
            spark.readStream.option("readChangeFeed", "true")
            .table(f"{entity}_claims_history")
            .where("_change_type <> 'update_preimage'")
            .selectExpr(
                f"'{entity}' AS entity",
                "claim_id",
                "status",
                "cast(__START_AT AS TIMESTAMP) AS status_from",  # a date for Life
                "cast(__END_AT AS TIMESTAMP) AS status_to",
                "_change_type",
                "_commit_version",
            )
        )

    dp.create_auto_cdc_flow(
        name=f"{entity}_status",
        target="claim_status_versions",
        source=f"{entity}_status",
        keys=["entity", "claim_id", "status_from"],
        sequence_by="_commit_version",
        apply_as_deletes="_change_type = 'delete'",
        except_column_list=["_change_type", "_commit_version"],
        stored_as_scd_type=1,
    )


for name in ("life", "general"):
    create_status_flow(name)


@dp.temporary_view
def typed_events() -> DataFrame:
    return checked_stream().select("event_id", "entity", *COLUMNS, "changed_at")


dp.create_streaming_table("claim_events")
dp.create_auto_cdc_flow(
    target="claim_events",
    source="typed_events",
    keys=["event_id"],
    sequence_by="changed_at",
    except_column_list=["changed_at"],
    stored_as_scd_type=1,
)


@dp.table
def probe_append() -> DataFrame:
    return checked_stream().select("event_id")
