"""A small copy of the patterns in our pipeline that masks and filters could break (ADR 0009).

Place in the flow: none, a throwaway test. run_experiment.py fills the table `changes`.

    changes -> life_claims_history, general_claims_history -> claim_status_versions
            -> claim_events -> fact_claims

- The histories use AUTO CDC, like silver. claim_status_versions reads their change data feed.
- claim_events is one table for all entities, like silver.
- fact_claims is a materialized view, like gold.

It keeps loss_code, which our real gold leaves out. Here it shows what a refresh stores: the
real value or the masked one.

Exam §6: masks and row filters on pipeline tables. Exam §5: Change Data Feed.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

dp.create_streaming_table("claim_status_versions")


def create_history(entity: str) -> None:
    """The history of one entity, and the flow that reads its feed."""

    @dp.temporary_view(name=f"{entity}_changes")
    def changes() -> DataFrame:
        return spark.readStream.table("changes").where(f"entity = '{entity}'").drop("entity")

    dp.create_streaming_table(f"{entity}_claims_history")
    dp.create_auto_cdc_flow(
        target=f"{entity}_claims_history",
        source=f"{entity}_changes",
        keys=["claim_id"],
        sequence_by="changed_at",
        stored_as_scd_type=2,
    )

    # The same as src/silver/transformations/claim_status.py.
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
                "__START_AT AS status_from",
                "__END_AT AS status_to",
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
    create_history(name)


@dp.table
def claim_events() -> DataFrame:
    return spark.readStream.table("changes").select(
        "entity", "claim_id", "loss_code", "status", "customer_name", "birth_date"
    )


@dp.materialized_view
def fact_claims() -> DataFrame:
    return (
        spark.read.table("claim_events")
        .where("status = 'REPORTED'")
        .drop("status", "customer_name", "birth_date")
    )
