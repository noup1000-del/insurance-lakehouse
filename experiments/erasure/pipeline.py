"""Small versions of the tables that ADR 0003 has questions about."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SCHEMA = spark.conf.get("test.schema")
SCOPE = spark.conf.get("test.secret_scope")
# Remember deleted keys for 7 days instead of 2
KEEP_DELETES = {"pipelines.cdc.tombstoneGCThresholdInSeconds": str(7 * 24 * 3600)}


def not_erased(df: DataFrame) -> DataFrame:
    """Leave out people in the erasure log, which holds only keyed hashes."""
    key_hash = F.expr(f"hex(hmac(secret('{SCOPE}', 'key'), concat('customer:', id)))")
    log = spark.table(f"{SCHEMA}.erasure_log")
    hashed = df.withColumn("customer_hash", key_hash)
    return hashed.join(F.broadcast(log), "customer_hash", "left_anti").drop("customer_hash")


def next_snapshot(latest: int | None) -> tuple[DataFrame, int] | None:
    # Do not copy this. `.first()` is a collect, which pipelines do not support in this place: the
    # event log warns about it. It works here only because `snapshots` is outside the pipeline.
    # The replacement is SQL with a version query: see ADR 0004 and experiments/snapshots.
    snapshots = spark.table(f"{SCHEMA}.snapshots").where(F.col("version") > (latest or 0))
    version = snapshots.agg(F.min("version")).first()[0]
    if version is None:
        return None
    return not_erased(snapshots.where(F.col("version") == version).select("id", "name")), version


@dp.temporary_view
def events() -> DataFrame:
    stream = spark.readStream.option("skipChangeCommits", "true")
    return not_erased(stream.table(f"{SCHEMA}.cdc_events"))


for scd in (1, 2):
    dp.create_streaming_table(f"snapshot_scd{scd}", table_properties=KEEP_DELETES)
    dp.create_auto_cdc_from_snapshot_flow(
        target=f"snapshot_scd{scd}", source=next_snapshot, keys=["id"], stored_as_scd_type=scd
    )
    dp.create_streaming_table(f"cdc_scd{scd}", table_properties=KEEP_DELETES)
    dp.create_auto_cdc_flow(
        target=f"cdc_scd{scd}",
        source="events",
        keys=["id"],
        sequence_by="seq",
        apply_as_deletes="op = 'D'",
        except_column_list=["op", "seq"],
        stored_as_scd_type=scd,
    )


@dp.table
def raw_files() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema("id INT, name STRING")
        .load(spark.conf.get("test.volume"))
        .select("*", F.col("_metadata.file_name").alias("file"))
    )


@dp.materialized_view
def hashed_ids() -> DataFrame:
    """Does hmac() with a secret work inside a pipeline?"""
    return spark.table(f"{SCHEMA}.snapshots").select(
        "id", F.expr(f"hex(hmac(secret('{SCOPE}', 'key'), concat('customer:', id)))").alias("h")
    )
