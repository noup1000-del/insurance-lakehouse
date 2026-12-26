"""Small versions of the tables that ADR 0003 has questions about.

Place in the flow: none. This is a throwaway experiment with its own schema and fictional people,
not part of the lakehouse. It answers whether an erased person stays erased.

What it defines:
1. Four AUTO CDC targets: from snapshots and from a CDC feed, each as SCD1 and as SCD2.
2. A table loaded by Auto Loader, to see what happens when a landing file is rewritten.
3. A materialized view that proves that hmac() with a secret works in a pipeline.

run_experiment.py fills the source tables step by step. The results are in ADR 0003.

Exam: Ensuring Data Security and Compliance (right to erasure), Data Transformation (AUTO CDC).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SCHEMA = spark.conf.get("test.schema")
SCOPE = spark.conf.get("test.secret_scope")
# Remember deleted keys for 7 days instead of 2
# AUTO CDC keeps a hidden marker (tombstone) for each deleted key, so that a late older row cannot
# bring it back. After this many seconds the marker is removed. The default is two days.
KEEP_DELETES = {"pipelines.cdc.tombstoneGCThresholdInSeconds": str(7 * 24 * 3600)}


def not_erased(df: DataFrame) -> DataFrame:
    """Leave out people in the erasure log, which holds only keyed hashes.

    - secret() reads the key from a secret scope, so it is never in the code.
    - hmac() makes a hash that cannot be recalculated without that key.
    - A left anti join keeps only the rows that have no match in the log.
    - broadcast sends the small log to every worker, so the large side needs no shuffle.
    """
    key_hash = F.expr(f"hex(hmac(secret('{SCOPE}', 'key'), concat('customer:', id)))")
    log = spark.table(f"{SCHEMA}.erasure_log")
    hashed = df.withColumn("customer_hash", key_hash)
    return hashed.join(F.broadcast(log), "customer_hash", "left_anti").drop("customer_hash")


def next_snapshot(latest: int | None) -> tuple[DataFrame, int] | None:
    # Called by Databricks with the last version that was processed. Returns the next snapshot and
    # its version, or None when there is nothing left.
    #
    # Do not copy this. `.first()` is a collect, which pipelines do not support in this place: the
    # event log warns about it. It works here only because `snapshots` is outside the pipeline.
    # The replacement is SQL with a version query: see ADR 0004 and experiments/snapshots.
    snapshots = spark.table(f"{SCHEMA}.snapshots").where(F.col("version") > (latest or 0))
    version = snapshots.agg(F.min("version")).first()[0]
    if version is None:
        return None
    return not_erased(snapshots.where(F.col("version") == version).select("id", "name")), version


# A view that exists only inside the pipeline. It saves a table for a simple filter.
# skipChangeCommits: rows are deleted from the source during the test, which would stop the stream.
@dp.temporary_view
def events() -> DataFrame:
    stream = spark.readStream.option("skipChangeCommits", "true")
    return not_erased(stream.table(f"{SCHEMA}.cdc_events"))


# A loop is safe here: every value is used at once. Only a function body is run later.
# SCD1 keeps the current row per key. SCD2 keeps every version, with __START_AT and __END_AT.
for scd in (1, 2):
    dp.create_streaming_table(f"snapshot_scd{scd}", table_properties=KEEP_DELETES)
    dp.create_auto_cdc_from_snapshot_flow(
        target=f"snapshot_scd{scd}", source=next_snapshot, keys=["id"], stored_as_scd_type=scd
    )
    dp.create_streaming_table(f"cdc_scd{scd}", table_properties=KEEP_DELETES)
    dp.create_auto_cdc_flow(
        # keys: which columns identify a record. Rows with the same key are versions of each other.
        target=f"cdc_scd{scd}",
        source="events",
        keys=["id"],
        # The order of the changes. AUTO CDC uses this and not the order of arrival.
        sequence_by="seq",
        # Which rows are deletes. Without it, a delete row would be stored as a normal version.
        apply_as_deletes="op = 'D'",
        # Columns that steer the process but do not belong in the table.
        except_column_list=["op", "seq"],
        stored_as_scd_type=scd,
    )


@dp.table
# Auto Loader with a fixed schema. By default it reads each path once, so a rewritten file is not
# loaded again. That is what the test checks.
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
