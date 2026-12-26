"""Shape source rows into the multiplex bronze layout. Works on batch and streaming data.

Place in the flow: landing -> bronze. src/bronze/raw_events.py reads the files; this module turns
what it read into the columns of `bronze.raw_events` (ADR 0002).

Steps for every row:
1. Take entity, event type and delivery date from the folder path.
2. Keep the whole source row in one VARIANT column, `payload`.
3. For CDC rows, copy the operation and the sequence timestamp out of the payload.
4. Add the file path and the load time, for audit and for the reconciliation tests.

The functions take and return a DataFrame and never start a query, so the same code runs in a
streaming flow and in a batch test.

Exam: Data Ingestion & Acquisition (multiplex bronze, VARIANT, file metadata).
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Column names that Spark and Auto Loader fill. Two different things:
# - _corrupt_record: the original text of a row that could not be parsed.
# - _rescued_data: values of a readable row that did not fit the known columns.
CORRUPT = "_corrupt_record"
RESCUED = "_rescued_data"
# .../<entity>/<event_type>/ingest_date=<yyyy-mm-dd>/<file>
PATH_PATTERN = r"/([^/]+)/([^/]+)/ingest_date=(\d{4}-\d{2}-\d{2})/"

# The fixed schema of the bronze table. Every flow must deliver exactly these columns. The comments
# become column comments in Unity Catalog, so they are visible in Catalog Explorer.
# Exam: Data Governance (descriptions and metadata).
RAW_EVENTS_SCHEMA = """
    entity STRING COMMENT 'Legal entity, from the landing path',
    event_type STRING COMMENT 'Source table or event feed, from the landing path',
    ingest_date DATE COMMENT 'Delivery date, from the landing path',
    operation STRING COMMENT 'I, U or D for CDC rows, otherwise null',
    sequence_ts TIMESTAMP COMMENT 'Change time at the source for CDC rows, otherwise null',
    payload VARIANT COMMENT 'The source row as received',
    _rescued_data STRING COMMENT 'CSV values that do not fit the known columns',
    _corrupt_record STRING COMMENT 'Original text of a row that could not be parsed properly',
    _file_path STRING COMMENT 'Landing file the row came from',
    _ingested_at TIMESTAMP COMMENT 'When the pipeline loaded the row'
"""


def _from_path(group: int) -> Column:
    """One part of the folder path: 1 = entity, 2 = event type, 3 = delivery date."""
    # `_metadata` is a hidden column that Spark offers for every file source. It must be selected
    # explicitly. regexp_extract gives an empty text, not null, when the path does not match.
    return F.regexp_extract(F.col("_metadata.file_path"), PATH_PATTERN, group)


def _raw_event(
    df: DataFrame, payload: Column, operation: Column, sequence_ts: Column, rescued: Column
) -> DataFrame:
    """Put the parts in the order of RAW_EVENTS_SCHEMA.

    Both formats end here, so they cannot drift apart.
    """
    return df.select(
        _from_path(1).alias("entity"),
        _from_path(2).alias("event_type"),
        # try_cast gives null for a folder without a valid date. A normal cast would stop the flow,
        # so one misplaced file would block all others. The quality gate quarantines the row.
        _from_path(3).try_cast("date").alias("ingest_date"),
        operation.alias("operation"),
        sequence_ts.alias("sequence_ts"),
        payload.alias("payload"),
        rescued.alias(RESCUED),
        F.col(CORRUPT),
        F.col("_metadata.file_path").alias("_file_path"),
        # The start of the micro-batch, so all rows of one batch share the same value.
        F.current_timestamp().alias("_ingested_at"),
    )


def from_json_rows(df: DataFrame) -> DataFrame:
    """Rows read with singleVariantColumn=payload.

    The payload is already a VARIANT with the whole row. There is no fixed set of columns, so
    nothing can be rescued, and `_rescued_data` stays null.

    try_to_timestamp gives null for an unreadable time. A normal cast would stop the stream, and its
    error message would write the value to the event log (ADR 0003). The quality gate then
    quarantines the row.
    """
    return _raw_event(
        df,
        payload=F.col("payload"),
        operation=F.expr("payload:op::string"),
        sequence_ts=F.expr("try_to_timestamp(payload:sequence_ts::string)"),
        rescued=F.lit(None).cast("string"),
    )


def from_csv_rows(df: DataFrame) -> DataFrame:
    """Rows read as text columns. Packing them here keeps values such as 007 intact.

    Auto Loader can also load CSV straight into a VARIANT, but in our tests that guessed types and
    turned 007 into 7. So all columns are read as text, and to_variant_object packs them into one
    object.

    `df.columns` is read when the flow is defined. After a new source column, Auto Loader restarts
    with the new schema and the column becomes part of the payload without a code change.
    """
    fields = [F.col(f"`{name}`") for name in df.columns if name not in (CORRUPT, RESCUED)]
    return _raw_event(
        df,
        payload=F.to_variant_object(F.struct(*fields)),
        operation=F.lit(None).cast("string"),
        sequence_ts=F.lit(None).cast("timestamp"),
        rescued=F.col(RESCUED),
    )
