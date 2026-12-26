"""Shape source rows into the multiplex bronze layout. Works on batch and streaming data."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

CORRUPT = "_corrupt_record"
RESCUED = "_rescued_data"
# .../<entity>/<event_type>/ingest_date=<yyyy-mm-dd>/<file>
PATH_PATTERN = r"/([^/]+)/([^/]+)/ingest_date=(\d{4}-\d{2}-\d{2})/"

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
    return F.regexp_extract(F.col("_metadata.file_path"), PATH_PATTERN, group)


def _raw_event(
    df: DataFrame, payload: Column, operation: Column, sequence_ts: Column, rescued: Column
) -> DataFrame:
    return df.select(
        _from_path(1).alias("entity"),
        _from_path(2).alias("event_type"),
        _from_path(3).cast("date").alias("ingest_date"),
        operation.alias("operation"),
        sequence_ts.alias("sequence_ts"),
        payload.alias("payload"),
        rescued.alias(RESCUED),
        F.col(CORRUPT),
        F.col("_metadata.file_path").alias("_file_path"),
        F.current_timestamp().alias("_ingested_at"),
    )


def from_json_rows(df: DataFrame) -> DataFrame:
    """Rows read with singleVariantColumn=payload."""
    return _raw_event(
        df,
        payload=F.col("payload"),
        operation=F.expr("payload:op::string"),
        sequence_ts=F.expr("try_to_timestamp(payload:sequence_ts::string)"),
        rescued=F.lit(None).cast("string"),
    )


def from_csv_rows(df: DataFrame) -> DataFrame:
    """Rows read as text columns. Packing them here keeps values such as 007 intact."""
    fields = [F.col(f"`{name}`") for name in df.columns if name not in (CORRUPT, RESCUED)]
    return _raw_event(
        df,
        payload=F.to_variant_object(F.struct(*fields)),
        operation=F.lit(None).cast("string"),
        sequence_ts=F.lit(None).cast("timestamp"),
        rescued=F.col(RESCUED),
    )
