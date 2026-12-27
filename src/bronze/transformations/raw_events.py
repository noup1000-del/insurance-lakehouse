"""Bronze layer: land every source row, from every entity, into one multiplex
streaming table (ADR 0002).

Place in the flow: landing -> bronze. It reads the files in the landing volume
and writes `bronze.raw_events`, which the quality gate reads next.

Helper module: src/bronze/events.py turns what was read into the bronze columns. The list of source
tables comes from src/common/domains.py.

Steps:
1. Create the target table once, with a fixed schema.
2. Define one flow that reads all JSON files.
3. Define one flow per snapshot table that reads its CSV files.
Each flow then appends only the rows of files it has not read before.

How it works:
- One target table for all entities and feeds (the "multiplex" pattern).
  Every flow stamps rows with entity / event_type / ingest_date taken from
  the landing folder path and keeps the raw row itself as VARIANT in
  `payload`. Bronze stays schema-agnostic; the later layers filter on those columns.
- Two kinds of append flows feed the table:
    * raw_events_json    - one flow for every *.jsonl file: the CDC feeds, and
                           the claim events and erasure requests of all entities.
    * raw_events_csv_*   - one flow per (entity, domain) with a snapshot
                           (CSV) feed, created from config/domains.yml.

Gotcha: the checkpoint, which remembers the files that were read, belongs to the
flow name. A renamed flow starts again with an empty checkpoint, reads every file
once more and so doubles the rows. Never rename a flow in this file.

Gotcha: this file only defines tables and flows. Databricks runs it to build the
graph, and may run it several times, so it must not have side effects.

Exam §1: Lakeflow Pipelines with Auto Loader. Exam §2: file ingestion (schema evolution).
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from bronze.events import (
    CORRUPT,
    RAW_EVENTS_SCHEMA,
    RESCUED,
    from_csv_rows,
    from_json_rows,
)
from common.domains import load_domains

# Pipeline `configuration` fills these keys, which the bundle sets per target
# (dev/prod = separate catalogs and volumes), so nothing is hard-coded.
LANDING = spark.conf.get("insurance.landing_path")
TARGET = spark.conf.get("insurance.bronze_schema") + ".raw_events"
DOMAINS = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")

# One fixed schema that every flow must fit. Liquid clustering on the columns
# that silver and quality checks filter by.
dp.create_streaming_table(
    # In the bronze schema of the pipeline's catalog. The name has no catalog, so dev and prod use
    # the same code.
    name=TARGET,
    # Shown in Catalog Explorer. Warns that this table is sensitive.
    comment="Every source row as received, from all entities. Contains personal data.",
    # Without a fixed schema, the first flow would decide what the table looks like.
    schema=RAW_EVENTS_SCHEMA,
    # Liquid clustering keeps rows with the same values together, so that a query for one entity
    # or day can skip most files. Unlike partitioning, it does not create many small files when a
    # value has few rows, and the columns can be changed later. The limit is four columns.
    # Exam §5: Liquid Clustering, data skipping.
    cluster_by=["entity", "event_type", "ingest_date"],
)


# An append flow adds rows to a table that is defined separately, so several flows can fill one
# target. @dp.table defines a table together with one query. We need several, because Auto Loader
# reads one file format per stream.
@dp.append_flow(target=TARGET, name="raw_events_json")
def json_flow() -> DataFrame:
    """Every *.jsonl under LANDING: CDC feeds, claim events and erasure requests.

    Reading the root (not a per-entity path) means a new JSON feed needs no
    code change here. singleVariantColumn keeps each row as raw VARIANT, so
    no schema is inferred and schema drift cannot break bronze. from_json_rows
    copies operation and sequence_ts out of the payload; they stay empty for
    rows that are not CDC.
    """
    return from_json_rows(
        # cloudFiles is Auto Loader: it finds new files and loads each one exactly once. In a
        # pipeline, Databricks manages the checkpoint and the schema location itself. Outside a
        # pipeline, you must set both.
        spark.readStream.format("cloudFiles")
        # The format of the files. Required: Auto Loader does not detect it.
        .option("cloudFiles.format", "json")
        # Folders named ingest_date=... look like Hive partitions, and Auto Loader would add that
        # column. Empty switches this off; the date is read from the path for both formats alike.
        .option("cloudFiles.partitionColumns", "")  # the folder date is not part of the row
        # Read only these files. Without it, this flow would also try to read the CSV files.
        .option("pathGlobFilter", "*.jsonl")
        # Put each whole record in one VARIANT column, instead of a column per field. Without it,
        # every new field would change the schema and stop the flow.
        .option("singleVariantColumn", "payload")
        # The column for the text of a record that cannot be parsed, so that no row is lost
        # silently.
        .option("columnNameOfCorruptRecord", CORRUPT)
        # Two columns are all we need, and a given schema means that nothing has to be inferred.
        .schema(f"payload VARIANT, {CORRUPT} STRING")
        .load(LANDING)
    )


def create_csv_flow(entity: str, domain: str) -> None:
    """Define the CSV flow of one snapshot table.

    A function, not a loop body, so that each flow keeps its own entity and domain. Databricks
    calls csv_flow later, when the loop has finished. Inside a loop, every flow would then see the
    last value of the loop variables and read the same folder.

    One flow per table, because each table has its own CSV columns. One flow for all would mix
    their schemas, and a new column in one table would stop them all.
    """

    @dp.append_flow(target=TARGET, name=f"raw_events_csv_{entity}_{domain}")
    def csv_flow() -> DataFrame:
        return from_csv_rows(
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            # As above: the date in the folder name must not become a column of its own.
            .option("cloudFiles.partitionColumns", "")
            # addNewColumns: a new source column stops the flow once; the restart adds it.
            # All CSV columns are read as text, so a type change simply loads. Values that
            # fit no column go to _rescued_data.
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            # Adds this column to the inferred schema. Without a column for them, the original text
            # of unreadable rows would not be kept.
            .option("cloudFiles.schemaHints", f"{CORRUPT} STRING")
            # Only CSV, in case another file ends up in the folder.
            .option("pathGlobFilter", "*.csv")
            # The first line holds the column names. Spark's own CSV default is no header, while
            # Auto Loader assumes one when it infers the schema. Set here, so that it does not
            # depend on either.
            .option("header", True)
            .option("columnNameOfCorruptRecord", CORRUPT)
            # Names the column for rescued values. Auto Loader adds it by default when it infers the
            # schema; naming it here makes that visible and ties it to the constant.
            .option("rescuedDataColumn", RESCUED)
            # Scope the flow to its own folder so it only lists its own files.
            .load(f"{LANDING}/{entity}/{domain}")
        )


# One CSV flow per snapshot (entity, domain). JSON files need no flow here:
# json_flow already reads every *.jsonl under LANDING.
for table in DOMAINS:
    if table.feed == "snapshot":
        create_csv_flow(table.entity, table.domain)
