"""Bronze layer: land every source row, from every entity, into one multiplex
streaming table (ADR 0002).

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
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from common.raw_events import CORRUPT, RAW_EVENTS_SCHEMA, RESCUED, from_csv_rows, from_json_rows

# Pipeline `configuration` fills these keys, which the bundle sets per target
# (dev/prod = separate catalogs and volumes), so nothing is hard-coded.
LANDING = spark.conf.get("insurance.landing_path")
TARGET = spark.conf.get("insurance.bronze_schema") + ".raw_events"
DOMAINS = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")

# One fixed schema that every flow must fit. Liquid clustering on the columns
# that silver and quality checks filter by.
dp.create_streaming_table(
    name=TARGET,
    comment="Every source row as received, from all entities. Contains personal data.",
    schema=RAW_EVENTS_SCHEMA,
    cluster_by=["entity", "event_type", "ingest_date"],
)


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
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.partitionColumns", "")  # the folder date is not part of the row
        .option("pathGlobFilter", "*.jsonl")
        .option("singleVariantColumn", "payload")
        .option("columnNameOfCorruptRecord", CORRUPT)
        .schema(f"payload VARIANT, {CORRUPT} STRING")
        .load(LANDING)
    )


def create_csv_flow(entity: str, domain: str) -> None:
    """A function, not a loop body, so that each flow keeps its own entity and domain."""

    @dp.append_flow(target=TARGET, name=f"raw_events_csv_{entity}_{domain}")
    def csv_flow() -> DataFrame:
        return from_csv_rows(
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.partitionColumns", "")
            # addNewColumns: a new source column stops the flow once; the restart adds it.
            # All CSV columns are read as text, so a type change simply loads. Values that
            # fit no column go to _rescued_data.
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.schemaHints", f"{CORRUPT} STRING")
            .option("pathGlobFilter", "*.csv")
            .option("header", True)
            .option("columnNameOfCorruptRecord", CORRUPT)
            .option("rescuedDataColumn", RESCUED)
            # Scope the flow to its own folder so it only lists its own files.
            .load(f"{LANDING}/{entity}/{domain}")
        )


# One CSV flow per snapshot (entity, domain). JSON files need no flow here:
# json_flow already reads every *.jsonl under LANDING.
for table in DOMAINS:
    if table.feed == "snapshot":
        create_csv_flow(table.entity, table.domain)
