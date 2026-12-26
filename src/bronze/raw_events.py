"""Bronze: load every landing file into one multiplex streaming table (ADR 0002)."""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from common.raw_events import CORRUPT, RAW_EVENTS_SCHEMA, RESCUED, from_csv_rows, from_json_rows

LANDING = spark.conf.get("insurance.landing_path")
TARGET = spark.conf.get("insurance.bronze_schema") + ".raw_events"
DOMAINS = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")

dp.create_streaming_table(
    name=TARGET,
    comment="Every source row as received, from all entities. Contains personal data.",
    schema=RAW_EVENTS_SCHEMA,
    cluster_by=["entity", "event_type", "ingest_date"],
)


@dp.append_flow(target=TARGET, name="raw_events_json")
def json_flow() -> DataFrame:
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
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.schemaHints", f"{CORRUPT} STRING")
            .option("pathGlobFilter", "*.csv")
            .option("header", True)
            .option("columnNameOfCorruptRecord", CORRUPT)
            .option("rescuedDataColumn", RESCUED)
            .load(f"{LANDING}/{entity}/{domain}")
        )


for table in DOMAINS:
    if table.feed == "snapshot":
        create_csv_flow(table.entity, table.domain)
