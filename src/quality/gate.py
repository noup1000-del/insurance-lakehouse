"""Quality gate: check every bronze row once, before silver reads it (ADR 0004).

How it works:
- `bronze.checked_events` is bronze plus the names of the rules that each row broke.
  Silver reads only the rows without a quarantine reason.
- `quarantine.<entity>_<domain>` holds the rejected rows, with all their reasons.
- `bronze.snapshot_days` says per snapshot table and day whether enough keys arrived.
  Silver waits at the first day that was not accepted, and an alert reports it
  (resources/monitoring.yml).

The rules are in config/quality_rules.yml; common/quality.py turns them into SQL.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from common.quality import (
    UNKNOWN_SOURCE,
    broken_rules_sql,
    expectations,
    is_table,
    load_codes,
    load_quality,
    snapshot_days_sql,
)

BRONZE = spark.conf.get("insurance.bronze_schema")
QUARANTINE = spark.conf.get("insurance.quarantine_schema")
CONFIG = Path(spark.conf.get("insurance.config_path"))
TABLES = load_domains(CONFIG / "domains.yml")
QUALITY = load_quality(CONFIG / "quality_rules.yml", TABLES)
CODES = load_codes(CONFIG / "code_mappings.yml")
CHECKED = f"{BRONZE}.checked_events"


def read_stream(table: str) -> DataFrame:
    """Every stream on personal data skips erasures, which delete rows here (ADR 0003)."""
    return spark.readStream.option("skipChangeCommits", "true").table(table)


# Expectations only count broken rules. Never use expect_or_fail here: when it fails, it writes the
# whole row to the event log. A unit test guards this for all pipeline code.
@dp.table(
    name=CHECKED,
    comment="Bronze rows with the quality rules they broke. Contains personal data.",
    cluster_by=["entity", "event_type", "ingest_date"],
)
@dp.expect_all(expectations(QUALITY.rules))
def checked_events() -> DataFrame:
    reasons = broken_rules_sql(QUALITY.rules, "quarantine", TABLES, CODES)
    warnings = broken_rules_sql(QUALITY.rules, "warn", TABLES, CODES)
    return read_stream(f"{BRONZE}.raw_events").selectExpr(
        "*",
        f"{reasons} AS _quarantine_reasons",
        f"{warnings} AS _warnings",
        "current_timestamp() AS _checked_at",
    )


def create_quarantine_table(name: str, condition: str) -> None:
    """A function, not a loop body, so that each table keeps its own name and condition."""

    @dp.table(
        name=f"{QUARANTINE}.{name}",
        comment="Rejected rows with the reasons. Can contain unmasked personal data.",
    )
    def quarantined() -> DataFrame:
        return read_stream(CHECKED).where(f"size(_quarantine_reasons) > 0 AND {condition}")


for table in TABLES:
    create_quarantine_table(table.name, is_table(table))
# Rows from a folder that domains.yml does not list. Without this table, nobody would notice them.
create_quarantine_table(UNKNOWN_SOURCE, f"array_contains(_quarantine_reasons, '{UNKNOWN_SOURCE}')")


# Only counts, no personal data. The alert reads this table.
@dp.materialized_view(
    name=f"{BRONZE}.snapshot_days",
    comment="Per snapshot table and day: are there enough keys? Silver waits at a refused day.",
)
def snapshot_days() -> DataFrame:
    return spark.sql(snapshot_days_sql(CHECKED, TABLES, QUALITY))
