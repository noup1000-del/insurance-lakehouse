"""Quality gate: check every bronze row once, before silver reads it (ADR 0004).

Place in the flow: bronze -> quality gate -> silver.

Steps:
1. `bronze.checked_events` is bronze plus the names of the rules that each row broke.
   Silver reads only the rows without a quarantine reason.
2. `quarantine.<entity>_<domain>` holds the rejected rows, with all their reasons.
3. `bronze.snapshot_days` says per snapshot table and day whether enough keys arrived.
   Silver waits at the first day that was not accepted, and an alert reports it
   (resources/monitoring.yml).

Helper module: src/quality/rules.py turns the rules in config/quality_rules.yml into SQL. The list
of source tables comes from src/common/domains.py.

Why not simply @dp.expect_or_drop: it drops a bad row but does not store it, or say which rule it
broke. Here nothing is lost: every bronze row is either on its way to silver or in quarantine.

Gotcha: a streaming table checks each row once. A changed rule applies to new rows only, unless the
table gets a full refresh.

Exam §3: expectations and quarantine. Exam §4: monitoring data quality.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import is_table, load_domains
from quality.rules import (
    UNKNOWN_SOURCE,
    broken_rules_sql,
    expectations,
    load_codes,
    load_quality,
    snapshot_days_sql,
)

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
BRONZE = spark.conf.get("insurance.bronze_schema")
QUARANTINE = spark.conf.get("insurance.quarantine_schema")
CONFIG = Path(spark.conf.get("insurance.config_path"))
TABLES = load_domains(CONFIG / "domains.yml")
QUALITY = load_quality(CONFIG / "quality_rules.yml", TABLES)
CODES = load_codes(CONFIG / "code_mappings.yml", TABLES)
CHECKED = f"{BRONZE}.checked_events"


def read_stream(table: str) -> DataFrame:
    """Read a table as a stream: each update reads only the rows that were added since the last one.

    skipChangeCommits: a stream expects that its source only grows. An erasure deletes rows (ADR
    0003), and without this option the next update would then fail. With it, the stream ignores
    commits that change or delete existing rows.

    Gotcha: deletes do not flow through. The erasure job must delete from this table and from
    quarantine itself.

    Exam §6: right to erasure (deletes in streaming tables).
    """
    return spark.readStream.option("skipChangeCommits", "true").table(table)


# Expectations only count broken rules. Never use expect_or_fail here: when it fails, it writes the
# whole row to the event log. A unit test guards this for all pipeline code.
@dp.table(
    # @dp.table makes a streaming table here, because the function returns a streaming DataFrame.
    name=CHECKED,
    comment="Bronze rows with the quality rules they broke. Contains personal data.",
    # The same columns as bronze: every reader filters by entity and event type, and snapshots also
    # by day.
    cluster_by=["entity", "event_type", "ingest_date"],
)
# expect_all takes a dictionary of name -> condition and only warns: every row is kept, and the
# number of failures per rule appears in the pipeline UI and the event log.
@dp.expect_all(expectations(QUALITY.rules))
def checked_events() -> DataFrame:
    reasons = broken_rules_sql(QUALITY.rules, "quarantine", TABLES, CODES)
    warnings = broken_rules_sql(QUALITY.rules, "warn", TABLES, CODES)
    # Keep all bronze columns and add the results. Two arrays, because only the first one keeps a
    # row out of silver.
    return read_stream(f"{BRONZE}.raw_events").selectExpr(
        "*",
        f"{reasons} AS _quarantine_reasons",
        f"{warnings} AS _warnings",
        "current_timestamp() AS _checked_at",
    )


def create_quarantine_table(name: str, condition: str) -> None:
    """Define one quarantine table.

    A function, not a loop body, so that each table keeps its own name and condition: Databricks
    calls quarantined() later, when a loop variable would already have its last value.
    """

    @dp.table(
        name=f"{QUARANTINE}.{name}",
        comment="Rejected rows with the reasons. Can contain unmasked personal data.",
    )
    def quarantined() -> DataFrame:
        return read_stream(CHECKED).where(f"size(_quarantine_reasons) > 0 AND {condition}")


# One quarantine table per source table (ADR 0001), so that access can be granted per entity.
for table in TABLES:
    create_quarantine_table(table.name, is_table(table))
# Rows from a folder that domains.yml does not list. Without this table, nobody would notice them.
create_quarantine_table(UNKNOWN_SOURCE, f"array_contains(_quarantine_reasons, '{UNKNOWN_SOURCE}')")


# Only counts, no personal data. The alert reads this table.
# A materialized view and not a streaming table: a late or repaired delivery changes the count of an
# earlier day, and a materialized view always shows the result for all current rows.
@dp.materialized_view(
    name=f"{BRONZE}.snapshot_days",
    comment="Per snapshot table and day: are there enough keys? Silver waits at a refused day.",
)
def snapshot_days() -> DataFrame:
    return spark.sql(snapshot_days_sql(CHECKED, TABLES, QUALITY))
