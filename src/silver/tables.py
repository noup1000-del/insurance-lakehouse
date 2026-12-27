"""Turn config/silver.yml into the SQL and settings of the silver tables (ADR 0005).

Place in the flow: quality gate -> silver. transformations/entity_tables.py runs what is made here.
Everything here is config in, SQL text out, so it can be tested without Spark.

Steps:
1. Read the config, and keep only the tables that are enabled.
2. Per column, make the SQL that reads the source field, converts it and translates its code.
3. Per table, make the query that types all rows. AUTO CDC reads its result.
4. Make the SQL file with the flows for snapshot feeds (scripts/generate_snapshot_sql.py).
5. Make the query that counts the values that could not be converted.

There are two kinds of tables. A SilverTable belongs to one entity and domain. An EventTable holds
one event feed for all entities, because the format of the events is the same everywhere.

The same typing is used for both feeds: a stream for CDC, a batch read for snapshots.

Exam §1: modular project structure (metadata-driven pipelines). Exam §3: VARIANT.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from common.domains import SourceTable, is_table

# Columns that steer AUTO CDC but do not belong in silver. The underscore keeps them apart from
# source columns.
OPERATION, SEQUENCE, DAY = "_operation", "_sequence_ts", "_day"
CONTROL_COLUMNS = [OPERATION, SEQUENCE, DAY]
# Our type name -> Spark type, for the types that need only a cast.
CASTS = {"date": "DATE", "timestamp": "TIMESTAMP"}
# The notations of an amount that we accept (ADR 0005): only digits, or groups of three digits with
# dots between them, both with an optional minus. Everything else could mean two things. The first
# group has no leading zero, because 0.500 is more likely a decimal than 500.
# [.] is a dot. The usual \\. would need extra escaping in SQL.
AMOUNT = "^-?([0-9]+|[1-9][0-9]{0,2}([.][0-9]{3})+)$"


@dataclass(frozen=True)
class SilverColumn:
    """One column of one silver table."""

    name: str  # the standard name
    type: str  # string, date, timestamp, amount or code: see config/silver.yml
    raw: str  # SQL that reads the source value as text
    codes: dict[str, str] = field(default_factory=dict)  # source code -> standard code

    @property
    def sql(self) -> str:
        """SQL for the typed value. A value that does not fit becomes null.

        try_cast and not cast: a failing cast stops the pipeline, and its error message writes the
        value to the event log (ADR 0003).

        Exam §3: try_cast.
        """
        if self.type == "string":
            return self.raw
        if self.type == "code":
            # CASE without ELSE gives null for a code that is not in the list.
            whens = " ".join(f"WHEN '{code}' THEN '{name}'" for code, name in self.codes.items())
            return f"CASE {self.raw} {whens} END"
        if self.type == "amount":
            # Check the notation first, and only then remove the dots. Without the check, "1.50"
            # would silently become 150. decimal(18,0) and not double, which cannot hold every
            # amount exactly. An amount with more than 18 digits becomes null through try_cast.
            text = f"trim({self.raw})"
            digits = f"replace({text}, '.', '')"
            return f"CASE WHEN {text} RLIKE '{AMOUNT}' THEN try_cast({digits} AS DECIMAL(18,0)) END"
        if self.type in CASTS:
            return f"try_cast({self.raw} AS {CASTS[self.type]})"
        raise ValueError(f"{self.name}: unknown type {self.type!r}")

    @property
    def failed(self) -> str:
        """SQL that is true when there was a value, but it did not fit.

        A missing value is not a failure: then there was nothing to convert.
        """
        return f"({self.raw} IS NOT NULL AND {self.sql} IS NULL)"


@dataclass(frozen=True)
class SilverTable:
    """One entity and domain, with everything that is needed to build its tables."""

    source: SourceTable
    columns: list[SilverColumn]
    untracked: list[str]  # a change in only these columns adds no version to the history
    erased_by: tuple[str, str]  # kind of key in the erasure log, and the column that holds it

    @property
    def name(self) -> str:
        return self.source.name

    @property
    def view(self) -> str:
        """The temporary view with the typed rows. It exists only inside the pipeline."""
        return f"typed_{self.name}"

    @property
    def key(self) -> str:
        """Standard name of the business key, which can differ from the name at the source."""
        raw = self.source.value(self.source.key)
        return next(column.name for column in self.columns if column.raw == raw)

    @property
    def select_list(self) -> list[str]:
        """The typed columns and the control columns, for selectExpr()."""
        typed = [f"{column.sql} AS {column.name}" for column in self.columns]
        return [
            *typed,
            f"operation AS {OPERATION}",
            f"sequence_ts AS {SEQUENCE}",
            f"ingest_date AS {DAY}",
        ]

    @property
    def good_rows(self) -> str:
        """SQL that is true for the rows of this table that passed the quality gate."""
        return f"{is_table(self.source)} AND size(_quarantine_reasons) = 0"

    @property
    def entities(self) -> list[str]:
        return [self.source.entity]

    @property
    def erasure_text(self) -> str:
        """SQL for the text that is hashed: entity, kind of key, and ID."""
        kind, column = self.erased_by
        return f"concat('{self.source.entity}:{kind}:', {column})"


@dataclass(frozen=True)
class EventTable:
    """One event feed for all entities in one table, such as silver.claim_events.

    It has the same properties as a SilverTable where the pipeline needs them. An event never
    changes, so there is no history, no delete, and no list of untracked columns.
    """

    name: str  # the feed in config/domains.yml, and the name of the table
    entities: list[str]
    key: str
    columns: list[SilverColumn]
    erased_by: tuple[str, str]

    @property
    def view(self) -> str:
        return f"typed_{self.name}"

    @property
    def select_list(self) -> list[str]:
        """The entity, the typed columns and the sequence, for selectExpr().

        The entity comes from the landing folder and not from the payload, so that a source cannot
        write into the rows of another entity.

        The sequence is the load time and not event_ts. AUTO CDC does not support a sequence that is
        null, and event_ts can be null when it cannot be read. An event never changes, so the order
        does not matter: copies of one event are the same.
        """
        typed = [f"{column.sql} AS {column.name}" for column in self.columns]
        return ["entity", *typed, f"_ingested_at AS {SEQUENCE}"]

    @property
    def good_rows(self) -> str:
        """SQL that is true for the events of the known entities that passed the quality gate."""
        entities = ", ".join(f"'{entity}'" for entity in self.entities)
        return (
            f"entity IN ({entities}) AND event_type = '{self.name}'"
            " AND size(_quarantine_reasons) = 0"
        )

    @property
    def erasure_text(self) -> str:
        """The same text as for a SilverTable, but the entity differs per row."""
        kind, column = self.erased_by
        return f"concat(entity, ':{kind}:', {column})"


def erasure_hash(table: SilverTable | EventTable, scope: str, version: int) -> str:
    """SQL for the hash of a row's customer or policy, as it is stored in the erasure log.

    - secret() reads the key from a secret scope, so it is never in the code or the settings.
    - hmac() makes a SHA-256 hash that nobody can recalculate without that key.
    - The entity is part of the text, because all entities use the same ID ranges.

    Exam §6: pseudonymization (keyed hashes, secret scopes).
    """
    return f"hex(hmac(secret('{scope}', 'erasure-hmac-v{version}'), {table.erasure_text}))"


@dataclass(frozen=True)
class SilverConfig:
    """Everything from config/silver.yml that the pipeline needs, after the checks."""

    tables: list[SilverTable]
    events: list[EventTable]
    tombstone_days: int
    key_versions: list[int]


def _event_table(name: str, spec: dict[str, Any], sources: list[SourceTable]) -> EventTable:
    """One event feed. Events are nested, so config gives the path in the payload per column."""
    feeds = [source for source in sources if source.feed == "event" and source.domain == name]
    if not feeds:
        raise ValueError(f"silver.yml: {name!r} is no event feed in domains.yml")
    # Every entity has the same format, so the first one gives the SQL for all of them.
    source = feeds[0]
    columns = [
        SilverColumn(column, field["type"], source.value(field["path"]))
        for column, field in spec["columns"].items()
    ]
    key = next(column.name for column in columns if column.raw == source.value(source.key))
    ((kind, by),) = spec["erased_by"].items()
    return EventTable(name, [feed.entity for feed in feeds], key, columns, (kind, by))


def _table(raw: dict[str, Any], mappings: dict[str, Any], source: SourceTable) -> SilverTable:
    spec = raw["domains"][source.domain]
    renamed = spec.get("renamed", {}).get(source.entity, {})
    types = spec["columns"] | spec.get("only", {}).get(source.entity, {})
    columns = []
    for name, kind in types.items():
        codes = {}
        if kind == "code":
            codes = mappings[name][source.entity]
            # Each domain has its own status codes. The other code lists belong to one domain.
            codes = codes[source.domain] if name == "status" else codes
        columns.append(SilverColumn(name, kind, source.value(renamed.get(name, name)), codes))
    # Only the columns that this entity has: AUTO CDC refuses a name that does not exist.
    untracked = [name for name in spec["no_history"] if name in types]
    ((kind, column),) = spec["erased_by"].items()
    return SilverTable(source, columns, untracked, (kind, column))


# Checks the config before any table is defined, so that a mistake stops the update at the start.
def parse_silver(
    raw: dict[str, Any], mappings: dict[str, Any], sources: list[SourceTable]
) -> SilverConfig:
    known = {source.name: source for source in sources if source.feed != "event"}
    if unknown := set(raw["enabled"]) - set(known):
        raise ValueError(f"silver.yml: enabled holds unknown tables {sorted(unknown)}")
    tables = [_table(raw, mappings, known[name]) for name in raw["enabled"]]
    events = [_event_table(name, spec, sources) for name, spec in raw["events"].items()]
    return SilverConfig(tables, events, raw["tombstone_days"], raw["erasure_key_versions"])


def load_silver(folder: Path, sources: list[SourceTable]) -> SilverConfig:
    raw, mappings = (
        yaml.safe_load((folder / name).read_text(encoding="utf-8"))
        for name in ("silver.yml", "code_mappings.yml")
    )
    return parse_silver(raw, mappings, sources)


# The comments at the top of the generated file. They have no effect on the flows.
SNAPSHOT_HEADER = """\
-- Generated by scripts/generate_snapshot_sql.py from config: do not change this file by hand.
-- Helper module: src/silver/tables.py makes this text.
--
-- Silver for the feeds that send every row every day (Life): AUTO CDC from snapshot (ADR 0004 and
-- 0005).
--
-- Place in the flow: quality gate -> silver -> gold. It reads the temporary view typed_<table> of
-- src/silver/transformations/entity_tables.py: good rows only, typed, and without erased people.
--
-- Why SQL: the version query exists only in SQL. A Python function may not read a table of its own
-- pipeline. SQL cannot loop over config, so this file is generated, and a unit test checks that
-- it is up to date.
--
-- Each table has two statements:
-- 1. CREATE OR REFRESH STREAMING TABLE makes an empty target. AUTO CDC decides its columns.
-- 2. CREATE FLOW ... AUTO CDC ... FROM SNAPSHOT fills it. Databricks repeats these steps until the
--    version query returns no row:
--    a. WITH VERSION picks the first day after last_snapshot_version(), the last day that was
--       loaded. A refused day gives no row, so the flow waits there and does not skip it.
--    b. FROM SNAPSHOT builds the snapshot of that day, current_snapshot_version(). It takes the
--       latest good version of each key from that day and the days just before it. Otherwise a
--       rejected row would be a missing key, and a missing key means deleted.
--    c. Databricks compares it with the previous snapshot and applies the differences.
--
-- KEYS         identifies a record. Two rows for one key in a snapshot would stop the flow, so
--              that is also why row_number() keeps only one.
-- SCD TYPE 1   keeps the current row. SCD TYPE 2 keeps every version, with __START_AT and __END_AT.
--              They hold the snapshot day, because they get the type of the version.
-- TRACK HISTORY ON * EXCEPT: a change in only these columns updates the current version. Without
--              it, every customer would get a new version on the day loyalty_tier first arrives.
--
-- There is no tombstone setting here, as for the CDC feeds: versions only go up, so an old day can
-- never arrive after a newer one.
-- Gotcha: the progress belongs to the flow name. A renamed flow starts again at the first day.
-- ${...} is filled in from `configuration` in resources/pipelines.yml.
--
-- Exam §1: AUTO CDC from snapshot, SCD type 1 and 2. Exam §3: window functions, QUALIFY.
"""


def _snapshot_flow(table: SilverTable, gap_days: int, *, history: bool) -> str:
    """The target and the flow of one table: the current state or the history."""
    name = f"{table.name}_history" if history else table.name
    target = f"${{insurance.silver_schema}}.{name}"
    source = f"{table.source.domain} of {table.source.entity}"
    if history:
        comment = (
            f"Every version of the {source}, valid from __START_AT until __END_AT (null = current)"
        )
        stored = f"STORED AS SCD TYPE 2\nTRACK HISTORY ON * EXCEPT ({', '.join(table.untracked)})"
    else:
        comment, stored = f"Current {source}", "STORED AS SCD TYPE 1"
    return f"""
CREATE OR REFRESH STREAMING TABLE {target}
COMMENT '{comment}. Contains personal data.';

CREATE FLOW {name}_flow AS AUTO CDC INTO {target}
FROM SNAPSHOT (
    SELECT * EXCEPT ({", ".join(CONTROL_COLUMNS)}) FROM {table.view}
    WHERE {DAY} BETWEEN date_sub((SELECT version FROM current_snapshot_version()), {gap_days})
                   AND (SELECT version FROM current_snapshot_version())
    QUALIFY row_number() OVER (PARTITION BY {table.key} ORDER BY {DAY} DESC) = 1
)
WITH VERSION (
    -- LIMIT 1 comes before the check on is_accepted. The other way round, a refused day would be
    -- skipped instead of waited for.
    SELECT day AS version FROM (
        SELECT day, is_accepted FROM ${{insurance.bronze_schema}}.snapshot_days
        WHERE entity = '{table.source.entity}' AND domain = '{table.source.domain}' AND (
            NOT EXISTS (SELECT 1 FROM last_snapshot_version())
            OR day > (SELECT version FROM last_snapshot_version()))
        ORDER BY day LIMIT 1)
    WHERE is_accepted
)
KEYS ({table.key})
{stored};
"""


def snapshot_flows_sql(tables: list[SilverTable], gap_days: int) -> str:
    """The whole SQL file for the snapshot feeds: per table the current state and the history."""
    flows = [
        _snapshot_flow(table, gap_days, history=history)
        for table in tables
        if table.source.feed == "snapshot"
        for history in (False, True)
    ]
    return SNAPSHOT_HEADER + "".join(flows)


def conversion_failures_sql(events: str, tables: Sequence[SilverTable | EventTable]) -> str:
    """SQL that counts per table, day and column how many values could not be converted.

    It reads the checked events and not the typed views. The gate has every source row exactly once,
    under its own delivery day. The Life flow reads each row again on the three days after it, so a
    count there would be too high.

    How it works:
    1. inline(array(struct...)) turns one row into one row per converted column.
    2. checked_rows counts them all and failed_rows only the failures. Without checked_rows, a
       count of 0 could also mean that nothing was checked.

    Text columns are left out, because they are not converted. Delete rows hold only a key. Events
    have no operation, and IS DISTINCT FROM keeps those.

    Exam §3: aggregations, inline.
    """
    counts = []
    for table in tables:
        checks = ", ".join(
            f"named_struct('column_name', '{column.name}', 'failed', {column.failed})"
            for column in table.columns
            if column.type != "string"
        )
        counts.append(f"""
        SELECT entity, event_type AS domain, ingest_date AS day, column_name,
            count(*) AS checked_rows, count_if(failed) AS failed_rows
        FROM {events}, LATERAL inline(array({checks}))
        WHERE {table.good_rows} AND operation IS DISTINCT FROM 'D'
        GROUP BY ALL""")
    return " UNION ALL ".join(counts)
