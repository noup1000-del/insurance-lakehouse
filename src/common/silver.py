"""Turn config/silver.yml into the SQL and settings of the silver tables (ADR 0005).

Place in the flow: quality gate -> silver. src/silver/entity_tables.py runs what is made here.
Everything here is config in, SQL text out, so it can be tested without Spark.

Steps:
1. Read the config, and keep only the tables that are enabled.
2. Per column, make the SQL that reads the source field, converts it and translates its code.
3. Per table, make the query that types all rows. AUTO CDC reads its result.
4. Make the query that counts the values that could not be converted.

The same typing is used for both feeds: a stream for CDC, a batch read for snapshots.

Exam §1: modular project structure (metadata-driven pipelines). Exam §3: VARIANT.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from common.domains import SourceTable
from common.quality import is_table

# Columns that steer AUTO CDC but do not belong in silver. The underscore keeps them apart from
# source columns.
OPERATION, SEQUENCE, DAY = "_operation", "_sequence_ts", "_day"
CONTROL_COLUMNS = [OPERATION, SEQUENCE, DAY]
# Our type name -> Spark type. A new type (amount) is added when the first table needs it.
CASTS = {"date": "DATE", "timestamp": "TIMESTAMP"}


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
        if self.type in CASTS:
            return f"try_cast({self.raw} AS {CASTS[self.type]})"
        raise ValueError(f"{self.name}: type {self.type!r} is not built yet")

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

    def erasure_hash(self, scope: str, version: int) -> str:
        """SQL for the hash of this row's customer or policy, as it is stored in the erasure log.

        - secret() reads the key from a secret scope, so it is never in the code or the settings.
        - hmac() makes a SHA-256 hash that nobody can recalculate without that key.
        - The entity is part of the text, because all entities use the same ID ranges.

        Exam §6: pseudonymization (keyed hashes, secret scopes).
        """
        kind, column = self.erased_by
        text = f"concat('{self.source.entity}:{kind}:', {column})"
        return f"hex(hmac(secret('{scope}', 'erasure-hmac-v{version}'), {text}))"


@dataclass(frozen=True)
class SilverConfig:
    """Everything from config/silver.yml that the pipeline needs, after the checks."""

    tables: list[SilverTable]
    tombstone_days: int
    key_versions: list[int]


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
    return SilverConfig(tables, raw["tombstone_days"], raw["erasure_key_versions"])


def load_silver(folder: Path, sources: list[SourceTable]) -> SilverConfig:
    raw, mappings = (
        yaml.safe_load((folder / name).read_text(encoding="utf-8"))
        for name in ("silver.yml", "code_mappings.yml")
    )
    return parse_silver(raw, mappings, sources)


def conversion_failures_sql(events: str, tables: list[SilverTable]) -> str:
    """SQL that counts per table, day and column how many values could not be converted.

    It reads the checked events and not the typed views. The gate has every source row exactly once,
    under its own delivery day. The Life flow reads each row again on the three days after it, so a
    count there would be too high.

    How it works:
    1. inline(array(struct...)) turns one row into one row per converted column.
    2. checked_rows counts them all and failed_rows only the failures. Without checked_rows, a
       count of 0 could also mean that nothing was checked.

    Text columns are left out, because they are not converted. Delete rows hold only a key.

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
        SELECT '{table.source.entity}' AS entity, '{table.source.domain}' AS domain,
            ingest_date AS day, column_name,
            count(*) AS checked_rows, count_if(failed) AS failed_rows
        FROM {events}, LATERAL inline(array({checks}))
        WHERE {table.good_rows} AND operation IS DISTINCT FROM 'D'
        GROUP BY ALL""")
    return " UNION ALL ".join(counts)
