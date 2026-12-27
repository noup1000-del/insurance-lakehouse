"""Turn the rules in config/quality_rules.yml into SQL for the quality gate (ADR 0004).

Place in the flow: bronze -> quality gate -> silver. transformations/gate.py runs the SQL made here.
Everything here is plain text in, SQL text out, so it can be tested without Spark.

Steps:
1. Read and check the rules, the valid codes and the settings for snapshots.
2. For each rule, make a CASE expression that gives the rule's name for a bad row.
3. Combine them into one array per row, so that a row keeps all its reasons and not just the first.
4. Make one expectation per rule, which only counts.
5. Make the query that decides per snapshot day whether enough keys arrived.

Why SQL text and not a Python UDF: Spark can optimise SQL expressions, and they run without moving
rows to Python.

Exam §3: expectations and quarantine.
"""

from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from common.domains import SourceTable, is_table

# There is no "fail" on purpose: a failing expectation writes the row to the event log (ADR 0003).
ACTIONS = ("quarantine", "warn")
UNKNOWN_SOURCE = "unknown_source"  # reason for rows from a folder that domains.yml does not list


@dataclass(frozen=True)
class Rule:
    """One rule from config/quality_rules.yml. That file explains the fields."""

    name: str
    action: str
    applies_to: str | list[str]
    condition: str  # SQL that is true for a bad row
    deletes: bool = False  # also check CDC delete rows

    @property
    def scopes(self) -> list[str]:
        """applies_to as a list, because config may give one name or several."""
        return [self.applies_to] if isinstance(self.applies_to, str) else self.applies_to

    def covers(self, table: SourceTable) -> bool:
        """True if this rule checks that table: by domain name, by feed type, or because it checks
        all.
        """
        groups = {"all", table.feed, table.domain}
        if table.feed in ("snapshot", "cdc"):
            groups.add("tables")
        return not groups.isdisjoint(self.scopes)


@dataclass(frozen=True)
class AcceptedDay:
    """A day that someone approved by hand, although it has too few keys."""

    entity: str
    domain: str
    day: date
    reason: str


@dataclass(frozen=True)
class QualityConfig:
    """Everything from config/quality_rules.yml, after the checks."""

    rules: list[Rule]
    gap_days: int
    min_key_share: float
    accepted_days: list[AcceptedDay]


@dataclass(frozen=True)
class Codes:
    """The valid codes, from config/code_mappings.yml."""

    status: dict[str, dict[str, dict[str, str]]]  # entity -> domain -> source code -> standard
    claim_event_types: list[str]


# Checks the config before any table is defined. A mistake then stops the update at the start,
# and not halfway through a load.
def parse_quality(raw: dict[str, Any], tables: list[SourceTable]) -> QualityConfig:
    rules = [Rule(name=name, **spec) for name, spec in raw["rules"].items()]
    for rule in rules:
        if rule.action not in ACTIONS:
            raise ValueError(f"{rule.name}: action must be one of {ACTIONS}, got {rule.action!r}")
        # A name that matches nothing would never fire, and nobody would notice. Each name is
        # checked by itself, or one good name in a list would hide a misspelled one.
        for scope in rule.scopes:
            if not any(replace(rule, applies_to=scope).covers(table) for table in tables):
                raise ValueError(f"{rule.name}: applies_to {scope!r} matches no table")
        if not rule.scopes:
            raise ValueError(f"{rule.name}: applies_to is empty")
    snapshots = raw["snapshots"]
    if not 0 < snapshots["min_key_share"] <= 1:
        raise ValueError("min_key_share must be above 0 and at most 1")
    if snapshots["gap_days"] < 0:
        raise ValueError("gap_days must not be negative")
    accepted = [AcceptedDay(**day) for day in snapshots["accepted_days"]]
    known = {(table.entity, table.domain) for table in tables if table.feed == "snapshot"}
    for day in accepted:
        # A typing error here would leave silver waiting without a clue
        if (day.entity, day.domain) not in known or not isinstance(day.day, date):
            raise ValueError(f"accepted_days: not a snapshot table and a date: {day}")
    return QualityConfig(rules, snapshots["gap_days"], snapshots["min_key_share"], accepted)


# Checks that every table with a status has a code list. Without this check, a new table in
# domains.yml without codes would give the SQL `IN ()`, and a syntax error that names no table.
def parse_codes(raw: dict[str, Any], tables: list[SourceTable]) -> Codes:
    codes = Codes(status=raw["status"], claim_event_types=raw["claim_event_types"])
    for table in tables:
        if table.feed != "event" and not codes.status.get(table.entity, {}).get(table.domain):
            raise ValueError(f"code_mappings: no status codes for {table.entity}.{table.domain}")
    if not codes.claim_event_types:
        raise ValueError("code_mappings: claim_event_types is empty")
    return codes


# Readers for the two config files. The pipeline passes the path that the bundle sets.
def load_quality(path: Path, tables: list[SourceTable]) -> QualityConfig:
    return parse_quality(yaml.safe_load(path.read_text(encoding="utf-8")), tables)


def load_codes(path: Path, tables: list[SourceTable]) -> Codes:
    return parse_codes(yaml.safe_load(path.read_text(encoding="utf-8")), tables)


# Values for a SQL IN (...) list. An empty list gives `IN ()`, which is not valid SQL; parse_codes
# refuses that earlier.
def _text_list(values: list[str]) -> str:
    return ", ".join(f"'{value}'" for value in values)


class _SourceFields:
    """Lets a condition name any source field, as {value[sum_insured]} or a nested path."""

    def __init__(self, table: SourceTable) -> None:
        self.table = table

    # str.format calls this for the part between the square brackets.
    def __getitem__(self, field: str) -> str:
        return self.table.value(field)


def rule_sql(rule: Rule, tables: list[SourceTable], codes: Codes) -> str:
    """SQL that gives the rule's name for a bad row, and null for a good one.

    Example: CASE WHEN ((entity = 'life' AND event_type = 'claims' AND (...)) OR ...) THEN
    'null_key' END
    """
    checks = []
    for table in tables:
        if not rule.covers(table):
            continue
        # Key, status and valid codes differ per source, so each table gets its own check
        condition = rule.condition.format(
            key=table.value(table.key),
            status=table.value("status"),
            codes=_text_list(list(codes.status.get(table.entity, {}).get(table.domain, {}))),
            event_types=_text_list(codes.claim_event_types),
            value=_SourceFields(table),
        )
        checks.append(f"({is_table(table)} AND ({condition}))")
    # IS DISTINCT FROM also holds for rows without an operation, such as snapshots
    skip_deletes = "" if rule.deletes else "operation IS DISTINCT FROM 'D' AND "
    return f"CASE WHEN {skip_deletes}({' OR '.join(checks)}) THEN '{rule.name}' END"


def broken_rules_sql(
    rules: list[Rule], action: str, tables: list[SourceTable], codes: Codes
) -> str:
    """SQL for an array with the names of all broken rules that have this action."""
    names = [rule_sql(rule, tables, codes) for rule in rules if rule.action == action]
    if action == "quarantine":
        known = " OR ".join(f"({is_table(table)})" for table in tables)
        # IS NOT TRUE also catches null, so that no row can slip through the comparison.
        names.append(f"CASE WHEN ({known}) IS NOT TRUE THEN '{UNKNOWN_SOURCE}' END")
    # array() holds one entry per rule: its name, or null when the row is fine. array_compact
    # removes the nulls, so a good row has an empty array and size() = 0.
    return f"array_compact(array({', '.join(names)}))"


def expectations(rules: list[Rule]) -> dict[str, str]:
    """One expectation per rule, so that the pipeline counts how often each rule is broken.

    An expectation is a condition that must be TRUE for a good row, so it is the opposite of a rule
    in config. These look only at the rule names, never at the source values, so nothing personal
    can end up in the event log.
    """
    columns = {"quarantine": "_quarantine_reasons", "warn": "_warnings"}
    names = [(rule.name, columns[rule.action]) for rule in rules]
    names.append((UNKNOWN_SOURCE, columns["quarantine"]))
    return {name: f"NOT array_contains({column}, '{name}')" for name, column in names}


def snapshot_days_sql(events: str, tables: list[SourceTable], config: QualityConfig) -> str:
    """SQL that counts the good keys per snapshot table and day, and accepts or refuses the day.

    A snapshot with half of its rows would look like thousands of deletes. So a day needs a minimum
    share of the keys of the day before, or a manual approval in config.

    How it works:
    1. `days` counts the distinct good keys. Distinct, because a duplicate row must not hide a
       missing one.
    2. `compared` adds the count of the day before, with the window function lag().
    3. The last step decides. The first day is always accepted.

    Exam §3: window functions.
    """
    snapshots = [table for table in tables if table.feed == "snapshot"]
    # The key has another name in each table, so CASE picks the right one.
    keys = " ".join(f"WHEN {is_table(table)} THEN {table.value(table.key)}" for table in snapshots)
    # Starts with `false`, so that the SQL is also valid when no day was accepted by hand.
    by_hand = " OR ".join(
        ["false"]
        + [
            f"(entity = '{d.entity}' AND domain = '{d.domain}' AND day = DATE'{d.day}')"
            for d in config.accepted_days
        ]
    )
    return f"""
        WITH days AS (
            SELECT entity, event_type AS domain, ingest_date AS day,
                count(DISTINCT CASE {keys} END) AS keys
            FROM {events}
            WHERE size(_quarantine_reasons) = 0
              AND ({" OR ".join(f"({is_table(table)})" for table in snapshots)})
            GROUP BY ALL),
        compared AS (
            SELECT *, lag(keys) OVER (PARTITION BY entity, domain ORDER BY day) AS previous_keys
            FROM days)
        SELECT *,
            {by_hand} AS accepted_by_hand,
            -- The first day has nothing to compare with
            previous_keys IS NULL OR keys >= {config.min_key_share} * previous_keys
                OR {by_hand} AS is_accepted
        FROM compared"""
