"""Turn the rules in config/quality_rules.yml into SQL for the quality gate (ADR 0004).

Everything here is plain text in, SQL text out, so it can be tested without Spark.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from common.domains import SourceTable

ACTIONS = ("quarantine", "warn")
UNKNOWN_SOURCE = "unknown_source"  # reason for rows from a folder that domains.yml does not list


@dataclass(frozen=True)
class Rule:
    name: str
    action: str
    applies_to: str
    condition: str  # SQL that is true for a bad row
    deletes: bool = False  # also check CDC delete rows

    def covers(self, table: SourceTable) -> bool:
        groups = {"all", table.feed, table.domain}
        if table.feed in ("snapshot", "cdc"):
            groups.add("tables")
        return self.applies_to in groups


@dataclass(frozen=True)
class AcceptedDay:
    """A day that someone approved by hand, although it has too few keys."""

    entity: str
    domain: str
    day: date
    reason: str


@dataclass(frozen=True)
class QualityConfig:
    rules: list[Rule]
    gap_days: int
    min_key_share: float
    accepted_days: list[AcceptedDay]


@dataclass(frozen=True)
class Codes:
    """The valid codes, from config/code_mappings.yml."""

    status: dict[str, dict[str, dict[str, str]]]  # entity -> domain -> source code -> standard
    claim_event_types: list[str]


def parse_quality(raw: dict[str, Any], tables: list[SourceTable]) -> QualityConfig:
    rules = [Rule(name=name, **spec) for name, spec in raw["rules"].items()]
    for rule in rules:
        if rule.action not in ACTIONS:
            raise ValueError(f"{rule.name}: action must be one of {ACTIONS}, got {rule.action!r}")
        if not any(rule.covers(table) for table in tables):
            raise ValueError(f"{rule.name}: applies_to {rule.applies_to!r} matches no table")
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


def parse_codes(raw: dict[str, Any]) -> Codes:
    return Codes(status=raw["status"], claim_event_types=raw["claim_event_types"])


def load_quality(path: Path, tables: list[SourceTable]) -> QualityConfig:
    return parse_quality(yaml.safe_load(path.read_text(encoding="utf-8")), tables)


def load_codes(path: Path) -> Codes:
    return parse_codes(yaml.safe_load(path.read_text(encoding="utf-8")))


def _text_list(values: list[str]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def is_table(table: SourceTable) -> str:
    """SQL that is true for the rows of one source table."""
    return f"entity = '{table.entity}' AND event_type = '{table.domain}'"


def rule_sql(rule: Rule, tables: list[SourceTable], codes: Codes) -> str:
    """SQL that gives the rule's name for a bad row, and null for a good one."""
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
        names.append(f"CASE WHEN ({known}) IS NOT TRUE THEN '{UNKNOWN_SOURCE}' END")
    return f"array_compact(array({', '.join(names)}))"


def expectations(rules: list[Rule]) -> dict[str, str]:
    """One expectation per rule, so that the pipeline counts how often each rule is broken.

    They look only at the rule names, never at the source values.
    """
    columns = {"quarantine": "_quarantine_reasons", "warn": "_warnings"}
    names = [(rule.name, columns[rule.action]) for rule in rules]
    names.append((UNKNOWN_SOURCE, columns["quarantine"]))
    return {name: f"NOT array_contains({column}, '{name}')" for name, column in names}


def snapshot_days_sql(events: str, tables: list[SourceTable], config: QualityConfig) -> str:
    """SQL that counts the good keys per snapshot table and day, and accepts or refuses the day."""
    snapshots = [table for table in tables if table.feed == "snapshot"]
    keys = " ".join(f"WHEN {is_table(table)} THEN {table.value(table.key)}" for table in snapshots)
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
