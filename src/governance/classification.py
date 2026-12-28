"""Compare config/governance.yml with the real columns, and decide which tags they need (ADR 0009).

Place in the flow: beside silver and gold. deploy_tags.py and the tests use what is made here.

Steps:
1. Read the config, and write out the patterns: one class per schema, table and column.
2. Compare with the columns that really exist. A column without a class is a problem, and so is a
   class for a column that is gone: that is often a renamed column.
3. Work out which tags are missing, wrong or too many.

Everything here is plain Python and SQL text, so it can be tested without Databricks.

Exam §6: PII, ABAC. Exam §7: governed tags.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NamedTuple

import yaml

from common.domains import SourceTable

# Every class except public is also a value of the tag data_class. What each means: governance.yml.
MASKED = ("pii", "pii_date", "sensitive", "sensitive_by_entity")
CLASSES = (*MASKED, "indirect", "public")
HISTORY_COLUMNS = ("__START_AT", "__END_AT")  # AUTO CDC adds these to a history table


class Column(NamedTuple):
    """One real column. `layer` is silver or gold, also when the schema has another name."""

    layer: str
    table: str
    column: str
    is_metric_view: bool = False


Key = tuple[str, str, str]  # layer, table, column
Tag = tuple[str, str, str, str]  # layer, table, column, name of the tag


@dataclass(frozen=True)
class Governance:
    """The content of config/governance.yml, with every pattern written out."""

    tags: dict[str, list[str]]
    classes: dict[Key, str]
    gold_without_entity: list[str]
    not_sensitive_for: list[str]  # entities whose loss code is not a diagnosis
    groups: dict[str, str]  # name without the prefix of the environment -> purpose


def _classes(raw: dict[str, Any], sources: list[SourceTable]) -> dict[Key, str]:
    entities = list(dict.fromkeys(source.entity for source in sources))
    with_history = {source.name for source in sources if source.feed != "event"}
    found: dict[Key, str] = {}
    for layer, tables in raw["tables"].items():
        # Patterns first, so that a table with its own name can overrule them.
        for name, spec in sorted(tables.items(), key=lambda item: "{entity}" not in item[0]):
            if unknown := set(spec) - set(CLASSES):
                raise ValueError(f"{name}: unknown class {sorted(unknown)}")
            pairs = [(column, kind) for kind, columns in spec.items() for column in columns]
            if len({column for column, _ in pairs}) < len(pairs):
                raise ValueError(f"{name}: a column is listed twice")
            names = (
                [name.replace("{entity}", e) for e in entities] if "{entity}" in name else [name]
            )
            for table in names:
                found |= {(layer, table, column): kind for column, kind in pairs}
                if layer == "silver" and table in with_history:
                    history = f"{table}_history"
                    found |= {(layer, history, column): kind for column, kind in pairs}
                    found |= {(layer, history, column): "public" for column in HISTORY_COLUMNS}
    return found


def parse_governance(raw: dict[str, Any], sources: list[SourceTable]) -> Governance:
    entities = dict.fromkeys(source.entity for source in sources)
    groups = {}
    for name, purpose in raw["groups"].items():
        for entity in entities if "{entity}" in name else [""]:
            groups[name.replace("{entity}", entity)] = purpose
    return Governance(
        tags=raw["tags"],
        classes=_classes(raw, sources),
        gold_without_entity=raw["gold_without_entity"],
        not_sensitive_for=raw["not_sensitive_for"],
        groups=groups,
    )


def load_governance(folder: Path, sources: list[SourceTable]) -> Governance:
    text = (folder / "governance.yml").read_text(encoding="utf-8")
    return parse_governance(yaml.safe_load(text), sources)


def problems(governance: Governance, columns: Iterable[Column]) -> list[str]:
    """What makes the classification incomplete, in words. Empty means: every column is known."""
    columns = list(columns)
    real = {(c.layer, c.table, c.column) for c in columns}
    found = [f"not classified: {'.'.join(key)}" for key in sorted(real - set(governance.classes))]
    found += [f"does not exist: {'.'.join(key)}" for key in sorted(set(governance.classes) - real)]
    # Without this column, the row filter would not apply, and every reader would see all rows.
    with_entity = {table for layer, table, column in real if (layer, column) == ("gold", "entity")}
    gold = {table for layer, table, _ in real if layer == "gold"}
    unfiltered = gold - with_entity - set(governance.gold_without_entity)
    return found + [f"no column entity: gold.{table}" for table in sorted(unfiltered)]


def wanted_tags(governance: Governance, columns: Iterable[Column]) -> dict[Tag, str]:
    """The tags that the columns should have. Call problems() first."""
    found = {}
    for layer, table, column, is_metric_view in columns:
        if is_metric_view:
            continue  # policies cannot be set on it. The filters of the tables below it do the work
        kind = governance.classes[layer, table, column]
        if kind != "public":
            found[layer, table, column, "data_class"] = kind
        if column == "entity":
            found[layer, table, column, "row_scope"] = "entity"
    return found


def tag_statements(
    wanted: dict[Tag, str], actual: dict[Tag, str], schemas: dict[str, str]
) -> list[str]:
    """SQL for the differences only. `schemas` gives the full name of the schema per layer.

    Sets come first. A changed value is one SET, never a removal and then a SET: in between, a
    reader would see the data.
    """

    def target(tag: Tag) -> str:
        layer, table, column, _ = tag
        return f"{schemas[layer]}.{table}.{column}"

    sets = [t for t in sorted(wanted) if actual.get(t) != wanted[t]]
    removals = sorted(set(actual) - set(wanted))
    return [f"SET TAG ON COLUMN {target(t)} `{t[3]}` = `{wanted[t]}`" for t in sets] + [
        f"UNSET TAG ON COLUMN {target(t)} `{t[3]}`" for t in removals
    ]


def columns_sql(catalog: str, schemas: dict[str, str]) -> str:
    """Every column of every table and view in silver and gold.

    Only the internal tables of the pipeline are left out. Databricks makes one behind every
    streaming table and materialized view, and readers get no access to it (tested, ADR 0009).
    `schemas` holds the short names here: {"silver": "silver", "gold": "gold"}.
    """
    layers = " ".join(f"WHEN '{schema}' THEN '{layer}'" for layer, schema in schemas.items())
    names = ", ".join(f"'{schema}'" for schema in schemas.values())
    return f"""
        SELECT CASE table_schema {layers} END AS layer, table_name, column_name,
            table_type = 'METRIC_VIEW' AS is_metric_view
        FROM {catalog}.information_schema.columns
        JOIN {catalog}.information_schema.tables USING (table_catalog, table_schema, table_name)
        WHERE table_schema IN ({names}) AND NOT startswith(table_name, '__materialization_')"""


def tags_sql(catalog: str, schemas: dict[str, str], tags: Iterable[str]) -> str:
    """The tags of ours that the columns have now. Tags with another name are not our business."""
    layers = " ".join(f"WHEN '{schema}' THEN '{layer}'" for layer, schema in schemas.items())
    names = ", ".join(f"'{schema}'" for schema in schemas.values())
    keys = ", ".join(f"'{tag}'" for tag in tags)
    return f"""
        SELECT CASE schema_name {layers} END AS layer, table_name, column_name, tag_name, tag_value
        FROM {catalog}.information_schema.column_tags
        WHERE schema_name IN ({names}) AND tag_name IN ({keys})
          AND NOT startswith(table_name, '__materialization_')"""
