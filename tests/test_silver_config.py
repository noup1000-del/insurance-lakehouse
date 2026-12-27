"""Unit tests for config/silver.yml and the codes that only silver uses (ADR 0005).

Place in the flow: none, they run without Databricks. They compare our own handwritten config with
what the source systems send, before any silver table is built on it.
"""

from pathlib import Path

import pytest
import yaml
from event_fields import event_fields

from generator.faults import load_faults
from generator.sources import load_sources
from utilities.domains import load_domains

CONFIG = Path(__file__).parent.parent / "config"
TABLES = [t for t in load_domains(CONFIG / "domains.yml") if t.feed != "event"]
SOURCES = load_sources().entities


def read(name):
    return yaml.safe_load((CONFIG / name).read_text(encoding="utf-8"))


# All columns of one table as {standard name: type}, with those that only this entity has.
def columns(spec, entity):
    return spec["columns"] | spec.get("only", {}).get(entity, {})


# Proves that silver reads exactly the fields that each source sends: nothing is forgotten, and no
# name is misspelled. A misspelled field in a VARIANT gives null and no error, so only a test finds
# it.
@pytest.mark.parametrize("table", TABLES, ids=lambda t: t.name)
def test_silver_reads_every_source_field(table):
    spec = read("silver.yml")["domains"][table.domain]
    renamed = spec.get("renamed", {}).get(table.entity, {})
    assert set(renamed) <= set(columns(spec, table.entity)), "renames a column that does not exist"
    read_fields = {renamed.get(name, name) for name in columns(spec, table.entity)}

    sent = set(SOURCES[table.entity].tables[table.domain].fields)
    drift = (d for d in load_faults().new_columns)
    sent |= {d.column for d in drift if (d.entity, d.domain) == (table.entity, table.domain)}
    assert read_fields == sent
    assert table.key in read_fields


# Proves the same for the events, with one that the generator really made: every path is read, and
# none is misspelled. `entity` is left out on purpose, because silver takes it from the folder.
@pytest.mark.parametrize("entity", SOURCES)
def test_silver_reads_every_event_field(entity):
    columns = read("silver.yml")["events"]["claim_events"]["columns"]
    assert {column["path"] for column in columns.values()} == event_fields(entity) - {"entity"}


# Proves that types and no_history only hold names that exist, so a typing error cannot be ignored.
def test_types_and_untracked_columns_exist():
    for domain, spec in read("silver.yml")["domains"].items():
        every = spec["columns"] | {
            k: v for only in spec.get("only", {}).values() for k, v in only.items()
        }
        assert set(every.values()) <= {"string", "date", "timestamp", "amount", "code"}, domain
        assert set(spec["no_history"]) <= set(every), domain


# Proves that the handwritten gender and product codes equal what the sources send.
def test_gender_and_product_codes_match_the_source_systems():
    mappings = read("code_mappings.yml")
    for entity, source in SOURCES.items():
        for column, domain in (("gender", "customers"), ("product", "policies")):
            sent = {str(code): value for value, code in source.tables[domain].codes[column].items()}
            assert mappings[column][entity] == sent, f"{entity}.{column}"


# Proves that AUTO CDC remembers deletes longer than a row can be late. Otherwise a late row would
# bring a deleted record back.
def test_deletes_are_remembered_longer_than_rows_are_late():
    assert read("silver.yml")["tombstone_days"] > max(load_faults().late_days)
