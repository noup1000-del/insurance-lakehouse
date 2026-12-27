"""Unit tests for the SQL and settings made from config/silver.yml (ADR 0005).

Place in the flow: none, they run without Databricks. They check the text of the SQL. Whether the
tables hold the right rows is proven by tests/data/test_silver_tables.py.
"""

import re
from pathlib import Path

import pytest
import yaml
from amount_cases import AMOUNTS

from utilities.domains import load_domains
from utilities.quality_rules import load_quality
from utilities.silver_tables import (
    AMOUNT,
    SilverColumn,
    conversion_failures_sql,
    erasure_hash,
    load_silver,
    parse_silver,
    snapshot_flows_sql,
)

CONFIG = Path(__file__).parent.parent / "config"
SOURCES = load_domains(CONFIG / "domains.yml")


def read(name):
    return yaml.safe_load((CONFIG / name).read_text(encoding="utf-8"))


# The real config with other tables enabled, so that the tests do not depend on what is built.
def tables(*names):
    raw = read("silver.yml") | {"enabled": list(names)}
    silver = parse_silver(raw, read("code_mappings.yml"), SOURCES)
    return {table.name: table for table in silver.tables}


# Proves that the enabled tables can really be built: every type is supported and every key exists.
def test_every_enabled_table_can_be_built():
    silver = load_silver(CONFIG, SOURCES)
    assert silver.tables
    for table in silver.tables:
        assert table.select_list
        assert table.key in {column.name for column in table.columns}
        assert table.erased_by[1] in {column.name for column in table.columns}


# Proves that each source is read with its own field names and place in the payload, and that the
# result has the standard name.
def test_source_fields_get_standard_names():
    found = tables("life_customers", "syariah_customers", "general_customers")
    assert "payload:full_name::string AS customer_name" in found["life_customers"].select_list
    syariah = found["syariah_customers"]
    assert "payload:data.participant_id::string AS customer_id" in syariah.select_list
    assert syariah.key == "customer_id"  # the standard name, not participant_id


# Proves that an unknown code becomes null: a CASE without ELSE. The codes differ per entity.
def test_codes_are_translated_per_entity():
    found = tables("life_customers", "general_customers")
    general = {column.name: column.sql for column in found["general_customers"].columns}
    assert (
        general["gender"]
        == "CASE payload:data.gender::string WHEN '2' THEN 'F' WHEN '1' THEN 'M' END"
    )
    assert "WHEN '1' THEN 'ACTIVE'" in general["status"]
    life = {column.name: column.sql for column in found["life_customers"].columns}
    assert "WHEN 'A' THEN 'ACTIVE'" in life["status"]


# Proves that no conversion can stop the pipeline and write a value to the event log (ADR 0003).
def test_conversions_never_fail():
    assert SilverColumn("d", "date", "x").sql == "try_cast(x AS DATE)"
    for table in load_silver(CONFIG, SOURCES).tables:
        text = " ".join(table.select_list).lower()
        assert "cast(" not in text.replace("try_cast(", "")


# Proves the amount rule of ADR 0005, case by case. It repeats the SQL in Python, with the same
# pattern. tests/data/test_silver_tables.py runs the same cases through the real SQL.
@pytest.mark.parametrize(("text", "amount"), AMOUNTS.items())
def test_amount_notations(text, amount):
    text = text.strip(" ")
    digits = text.replace(".", "")
    fits = len(digits.lstrip("-")) <= 18
    found = int(digits) if re.search(AMOUNT, text) and fits else None
    assert found == amount


# Proves that the SQL checks the notation before it removes the dots, with exactly that pattern.
def test_amount_sql_uses_the_pattern():
    assert SilverColumn("a", "amount", "x").sql == (
        f"CASE WHEN trim(x) RLIKE '{AMOUNT}' "
        "THEN try_cast(replace(trim(x), '.', '') AS DECIMAL(18,0)) END"
    )


# Proves that a type we do not know is refused by name, and not loaded as text.
def test_unknown_type_is_refused():
    with pytest.raises(ValueError, match="premium: unknown type 'money'"):
        _ = SilverColumn("premium", "money", "x").sql


# Proves that only existing columns are left out of the history. General has no loyalty_tier, and
# AUTO CDC would refuse the name.
def test_untracked_columns_exist_in_the_table():
    found = tables("life_customers", "general_customers")
    assert found["life_customers"].untracked == ["loyalty_tier", "updated_at"]
    assert found["general_customers"].untracked == ["updated_at"]


# Proves that the hash is made from the same text as in the erasure log: entity, kind and ID.
def test_erasure_hash_has_entity_and_kind():
    sql = erasure_hash(tables("general_customers")["general_customers"], "scope", 2)
    assert "secret('scope', 'erasure-hmac-v2')" in sql
    assert "concat('general:customer:', customer_id)" in sql


# Proves the design of the event table: one SQL for all entities, where the entity of the row comes
# from the folder and is part of the hash. Without the entity, an erasure at Life would also block
# the same policy ID at General.
def test_event_table_holds_all_entities():
    (events,) = load_silver(CONFIG, SOURCES).events
    assert (events.name, events.key) == ("claim_events", "event_id")
    assert events.entities == ["life", "syariah", "general"]
    assert events.select_list[0] == "entity"
    assert "payload:claim.policy_id::string AS policy_id" in events.select_list
    assert "event_type = 'claim_events' AND size(_quarantine_reasons) = 0" in events.good_rows
    assert "concat(entity, ':policy:', policy_id)" in erasure_hash(events, "scope", 1)


# Proves that the sequence can never be null, which AUTO CDC does not support. event_ts can be: a
# time that cannot be read becomes null.
def test_event_sequence_is_the_load_time():
    (events,) = load_silver(CONFIG, SOURCES).events
    assert events.select_list[-1] == "_ingested_at AS _sequence_ts"


# Proves that a feed that domains.yml does not know is refused, not silently built empty.
def test_unknown_event_feed_is_refused():
    raw = read("silver.yml")
    raw["events"]["claim_event"] = raw["events"].pop("claim_events")
    with pytest.raises(ValueError, match="'claim_event' is no event feed"):
        parse_silver(raw, read("code_mappings.yml"), SOURCES)


# Proves that a typing error in `enabled` is refused. Otherwise a table would silently be missing.
def test_unknown_table_is_refused():
    with pytest.raises(ValueError, match="life_custmers"):
        tables("life_custmers")


# Proves that the committed SQL file belongs to the current config. If it fails, run
# `python scripts/generate_snapshot_sql.py` and commit the result.
def test_generated_sql_is_up_to_date():
    gap_days = load_quality(CONFIG / "quality_rules.yml", SOURCES).gap_days
    expected = snapshot_flows_sql(load_silver(CONFIG, SOURCES).tables, gap_days)
    folder = CONFIG.parent / "src" / "transformations" / "03_silver"
    committed = folder / "snapshot_tables.sql"
    assert committed.read_text(encoding="utf-8") == expected


# Proves that only snapshot feeds get a flow here, with a current table and a history each, and that
# the flow waits at a refused day: it picks the next day first, and only then checks it.
def test_snapshot_flows():
    sql = snapshot_flows_sql(list(tables("life_customers", "general_customers").values()), 3)
    assert sql.count("\nCREATE FLOW") == 2  # at the start of a line: the comments name it too
    assert "general" not in sql
    assert "TRACK HISTORY ON * EXCEPT (loyalty_tier, updated_at)" in sql
    assert sql.index("ORDER BY day LIMIT 1)") < sql.index("WHERE is_accepted")


# Proves that every converted column is counted, that text is not, and that the count reads the gate
# itself and skips deletes.
def test_conversion_failures_reads_each_source_row_once():
    sql = conversion_failures_sql("gate", list(tables("life_customers").values()))
    for name in ("birth_date", "gender", "status", "updated_at"):
        assert f"'column_name', '{name}'" in sql
    assert "'column_name', 'city'" not in sql
    assert "FROM gate, LATERAL inline" in sql
    assert "typed_" not in sql
    assert "operation IS DISTINCT FROM 'D'" in sql
