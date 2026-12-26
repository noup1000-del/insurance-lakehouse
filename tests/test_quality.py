import re
from datetime import date
from pathlib import Path

import pytest
import yaml

from common.domains import load_domains
from common.quality import (
    broken_rules_sql,
    expectations,
    load_codes,
    load_quality,
    parse_quality,
    rule_sql,
    snapshot_days_sql,
)
from generator.feeds import EVENT_TYPES
from generator.sources import load_sources

ROOT = Path(__file__).parent.parent
TABLES = load_domains(ROOT / "config" / "domains.yml")
CODES = load_codes(ROOT / "config" / "code_mappings.yml")
QUALITY = load_quality(ROOT / "config" / "quality_rules.yml", TABLES)
RULES = {rule.name: rule for rule in QUALITY.rules}


@pytest.fixture
def raw():
    return yaml.safe_load((ROOT / "config" / "quality_rules.yml").read_text(encoding="utf-8"))


def test_handwritten_codes_match_the_source_systems():
    for entity, source in load_sources().entities.items():
        for domain, table in source.tables.items():
            delivered = {str(code): value for value, code in table.codes["status"].items()}
            assert CODES.status[entity][domain] == delivered, f"{entity}.{domain}"
    assert set(CODES.claim_event_types) == set(EVENT_TYPES.values())


def test_key_and_codes_differ_per_source():
    sql = rule_sql(RULES["null_key"], TABLES, CODES)
    assert "payload:customer_id::string IS NULL" in sql  # life
    assert "payload:data.participant_id::string IS NULL" in sql  # syariah
    codes = rule_sql(RULES["invalid_code"], TABLES, CODES)
    assert "payload:data.status::string NOT IN ('AKTIF', 'NONAKTIF')" in codes
    assert "claim_events" not in codes


def test_delete_rows_are_checked_only_by_rules_that_ask_for_it():
    assert "DISTINCT FROM 'D'" not in rule_sql(RULES["null_key"], TABLES, CODES)
    assert "DISTINCT FROM 'D'" in rule_sql(RULES["invalid_code"], TABLES, CODES)


def test_warnings_are_not_quarantine_reasons():
    assert "rescued_data" not in broken_rules_sql(QUALITY.rules, "quarantine", TABLES, CODES)
    assert "rescued_data" in broken_rules_sql(QUALITY.rules, "warn", TABLES, CODES)


def test_unknown_action_or_scope_is_rejected(raw):
    raw["rules"]["null_key"]["action"] = "fail"
    with pytest.raises(ValueError, match="null_key: action"):
        parse_quality(raw, TABLES)
    raw["rules"]["null_key"].update(action="quarantine", applies_to="custmers")
    with pytest.raises(ValueError, match="custmers"):
        parse_quality(raw, TABLES)


def test_accepted_day_must_be_a_snapshot_table(raw):
    day = {"entity": "life", "domain": "policies", "day": date(2026, 2, 1), "reason": "Sold"}
    raw["snapshots"]["accepted_days"] = [day]
    sql = snapshot_days_sql("events", TABLES, parse_quality(raw, TABLES))
    assert "domain = 'policies' AND day = DATE'2026-02-01'" in sql
    raw["snapshots"]["accepted_days"] = [day | {"entity": "general"}]  # a CDC feed
    with pytest.raises(ValueError, match="accepted_days"):
        parse_quality(raw, TABLES)


def test_expectations_see_rule_names_only():
    pattern = r"NOT array_contains\((_quarantine_reasons|_warnings), '\w+'\)"
    assert all(re.fullmatch(pattern, sql) for sql in expectations(QUALITY.rules).values())


def test_pipeline_code_has_no_failing_expectations():
    """A failing expectation writes the whole row, with personal data, to the event log."""
    forbidden = re.compile(r"@dp\.expect\w*_or_fail|ON VIOLATION FAIL", re.IGNORECASE)
    files = [p for p in (ROOT / "src").rglob("*") if p.suffix in (".py", ".sql")]
    assert files
    assert not [str(p) for p in files if forbidden.search(p.read_text(encoding="utf-8"))]
