"""Unit tests for the quality gate: the rules in config and the SQL made from them (ADR 0004).

Place in the flow: none, they run without Databricks. They check the text of the SQL. Whether that
SQL finds the right rows is proven by tests/data/test_quality_gate.py.
"""

import re
from datetime import date
from pathlib import Path

import pytest
import yaml
from event_fields import event_fields

from generator.feeds import EVENT_TYPES
from generator.sources import load_sources
from utilities.domains import load_domains
from utilities.quality_rules import (
    broken_rules_sql,
    expectations,
    load_codes,
    load_quality,
    parse_codes,
    parse_quality,
    rule_sql,
    snapshot_days_sql,
)

ROOT = Path(__file__).parent.parent
TABLES = load_domains(ROOT / "config" / "domains.yml")
CODES = load_codes(ROOT / "config" / "code_mappings.yml", TABLES)
QUALITY = load_quality(ROOT / "config" / "quality_rules.yml", TABLES)
RULES = {rule.name: rule for rule in QUALITY.rules}


@pytest.fixture
# A fresh copy of the real config for each test, so that a test can damage it safely.
def raw():
    return yaml.safe_load((ROOT / "config" / "quality_rules.yml").read_text(encoding="utf-8"))


# Proves that the handwritten codes equal what the sources send. It found a real mistake: an event
# name that does not exist.
def test_handwritten_codes_match_the_source_systems():
    for entity, source in load_sources().entities.items():
        for domain, table in source.tables.items():
            delivered = {str(code): value for value, code in table.codes["status"].items()}
            assert CODES.status[entity][domain] == delivered, f"{entity}.{domain}"
    assert set(CODES.claim_event_types) == set(EVENT_TYPES.values())


# Proves that a table without status codes is refused by name, and not with a SQL syntax error.
def test_table_without_codes_is_rejected():
    raw = yaml.safe_load((ROOT / "config" / "code_mappings.yml").read_text(encoding="utf-8"))
    del raw["status"]["life"]["claims"]
    with pytest.raises(ValueError, match=r"life\.claims"):
        parse_codes(raw, TABLES)


# Proves that each source is checked with its own key name and its own codes.
def test_key_and_codes_differ_per_source():
    sql = rule_sql(RULES["null_key"], TABLES, CODES)
    assert "payload:customer_id::string IS NULL" in sql  # life
    assert "payload:data.participant_id::string IS NULL" in sql  # syariah
    codes = rule_sql(RULES["invalid_code"], TABLES, CODES)
    assert "payload:data.status::string NOT IN ('AKTIF', 'NONAKTIF')" in codes
    assert "claim_events" not in codes


# Proves that a delete, which holds only a key, is not rejected for a missing status.
def test_delete_rows_are_checked_only_by_rules_that_ask_for_it():
    assert "DISTINCT FROM 'D'" not in rule_sql(RULES["null_key"], TABLES, CODES)
    assert "DISTINCT FROM 'D'" in rule_sql(RULES["invalid_code"], TABLES, CODES)


# Proves that a row without a delivery date is rejected for every table, also when it is a delete.
def test_missing_date_is_checked_everywhere():
    sql = rule_sql(RULES["invalid_date"], TABLES, CODES)
    assert sql.count("ingest_date IS NULL") == len(TABLES)
    assert "DISTINCT FROM 'D'" not in sql


# Proves that a warning alone never keeps a row out of silver.
def test_warnings_are_not_quarantine_reasons():
    assert "rescued_data" not in broken_rules_sql(QUALITY.rules, "quarantine", TABLES, CODES)
    assert "rescued_data" in broken_rules_sql(QUALITY.rules, "warn", TABLES, CODES)


# Proves that every field in a condition exists at each source that the rule checks. A misspelled
# field in a VARIANT is null and gives no error, so the rule would never fire. A rule may name
# several fields, because sources use other names: one of them must exist, and none may be unknown
# to all.
def test_rules_name_existing_source_fields():
    sources = load_sources().entities
    for rule in QUALITY.rules:
        names = set(re.findall(r"{value\[([\w.]+)\]}", rule.condition))
        covered = [t for t in TABLES if names and rule.covers(t)]
        fields = [
            event_fields(t.entity)
            if t.feed == "event"
            else set(sources[t.entity].tables[t.domain].fields)
            for t in covered
        ]
        assert all(names & sent for sent in fields), rule.name
        assert not names - set().union(*fields), rule.name


# Proves the decision per column: negative amounts of policies and claims are warned about, and
# those of payments are not, because they can be a reversal.
def test_negative_amounts_are_decided_per_column():
    rules = {name: rule for name, rule in RULES.items() if name.startswith("negative_")}
    assert {name: (r.applies_to, r.action) for name, r in rules.items()} == {
        "negative_sum_insured": ("policies", "warn"),
        "negative_premium": ("policies", "warn"),
        "negative_claimed_amount": (["claims", "claim_events"], "warn"),
        "negative_approved_amount": (["claims", "claim_events"], "warn"),
    }
    assert "payload:data.contribution_amount" in rule_sql(rules["negative_premium"], TABLES, CODES)
    claimed = rule_sql(rules["negative_claimed_amount"], TABLES, CODES)
    assert "payload:claim.amounts.claimed::string" in claimed


# Proves that a misspelled rule is refused. Otherwise it would never fire.
def test_unknown_action_or_scope_is_rejected(raw):
    raw["rules"]["null_key"]["action"] = "fail"
    with pytest.raises(ValueError, match="null_key: action"):
        parse_quality(raw, TABLES)
    raw["rules"]["null_key"].update(action="quarantine", applies_to="custmers")
    with pytest.raises(ValueError, match="custmers"):
        parse_quality(raw, TABLES)
    # Also in a list, where the good name must not hide the bad one, and an empty list is no scope.
    raw["rules"]["null_key"]["applies_to"] = ["claims", "custmers"]
    with pytest.raises(ValueError, match="'custmers' matches no table"):
        parse_quality(raw, TABLES)
    raw["rules"]["null_key"]["applies_to"] = []
    with pytest.raises(ValueError, match="applies_to is empty"):
        parse_quality(raw, TABLES)


# Proves that a day accepted by hand reaches the SQL, and that a wrong table is refused.
def test_accepted_day_must_be_a_snapshot_table(raw):
    day = {"entity": "life", "domain": "policies", "day": date(2026, 2, 1), "reason": "Sold"}
    raw["snapshots"]["accepted_days"] = [day]
    sql = snapshot_days_sql("events", TABLES, parse_quality(raw, TABLES))
    assert "domain = 'policies' AND day = DATE'2026-02-01'" in sql
    raw["snapshots"]["accepted_days"] = [day | {"entity": "general"}]  # a CDC feed
    with pytest.raises(ValueError, match="accepted_days"):
        parse_quality(raw, TABLES)


# Proves that expectations never touch source values, so that they cannot write them to the event
# log.
def test_expectations_see_rule_names_only():
    pattern = r"NOT array_contains\((_quarantine_reasons|_warnings), '\w+'\)"
    assert all(re.fullmatch(pattern, sql) for sql in expectations(QUALITY.rules).values())


def test_pipeline_code_has_no_failing_expectations():
    """Proves that nobody added a failing expectation to the pipeline (ADR 0003).

    When such an expectation fails, Databricks writes the whole row to the event log.
    """
    forbidden = re.compile(r"@dp\.expect\w*_or_fail|ON VIOLATION FAIL", re.IGNORECASE)
    files = [p for p in (ROOT / "src").rglob("*") if p.suffix in (".py", ".sql")]
    assert files
    assert not [str(p) for p in files if forbidden.search(p.read_text(encoding="utf-8"))]
