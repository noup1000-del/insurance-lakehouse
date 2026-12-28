"""Unit tests for the claim status tables of silver and gold (ADR 0003, section 8).

Place in the flow: none, they run without Databricks. tests/data/test_claim_status_gold.py checks
the result, and experiments/silver checks what happens with an erasure.
"""

from pathlib import Path

from common.domains import load_domains
from gold.claim_status import COLUMNS, history_sql
from silver.claim_status import IS_DELETE, IS_WANTED, KEYS, claim_tables, version_columns

SOURCES = load_domains(Path(__file__).parent.parent / "config" / "domains.yml")


# Proves that every entity has a flow. A forgotten one would only be a silent gap in a report.
def test_every_entity_has_claims():
    assert {s.entity for s in claim_tables(SOURCES)} == {s.entity for s in SOURCES}


# Proves that the filter on the feed lets deletes through. Without them, a claim that an erasure
# deletes in the history would stay in silver.claim_status_versions for good.
def test_deletes_are_never_filtered():
    assert IS_DELETE == "_change_type = 'delete'"
    assert "delete" not in IS_WANTED


# Proves that the diagnosis and the amounts stay behind, and that silver fills every gold column.
def test_only_the_needed_columns():
    names = [column.name for column in COLUMNS]
    assert names == ["entity", "claim_id", "policy_id", "status", "status_from", "status_to"]
    assert set(KEYS) <= set(names)
    for source in claim_tables(SOURCES):
        assert [c.split(" AS ")[-1] for c in version_columns(source)] == names


# Proves that gold leaves out the policies of erased people, of every entity.
def test_gold_leaves_out_erased_people():
    sql = history_sql(SOURCES, "s", "b.checked_events")
    assert "LEFT ANTI JOIN erased_policies USING (entity, policy_id)" in sql
    for entity in {s.entity for s in SOURCES}:
        assert f"s.{entity}_policies_history" in sql
