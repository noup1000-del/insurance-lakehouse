"""Unit tests for gold.claim_status_history (ADR 0003, section 8).

Place in the flow: none, they run without Databricks. tests/data/test_claim_status_gold.py checks
the result, and experiments/silver checks what happens with an erasure.
"""

from pathlib import Path

from common.domains import load_domains
from gold.claim_status import COLUMNS, IS_WANTED, KEYS, LEAVE_OUT, change_columns, claim_tables

SOURCES = load_domains(Path(__file__).parent.parent / "config" / "domains.yml")


# Proves that every entity has a flow. A forgotten one would only be a silent gap in a report.
def test_every_entity_has_claims():
    assert {s.entity for s in claim_tables(SOURCES)} == {s.entity for s in SOURCES}


# Proves that the filter on erased people lets deletes through. Without that, the delete that an
# erasure makes in silver would never reach gold, and the person would stay there for good.
def test_deletes_are_never_filtered():
    assert "NOT change._change_type = 'delete'" in LEAVE_OUT
    assert "delete" not in IS_WANTED


# Proves that the diagnosis and the amounts stay in silver, and that every column is filled.
def test_only_the_needed_columns():
    names = [column.name for column in COLUMNS]
    assert names == ["entity", "claim_id", "policy_id", "status", "status_from", "status_to"]
    assert set(KEYS) <= set(names)
    for source in claim_tables(SOURCES):
        selected = [c.split(" AS ")[-1] for c in change_columns(source)]
        assert [s for s in selected if not s.startswith("_")][:4] == names[:4]
        assert "loss_code" not in " ".join(change_columns(source))
