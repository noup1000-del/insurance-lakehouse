"""gold.claim_status_history must hold exactly the claim versions of silver (ADR 0003, section 8).

Place in the flow: checks silver -> gold, for the table that is filled from a change data feed. A
feed can miss changes without an error, for example when it starts at the wrong version. So the
result is compared with the whole source. That no erased person is in it, is proven for every gold
table at once in test_gold_facts.py.

Exam §1: integration tests. Exam §5: Change Data Feed.
"""

from pathlib import Path

import pytest

from common.domains import load_domains
from gold.claim_status import change_columns, claim_tables, erased_sql

pytestmark = pytest.mark.data
SOURCES = load_domains(Path(__file__).parents[2] / "config" / "domains.yml")


@pytest.fixture(scope="session")
def names(bundle_vars):
    v = bundle_vars
    return {
        layer: f"{v['catalog']}.{v[f'{layer}_schema']}" for layer in ("bronze", "silver", "gold")
    }


# Proves that no version is missing, is there twice, or kept an old status or end date.
def test_status_history_equals_silver(spark, names):
    versions = " UNION ALL ".join(
        # Without the last two columns, which exist only in the feed.
        f"SELECT {', '.join(change_columns(s)[:-2])} FROM {names['silver']}.{s.name}_history"
        for s in claim_tables(SOURCES)
    )
    erased = erased_sql(SOURCES, names["silver"], f"{names['bronze']}.checked_events")
    expected = f"""SELECT * FROM ({versions})
        LEFT ANTI JOIN ({erased}) AS erased USING (entity, policy_id)"""
    # USING puts the joined columns first, so both sides name their columns. EXCEPT ALL keeps
    # duplicates; EXCEPT would hide a version that is there twice.
    columns = "entity, claim_id, policy_id, status, status_from, status_to"
    left = f"SELECT {columns} FROM ({expected})"
    right = f"SELECT {columns} FROM {names['gold']}.claim_status_history"
    total, missing, extra = spark.sql(f"""SELECT (SELECT count(*) FROM ({right})),
        (SELECT count(*) FROM ({left} EXCEPT ALL {right})),
        (SELECT count(*) FROM ({right} EXCEPT ALL {left}))""").first()
    assert total > 0
    assert (missing, extra) == (0, 0)


# Proves that both claim tables of gold tell the same story, although they are filled in two ways.
def test_current_status_equals_the_fact(spark, names):
    gold = names["gold"]
    claims, different = spark.sql(f"""SELECT count(*), count_if(NOT f.status <=> h.status)
        FROM {gold}.fact_claims f
        FULL JOIN (SELECT * FROM {gold}.claim_status_history WHERE status_to IS NULL) h
        USING (entity, claim_id)""").first()
    assert claims > 0
    assert different == 0
