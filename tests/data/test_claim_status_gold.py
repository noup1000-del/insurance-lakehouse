"""The claim status tables must hold exactly the claim versions of silver (ADR 0003, section 8).

Place in the flow: checks silver -> silver -> gold, for the tables behind the claim status. The
first is filled from a change data feed. A feed can miss changes without an error, for example when
it starts at the wrong version. So the result is compared with the whole source. That no erased
person is in gold, is proven for every gold table at once in test_gold_facts.py.

Exam §1: integration tests. Exam §5: Change Data Feed.
"""

from pathlib import Path

import pytest

from common.domains import load_domains
from gold.claim_status import history_sql
from silver.claim_status import claim_tables, version_columns

pytestmark = pytest.mark.data
SOURCES = load_domains(Path(__file__).parents[2] / "config" / "domains.yml")


@pytest.fixture(scope="session")
def names(bundle_vars):
    v = bundle_vars
    return {
        layer: f"{v['catalog']}.{v[f'{layer}_schema']}" for layer in ("bronze", "silver", "gold")
    }


COLUMNS = "entity, claim_id, policy_id, status, status_from, status_to"


def differences(spark, left: str, right: str) -> tuple[int, int, int]:
    """Rows in the second query, and the rows that only the first or only the second has.

    EXCEPT ALL keeps duplicates; EXCEPT would hide a version that is there twice.
    """
    left, right = f"SELECT {COLUMNS} FROM ({left})", f"SELECT {COLUMNS} FROM ({right})"
    return tuple(
        spark.sql(f"""SELECT (SELECT count(*) FROM ({right})),
            (SELECT count(*) FROM ({left} EXCEPT ALL {right})),
            (SELECT count(*) FROM ({right} EXCEPT ALL {left}))""").first()
    )


# Proves that the feed lost no version, gave none twice, and left no old status or end date.
def test_feed_equals_the_claims_history(spark, names):
    versions = " UNION ALL ".join(
        f"SELECT {', '.join(version_columns(s))} FROM {names['silver']}.{s.name}_history"
        for s in claim_tables(SOURCES)
    )
    total, missing, extra = differences(
        spark, versions, f"SELECT * FROM {names['silver']}.claim_status_versions"
    )
    assert total > 0
    assert (missing, extra) == (0, 0)


# Proves that gold has the same versions, minus those of the people who must be left out now.
def test_status_history_equals_silver(spark, names):
    expected = history_sql(SOURCES, names["silver"], f"{names['bronze']}.checked_events")
    total, missing, extra = differences(
        spark, expected, f"SELECT * FROM {names['gold']}.claim_status_history"
    )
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
