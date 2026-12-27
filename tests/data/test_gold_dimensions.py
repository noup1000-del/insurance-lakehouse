"""The gold dimensions must have unique keys, correct periods and every record of silver.

Place in the flow: checks silver -> gold (ADR 0006). The primary keys are only informational, so
Databricks stores duplicates without an error: these tests are the real check.

The rules for history are also tested on prepared rows, because the data has no normal deletes and
no two changes on one day.

Exam §1: integration tests. Exam §9: dimensional model.
"""

from datetime import date
from pathlib import Path

import pytest

from utilities.domains import load_domains
from utilities.gold_dimensions import history_dimension, load_dimensions

pytestmark = pytest.mark.data
CONFIG = Path(__file__).parents[2] / "config"
SOURCES = load_domains(CONFIG / "domains.yml")
ENTITIES = ("life", "syariah", "general")
HISTORY = {"dim_customer": ("customers", "customer_id"), "dim_policy": ("policies", "policy_id")}
each_history = pytest.mark.parametrize("name", HISTORY)


@pytest.fixture(scope="session")
def names(bundle_vars):
    v = bundle_vars
    return {
        layer: f"{v['catalog']}.{v[f'{layer}_schema']}" for layer in ("bronze", "silver", "gold")
    }


# One query over the tables of all entities. {e} is the entity.
def all_entities(sql):
    return " UNION ALL ".join(sql.replace("{e}", entity) for entity in ENTITIES)


# Proves that the keys are unique, and that each dimension has exactly one unknown member.
def test_keys_are_unique(spark, names):
    for d in load_dimensions(CONFIG, SOURCES, names["silver"], f"{names['bronze']}.checked_events"):
        total, keys, unknown = spark.sql(f"""
            SELECT count(*), count(DISTINCT {d.key}), count_if({d.key} = -1)
            FROM {names["gold"]}.{d.name}""").first()
        assert total == keys > 1, d.name
        assert unknown == 1, d.name
        print(f"{d.name}: {total} rows")


# Proves that a date finds at most one version of a record, and that nothing before the first
# delivery is lost: every first version starts at the beginning.
@each_history
def test_periods_do_not_overlap(spark, names, name):
    _, key = HISTORY[name]
    empty, overlaps, late_starts = spark.sql(f"""
        SELECT count_if(valid_from >= valid_to), count_if(valid_from < previous_end),
            count_if(previous_end IS NULL AND valid_from <> DATE'1900-01-01')
        FROM (SELECT *, lag(valid_to) OVER (PARTITION BY entity, {key} ORDER BY valid_from)
                AS previous_end
            FROM {names["gold"]}.{name})""").first()
    assert (empty, overlaps, late_starts) == (0, 0, 0)


# Proves that gold loses nothing: the current rows are those of silver, and each version of silver
# is there, except those of erased people. It counts one version per day, as gold does.
@each_history
def test_every_silver_version_is_in_gold(spark, names, name):
    domain, key = HISTORY[name]
    silver, gold = names["silver"], names["gold"]
    history = all_entities(f"""SELECT DISTINCT '{{e}}' AS entity, {key}, customer_id,
        to_date(__START_AT) AS day FROM {silver}.{{e}}_{domain}_history""")
    current = all_entities(f"SELECT '{{e}}' AS entity, {key} FROM {silver}.{{e}}_{domain}")
    expected = spark.sql(f"""
        WITH erased AS (
            SELECT entity, payload:customer_id::string AS customer_id
            FROM {names["bronze"]}.checked_events
            WHERE event_type = 'erasure_requests' AND size(_quarantine_reasons) = 0)
        SELECT entity, count(*) FROM ({history}) LEFT ANTI JOIN erased USING (entity, customer_id)
        GROUP BY entity""").collect()
    versions = spark.sql(f"""
        SELECT entity, count(*) FROM {gold}.{name} WHERE entity <> 'Unknown' GROUP BY entity
        """).collect()
    assert dict(versions) == dict(expected)
    rows = f"SELECT entity, {key} FROM {gold}.{name} WHERE is_current AND entity <> 'Unknown'"
    # EXCEPT ALL and not EXCEPT, which would ignore a key that is there twice.
    assert spark.sql(f"({rows}) EXCEPT ALL ({current})").count() == 0
    assert spark.sql(f"({current}) EXCEPT ALL ({rows})").count() == 0
    print(f"{name}: {dict(versions)} versions")


# Proves that no erased person is in gold, and that the test looked for some.
@each_history
def test_erased_people_are_not_in_gold(spark, names, name):
    requests, found = spark.sql(f"""
        WITH erased AS (
            SELECT entity, payload:customer_id::string AS customer_id
            FROM {names["bronze"]}.checked_events WHERE event_type = 'erasure_requests')
        SELECT (SELECT count(*) FROM erased), (SELECT count(*) FROM {names["gold"]}.{name}
            LEFT SEMI JOIN erased USING (entity, customer_id))""").first()
    assert requests > 0
    assert found == 0


# Proves what the facts will rely on: every claim and payment whose policy is in silver finds
# exactly one version, also when it is older than the first delivery. The others will get the
# unknown member.
@pytest.mark.parametrize(("domain", "day"), [("claims", "loss_date"), ("payments", "due_date")])
def test_every_fact_finds_one_policy_version(spark, names, domain, day):
    silver = names["silver"]
    facts = all_entities(
        f"SELECT '{{e}}' AS entity, policy_id, {day} AS day FROM {silver}.{{e}}_{domain}"
    )
    policies = all_entities(f"SELECT '{{e}}' AS entity, policy_id FROM {silver}.{{e}}_policies")
    total, missing, found = spark.sql(f"""
        SELECT (SELECT count(*) FROM ({facts})),
            (SELECT count(*) FROM ({facts}) LEFT ANTI JOIN ({policies}) USING (entity, policy_id)),
            (SELECT count(*) FROM ({facts}) f JOIN {names["gold"]}.dim_policy p
                ON f.entity = p.entity AND f.policy_id = p.policy_id
                AND p.valid_from <= f.day AND f.day < p.valid_to)""").first()
    assert found == total - missing
    print(f"{domain}: {found} of {total} find a policy version, {missing} have no policy")


# Proves that every policy has a product in dim_product.
def test_every_product_is_known(spark, names):
    gold = names["gold"]
    unknown = spark.sql(f"""SELECT DISTINCT entity, product FROM {gold}.dim_policy
        LEFT ANTI JOIN {gold}.dim_product USING (entity, product)""").collect()
    assert unknown == []


def test_history_rules_on_prepared_rows(spark):
    """Proves the rules that the data itself cannot show, with the SQL of the pipeline.

    Most important: a normal delete keeps its closed version, and only an erasure removes a person.
    """
    # entity, customer, city, start, end. Not the real codes; the SQL only passes them on.
    rows = [
        ("general", "deleted", "A", "2026-01-01 10:00", "2026-01-05 09:00"),
        ("general", "erased", "A", "2026-01-01 10:00", "2026-01-05 09:00"),
        ("life", "erased", "A", "2026-01-01 00:00", None),  # another entity: another person
        # Two changes on 3 January: B lasted only a few hours
        ("general", "twice", "A", "2026-01-01 10:00", "2026-01-03 08:00"),
        ("general", "twice", "B", "2026-01-03 08:00", "2026-01-03 15:00"),
        ("general", "twice", "C", "2026-01-03 15:00", None),
        # Changed and deleted on 3 January: no day ends with version B
        ("general", "short", "A", "2026-01-01 10:00", "2026-01-03 08:00"),
        ("general", "short", "B", "2026-01-03 08:00", "2026-01-03 15:00"),
        # Deleted, and back a week later
        ("general", "back", "A", "2026-01-01 10:00", "2026-01-03 08:00"),
        ("general", "back", "B", "2026-01-10 08:00", None),
    ]
    spark.createDataFrame(
        rows, "entity STRING, customer_id STRING, city STRING, s STRING, e STRING"
    ).selectExpr(
        "entity", "customer_id", "city", "timestamp(s) AS __START_AT", "timestamp(e) AS __END_AT"
    ).createOrReplaceTempView("gold_test_rows")
    spark.sql("""SELECT 'general' AS entity, 'erasure_requests' AS event_type,
        parse_json('{"customer_id": "erased"}') AS payload, CAST(array() AS ARRAY<STRING>)
        AS _quarantine_reasons""").createOrReplaceTempView("gold_test_events")
    tables = {e: f"(SELECT * FROM gold_test_rows WHERE entity = '{e}')" for e in ENTITIES}
    spec = {
        "domain": "customers",
        "columns": {"customer_id": {"type": "STRING"}, "city": {"type": "STRING"}},
    }
    sql = history_dimension("customer", spec, tables, "gold_test_events").sql
    found = {
        (r.entity, r.customer_id, r.city, r.valid_from, r.valid_to, r.is_current)
        for r in spark.sql(sql).collect()
    }
    start, end = date(1900, 1, 1), date(9999, 12, 31)
    assert found == {
        ("Unknown", "Unknown", "Unknown", start, end, True),
        ("general", "deleted", "A", start, date(2026, 1, 5), False),
        ("life", "erased", "A", start, end, True),
        ("general", "twice", "A", start, date(2026, 1, 3), False),
        ("general", "twice", "C", date(2026, 1, 3), end, True),
        ("general", "short", "A", start, date(2026, 1, 3), False),
        ("general", "back", "A", start, date(2026, 1, 3), False),
        ("general", "back", "B", date(2026, 1, 10), end, True),
    }
