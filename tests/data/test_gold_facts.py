"""The gold facts must hold every row and amount of silver, with keys that exist.

Place in the flow: checks silver and the dimensions -> facts (ADR 0006). Needs the local files and
manifest: python -m generator --output generator/output

The earned premium and the incurred claims are calculated again here, in plain Python and day by
day, from the generator's own changes. So a mistake in the SQL cannot hide in the expectation. The
figures in ADR 0006 are those that test_january_figures prints.

Exam §1: integration tests. Exam §9: fact tables, informational constraints.
"""

from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import test_silver_tables as silver_tests
import yaml

from common.domains import load_domains
from gold.facts import load_facts
from silver.tables import erasure_hash, load_silver

pytestmark = pytest.mark.data
ROOT = Path(__file__).parents[2]
CONFIG = ROOT / "config"
SOURCES = load_domains(CONFIG / "domains.yml")
SILVER = {table.name: table for table in load_silver(CONFIG, SOURCES).tables}
ENTITIES = ("life", "syariah", "general")
JANUARY, LAST_DAY = date(2026, 1, 1), date(2026, 1, 30)
FACT_NAMES = ("fact_premium", "fact_claims", "fact_premium_earned")
each_fact = pytest.mark.parametrize("name", FACT_NAMES)


@pytest.fixture(scope="session")
def names(bundle_vars):
    v = bundle_vars
    layers = ("bronze", "silver", "gold", "governance")
    return {layer: f"{v['catalog']}.{v[f'{layer}_schema']}" for layer in layers}


@pytest.fixture(scope="session")
def facts(names):
    events = f"{names['bronze']}.checked_events"
    found = load_facts(CONFIG, SOURCES, names["silver"], names["gold"], events)
    return {fact.name: fact for fact in found}


def all_entities(sql):
    return " UNION ALL ".join(sql.replace("{e}", entity) for entity in ENTITIES)


# Proves that no fact is there twice, which a wrong join on a period would cause.
@each_fact
def test_keys_are_unique(spark, names, facts, name):
    fact = facts[name]
    total, keys = spark.sql(
        f"SELECT count(*), count(DISTINCT {fact.key}) FROM {names['gold']}.{name}"
    ).first()
    assert total == keys > 0
    print(f"{name}: {total} rows")


# Proves that every foreign key exists in its dimension, also -1. Databricks does not check it.
@each_fact
def test_foreign_keys_exist(spark, names, facts, name):
    gold = names["gold"]
    checks = ", ".join(
        f"(SELECT count(*) FROM {gold}.{name} f LEFT ANTI JOIN {gold}.{table} d"
        f" ON f.{column} = d.{key}) AS {column}"
        for column, (table, key) in facts[name].references.items()
    )
    orphans = spark.sql(f"SELECT {checks}").first().asDict()
    assert not {column: n for column, n in orphans.items() if n}


# Proves that the facts have the same number of rows and the same amounts as silver, per entity.
@pytest.mark.parametrize(
    ("name", "domain", "gold_sum", "silver_sum"),
    [
        ("fact_premium", "payments", "sum(billed_amount)", "sum(amount)"),
        (
            "fact_premium",
            "payments",
            "sum(collected_amount)",
            "sum(amount) FILTER (WHERE status = 'PAID')",
        ),
        ("fact_claims", "claims", "sum(claimed_amount)", "sum(claimed_amount)"),
        (
            "fact_claims",
            "claims",
            "sum(paid_amount)",
            "sum(approved_amount) FILTER (WHERE status = 'PAID')",
        ),
    ],
)
def test_facts_equal_silver(spark, names, name, domain, gold_sum, silver_sum):
    found = spark.sql(f"""
        SELECT entity, count(*), {gold_sum} FROM {names["gold"]}.{name} GROUP BY entity""")
    expected = spark.sql(
        all_entities(
            f"SELECT '{{e}}', count(*), {silver_sum} FROM {names['silver']}.{{e}}_{domain}"
        )
    )
    assert sorted(map(tuple, found.collect())) == sorted(map(tuple, expected.collect()))


# The business keys that the gate rejected, from the generator's answer sheet.
def rejected(entity, domain):
    return {(entity, e["record_key"]) for e in silver_tests.rejected_rows(entity, domain)}


# Proves that every unknown member has a known cause: its parent was rejected by the quality gate.
# Erased people cause none. The numbers are those of ADR 0006, section 4.
@pytest.mark.parametrize(
    ("name", "unknown_policies", "unknown_customers"),
    [("fact_premium", 87, 131), ("fact_claims", 1, 2)],
)
def test_unknown_members_are_explained(spark, names, name, unknown_policies, unknown_customers):
    rows = spark.sql(f"""
        SELECT f.entity, f.policy_id, f.policy_key, p.customer_id
        FROM {names["gold"]}.{name} f JOIN {names["gold"]}.dim_policy p USING (policy_key)
        WHERE f.customer_key = -1""").collect()
    policies = set().union(*(rejected(entity, "policies") for entity in ENTITIES))
    customers = set().union(*(rejected(entity, "customers") for entity in ENTITIES))
    without_policy = [r for r in rows if r.policy_key == -1]
    assert (len(without_policy), len(rows)) == (unknown_policies, unknown_customers)
    assert all((r.entity, r.policy_id) in policies for r in without_policy)
    others = [r for r in rows if r.policy_key != -1]
    assert all((r.entity, r.customer_id) in customers for r in others)


# Proves that the payments are only premiums: each is positive and equal to the premium of its
# policy. If this fails, the source sends something new, such as payouts or reversals, and ADR 0006
# must be decided again.
def test_payments_are_only_premiums(spark, names):
    gold = names["gold"]
    total, not_positive, different = spark.sql(f"""
        SELECT count(*), count_if(billed_amount <= 0), count_if(billed_amount <> premium_amount)
        FROM {gold}.fact_premium f JOIN {gold}.dim_policy p USING (policy_key)
        WHERE policy_key <> -1""").first()
    assert total > 0
    assert (not_positive, different) == (0, 0)


# Versions of one domain as (first day, day after the last, {column: text}), from the generator. The
# first version starts at the beginning, as in the dimensions.
def versions(entity, domain):
    table = SILVER[f"{entity}_{domain}"]
    columns = list(silver_tests.tracked(table))
    result = {}
    for key, rows in silver_tests.expected_history(table).items():
        periods = [
            (
                date.min if i == 0 else date.fromisoformat(start[:10]),
                date.fromisoformat(end[:10]) if end else date.max,
                dict(zip(columns, values, strict=True)),
            )
            for i, (start, end, values, _) in enumerate(rows)
        ]
        result[key] = periods
    return result


def erased_customers(entity):
    return {r.customer_id for day in silver_tests.simulated_days(entity) for r in day.erasures}


def expected_earned(entity):
    """Earned premium per policy in January, one day at a time. Slow but simple, on purpose."""
    products = yaml.safe_load((CONFIG / "gold.yml").read_text("utf-8"))["products"][entity]
    erased, earned = erased_customers(entity), defaultdict(Decimal)
    for policy, periods in versions(entity, "policies").items():
        for start, end, values in periods:
            if values["status"] != "ACTIVE" or values["customer_id"] in erased:
                continue
            first, stop = (date.fromisoformat(values[c]) for c in ("start_date", "end_date"))
            single = products[values["product"]]["assumed_payment_frequency"] == "single"
            per_day = Decimal(values["premium_amount"]) / ((stop - first).days if single else 31)
            for offset in range((LAST_DAY - JANUARY).days + 1):
                day = JANUARY + timedelta(days=offset)
                if start <= day < end and first <= day < stop:
                    earned[policy] += per_day
    return earned


# Proves the earned premium of every single policy, not only the total: per policy, a mistake in one
# direction cannot hide behind one in the other.
@pytest.mark.parametrize("entity", ENTITIES)
def test_earned_premium_per_policy(spark, names, entity):
    rows = spark.sql(f"""
        SELECT policy_id, sum(earned_amount) FROM {names["gold"]}.fact_premium_earned
        WHERE entity = '{entity}' AND month_key = 20260101 GROUP BY policy_id""").collect()
    found, expected = {r[0]: r[1] for r in rows}, expected_earned(entity)
    assert set(found) == set(expected)
    wrong = [key for key in found if abs(found[key] - expected[key]) > Decimal("0.01")]
    assert not wrong, f"{len(wrong)} policies differ: {sorted(wrong)[:5]}"
    print(f"{entity}: {len(found)} policies earned {round(sum(found.values()) / 10**6)} million")


# Proves that a policy that is active for its whole term earns exactly its premium. Travel policies
# are short enough to start and end in January.
def test_whole_term_earns_the_whole_premium(spark, names):
    gold = names["gold"]
    policies, wrong = spark.sql(f"""
        SELECT count(*), count_if(abs(earned_amount - premium_amount) > 0.01)
        FROM {gold}.fact_premium_earned f JOIN {gold}.dim_policy p USING (policy_key)
        WHERE p.product = 'travel' AND p.start_date >= '2026-01-01' AND p.end_date <= '2026-01-31'
          AND f.covered_days = datediff(p.end_date, p.start_date)""").first()
    assert policies > 0
    assert wrong == 0


# Proves the incurred amount of every claim, and that a handling time exists exactly for closed
# claims. It cannot be negative.
def test_claims(spark, names):
    expected = {}
    for entity in ENTITIES:
        for claim, periods in versions(entity, "claims").items():
            _, end, values = periods[-1]
            if end != date.max:
                continue  # deleted at the source
            approved, claimed = values["approved_amount"], values["claimed_amount"]
            incurred = {"REJECTED": "0", "APPROVED": approved, "PAID": approved}
            expected[entity, claim] = int(incurred.get(values["status"], claimed))
    rows = spark.table(f"{names['gold']}.fact_claims").collect()
    assert {(r.entity, r.claim_id): int(r.incurred_amount) for r in rows} == expected
    closed = {"PAID", "REJECTED"}
    assert all((r.handling_days is not None) == (r.status in closed) for r in rows)
    assert all(r.handling_days >= 0 for r in rows if r.status in closed)
    # The date comes from the events and the status from the claim. They must tell the same story.
    assert all((r.paid_date_key != -1) == (r.status == "PAID") for r in rows)


# Prints the figures of ADR 0006, section 6. Both amounts were checked above against the generator.
# This is the only source for claims ratio figures in the docs, until the KPI view exists.
def test_january_figures(spark, names):
    gold = names["gold"]
    rows = spark.sql(f"""
        WITH figures AS (
            SELECT entity, product_key, 0 AS incurred, 0 AS paid, earned_amount AS earned,
                0 AS billed, 0 AS collected
            FROM {gold}.fact_premium_earned WHERE month_key = 20260101
            UNION ALL SELECT entity, product_key,
                CASE WHEN loss_date_key DIV 100 = 202601 THEN incurred_amount ELSE 0 END,
                CASE WHEN paid_date_key DIV 100 = 202601 THEN paid_amount ELSE 0 END, 0, 0, 0
            FROM {gold}.fact_claims
            UNION ALL SELECT entity, product_key, 0, 0, 0,
                CASE WHEN due_date_key DIV 100 = 202601 THEN billed_amount ELSE 0 END,
                CASE WHEN paid_date_key DIV 100 = 202601 THEN collected_amount ELSE 0 END
            FROM {gold}.fact_premium)
        SELECT f.entity, coalesce(r.product, 'TOTAL') AS product, sum(incurred) AS incurred,
            sum(earned) AS earned, sum(billed) AS billed, sum(paid) AS paid,
            sum(collected) AS collected
        FROM figures f JOIN {gold}.dim_product r USING (product_key)
        GROUP BY GROUPING SETS ((f.entity, r.product), (f.entity)) ORDER BY 1, 2""").collect()
    assert {r.entity for r in rows} == set(ENTITIES)
    for r in rows:
        measures = ("incurred", "earned", "billed", "paid", "collected")
        amounts = {name: round(r[name] / 10**6) for name in measures}
        ratios = [
            f"{top}/{bottom} {round(100 * r[top] / r[bottom])}%"
            for top, bottom in (
                ("incurred", "earned"),
                ("incurred", "billed"),
                ("paid", "collected"),
            )
            if r[bottom]
        ]
        print(r.entity, r.product, amounts, *ratios)


# SANITY CHECK ON GENERATED DATA ONLY: not a quality rule and not an alert. It proves that the
# generator's claims fit its premiums, so that the KPIs look plausible. Never copy this limit to the
# quality gate or to monitoring: a real ratio can exceed 100% in a bad month, and that is
# exactly what a report must show.
def test_generated_claims_ratio_is_plausible(spark, names):
    gold = names["gold"]
    rows = spark.sql(f"""
        SELECT entity, incurred / earned AS ratio
        FROM (SELECT entity, sum(incurred_amount) AS incurred FROM {gold}.fact_claims
              WHERE loss_date_key DIV 100 = 202601 GROUP BY entity)
        JOIN (SELECT entity, sum(earned_amount) AS earned FROM {gold}.fact_premium_earned
              WHERE month_key = 20260101 GROUP BY entity) USING (entity)""").collect()
    ratios = {r.entity: float(r.ratio) for r in rows}
    assert set(ratios) == set(ENTITIES)
    assert all(0.2 <= ratio <= 1 for ratio in ratios.values()), ratios


# Tables of gold with a customer_id or policy_id, found in the catalog. So a new table is checked
# without anyone remembering to add it here.
def tables_with(spark, gold, column):
    catalog, schema = gold.split(".")
    rows = spark.sql(f"""SELECT table_name FROM {catalog}.information_schema.columns
        WHERE table_schema = '{schema}' AND column_name = '{column}'""").collect()
    return [f"{gold}.{row[0]}" for row in rows]


def test_no_erased_person_in_any_gold_table(spark, names):
    """Proves that nobody who was erased is in gold, whatever the pipeline used to filter them.

    The people come from the generator, not from the erasure requests in bronze: the erasure job
    will remove those, and a test that reads them would then find nothing and pass.
    """
    people, policies = set(), set()
    for entity in ENTITIES:
        erased = erased_customers(entity)
        people |= {(entity, customer) for customer in erased}
        policies |= {
            (entity, change.record.id)
            for day in silver_tests.simulated_days(entity)
            for change in day.changes
            if change.domain == "policies" and change.record.customer_id in erased
        }
    assert people and policies
    for column, forbidden in (("customer_id", people), ("policy_id", policies)):
        tables = tables_with(spark, names["gold"], column)
        assert tables, f"no gold table has {column}"
        for table in tables:
            rows = spark.sql(f"SELECT DISTINCT entity, {column} FROM {table}").collect()
            found = forbidden & {tuple(row) for row in rows}
            assert not found, f"{len(found)} erased in {table}: {sorted(found)[:5]}"
        print(f"{column}: {len(forbidden)} erased, none in {len(tables)} tables")


def test_nobody_from_the_erasure_log_in_gold(spark, names, bundle_vars):
    """Proves the same with the log itself, which will be the only list of erased people later.

    The log is empty until the erasure job exists. So the second part shows that a match would be
    found: it uses the hash of a customer who really is in gold.
    """
    gold = names["gold"]

    def hashed(kind, column, table):
        row = SimpleNamespace(erasure_text=f"concat(entity, ':{kind}:', {column})")
        return " UNION ALL ".join(
            f"SELECT {erasure_hash(row, bundle_vars['secret_scope'], version)} AS key_hash"
            f" FROM {table} WHERE entity <> 'Unknown'"
            for version in load_silver(CONFIG, SOURCES).key_versions
        )

    for kind in ("customer", "policy"):
        for table in tables_with(spark, gold, f"{kind}_id"):
            found = spark.sql(f"""SELECT count(*) FROM ({hashed(kind, f"{kind}_id", table)})
                LEFT SEMI JOIN {names["governance"]}.erasure_log USING (key_hash)""").first()[0]
            assert found == 0, table
    customers = hashed("customer", "customer_id", f"{gold}.dim_customer")
    recognised = spark.sql(f"""WITH ids AS ({customers}) SELECT count(*) FROM ids
        LEFT SEMI JOIN (SELECT min(key_hash) AS key_hash FROM ids) USING (key_hash)""").first()[0]
    assert recognised > 0
