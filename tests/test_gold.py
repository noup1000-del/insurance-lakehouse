"""Unit tests for config/gold.yml and the SQL of the dimensions made from it (ADR 0006).

Place in the flow: none, they run without Databricks. They check the text of the SQL and the config.
Whether the tables hold the right rows is proven by tests/data/test_gold_dimensions.py.
"""

import re
from pathlib import Path

import pytest
import yaml

from generator.config import load_config
from utilities.domains import load_domains
from utilities.gold_dimensions import load_dimensions, parse_gold, product_dimension
from utilities.gold_facts import load_facts

CONFIG = Path(__file__).parent.parent / "config"
SOURCES = load_domains(CONFIG / "domains.yml")
DIMENSIONS = {d.name: d for d in load_dimensions(CONFIG, SOURCES, "silver", "events")}
FACTS = {f.name: f for f in load_facts(CONFIG, SOURCES, "silver", "gold", "events")}
# Fields that point directly to a person. They must stay out of gold (ADR 0006).
PERSONAL = {"customer_name", "national_id", "birth_date", "email", "phone"}
PERSONAL |= {"vehicle_plate", "property_address"}


def read(name):
    return yaml.safe_load((CONFIG / name).read_text(encoding="utf-8"))


# Proves the assumption about payments against the generator, which stands in for the insurer. A
# wrong frequency makes the earned premium of a yearly policy about 12 times too high.
def test_assumed_payment_frequency_matches_the_generator():
    assumed = {
        (entity, product): spec["assumed_payment_frequency"]
        for entity, products in read("gold.yml")["products"].items()
        for product, spec in products.items()
    }
    real = {
        (entity, product.code): product.payment_frequency
        for entity, products in load_config().entities.items()
        for product in products
    }
    assert assumed == real


# Proves that the assumption is recognisable as one for everybody who reads the table.
def test_assumption_is_labelled_in_the_table():
    schema = DIMENSIONS["dim_product"].schema
    assert "assumed_payment_frequency STRING COMMENT 'ASSUMPTION" in schema


# Proves that a wrong config is refused with a clear message, and not found later as facts with an
# unknown product.
@pytest.mark.parametrize(
    ("damage", "message"),
    [
        (lambda raw: raw["entities"].pop("life"), "entities must be exactly"),
        (lambda raw: raw["products"]["general"].pop("travel"), "products of general"),
        (
            lambda raw: raw["products"]["life"]["health"].update(assumed_payment_frequency="year"),
            "health: frequency",
        ),
        (
            lambda raw: raw["history"]["policy"]["columns"].pop("customer_id"),
            "policy needs customer_id",
        ),
    ],
)
def test_wrong_config_is_refused(damage, message):
    raw = read("gold.yml")
    damage(raw)
    with pytest.raises(ValueError, match=message):
        parse_gold(raw, read("code_mappings.yml"), SOURCES)


# Proves that every dimension declares its key, as NOT NULL, and has an unknown member.
def test_every_dimension_has_a_key_and_an_unknown_member():
    names = {"dim_date", "dim_entity", "dim_product", "dim_customer", "dim_policy"}
    assert set(DIMENSIONS) == names
    for dimension in DIMENSIONS.values():
        assert f"PRIMARY KEY ({dimension.key})" in dimension.schema
        assert dimension.schema.split(" COMMENT")[0].endswith(" NOT NULL")
        assert f"CAST(-1 AS {dimension.columns[0].type}) AS {dimension.key}" in dimension.sql


# Proves that no direct personal data is configured for gold.
def test_no_direct_personal_data():
    for table in (*DIMENSIONS.values(), *FACTS.values()):
        assert not PERSONAL & {column.name for column in table.columns}, table.name
    # The diagnosis is health data
    assert "loss_code" not in FACTS["fact_claims"].sql


# Proves that all entities are read, and that only people with an erasure request are left out.
def test_history_dimension_reads_all_entities():
    sql = DIMENSIONS["dim_policy"].sql
    for entity in ("life", "syariah", "general"):
        assert f"FROM silver.{entity}_policies_history" in sql
    assert "event_type = 'erasure_requests'" in sql
    assert "versions.entity = erased.entity" in sql  # the same ID exists in every entity


# Proves that a quote in a name cannot end the text halfway through the SQL.
def test_quote_in_a_name():
    spec = {"product_name": "Driver's cover", "assumed_payment_frequency": "single"}
    assert r"'Driver\'s cover'" in product_dimension({"general": {"motor": spec}}).sql


# Proves that every foreign key points to a key that a dimension declares, and is never null: a join
# on null finds nothing, and the fact would silently disappear from a report.
@pytest.mark.parametrize("name", ["fact_premium", "fact_claims", "fact_premium_earned"])
def test_foreign_keys_point_to_dimensions(name):
    fact = FACTS[name]
    schema = fact.schema("gold")
    assert f"PRIMARY KEY ({fact.key})" in schema
    for column, (table, key) in fact.references.items():
        assert DIMENSIONS[table].key == key
        assert f"FOREIGN KEY ({column}) REFERENCES gold.{table} ({key})" in schema
        assert re.search(rf"\b{column} (BIGINT|INT) NOT NULL", schema)


# Proves that the facts of erased people are left out where the facts come from silver. The earned
# premium comes from dim_policy, which has no erased people.
def test_facts_leave_out_erased_people():
    for name in ("fact_premium", "fact_claims"):
        assert "LEFT ANTI JOIN erased_policies" in FACTS[name].sql
    assert "FROM gold.dim_policy p" in FACTS["fact_premium_earned"].sql


# Proves that a result depends only on the data: the same load gives the same facts next year.
def test_no_current_date():
    for table in (*DIMENSIONS.values(), *FACTS.values()):
        assert not re.search(r"current_(date|timestamp)|now\(", table.sql), table.name
