"""Unit tests for the classification of the columns, the tags and the grants (ADR 0009).

Place in the flow: none, they run without Databricks. The check on the real tables is in
tests/data/test_governance_tables.py. These tests find most mistakes earlier: on a pull request.
"""

from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from common.domains import load_domains
from governance.classification import (
    Column,
    load_governance,
    parse_governance,
    problems,
    tag_statements,
    wanted_tags,
)
from silver.tables import load_silver

ROOT = Path(__file__).parent.parent
SOURCES = load_domains(ROOT / "config" / "domains.yml")
RAW = yaml.safe_load((ROOT / "config" / "governance.yml").read_text())
GOVERNANCE = load_governance(ROOT / "config", SOURCES)
SCHEMAS = yaml.safe_load((ROOT / "resources" / "unity_catalog.yml").read_text())["resources"][
    "schemas"
]
# The real columns, as far as the config knows them. The metric view has its own flag.
COLUMNS = [Column(*key, is_metric_view=key[1].startswith("mv_")) for key in GOVERNANCE.classes]


# Proves that a new column in silver.yml must get a class in the same change. The pull request
# already fails, and not only the job after the deployment.
def test_every_configured_silver_column_has_a_class():
    silver = load_silver(ROOT / "config", SOURCES)
    names = [
        (table.name, c.name) for table in [*silver.tables, *silver.events] for c in table.columns
    ]
    assert names
    assert [key for key in names if ("silver", *key) not in GOVERNANCE.classes] == []


# Proves "deny by default": anything the config does not name is a problem. Also a new table whose
# columns all have familiar names, because the class belongs to the column of one table.
@pytest.mark.parametrize(
    ("column", "message"),
    [
        (Column("silver", "life_customers", "nickname"), "silver.life_customers.nickname"),
        (Column("silver", "general_policies", "loyalty_tier"), "general_policies.loyalty_tier"),
        (Column("gold", "new_table", "entity"), "gold.new_table.entity"),
    ],
)
def test_an_unknown_column_is_a_problem(column, message):
    assert problems(GOVERNANCE, COLUMNS) == []
    [found] = problems(GOVERNANCE, [*COLUMNS, column])
    assert found.startswith("not classified") and message in found


# Proves that a column that is gone is reported too. A renamed column gives both messages.
def test_a_column_that_is_gone_is_a_problem():
    without = [c for c in COLUMNS if c[:3] != ("gold", "dim_customer", "city")]
    assert problems(GOVERNANCE, without) == ["does not exist: gold.dim_customer.city"]


# Proves that a gold table cannot escape the row filter: it has the column entity, or it is in the
# list of exceptions.
def test_a_gold_table_without_entity_is_a_problem():
    changed = replace(GOVERNANCE, gold_without_entity=[])
    assert problems(changed, COLUMNS) == ["no column entity: gold.dim_date"]


# Proves the exceptions to the patterns: the loss code is a diagnosis, except for General, and the
# history of a table has the same classes as the table.
def test_a_named_table_overrules_the_pattern():
    classes = GOVERNANCE.classes
    for suffix in ("", "_history"):
        assert classes["silver", f"life_claims{suffix}", "loss_code"] == "sensitive"
        assert classes["silver", f"general_claims{suffix}", "loss_code"] == "public"
        assert classes["silver", f"general_policies{suffix}", "vehicle_plate"] == "pii"


# Proves that gold has nothing that needs a mask. Readers of gold get no masks, only a row filter.
def test_gold_is_public_only():
    assert {kind for (layer, *_), kind in GOVERNANCE.classes.items() if layer == "gold"} == {
        "public"
    }


# Proves that mistakes in the file are not read as something else: a misspelled class, and a column
# with two classes, where the last one would win.
@pytest.mark.parametrize("spec", [{"publc": ["a"]}, {"public": ["a"], "pii": ["a"]}])
def test_mistakes_in_the_config_are_refused(spec):
    with pytest.raises(ValueError, match="dim_x"):
        parse_governance(RAW | {"tables": {"gold": {"dim_x": spec}}}, SOURCES)


# Proves that only differences are changed, that a wrong value is replaced in one statement, and
# that a tag that should not be there is removed.
def test_only_differences_become_statements():
    key = ("silver", "t", "c", "data_class")
    entity, extra = ("gold", "f", "entity", "row_scope"), ("gold", "f", "x", "data_class")
    wanted = {key: "pii", entity: "entity"}
    actual = {key: "sensitive", entity: "entity", extra: "pii"}
    assert tag_statements(wanted, wanted, {}) == []
    assert tag_statements(wanted, actual, {"silver": "c.s", "gold": "c.g"}) == [
        "SET TAG ON COLUMN c.s.t.c `data_class` = `pii`",
        "UNSET TAG ON COLUMN c.g.f.x `data_class`",
    ]


# Proves which columns get a tag: no tag for public columns, a tag for every entity column, and none
# on a metric view, because a policy cannot be set there. Every value must be allowed by the tag.
def test_wanted_tags():
    wanted = wanted_tags(GOVERNANCE, COLUMNS)
    assert wanted["silver", "life_customers_history", "email", "data_class"] == "pii"
    assert wanted["gold", "fact_claims", "entity", "row_scope"] == "entity"
    assert ("silver", "life_customers", "city", "data_class") not in wanted
    assert not [tag for tag in wanted if tag[1] == "mv_claims_ratio"]
    assert all(value in GOVERNANCE.tags[name] for (*_, name), value in wanted.items())


# Proves least privilege: only our groups, only reading, only silver and gold. And that every group
# in the config has a grant, so that a new entity is not forgotten.
def test_grants_are_minimal_and_complete():
    grants = {name: schema["grants"] for name, schema in SCHEMAS.items() if "grants" in schema}
    assert set(grants) == {"silver", "gold"}
    principals = {}
    for layer, items in grants.items():
        assert all(set(item["privileges"]) == {"USE_SCHEMA", "SELECT"} for item in items)
        principals[layer] = {item["principal"] for item in items}
    prefix = "${var.group_prefix}_"
    assert principals["silver"] == {prefix + "silver_readers"}
    assert (
        principals["gold"] == {prefix + name for name in GOVERNANCE.groups} - principals["silver"]
    )
