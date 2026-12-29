"""The real columns, tags, grants and policies must equal config/governance.yml (ADR 0009).

Place in the flow: checks silver and gold after the jobs load_and_check and deploy_views. They only
read.

Deny by default: the columns come from Databricks and not from our config, so a column that someone
adds in any way is found.

They run as the owner, who is exempt. What a reader sees is tested with a second identity, in
experiments/governance.

Exam §6: PII, least privilege, ABAC. Exam §7: governed tags, inherited privileges.
"""

import json
import subprocess
from pathlib import Path

import pytest

from common.domains import load_domains
from governance import classification as c
from governance.grants import silver_readers_of
from governance.policies import policies

pytestmark = pytest.mark.data
CONFIG = Path(__file__).parents[2] / "config"
SOURCES = load_domains(CONFIG / "domains.yml")
GOVERNANCE = c.load_governance(CONFIG, SOURCES)
LAYERS = ("silver", "gold")


def databricks(*args):
    result = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.fixture(scope="module")
def schemas(bundle_vars):
    return {layer: bundle_vars[f"{layer}_schema"] for layer in LAYERS}


@pytest.fixture(scope="module")
def columns(spark, bundle_vars, schemas):
    rows = spark.sql(c.columns_sql(bundle_vars["catalog"], schemas)).collect()
    return [c.Column(*row) for row in rows]


@pytest.fixture(scope="module")
def our_groups(bundle_vars):
    return {f"{bundle_vars['group_prefix']}_{name}" for name in GOVERNANCE.groups}


# Proves that every column that really exists has a class. This is the test that stops a new column.
def test_every_real_column_is_classified(columns):
    assert {column.layer for column in columns} == set(LAYERS)
    assert c.problems(GOVERNANCE, columns) == []


# Proves that the tags on the tables are exactly the ones the classes ask for: none missing, none
# with another value, none too many.
def test_tags_equal_the_classes(spark, bundle_vars, schemas, columns):
    query = c.tags_sql(bundle_vars["catalog"], schemas, GOVERNANCE.tags)
    actual = {tuple(row)[:4]: row.tag_value for row in spark.sql(query).collect()}
    assert actual == c.wanted_tags(GOVERNANCE, columns)


# Proves that the tags are governed. A normal tag with the same name looks the same on the column,
# but no policy would react to it.
def test_tags_are_governed():
    found = databricks("tag-policies", "list-tag-policies")
    governed = {t["tag_key"]: sorted(v["name"] for v in t.get("values", [])) for t in found}
    for name, values in GOVERNANCE.tags.items():
        assert governed.get(name) == sorted(values)


# Proves that nobody else has rights, at any level: catalog, schema or table. A right on the catalog
# would be inherited by bronze, quarantine and the erasure log. In silver, each group has only its
# own tables, and no SELECT on the schema, which the tables of another entity would inherit.
def test_only_our_groups_have_rights(spark, bundle_vars, schemas, our_groups):
    catalog = bundle_vars["catalog"]
    owner = spark.sql("SELECT current_user()").first()[0]
    found = spark.sql(f"""
        SELECT grantee, 'catalog' AS object, privilege_type
        FROM {catalog}.information_schema.catalog_privileges
        WHERE catalog_name = '{catalog}'
        UNION ALL
        SELECT grantee, schema_name, privilege_type
        FROM {catalog}.information_schema.schema_privileges
        WHERE inherited_from = 'NONE'
        UNION ALL
        SELECT grantee, table_schema || '.' || table_name, privilege_type
        FROM {catalog}.information_schema.table_privileges
        WHERE inherited_from = 'NONE'""").collect()
    # Databricks lets every user read information_schema, which only lists what that user may see.
    others = {
        tuple(row)
        for row in found
        if row.grantee != owner and not row.object.startswith("information_schema")
    }
    prefix = bundle_vars["group_prefix"]
    expected = {(group, "catalog", "USE CATALOG") for group in our_groups}
    for group in our_groups - {f"{prefix}_silver_readers"}:
        expected |= {(group, schemas["gold"], right) for right in ("USE SCHEMA", "SELECT")}
    for table, name in silver_readers_of(GOVERNANCE, [s.entity for s in SOURCES]).items():
        expected.add((f"{prefix}_{name}", schemas["silver"], "USE SCHEMA"))
        expected.add((f"{prefix}_{name}", f"{schemas['silver']}.{table}", "SELECT"))
    assert {(g, o, p.replace("_", " ")) for g, o, p in others} == expected


# Proves that the masks and row filters on silver and gold are exactly those of policies.py: none
# missing, none left behind, the right function and tags, and nobody exempt but the pipeline.
def test_policies_equal_the_code(bundle_vars, schemas):
    catalog, identity = bundle_vars["catalog"], bundle_vars["pipeline_identity"]
    silver, gold, functions = (
        f"{catalog}.{schema}" for schema in (*schemas.values(), bundle_vars["governance_schema"])
    )
    expected = policies(functions, silver, gold, identity)
    live = {
        (schema, policy["name"]): policy
        for schema in (silver, gold)
        for policy in databricks("policies", "list-policies", "SCHEMA", schema)
    }
    assert set(live) == set(expected)
    for key, policy in live.items():
        rule = policy.get("column_mask") or policy["row_filter"]
        assert f" {rule['function_name']} " in expected[key], key
        conditions = [column["condition"] for column in policy["match_columns"]]
        assert all(condition in expected[key] for condition in conditions), key
        assert len(conditions) == expected[key].count("has_tag_value("), key
        assert policy["to_principals"] == ["account users"], key
        assert policy["except_principals"] == [identity], key


# Proves that the exempt identity is really the one that runs the pipeline. If they differ, the next
# load would store masked values in silver and empty gold.
def test_the_pipeline_identity_is_exempt(bundle_vars):
    found = [
        databricks("pipelines", "get", pipeline["pipeline_id"])
        for pipeline in databricks("pipelines", "list-pipelines")
        if pipeline["name"].endswith("insurance_lakehouse")  # dev has a prefix, prod has not
    ]
    ours = [p["run_as_user_name"] for p in found if p["spec"]["catalog"] == bundle_vars["catalog"]]
    assert ours == [bundle_vars["pipeline_identity"]]


# Proves that each mask fits the type of its column. Text cannot replace a date: the query of a
# reader would fail, and we would not notice, because we are exempt.
def test_masks_fit_the_type(spark, bundle_vars, schemas):
    found = spark.sql(f"""
        SELECT table_name, column_name, data_type
        FROM {bundle_vars["catalog"]}.information_schema.columns
        WHERE table_schema = '{schemas["silver"]}'""").collect()
    types = {(row.table_name, row.column_name): row.data_type for row in found}
    masked = {key: kind for key, kind in GOVERNANCE.classes.items() if kind in c.MASKED}
    assert masked
    for (_, table, column), kind in masked.items():
        assert types[table, column] == ("DATE" if kind == "pii_date" else "STRING"), (table, column)
