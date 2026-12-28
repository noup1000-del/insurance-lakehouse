"""The real columns, tags, grants and groups must equal config/governance.yml (ADR 0009).

Place in the flow: checks silver and gold after the jobs load_and_check and deploy_views. They only
read.

Deny by default: the columns come from Databricks and not from our config, so a column that someone
adds in any way is found.

Exam §6: PII, least privilege. Exam §7: governed tags, inherited privileges.
"""

import json
import subprocess
from pathlib import Path

import pytest

from common.domains import load_domains
from governance import classification as c

pytestmark = pytest.mark.data
CONFIG = Path(__file__).parents[2] / "config"
GOVERNANCE = c.load_governance(CONFIG, load_domains(CONFIG / "domains.yml"))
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
# would be inherited by bronze, quarantine and the erasure log.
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
    readers = {g for g in our_groups if g.endswith("_silver_readers")}
    expected = {(group, "catalog", "USE CATALOG") for group in our_groups}
    for layer, groups in (("silver", readers), ("gold", our_groups - readers)):
        for group in groups:
            expected |= {(group, schemas[layer], right) for right in ("USE SCHEMA", "SELECT")}
    assert {(g, o, p.replace("_", " ")) for g, o, p in others} == expected


# Proves that nobody can see unmasked data by being added to a group too early: as long as a layer
# has no policy, its groups have no members.
def test_no_members_without_policies(bundle_vars, schemas, our_groups):
    policies = {
        layer: databricks(
            "policies", "list-policies", "SCHEMA", f"{bundle_vars['catalog']}.{schema}"
        )
        for layer, schema in schemas.items()
    }
    if all(policies.values()):
        pytest.skip("silver and gold have policies")
    path = "/api/2.0/account/scim/v2/Groups"
    groups = {
        group["displayName"]: group["id"]
        for group in databricks("api", "get", f"{path}?count=1000").get("Resources", [])
    }
    assert our_groups <= set(groups)
    members = {
        g: databricks("api", "get", f"{path}/{groups[g]}").get("members") for g in our_groups
    }
    assert not [group for group, found in members.items() if found]
