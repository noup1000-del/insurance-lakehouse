"""Which group may read which table of silver (ADR 0009, decision 8).

Place in the flow: beside silver. deploy_grants.py runs the statements, after the masks.

Why not one right on the whole schema, as in gold: a silver table such as life_customers holds one
entity and has no column `entity`, so the row filter cannot protect it. All of them would inherit a
right on the schema, and an analyst of Life would read General. So silver has a right per table.

Steps:
1. silver_readers_of(): the group per table. A table with a column `entity` is shared: the row
   filter protects it, and silver_readers may read it. Any other table must start with the name of
   an entity, and only the group of that entity may read it.
2. grant_statements(): SQL for the differences with the rights that exist now.

Deny by default: a new table has no reader until this has run, and a table that fits neither rule is
an error. With a right on the schema, a new table would be open at once.

Exam §6: least privilege. Exam §7: inherited privileges.
"""

from collections.abc import Iterable

from governance.classification import Governance

SHARED = "silver_readers"  # the group for the tables with all entities

Grant = tuple[str, str]  # group, table


def silver_readers_of(governance: Governance, entities: Iterable[str]) -> dict[str, str]:
    """The group, without the prefix of the environment, per silver table."""
    entities = list(dict.fromkeys(entities))
    tables = {table for layer, table, _ in governance.classes if layer == "silver"}
    found = {}
    for table in sorted(tables):
        owners = [entity for entity in entities if table.startswith(f"{entity}_")]
        if ("silver", table, "entity") in governance.classes:
            found[table] = SHARED
        elif len(owners) == 1:
            found[table] = owners[0]
        else:
            raise ValueError(f"silver.{table}: no column entity, and not of one entity")
    return found


def grant_statements(schema: str, wanted: set[Grant], actual: set[Grant]) -> list[str]:
    """SQL for the differences only. `schema` is the full name of silver.

    Removals come first: for a moment too few rights is better than too many.
    """
    return [
        f"REVOKE SELECT ON TABLE {schema}.{table} FROM `{group}`"
        for group, table in sorted(actual - wanted)
    ] + [
        f"GRANT SELECT ON TABLE {schema}.{table} TO `{group}`"
        for group, table in sorted(wanted - actual)
    ]


def grants_sql(catalog: str, silver: str, group_prefix: str) -> str:
    """The rights that our groups have on the tables of silver now.

    inherited_from = 'NONE' leaves out rights that come from the schema or the catalog. Rights of
    others are not our business here: the data test test_only_our_groups_have_rights reports them.
    startswith() and not LIKE, because _ is a wildcard in LIKE.
    """
    return f"""
        SELECT grantee, table_name
        FROM {catalog}.information_schema.table_privileges
        WHERE table_schema = '{silver}' AND privilege_type = 'SELECT' AND inherited_from = 'NONE'
          AND startswith(grantee, '{group_prefix}_')"""
