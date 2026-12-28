"""The SQL of the column masks and row filters (ADR 0009).

Place in the flow: silver and gold -> tags -> these policies -> readers. deploy_policies.py runs the
statements. The experiment in experiments/governance runs the same ones on a test schema.

How it works (ABAC): a policy hangs on a schema and looks for tags. A column with the tag gets the
mask, also in a table that is made later. So no table needs a mask of its own.

Steps:
1. function_statements(): small SQL functions that hide a value, or say whether a row may be seen.
2. policies(): which function works on which tag, per schema.

Rules that are easy to break:
- Only ONE mask may match a column, and only one row filter a table. Otherwise the query of the
  reader is refused. So every class has its own tag value, and there is one filter
  that asks for the group, not one filter per group.
- The identity that runs the pipeline must be in EXCEPT. Otherwise a refresh stores masked values,
  or no rows at all.

Exam §6: ABAC, column masks, row filters.
"""

from collections.abc import Iterable

UNKNOWN = "Unknown"  # the entity of the unknown members (-1) in gold, see ADR 0006


def _names(entities: Iterable[str]) -> str:
    return ", ".join(f"'{entity}'" for entity in entities)


def function_statements(schema: str, group_prefix: str, not_sensitive_for: list[str]) -> list[str]:
    """The functions, in the restricted schema governance.

    Readers need no right on them: Databricks runs the function of a policy for them (tested).
    """
    return [
        # Also an empty value becomes ***. Otherwise a reader could see who has no diagnosis.
        f"""CREATE OR REPLACE FUNCTION {schema}.mask_text(value STRING) RETURNS STRING
        COMMENT 'Column mask: hides the whole value'
        RETURN '***'""",
        # A mask must return the type of the column, so a date cannot become ***. The year stays,
        # because gold has it too (birth_year). This is generalization: less precise, still useful.
        f"""CREATE OR REPLACE FUNCTION {schema}.mask_date(value DATE) RETURNS DATE
        COMMENT 'Column mask: 1 January of the same year'
        RETURN make_date(year(value), 1, 1)""",
        f"""CREATE OR REPLACE FUNCTION {schema}.mask_text_by_entity(value STRING, entity STRING)
        RETURNS STRING
        COMMENT 'Column mask for a table with all entities: some entities stay readable'
        RETURN CASE WHEN entity IN ({_names(not_sensitive_for)}) THEN value ELSE '***' END""",
        # is_account_group_member() looks at whoever runs the query. Unknown members must stay
        # visible, or a fact without a known customer disappears from every join.
        f"""CREATE OR REPLACE FUNCTION {schema}.may_see_entity(entity STRING) RETURNS BOOLEAN
        COMMENT 'Row filter: the entity of your group, or everything for all_entities'
        RETURN entity = '{UNKNOWN}'
            OR is_account_group_member('{group_prefix}_all_entities')
            OR is_account_group_member(concat('{group_prefix}_', entity))""",
    ]


def policies(functions: str, silver: str, gold: str, exempt: str) -> dict[tuple[str, str], str]:
    """The statement per (schema, name of the policy).

    `functions` is the schema with the functions. `exempt` is who runs the pipeline.
    """
    # `account users` is everyone, so a new reader is covered without a change here.
    who = f"TO `account users` EXCEPT `{exempt}` FOR TABLES"

    def mask(function: str, kind: str) -> str:
        return f"""COLUMN MASK {functions}.{function} {who}
        MATCH COLUMNS has_tag_value('data_class', '{kind}') AS value ON COLUMN value"""

    # All conditions of MATCH COLUMNS must be met. A table without the tag on `entity` is therefore
    # NOT filtered, and gives no error. The data tests check the tags for that reason.
    row_filter = f"""ROW FILTER {functions}.may_see_entity {who}
        MATCH COLUMNS has_tag_value('row_scope', 'entity') AS entity USING COLUMNS (entity)"""
    bodies = {
        (silver, "mask_pii"): mask("mask_text", "pii"),
        (silver, "mask_pii_date"): mask("mask_date", "pii_date"),
        (silver, "mask_sensitive"): mask("mask_text", "sensitive"),
        # The masked column is always the first argument. USING COLUMNS gives the others.
        (silver, "mask_sensitive_by_entity"): f"""COLUMN MASK {functions}.mask_text_by_entity {who}
        MATCH COLUMNS has_tag_value('data_class', 'sensitive_by_entity') AS value,
            has_tag_value('row_scope', 'entity') AS entity
        ON COLUMN value USING COLUMNS (entity)""",
        (silver, "filter_entity"): row_filter,
        # Gold has no column that needs a mask, and a unit test keeps it that way.
        (gold, "filter_entity"): row_filter,
    }
    # OR REPLACE changes a policy in one step, so there is no moment without protection.
    return {
        (schema, name): f"CREATE OR REPLACE POLICY {name} ON SCHEMA {schema} {body}"
        for (schema, name), body in bodies.items()
    }
