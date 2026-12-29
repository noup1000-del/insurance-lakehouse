"""Check that every gold table still has its tags and its row filter (ADR 0009, ADR 0010).

Place in the flow: gold -> this check. Runs right after the gold pipeline, as a task of the job
load_and_check.

Why: groups have SELECT on the whole schema gold, and a table that is made again inherits it. Its
tags are gone, and the row filter only works on a column with a tag. So every reader would see the
rows of all entities, and nothing gives an error. This check does.

Steps:
1. Every column must have a class in config/governance.yml, and every table a column `entity`.
2. Every tag that follows from those classes must be on the column, with the right value.
3. The row filter must be on the schema, with the right function, tag, readers and exemption.
4. Fail with a list of what is wrong. To repair it: databricks bundle run deploy_views

Why both 2 and 3: SHOW EFFECTIVE POLICIES also lists the filter for a table without the tag (seen on
dim_date). So "there is a policy" does not prove that rows are filtered.

What it does not do: close the table. Until deploy_views has run, it stays readable. This check
makes sure that somebody knows.

Exam §6: ABAC, row filters. Exam §7: governed tags, inherited privileges.
"""

import argparse
import sys
from dataclasses import replace
from pathlib import Path

POLICY = "filter_entity"  # the name in governance/policies.py

Tag = tuple[str, str, str, str]  # layer, table, column, name of the tag


def tag_problems(wanted: dict[Tag, str], actual: dict[Tag, str]) -> list[str]:
    """Tags that are missing or have another value, in words, one line per table.

    One line per table and not per column: a table that is made again has lost all of them, and the
    message of a failed task is short. Tags too many are left out, because they open nothing.
    """
    found: dict[str, list[str]] = {}
    for tag in sorted(wanted):
        if actual.get(tag) != wanted[tag]:
            _, table, column, name = tag
            found.setdefault(table, []).append(f"{column} ({name})")
    return [f"{table} misses the tags of {', '.join(items)}" for table, items in found.items()]


def filter_problems(policy: dict[str, str] | None, function: str, exempt: str) -> list[str]:
    """What differs from governance/policies.py. `policy` is the result of DESCRIBE POLICY."""
    if policy is None:
        return [f"the row filter {POLICY} is gone, so no gold table is filtered"]
    expected = {
        "Policy Type": "ROW_FILTER",
        "Function Name": function,
        "Match Columns": "has_tag_value('row_scope', 'entity') AS entity",
        "To Principals": "account users",
        # Somebody extra in this list would see all entities.
        "Except Principals": exempt,
    }
    return [
        f"the row filter {POLICY} has another {name}"
        for name, value in expected.items()
        if policy.get(name) != value
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Check the tags and the row filter of gold.")
    # All values come from resources/monitoring.yml.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    for name in ("--catalog", "--gold-schema", "--governance-schema", "--exempt"):
        parser.add_argument(name, required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for a pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from governance import classification as c

    config = args.root / "config"
    governance = c.load_governance(config, load_domains(config / "domains.yml"))
    # Only gold. A silver table that is made again has lost its rights too, so nobody can read it.
    gold = {key: kind for key, kind in governance.classes.items() if key[0] == "gold"}
    governance = replace(governance, classes=gold)
    schemas = {"gold": args.gold_schema}
    spark = SparkSession.builder.getOrCreate()

    # Asks Databricks and not the config which columns exist, so a new table is checked by itself.
    columns = [c.Column(*row) for row in spark.sql(c.columns_sql(args.catalog, schemas)).collect()]
    # Columns without a class are reported by problems() below. The others can still be compared.
    known = [column for column in columns if column[:3] in gold]
    rows = spark.sql(c.tags_sql(args.catalog, schemas, governance.tags)).collect()
    actual = {tuple(row)[:4]: row.tag_value for row in rows}
    missing = tag_problems(c.wanted_tags(governance, known), actual)

    # First ask whether it exists: DESCRIBE POLICY gives an error for a policy that is gone.
    schema = f"{args.catalog}.{args.gold_schema}"
    names = {row[0] for row in spark.sql(f"SHOW POLICIES ON SCHEMA {schema}").collect()}
    policy = None
    if POLICY in names:
        described = spark.sql(f"DESCRIBE POLICY {POLICY} ON SCHEMA {schema}").collect()
        policy = {row[0].strip(): row[1] for row in described}  # some names start with spaces
    function = f"{args.catalog}.{args.governance_schema}.may_see_entity"
    # The most urgent first, because Databricks can cut off a long message.
    found = filter_problems(policy, function, args.exempt) + missing
    found += c.problems(governance, columns)

    if found:
        # An exception, because only that makes the task fail.
        raise RuntimeError("Run the job deploy_views. In gold: " + "; ".join(found))
    tables = {column.table for column in columns}
    print(f"{len(tables)} tables and views have their tags, and the row filter is in place")


if __name__ == "__main__":
    main()
