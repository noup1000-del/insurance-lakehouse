"""Check that no gold table is empty or suddenly much smaller (ADR 0008, ADR 0009).

Place in the flow: gold -> this check. A task of the job load_and_check.

Why: when the pipeline is no longer exempt from the row filters, a refresh of a materialized view
stores only the rows that the pipeline may see: none. We saw that in the test of ADR 0009. A wrong
join can do the same.

Steps:
1. Take the list of gold tables from config/governance.yml, and count their rows.
2. Compare with the last run that was accepted. Problems are: no rows, a drop above the limit,
   and a table that does not exist.
3. Store the counts in governance.gold_sizes, with whether this run was accepted.
4. Fail when something is wrong.

Why the last ACCEPTED run and not simply the previous one: after a bad run, the next one would
compare small with small, and pass.

Why the list from the config and not every table in the schema: Databricks can put a table of its
own there. On 2026-12-29 that was the event log of a pipeline, and its size means nothing. A new
table cannot be forgotten: check_gold_access fails when a table in gold is not in governance.yml.

Is the drop real, for example after an erasure of many people? Run the job once with a higher limit:
    databricks bundle run load_and_check --params max_gold_drop_percent=100
A table without rows is never accepted. A table removed on purpose also leaves governance.yml, and
is then no longer checked.

Exam §4: monitoring data quality. Exam §8: parameter overrides.
"""

import argparse
import sys
from collections.abc import Iterable
from pathlib import Path

# Restricted like the rest of the schema governance, although it only holds counts.
SIZES_TABLE = """
    CREATE TABLE IF NOT EXISTS {table} (
        checked_at TIMESTAMP NOT NULL COMMENT 'When the tables were counted, the same for one run',
        table_name STRING NOT NULL COMMENT 'Gold table',
        row_count BIGINT NOT NULL,
        is_accepted BOOLEAN NOT NULL COMMENT 'False when any table had a problem in this run'
    ) COMMENT 'Number of rows per gold table after each load, to notice a sudden drop'
"""


def last_accepted_sql(table: str) -> str:
    """The counts of the newest run that was accepted."""
    return f"""
        SELECT table_name, row_count FROM {table} WHERE is_accepted
        QUALIFY checked_at = max(checked_at) OVER ()"""


def counts_sql(schema: str, tables: list[str]) -> str:
    """One query for all tables. count(*) reads only metadata in most cases, so this is cheap."""
    return " UNION ALL ".join(
        f"SELECT '{table}' AS table_name, count(*) AS row_count FROM {schema}.{table}"
        for table in tables
    )


def configured_tables(classified: Iterable[tuple[str, str, str]], views: set[str]) -> list[str]:
    """The gold tables of governance.yml. Without the metric views: those store no rows."""
    return sorted({table for layer, table, _ in classified if layer == "gold"} - views)


def size_problems(
    tables: list[str], now: dict[str, int], before: dict[str, int], max_drop_percent: float
) -> list[str]:
    """What is wrong, in words. Without an earlier run, a table must only exist and have rows.

    Looks only at `tables`. An earlier run can have counted others, and those do not matter.
    """
    found = []
    for table in tables:
        rows, old = now.get(table), before.get(table)
        if rows is None:
            found.append(f"{table} does not exist, had {old} rows")
        elif rows <= 1:
            # A dimension always has its unknown member (-1), so one row also means empty.
            found.append(f"{table} is empty, had {old} rows")
        elif old and rows < old * (1 - max_drop_percent / 100):
            found.append(f"{table} has {rows} rows, had {old}")
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description="Check the sizes of the gold tables.")
    # All values come from resources/monitoring.yml.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--governance-schema", required=True)
    parser.add_argument("--max-drop-percent", type=float, required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for a pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from governance.classification import load_governance

    config = args.root / "config"
    governance = load_governance(config, load_domains(config / "domains.yml"))
    # One file per metric view, and the file has the name of the view
    views = {file.stem for file in (args.root / "src" / "gold" / "metric_views").glob("*.yml")}
    tables = configured_tables(governance.classes, views)

    spark = SparkSession.builder.getOrCreate()
    sizes = f"{args.catalog}.{args.governance_schema}.gold_sizes"
    spark.sql(SIZES_TABLE.format(table=sizes))
    # Only count what exists: a query on a missing table would fail without naming the others.
    rows = spark.sql(f"""
        SELECT table_name FROM {args.catalog}.information_schema.tables
        WHERE table_schema = '{args.gold_schema}'""").collect()
    existing = [table for table in tables if table in {row.table_name for row in rows}]
    if not existing:
        raise RuntimeError(f"No tables in {args.catalog}.{args.gold_schema}")
    counts = counts_sql(f"{args.catalog}.{args.gold_schema}", existing)
    now = {row.table_name: row.row_count for row in spark.sql(counts).collect()}
    before = {r.table_name: r.row_count for r in spark.sql(last_accepted_sql(sizes)).collect()}
    found = size_problems(tables, now, before, args.max_drop_percent)
    values = ", ".join(f"('{table}', {rows})" for table, rows in now.items())
    # current_timestamp() is the same for all rows of one statement, so it identifies the run.
    spark.sql(f"""
        INSERT INTO {sizes}
        SELECT current_timestamp(), col1, col2, {not found} FROM VALUES {values}""")
    for table, rows in sorted(now.items()):
        print(f"{table}: {rows} rows, accepted before: {before.get(table)}")
    if found:
        # An exception, because only that makes the task fail.
        raise RuntimeError("; ".join(found))


if __name__ == "__main__":
    main()
