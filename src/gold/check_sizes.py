"""Check that no gold table is empty or suddenly much smaller (ADR 0008, ADR 0009).

Place in the flow: gold -> this check. Runs after the pipeline, as a task of the job load_and_check.

Why: when the pipeline is no longer exempt from the row filters, a refresh of a materialized view
stores only the rows that the pipeline may see: none. We saw that in the test of ADR 0009. A wrong
join can do the same.

Steps:
1. Count the rows of every gold table.
2. Compare with the last run that was accepted. Problems are: no rows, a drop above the limit,
   and a table that is gone.
3. Store the counts in governance.gold_sizes, with whether this run was accepted.
4. Fail when something is wrong.

Why the last ACCEPTED run and not simply the previous one: after a bad run, the next one would
compare small with small, and pass.

Is the drop real, for example after an erasure of many people, or was a table removed on purpose?
Run the job once with a higher limit:
    databricks bundle run load_and_check --params max_gold_drop_percent=100
A table without rows is never accepted.

Exam §4: monitoring data quality. Exam §8: parameter overrides.
"""

import argparse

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


def size_problems(
    now: dict[str, int], before: dict[str, int], max_drop_percent: float
) -> list[str]:
    """What is wrong, in words. Without an earlier run, only an empty table is a problem."""
    found = []
    for table in sorted(now | before):
        rows, old = now.get(table), before.get(table)
        if rows is None:
            if max_drop_percent >= 100:
                continue  # removed on purpose, and accepted with the parameter
            found.append(f"{table} is gone, had {old} rows")
        elif rows <= 1:
            # A dimension always has its unknown member (-1), so one row also means empty.
            found.append(f"{table} is empty, had {old} rows")
        elif old and rows < old * (1 - max_drop_percent / 100):
            found.append(f"{table} has {rows} rows, had {old}")
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description="Check the sizes of the gold tables.")
    # All values come from resources/monitoring.yml.
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--governance-schema", required=True)
    parser.add_argument("--max-drop-percent", type=float, required=True)
    args = parser.parse_args()
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    sizes = f"{args.catalog}.{args.governance_schema}.gold_sizes"
    spark.sql(SIZES_TABLE.format(table=sizes))
    # Asks Databricks and not the config, so a new table is checked by itself. Metric views store no
    # rows, and the internal tables of the pipeline are the same data again.
    tables = spark.sql(f"""
        SELECT table_name FROM {args.catalog}.information_schema.tables
        WHERE table_schema = '{args.gold_schema}' AND table_type <> 'METRIC_VIEW'
          AND NOT startswith(table_name, '__materialization_')""").collect()
    if not tables:
        raise RuntimeError(f"No tables in {args.catalog}.{args.gold_schema}")
    counts = counts_sql(f"{args.catalog}.{args.gold_schema}", [row.table_name for row in tables])
    now = {row.table_name: row.row_count for row in spark.sql(counts).collect()}
    before = {r.table_name: r.row_count for r in spark.sql(last_accepted_sql(sizes)).collect()}
    found = size_problems(now, before, args.max_drop_percent)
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
