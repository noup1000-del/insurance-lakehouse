"""Three ways to feed AUTO CDC from snapshot, all behind the same quality gate (ADR 0004).

Place in the flow: none. A throwaway experiment on a copy of the Life rows, kept so that the choice
in ADR 0004 can be repeated. The real gate is src/quality/gate.py.

A. py_*:  a Python function that reads the gate     (refused by Databricks)
B. mv_*:  a materialized view, passed by name       (dependency visible, one snapshot per run)
C. sql_*: SQL with a version query, in snapshot_flows.sql (the choice)

Steps:
1. gate and quarantine check the rows.
2. snapshot_days says which days are complete.
3. create_flows defines A and B for each table; C is plain SQL.

Exam: Data Transformation, Cleansing, and Quality (AUTO CDC from snapshot, expectations).
"""

from datetime import date

from life import MIN_SHARE, TABLES, complete_snapshot
from pyspark import pipelines as dp
from pyspark.sql import DataFrame

SCHEMA = spark.conf.get("test.schema")

# One CASE per rule: the name of the rule for a bad row, otherwise null.
rules = []
for table, (key, codes, _) in TABLES.items():
    code_list = ", ".join(f"'{code}'" for code in codes.split())
    status = f"coalesce(payload:status::string, '') NOT IN ({code_list})"
    rules += [
        f"CASE WHEN event_type = '{table}' AND payload:{key}::string IS NULL THEN 'null_key' END",
        f"CASE WHEN event_type = '{table}' AND {status} THEN 'invalid_code' END",
    ]
rules.append("CASE WHEN contains(to_json(payload), '\ufffd') THEN 'invalid_utf8' END")


@dp.table
# A streaming table: each source row is checked once.
def gate() -> DataFrame:
    source = spark.readStream.option("skipChangeCommits", "true").table(f"{SCHEMA}.source_rows")
    return source.selectExpr("*", f"array_compact(array({', '.join(rules)})) AS reasons")


@dp.table
# The rejected rows. skipChangeCommits keeps the stream running when rows are deleted.
def quarantine() -> DataFrame:
    stream = spark.readStream.option("skipChangeCommits", "true").table("gate")
    return stream.where("size(reasons) > 0")


@dp.materialized_view
@dp.expect("snapshot_is_complete", "is_complete")
# The expectation only warns: it makes an incomplete day visible, and the row is kept.
def snapshot_days() -> DataFrame:
    return spark.sql(f"""
        SELECT *, coalesce(keys >= {MIN_SHARE} * lag(keys) OVER (
            PARTITION BY event_type ORDER BY day), true) AS is_complete
        FROM (SELECT event_type, ingest_date AS day, count(DISTINCT CASE
                {
        " ".join(f"WHEN event_type = '{t}' THEN payload:{TABLES[t][0]}::string" for t in TABLES)
    } END) AS keys
              FROM gate WHERE size(reasons) = 0 GROUP BY ALL)""")


# A function, so that the nested functions keep the right `table`. Databricks calls them later.
def create_flows(table: str) -> None:
    key = TABLES[table][0]

    def lazy_snapshot(latest: date | None) -> tuple[DataFrame, date] | None:
        """No collect: a fixed version, only to see if a function may read the gate at all."""
        day = date(2026, 1, 28)
        if latest and latest >= day:
            return None
        return spark.sql(complete_snapshot(table, f"{SCHEMA}.gate", f"DATE'{day}'")), day

    # Option A. Databricks calls it outside the graph, so it may not read a table of this pipeline:
    # REFERENCE_DLT_DATASET_OUTSIDE_QUERY_DEFINITION.
    def next_snapshot(latest: date | None) -> tuple[DataFrame, date] | None:
        days = spark.table(f"{SCHEMA}.gate").where(f"event_type = '{table}'")
        if latest:
            days = days.where(f"ingest_date > '{latest}'")
        day = days.selectExpr("min(ingest_date)").first()[0]  # this is the unsupported collect
        if day is None:
            return None
        query = complete_snapshot(table, f"{SCHEMA}.gate", f"DATE'{day}'")
        return spark.sql(query), day

    functions = {"collect": next_snapshot, "lazy": lazy_snapshot}
    if function := functions.get(spark.conf.get("test.python_flows")):
        dp.create_streaming_table(f"py_{table}")
        dp.create_auto_cdc_from_snapshot_flow(
            target=f"py_{table}", source=function, keys=[key], stored_as_scd_type=2
        )

    @dp.materialized_view(name=f"complete_{table}")
    # Option B. The view holds one snapshot, that of the last day. Days that arrive together become
    # one change, so loading history in one run is not possible.
    def complete() -> DataFrame:
        latest = f"(SELECT max(ingest_date) FROM gate WHERE event_type = '{table}')"
        return spark.sql(complete_snapshot(table, "gate", latest))

    dp.create_streaming_table(f"mv_{table}")
    dp.create_auto_cdc_from_snapshot_flow(
        target=f"mv_{table}", source=f"complete_{table}", keys=[key], stored_as_scd_type=2
    )


for table in TABLES:
    create_flows(table)


@dp.materialized_view
@dp.expect_or_fail("snapshot_is_complete", "is_complete")
# Never do this with personal data: when this expectation failed, Databricks wrote a complete
# customer row to the event log (ADR 0003). It is kept to show what was tested.
def checked_customers() -> DataFrame:
    """The stop for option B: fail when the last day has too few keys."""
    latest = "(SELECT max(ingest_date) FROM gate WHERE event_type = 'customers')"
    return spark.sql(f"""
        SELECT s.*, d.is_complete FROM ({complete_snapshot("customers", "gate", latest)}) s
        CROSS JOIN (SELECT is_complete FROM snapshot_days
                    WHERE event_type = 'customers' ORDER BY day DESC LIMIT 1) d""")


dp.create_streaming_table("mv_checked_customers")
dp.create_auto_cdc_from_snapshot_flow(
    target="mv_checked_customers",
    source="checked_customers",
    keys=["customer_id"],
    stored_as_scd_type=2,
)
