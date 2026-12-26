"""Three ways to feed AUTO CDC from snapshot, all behind the same quality gate (ADR 0004).

A. py_*:  a Python function that reads the gate     (dependency not visible, needs collect)
B. mv_*:  a materialized view, passed by name       (dependency visible, one snapshot per run)
C. sql_*: SQL with a version query, in snapshot_flows.sql
"""

from datetime import date

from life import MIN_SHARE, TABLES, complete_snapshot
from pyspark import pipelines as dp
from pyspark.sql import DataFrame

SCHEMA = spark.conf.get("test.schema")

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
def gate() -> DataFrame:
    source = spark.readStream.option("skipChangeCommits", "true").table(f"{SCHEMA}.source_rows")
    return source.selectExpr("*", f"array_compact(array({', '.join(rules)})) AS reasons")


@dp.table
def quarantine() -> DataFrame:
    stream = spark.readStream.option("skipChangeCommits", "true").table("gate")
    return stream.where("size(reasons) > 0")


@dp.materialized_view
@dp.expect("snapshot_is_complete", "is_complete")
def snapshot_days() -> DataFrame:
    return spark.sql(f"""
        SELECT *, coalesce(keys >= {MIN_SHARE} * lag(keys) OVER (
            PARTITION BY event_type ORDER BY day), true) AS is_complete
        FROM (SELECT event_type, ingest_date AS day, count(DISTINCT CASE
                {
        " ".join(f"WHEN event_type = '{t}' THEN payload:{TABLES[t][0]}::string" for t in TABLES)
    } END) AS keys
              FROM gate WHERE size(reasons) = 0 GROUP BY ALL)""")


def create_flows(table: str) -> None:
    key = TABLES[table][0]

    def lazy_snapshot(latest: date | None) -> tuple[DataFrame, date] | None:
        """No collect: a fixed version, only to see if a function may read the gate at all."""
        day = date(2026, 1, 28)
        if latest and latest >= day:
            return None
        return spark.sql(complete_snapshot(table, f"{SCHEMA}.gate", f"DATE'{day}'")), day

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
