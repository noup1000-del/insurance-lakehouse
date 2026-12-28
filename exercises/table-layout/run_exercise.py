"""Measure what file layout, deletion vectors, caching and Photon do for a query (exam §5).

Place in the flow: none. It reads none of our tables: those have one small file each, so there would
be nothing to skip. It makes 20 million invented payments in a schema of its own, and drops that
schema at the end, also after an error. Run it from the root of the project:

    python exercises/table-layout/run_exercise.py --warehouse-id <id>

Steps:
1. Make the payments in random order, and copy them into five layouts.
2. Run the same three queries on every layout. Report the files that were read and skipped.
3. Delete a few rows, with and without deletion vectors. Then purge them.
4. Run one query three times: the first time, with other text, and with the same text.
5. Drop the schema.

Results and what to learn from them: README.md in this folder. run_iceberg.py uses the same payments
and the same measurements for Iceberg tables.

The numbers come from the query history, the same source as the query profile in the UI. Steps
2 and 3 report files and bytes, not seconds: the time depends on what else runs and on what is
already in the disk cache, the number of files does not. So their statements may run together.

Exam §5: liquid clustering, partitioning, ZORDER, data skipping, deletion vectors, caching, query
profile. Exam §4: REST API for monitoring.
"""

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlencode

ROWS = 20_000_000
SCHEMA = "exercise_table_layout"

# Files of about 8 MB. Without this, Databricks aims at 256 MB for a table of this size, which gives
# two or three files, and then no layout can skip anything. Never do this for a real table.
SMALL_FILES = "'delta.targetFileSize' = '8mb'"

# The text after the table name in CREATE TABLE, and the statement that arranges the files.
# - OPTIMIZE is needed for every layout: a write below about 1 GB is not clustered by itself.
# - FULL also rewrites files that OPTIMIZE already regards as good.
# - ZORDER cannot name the partition column: within a partition it has only one value.
# - A partition per day is the classic mistake: 1,096 folders with one tiny file each.
LAYOUTS = {
    "no_layout": ("", None),
    "partition_zorder": (
        "PARTITIONED BY (entity)",
        "OPTIMIZE {table} ZORDER BY (paid_on, policy_id)",
    ),
    "partition_per_day": ("PARTITIONED BY (paid_on)", None),
    "liquid": ("CLUSTER BY (entity, paid_on, policy_id)", "OPTIMIZE {table} FULL"),
    # Databricks picks the keys later, from the queries it has seen (Predictive Optimization).
    "liquid_auto": ("CLUSTER BY AUTO", "OPTIMIZE {table}"),
}

# Three ways to filter: on the first columns of the layout, on a later column, and on none of them.
QUERIES = {
    "entity + month": "entity = 'life' AND paid_on BETWEEN '2025-03-01' AND '2025-03-31'",
    "one policy": "policy_id = 123456",
    "amount (no key)": "amount > 999.9",
}


def api(method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    """Call the REST API through the CLI, which handles the login."""
    command = ["databricks", "api", method, path]
    if body is not None:
        command += ["--json", json.dumps(body)]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    return json.loads(result.stdout)


class Warehouse:
    """Runs SQL on the warehouse, and looks up what a statement cost."""

    def __init__(self, warehouse_id: str) -> None:
        self.id = warehouse_id

    def run(self, sql: str) -> tuple[str, list[dict[str, Any]]]:
        """Run one statement and wait for it. Returns its ID and its rows."""
        # The API waits at most 50 seconds. CONTINUE keeps the statement running after that; the
        # alternative, CANCEL, would stop it. So a long statement must be asked for again.
        body = {"warehouse_id": self.id, "statement": sql, "wait_timeout": "50s"}
        answer = api("post", "/api/2.0/sql/statements", body | {"on_wait_timeout": "CONTINUE"})
        while answer["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(2)
            answer = api("get", f"/api/2.0/sql/statements/{answer['statement_id']}")
        if answer["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(f"{answer['status']}\n{sql}")
        columns = [c["name"] for c in answer["manifest"]["schema"].get("columns", [])]
        rows = answer.get("result", {}).get("data_array", [])
        return answer["statement_id"], [dict(zip(columns, row, strict=True)) for row in rows]

    def metrics(self, statement_id: str) -> dict[str, Any]:
        """What the query profile shows, as numbers. They arrive just after the query ends."""
        query = urlencode({"filter_by.statement_ids": statement_id, "include_metrics": "true"})
        for _ in range(15):
            found = api("get", f"/api/2.0/sql/history/queries?{query}").get("res", [])
            if found and found[0].get("is_final"):
                return found[0]["metrics"]
            time.sleep(1)
        raise RuntimeError(f"No metrics for {statement_id}")


def show(title: str, rows: list[dict[str, Any]]) -> None:
    """Print a Markdown table, so that the result can go into the README."""
    print(f"\n### {title}\n")
    print("| " + " | ".join(rows[0]) + " |")
    print("|" + "---|" * len(rows[0]))
    for row in rows:
        print("| " + " | ".join(str(value) for value in row.values()) + " |")
    sys.stdout.flush()


def in_parallel(warehouse: Warehouse, statements: list[str]) -> list[str]:
    """Run statements together: the warehouse costs the same per minute, so this is cheaper."""
    with ThreadPoolExecutor(8) as pool:
        return [statement for statement, _ in pool.map(warehouse.run, statements)]


@contextmanager
def temporary_schema(warehouse: Warehouse, schema: str) -> Iterator[None]:
    """Make a schema, and drop it at the end, also after an error."""
    # No IF NOT EXISTS, on purpose: if the schema exists, this fails, and the DROP below never
    # touches something that this script did not make.
    warehouse.run(f"CREATE SCHEMA {schema} COMMENT 'Temporary: exercises/table-layout'")
    started = time.monotonic()
    try:
        yield
    finally:
        # CASCADE also drops the tables. Without it, a schema that is not empty is refused.
        warehouse.run(f"DROP SCHEMA {schema} CASCADE")
        print(f"\nDropped {schema} after {(time.monotonic() - started) / 60:.1f} minutes")


def make_payments(warehouse: Warehouse, schema: str) -> None:
    """The payments in random order, in the table no_layout."""
    # Everything follows from the row number, so each run makes the same data. A hash instead of
    # rand() puts the rows in random order: every file then holds all entities, days and policies.
    # That is the worst case for data skipping. `reference` is only there to give rows some size.
    # Real loads arrive per day, so their files are often already in order of time.
    # REPARTITION makes 48 files, about as many as the other layouts get. Without it there were 8
    # large ones, and the comparison would be about the size of files too.
    warehouse.run(f"""
        CREATE TABLE {schema}.no_layout TBLPROPERTIES ({SMALL_FILES}) AS
        SELECT /*+ REPARTITION(48) */ id AS payment_id,
            element_at(array('life', 'syariah', 'general'), int(pmod(xxhash64(id, 1), 3)) + 1)
                AS entity,
            date_add(DATE '2024-01-01', int(pmod(xxhash64(id, 2), 1096))) AS paid_on,
            pmod(xxhash64(id, 3), 500000) AS policy_id,
            CAST(pmod(xxhash64(id, 4), 100000) / 100 AS DECIMAL(10, 2)) AS amount,
            md5(string(id)) AS reference
        FROM range({ROWS})""")


def build(warehouse: Warehouse, schema: str) -> None:
    """Step 1: the payments, and a copy per layout."""
    make_payments(warehouse, schema)
    copies = {name: layout for name, layout in LAYOUTS.items() if name != "no_layout"}
    in_parallel(
        warehouse,
        [
            f"CREATE TABLE {schema}.{name} {clause} TBLPROPERTIES ({SMALL_FILES})"
            f" AS SELECT * FROM {schema}.no_layout"
            for name, (clause, _) in copies.items()
        ],
    )
    arrange = [sql.format(table=f"{schema}.{name}") for name, (_, sql) in copies.items() if sql]
    in_parallel(warehouse, arrange)
    show_files(warehouse, schema, LAYOUTS)


def show_files(warehouse: Warehouse, schema: str, tables: Iterable[str]) -> None:
    """The number and size of the files per table, and its clustering keys."""
    rows = []
    for name in tables:
        # DESCRIBE DETAIL is the quickest way to see the number of files and the clustering keys.
        detail = warehouse.run(f"DESCRIBE DETAIL {schema}.{name}")[1][0]
        files, size = int(detail["numFiles"]), int(detail["sizeInBytes"])
        rows.append(
            {
                "Layout": name,
                "Files": files,
                "MB": round(size / 1e6),
                "MB per file": round(size / 1e6 / files, 2),
                "Clustering keys": detail["clusteringColumns"],
            }
        )
    show("Files per layout", rows)


def compare_layouts(warehouse: Warehouse, schema: str, tables: Iterable[str]) -> None:
    """Step 2: the same queries on every layout."""
    tables = list(tables)

    def measure(name: str, condition: str) -> tuple[tuple[Any, ...], dict[str, Any]]:
        statement, result = warehouse.run(
            f"SELECT count(*) AS n, sum(amount) AS total FROM {schema}.{name} WHERE {condition}"
        )
        m = warehouse.metrics(statement)
        assert not m["result_from_cache"], "a cached result says nothing about the layout"
        return tuple(result[0].values()), {
            "Layout": name,
            "Files read": m["read_files_count"],
            "Files skipped": m["pruned_files_count"],
            "MB read": round(m["read_bytes"] / 1e6, 1),
        }

    with ThreadPoolExecutor(5) as pool:
        for title, condition in QUERIES.items():
            found = list(pool.map(measure, tables, [condition] * len(tables)))
            # A layout changes how much is read, never the answer.
            assert len({answer for answer, _ in found}) == 1, f"Different answers: {found}"
            show(f"Query: {title}", [row for _, row in found])


def compare_deletes(warehouse: Warehouse, schema: str) -> None:
    """Step 3: delete 1 row in 10,000, spread over all files, with and without deletion vectors."""
    tables = {f"{schema}.delete_with_dv": "true", f"{schema}.delete_without_dv": "false"}
    # The property is set explicitly: the default for a new table depends on a workspace setting.
    in_parallel(
        warehouse,
        [
            f"""CREATE TABLE {table} TBLPROPERTIES (
                    {SMALL_FILES}, 'delta.enableDeletionVectors' = '{enabled}')
                AS SELECT /*+ REPARTITION(12) */ * FROM {schema}.no_layout
                WHERE payment_id < 5000000"""
            for table, enabled in tables.items()
        ],
    )
    deletes = [f"DELETE FROM {table} WHERE payment_id % 10000 = 7" for table in tables]
    done = zip(tables, in_parallel(warehouse, deletes), strict=True)
    rows = [change(warehouse, table, statement) for table, statement in done]
    # The deleted rows are still in the Parquet files. PURGE rewrites those files without them; the
    # old files stay for time travel until VACUUM. Needed for a real erasure (ADR 0003).
    table = f"{schema}.delete_with_dv"
    statement, _ = warehouse.run(f"REORG TABLE {table} APPLY (PURGE)")
    rows.append(change(warehouse, table, statement))
    show("Delete 500 of 5 million rows, then purge", rows)


def change(warehouse: Warehouse, table: str, statement: str) -> dict[str, Any]:
    """What the last change did to the files, from the history of the table."""
    # DESCRIBE HISTORY has the newest version first.
    last = warehouse.run(f"DESCRIBE HISTORY {table} LIMIT 1")[1][0]
    m = json.loads(last["operationMetrics"])
    return {
        "Table": table.split(".")[-1],
        "Operation": last["operation"],
        "Files removed": m.get("numRemovedFiles"),
        "Files added": m.get("numAddedFiles"),
        "Vectors added": m.get("numDeletionVectorsAdded", 0),
        "Vectors removed": m.get("numDeletionVectorsRemoved", 0),
        "MB written": round(warehouse.metrics(statement)["write_remote_bytes"] / 1e6, 1),
    }


def compare_caches(warehouse: Warehouse, schema: str) -> None:
    """Step 4: the disk cache keeps files, the result cache keeps answers. Timed, so alone."""
    # A table of its own that was not read before, so the first run really comes from storage.
    warehouse.run(f"CREATE TABLE {schema}.cache_test AS SELECT * FROM {schema}.no_layout")
    # `run` changes the text and nothing else. The result cache then finds no earlier answer, but
    # the files are the same. In the SQL editor, SET use_cached_result = false does this.
    sql = (
        "SELECT {run} AS run, entity, sum(amount), count(DISTINCT reference) FROM {t} GROUP BY ALL"
    )
    rows = []
    for title, run in (("First time", 1), ("Same files, other text", 2), ("Exactly the same", 2)):
        statement, _ = warehouse.run(sql.format(run=run, t=f"{schema}.cache_test"))
        m = warehouse.metrics(statement)
        busy = m["task_total_time_ms"]
        rows.append(
            {
                "Run": title,
                "From storage (MB)": round(m["read_remote_bytes"] / 1e6, 1),
                "From disk cache (MB)": round(m["read_cache_bytes"] / 1e6, 1),
                "From result cache": m["result_from_cache"],
                "Photon": f"{m['photon_total_time_ms'] / busy:.0%}" if busy else "-",
                "ms": m["total_time_ms"],
            }
        )
    show("Caches and Photon", rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", default="insurance_dev")
    args = parser.parse_args()
    warehouse, schema = Warehouse(args.warehouse_id), f"{args.catalog}.{SCHEMA}"
    with temporary_schema(warehouse, schema):
        build(warehouse, schema)
        compare_layouts(warehouse, schema, LAYOUTS)
        compare_deletes(warehouse, schema)
        compare_caches(warehouse, schema)


if __name__ == "__main__":
    main()
