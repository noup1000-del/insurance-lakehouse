"""Compare Iceberg with Delta: layout, deletes, and Delta that is readable as Iceberg (exam §9).

Place in the flow: none. Like run_exercise.py, it makes 20 million invented payments in a schema of
its own, and drops that schema at the end. Run it from the root of the project:

    python exercises/table-layout/run_iceberg.py --warehouse-id <id>

Steps:
1. Copy the payments into Iceberg v2, Iceberg v3 and Delta tables with the same clustering keys, and
   run the same three queries on each. Report the files that were read and skipped.
2. Delete a few rows from each kind of table. Are files rewritten, or are deletion vectors used?
3. Make a Delta table with deletion vectors readable as Iceberg ("UniForm"). Then add rows, and
   measure when the Iceberg metadata has them.
4. Drop the schema.

What it cannot show: another engine that reads the tables. Free Edition keeps them in default
storage, which external Iceberg clients cannot read. Results and choices: iceberg.md in this folder.

Exam §9: table layouts for Delta and Iceberg. Exam §5: liquid clustering, deletion vectors.
"""

import argparse
import time

from run_exercise import (
    SMALL_FILES,
    Warehouse,
    change,
    compare_layouts,
    in_parallel,
    make_payments,
    show,
    show_files,
    temporary_schema,
)

SCHEMA = "exercise_iceberg"
KEYS = "(entity, paid_on, policy_id)"

# On Iceberg v2, CLUSTER BY is refused until both of these are off: v2 has neither feature on
# Databricks. PARTITIONED BY switches them off by itself. The properties say delta., also for an
# Iceberg table: Databricks keeps a Delta log for it too.
V2_CLUSTERING = "'delta.enableDeletionVectors' = 'false', 'delta.enableRowTracking' = 'false'"

# Per table: the format and layout, and extra properties.
# - PARTITIONED BY on Iceberg makes no folders. Databricks uses the columns as clustering keys, and
#   other engines see them as Iceberg partitions. Only plain columns: years(paid_on) is refused.
#   Gotcha: the keys then work in order, first entity, then paid_on. The table gets the property
#   iceberg.liquid.hierarchicalClusteringColumns. CLUSTER BY weighs all keys together.
# - format-version 3 adds deletion vectors, row tracking and VARIANT. There is no way back to 2.
TABLES = {
    "iceberg_v2_partitioned": (f"USING ICEBERG PARTITIONED BY {KEYS}", ""),
    "iceberg_v2_cluster": (f"USING ICEBERG CLUSTER BY {KEYS}", V2_CLUSTERING),
    "iceberg_v3_cluster": (f"USING ICEBERG CLUSTER BY {KEYS}", "'format-version' = '3'"),
    "delta_cluster": (f"USING DELTA CLUSTER BY {KEYS}", ""),
}

# What makes a Delta table readable as Iceberg. Column mapping gives each column a fixed ID, which
# Iceberg needs. IcebergCompatV2 makes Delta refuse everything that Iceberg v2 cannot express.
UNIFORM = """'delta.columnMapping.mode' = 'name', 'delta.enableIcebergCompatV2' = 'true',
    'delta.universalFormat.enabledFormats' = 'iceberg'"""


def build(warehouse: Warehouse, schema: str) -> None:
    """Step 1: the same rows and keys in every format."""
    make_payments(warehouse, schema)
    statements = []
    for name, (clause, extra) in TABLES.items():
        properties = ", ".join(filter(None, [SMALL_FILES, extra]))
        statements.append(
            f"CREATE TABLE {schema}.{name} {clause} TBLPROPERTIES ({properties})"
            f" AS SELECT * FROM {schema}.no_layout"
        )
    in_parallel(warehouse, statements)
    # A write below about 1 GB is not clustered by itself, in either format.
    in_parallel(warehouse, [f"OPTIMIZE {schema}.{name} FULL" for name in TABLES])
    show_files(warehouse, schema, TABLES)


def compare_deletes(warehouse: Warehouse, schema: str) -> None:
    """Step 2: delete 1 row in 10,000, spread over all files."""
    formats = {
        "delete_iceberg_v2": ("ICEBERG", ""),
        "delete_iceberg_v3": ("ICEBERG", ", 'format-version' = '3'"),
        "delete_delta": ("DELTA", ", 'delta.enableDeletionVectors' = 'true'"),
    }
    in_parallel(
        warehouse,
        [
            f"""CREATE TABLE {schema}.{name} USING {kind} TBLPROPERTIES ({SMALL_FILES}{extra})
                AS SELECT /*+ REPARTITION(12) */ * FROM {schema}.no_layout
                WHERE payment_id < 5000000"""
            for name, (kind, extra) in formats.items()
        ],
    )
    tables = [f"{schema}.{name}" for name in formats]
    deletes = [f"DELETE FROM {table} WHERE payment_id % 10000 = 7" for table in tables]
    done = zip(tables, in_parallel(warehouse, deletes), strict=True)
    show("Delete 500 of 5 million rows", [change(warehouse, t, statement) for t, statement in done])


def versions(warehouse: Warehouse, table: str) -> tuple[int, int]:
    """The newest version of a Delta table, and the newest one that has Iceberg metadata."""
    newest = int(warehouse.run(f"DESCRIBE HISTORY {table} LIMIT 1")[1][0]["version"])
    details = warehouse.run(f"DESCRIBE EXTENDED {table}")[1]
    found = [row["data_type"] for row in details if row["col_name"] == "Converted delta version"]
    return newest, int(found[0]) if found else -1


def enable_iceberg_reads(warehouse: Warehouse, schema: str) -> None:
    """Step 3: Delta stays the format, and Databricks writes Iceberg metadata next to it."""
    # delete_delta has deletion vectors now. Iceberg v2 cannot express those, so this must fail.
    table = f"{schema}.delete_delta"
    try:
        warehouse.run(f"ALTER TABLE {table} SET TBLPROPERTIES ({UNIFORM})")
        raise AssertionError("Expected an error: the table has deletion vectors")
    except RuntimeError as error:
        assert "DELETION_VECTORS_SHOULD_BE_DISABLED" in str(error), error
        print("\nWith deletion vectors, IcebergCompatV2 is refused, as expected")
    # So: no new vectors, rewrite the files that have one, and only then the properties. There is
    # one statement for this, REORG ... APPLY (UPGRADE UNIFORM (ICEBERG_COMPAT_VERSION = 2)), but on
    # 2026-12-28 it failed on this table with DELETION_VECTORS_NOT_PURGED.
    warehouse.run(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')"
    )
    warehouse.run(f"REORG TABLE {table} APPLY (PURGE)")
    warehouse.run(f"ALTER TABLE {table} SET TBLPROPERTIES ({UNIFORM})")
    detail = warehouse.run(f"DESCRIBE DETAIL {table}")[1][0]
    # The format stays delta: for Databricks nothing changes, only other engines see Iceberg.
    print(f"After the purge it works. Format: {detail['format']}")

    # The metadata is made after the commit, so a reader of Iceberg can be behind. Measure how long.
    rows = []
    for attempt in range(1, 4):
        warehouse.run(f"INSERT INTO {table} SELECT * FROM {schema}.no_layout LIMIT 100000")
        started = time.monotonic()
        newest, converted = versions(warehouse, table)
        while converted < newest and time.monotonic() - started < 60:
            time.sleep(1)
            newest, converted = versions(warehouse, table)
        rows.append(
            {
                "Insert": attempt,
                "Delta version": newest,
                "Iceberg metadata of version": converted,
                "Seconds until seen": round(time.monotonic() - started, 1),
            }
        )
    show("Iceberg metadata after an insert", rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", default="insurance_dev")
    args = parser.parse_args()
    warehouse, schema = Warehouse(args.warehouse_id), f"{args.catalog}.{SCHEMA}"
    with temporary_schema(warehouse, schema):
        build(warehouse, schema)
        compare_layouts(warehouse, schema, TABLES)
        compare_deletes(warehouse, schema)
        enable_iceberg_reads(warehouse, schema)


if __name__ == "__main__":
    main()
