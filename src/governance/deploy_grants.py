"""Give each group its tables in silver. Run by the job deploy_views (ADR 0009, decision 8).

Place in the flow: silver -> tags -> masks and row filters -> this script -> readers. The bundle can
only give rights on a schema: the tables belong to the pipeline and are not in the bundle.

Steps:
1. Work out from config/governance.yml which group may read which table.
2. Read the rights that exist now.
3. Take away what is too much, and give what is missing.

It runs after the masks, so nobody can read a table before its personal data is hidden. Safe to run
again: without differences it does nothing. A table that is dropped and made again has lost its
rights, so run it again then. Until that moment, readers get an error and no data.

Exam §6: least privilege. Exam §8: deployment.
"""

import argparse
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Give each group its tables in silver.")
    # All values come from resources/views.yml, which gets them from the bundle variables.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    for name in ("--catalog", "--silver-schema", "--group-prefix"):
        parser.add_argument(name, required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for the pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from governance.classification import load_governance
    from governance.grants import grant_statements, grants_sql, silver_readers_of

    config = args.root / "config"
    sources = load_domains(config / "domains.yml")
    readers = silver_readers_of(load_governance(config, sources), [s.entity for s in sources])
    wanted = {(f"{args.group_prefix}_{group}", table) for table, group in readers.items()}

    spark = SparkSession.builder.getOrCreate()
    rows = spark.sql(grants_sql(args.catalog, args.silver_schema, args.group_prefix)).collect()
    actual = {(row.grantee, row.table_name) for row in rows}
    statements = grant_statements(f"{args.catalog}.{args.silver_schema}", wanted, actual)
    # One statement per table. They mostly wait, so eight at a time is faster. pool.map returns the
    # results in order, and raises the first error here, which makes the task fail.
    with ThreadPoolExecutor(8) as pool:
        for statement, _ in zip(statements, pool.map(spark.sql, statements), strict=True):
            print(statement)
    print(f"{len(wanted)} tables with a reader, {len(statements)} rights changed")


if __name__ == "__main__":
    main()
