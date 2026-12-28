"""Put the tags of config/governance.yml on the columns. Run by the job deploy_views (ADR 0009).

Place in the flow: silver and gold -> tags -> masks and row filters (planned). The bundle has no
resource for a tag on a column, and the pipeline creates the tables, so a job does it afterwards.

Steps:
1. Read all columns of silver and gold, and compare them with the config.
2. Stop when a column has no class. Nothing is tagged then: first decide what the column is.
3. Set the tags that are missing or wrong, and remove those that should not be there.

Safe to run again: without differences it does nothing. Tags survive a load and a full refresh
(tested, ADR 0009). A new table or column needs a new run: until then it has no tag.

Gotcha: the governed tags must exist (scripts/setup_access.py). Otherwise SET TAG makes a normal tag
with that name, which no policy looks at.

Exam §6: ABAC. Exam §7: governed tags.
"""

import argparse
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Put the tags of governance.yml on the columns.")
    # All values come from resources/views.yml, which gets them from the bundle variables.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    for name in ("--catalog", "--silver-schema", "--gold-schema"):
        parser.add_argument(name, required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for the pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from governance import classification as c

    config = args.root / "config"
    governance = c.load_governance(config, load_domains(config / "domains.yml"))
    schemas = {"silver": args.silver_schema, "gold": args.gold_schema}
    spark = SparkSession.builder.getOrCreate()

    columns = [c.Column(*row) for row in spark.sql(c.columns_sql(args.catalog, schemas)).collect()]
    if found := c.problems(governance, columns):
        # An exception, because only that makes the task fail.
        raise RuntimeError("config/governance.yml is not complete: " + "; ".join(found))
    rows = spark.sql(c.tags_sql(args.catalog, schemas, governance.tags)).collect()
    actual = {tuple(row)[:4]: row.tag_value for row in rows}
    full_names = {layer: f"{args.catalog}.{schema}" for layer, schema in schemas.items()}
    statements = c.tag_statements(c.wanted_tags(governance, columns), actual, full_names)
    # One statement per column is the only way. They mostly wait, so eight at a time is faster.
    with ThreadPoolExecutor(8) as pool:
        for statement, _ in zip(statements, pool.map(spark.sql, statements), strict=True):
            print(statement)
    print(f"{len(columns)} columns classified, {len(statements)} tags changed")


if __name__ == "__main__":
    main()
