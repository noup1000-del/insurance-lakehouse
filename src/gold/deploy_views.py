"""Create or change the metric views of gold. Run by the job deploy_views (ADR 0006).

Place in the flow: facts and dimensions -> metric views. A metric view stores only a definition, so
this runs after a deployment and not after every load.

Steps, for every file in src/gold/metric_views/:
1. Fill in the names of the environment, and the start date from config/gold.yml.
2. Create the view if it does not exist yet. Otherwise change it with ALTER VIEW.

Why not simply CREATE OR REPLACE VIEW: it removes the grants and tags of the view and its columns.
After each deployment, users would lose their access, and a tag for a column mask would be gone. We
tested that on 2026-12-27. For normal views, COPY * keeps them, but metric views do not accept it.

Gotcha: the facts and dimensions must exist. In a new environment, load the data first.

Exam §7: grants and tags on views. Exam §9: metric views.
"""

import argparse
import re
import sys
from pathlib import Path


def fill(text: str, values: dict[str, str]) -> str:
    """Replace every {{name}}. An unknown name raises an error, or it would end up in the view."""
    return re.sub(r"\{\{(\w+)\}\}", lambda match: values[match[1]], text)


def view_statement(name: str, definition: str, exists: bool) -> str:
    """The SQL for one metric view. $$ marks the start and end of the YAML text."""
    if exists:
        return f"ALTER VIEW {name} AS $$\n{definition}\n$$"
    return f"CREATE VIEW {name} WITH METRICS LANGUAGE YAML AS $$\n{definition}\n$$"


def main() -> None:
    parser = argparse.ArgumentParser(description="Create or change the metric views of gold.")
    # All values come from resources/views.yml, which gets them from the bundle variables.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for the pipeline. So that must
    # happen before the import of our own module. Spark is imported here too, so that the unit tests
    # can use the functions above without it.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from gold.kpis import load_first_month

    spark = SparkSession.builder.getOrCreate()
    values = {
        "catalog": args.catalog,
        "gold_schema": args.gold_schema,
        "start_date": str(load_first_month(args.root / "config")),
    }
    for path in sorted((args.root / "src" / "gold" / "metric_views").glob("*.yml")):
        name = f"{args.catalog}.{args.gold_schema}.{path.stem}"
        exists = spark.catalog.tableExists(name)
        spark.sql(view_statement(name, fill(path.read_text(encoding="utf-8"), values), exists))
        print(f"{'changed' if exists else 'created'} {name}")


if __name__ == "__main__":
    main()
