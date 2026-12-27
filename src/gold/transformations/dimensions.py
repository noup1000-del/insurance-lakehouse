"""Gold: the dimensions of the star schema, for all entities together (ADR 0006).

Place in the flow: silver -> gold. Reads the history tables of silver, and the erasure requests in
`bronze.checked_events`.

Steps:
1. The helper module makes a definition and a query per dimension from config/gold.yml.
2. Each becomes a materialized view: `gold.dim_date`, `dim_entity`, `dim_product`,
   `dim_customer` and `dim_policy`.

Helper module: src/gold/dimensions.py. The list of source tables comes from src/common/domains.py.

Why materialized views and not streaming tables: AUTO CDC updates and deletes rows in silver, and a
stream expects a source that only grows. A materialized view always gives the result for the current
rows, so a late change, a repaired row or an erasure reaches gold by itself.

On serverless, Databricks refreshes a materialized view incrementally when it can and when that is
cheaper, and recalculates it otherwise. The result is the same.

Gotcha: until row filters exist, everyone with access to gold sees all entities.

Exam §1: streaming table or materialized view. Exam §9: dimensional model.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from gold.dimensions import Dimension, load_dimensions

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
CHECKED = spark.conf.get("insurance.bronze_schema") + ".checked_events"
SILVER = spark.conf.get("insurance.silver_schema")
GOLD = spark.conf.get("insurance.gold_schema")
CONFIG = Path(spark.conf.get("insurance.config_path"))


def create_dimension(dimension: Dimension) -> None:
    """Define one dimension.

    A function, not a loop body, so that rows() keeps its own dimension: Databricks calls it later,
    when a loop variable would already have its last value.
    """

    @dp.materialized_view(
        name=f"{GOLD}.{dimension.name}",
        comment=dimension.comment,
        # Column types, comments and the primary key. Without a schema, Databricks would take the
        # columns from the query, and there would be no place for the key.
        schema=dimension.schema,
    )
    def rows() -> DataFrame:
        return spark.sql(dimension.sql)


for dimension in load_dimensions(CONFIG, load_domains(CONFIG / "domains.yml"), SILVER, CHECKED):
    create_dimension(dimension)
