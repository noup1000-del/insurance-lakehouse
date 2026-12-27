"""Gold: the KPI table with the sums behind the claims ratio (ADR 0006).

Place in the flow: facts and dimensions -> KPIs. Reads the three facts, dim_entity and dim_product.

Steps:
1. The helper module makes the definition and the query, with the first month of config/gold.yml.
2. It becomes the materialized view `gold.kpi_claims_ratio`: one row per entity, product and month.

Helper module: src/gold/kpis.py.

Why a materialized view next to the metric view: this one stores its result, so a tool that does
not know metric views can read it quickly. The metric view stores only definitions, and has the
ratios.

Exam §1: materialized views. Exam §9: aggregated tables.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from gold.kpis import COMMENT, NAME, kpi_schema, kpi_sql, load_first_month

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
GOLD = spark.conf.get("insurance.gold_schema")
FIRST_MONTH = load_first_month(Path(spark.conf.get("insurance.config_path")))


@dp.materialized_view(name=f"{GOLD}.{NAME}", comment=COMMENT, schema=kpi_schema(GOLD))
def claims_ratio_sums() -> DataFrame:
    return spark.sql(kpi_sql(GOLD, FIRST_MONTH))
