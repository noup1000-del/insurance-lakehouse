"""Gold: the fact tables of the star schema, for all entities together (ADR 0006).

Place in the flow: silver and the dimensions -> facts -> KPIs. Reads the current tables of silver,
`silver.claim_events`, and the dimensions in the same schema.

Steps:
1. The helper module makes a definition and a query per fact.
2. Each becomes a materialized view: `gold.fact_premium`, `fact_premium_earned` and `fact_claims`.

Helper module: src/gold/facts.py. The list of source tables comes from src/common/domains.py.

Why the current tables and not the history: a fact is what we know now. The history is in the
dimensions, and each fact points to the version that was valid on its own date.

Databricks sees in the queries that the facts read the dimensions, and builds those first. That
matters for the foreign keys too: they can only point to a table that already exists.

Gotcha: until row filters exist, everyone with access to gold sees all entities.

Exam §9: star schema. Exam §1: materialized views.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from gold.facts import Fact, load_facts

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
CHECKED = spark.conf.get("insurance.bronze_schema") + ".checked_events"
SILVER = spark.conf.get("insurance.silver_schema")
GOLD = spark.conf.get("insurance.gold_schema")
CONFIG = Path(spark.conf.get("insurance.config_path"))


def create_fact(fact: Fact) -> None:
    """Define one fact table. A function, so that rows() keeps its own fact (see dimensions.py)."""

    @dp.materialized_view(
        name=f"{GOLD}.{fact.name}",
        comment=fact.comment,
        # Column types, comments, the primary key and the foreign keys to the dimensions.
        schema=fact.schema(GOLD),
    )
    def rows() -> DataFrame:
        return spark.sql(fact.sql)


for fact in load_facts(CONFIG, load_domains(CONFIG / "domains.yml"), SILVER, GOLD, CHECKED):
    create_fact(fact)
