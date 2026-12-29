"""A small copy of gold: a dimension, and a fact with a foreign key to it (ADR 0010).

Place in the flow: none, a throwaway test. The fact keeps loss_code, which our real gold leaves out:
here it shows whether a refresh stores the real value or a masked one.

Exam §1: materialized views. Exam §9: star schema.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame


@dp.materialized_view(schema="entity STRING NOT NULL, CONSTRAINT dim_pk PRIMARY KEY (entity)")
def dim_entity() -> DataFrame:
    return spark.sql("SELECT DISTINCT entity FROM claim_events WHERE entity IS NOT NULL")


@dp.materialized_view(
    schema="""entity STRING NOT NULL, claim_id STRING NOT NULL, loss_code STRING, status STRING,
        CONSTRAINT fact_pk PRIMARY KEY (entity, claim_id),
        CONSTRAINT fact_dim FOREIGN KEY (entity) REFERENCES dim_entity (entity)"""
)
def fact_claims() -> DataFrame:
    return spark.sql("""
        SELECT 'life' AS entity, claim_id, loss_code, status FROM life_claims_history
        WHERE __END_AT IS NULL
        UNION ALL
        SELECT 'general', claim_id, loss_code, status FROM general_claims""")
