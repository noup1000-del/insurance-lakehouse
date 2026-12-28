"""Gold: the status history of every claim, without erased people (ADR 0003, section 8).

Place in the flow: silver -> gold. Reads `silver.claim_status_versions`, the policies in silver and
the erasure requests in `bronze.checked_events`.

Step: one materialized view, `gold.claim_status_history`, takes all versions and leaves out the
policies of people with an erasure request.

Helper module: src/gold/claim_status.py. The list of source tables comes from src/common/domains.py.

Why a materialized view: its result always equals its query on the data of now. So when a request
arrives, the next load also removes the rows that were already here. A streaming table would keep
them, because it handles each source row once and does not look back.

Exam §1: streaming table or materialized view. Exam §6: right to erasure.
"""

from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from common.domains import load_domains
from gold.claim_status import COMMENT, NAME, history_sql, table_schema

# Set by resources/pipelines.yml, which gets them from the bundle variables of the target.
CHECKED = spark.conf.get("insurance.bronze_schema") + ".checked_events"
SILVER = spark.conf.get("insurance.silver_schema")
GOLD = spark.conf.get("insurance.gold_schema")
SOURCES = load_domains(Path(spark.conf.get("insurance.config_path")) / "domains.yml")


# The schema gives the column comments, which users see in Catalog Explorer.
@dp.materialized_view(name=f"{GOLD}.{NAME}", comment=COMMENT, schema=table_schema())
def claim_status_history() -> DataFrame:
    return spark.sql(history_sql(SOURCES, SILVER, CHECKED))
