"""Make the SQL of the KPI table kpi_claims_ratio (ADR 0006).

Place in the flow: facts and dimensions -> KPIs. transformations/kpis.py runs what is made here.
Everything here is config in, SQL text out, so it can be tested without Spark.

Steps:
1. Sum each fact per entity, product and month, with the date that belongs to the amount.
2. Put the sums below each other and add them up, so that a month with claims but no premium stays.
3. Add the names of the entity and product.

It stores only sums, never a ratio. Sums can be added again for any grouping; ratios cannot. The
average of 20% and 70% is only right if both products have the same premium.

The metric view mv_claims_ratio gives the ratios. It reads the facts itself, and not this table, so
the two are independent and a data test can compare them.

Exam §9: additive and non-additive measures.
"""

from datetime import date
from pathlib import Path

import yaml

from gold.dimensions import Column

KEYS = {
    "entity_key": ("dim_entity", "entity_key"),
    "product_key": ("dim_product", "product_key"),
    "month_key": ("dim_date", "date_key"),
}
AMOUNTS = ("incurred_amount", "earned_amount", "paid_amount", "collected_amount")
COLUMNS = [
    Column("entity_key", "BIGINT", "Key of dim_entity"),
    Column("product_key", "BIGINT", "Key of dim_product. -1 = unknown"),
    Column("month_key", "INT", "First day of the month, key of dim_date"),
    Column("entity", "STRING", "Legal entity"),
    Column("product", "STRING", "Product. Unknown = the policy is in quarantine"),
    Column("incurred_amount", "DECIMAL(28,2)", "Claims by month of loss. No IBNR"),
    Column("earned_amount", "DECIMAL(28,2)", "Premium for the days covered in the month"),
    Column("paid_amount", "DECIMAL(28,2)", "Claims by month of payout"),
    Column("collected_amount", "DECIMAL(28,2)", "Premium by month of payment"),
]
NAME = "kpi_claims_ratio"
COMMENT = "Sums for the claims ratio per entity, product and month. Ratios are in mv_claims_ratio"


def load_first_month(folder: Path) -> date:
    """The first month with earned premium. The KPI table and the metric view both start there.

    Claims and payments are older. Without the same start, a total over all months would have claims
    without their premium.
    """
    raw = yaml.safe_load((folder / "gold.yml").read_text(encoding="utf-8"))
    return raw["earned_premium"]["first_month"]


def kpi_schema(gold: str) -> str:
    """Columns with an informational primary key (the grain) and foreign keys. See Fact.schema()."""
    lines = [
        f"{c.name} {c.type}{' NOT NULL' if c.name in KEYS else ''} COMMENT '{c.comment}'"
        for c in COLUMNS
    ]
    lines.append(f"CONSTRAINT {NAME}_pk PRIMARY KEY ({', '.join(KEYS)})")
    lines += [
        f"CONSTRAINT {NAME}_{column}_fk FOREIGN KEY ({column}) REFERENCES {gold}.{table} ({key})"
        for column, (table, key) in KEYS.items()
    ]
    return ", ".join(lines)


def _sums(gold: str, fact: str, date_key: str, amount: str) -> str:
    """One amount per entity, product and month. The other amounts are 0.

    The month is calculated on the key: 20260117 DIV 100 * 100 + 1 = 20260101. An unknown date (-1)
    becomes a low number, which the filter on the first month leaves out.
    """
    amounts = ", ".join(
        f"sum({name}) AS {name}" if name == amount else f"0 AS {name}" for name in AMOUNTS
    )
    return f"""
        SELECT entity_key, product_key, {date_key} DIV 100 * 100 + 1 AS month_key, {amounts}
        FROM {gold}.{fact} GROUP BY ALL"""


def kpi_sql(gold: str, first_month: date) -> str:
    """The query of the table. UNION ALL and not a join of the facts, which would repeat amounts."""
    parts = " UNION ALL ".join(
        _sums(gold, *part)
        for part in (
            ("fact_claims", "loss_date_key", "incurred_amount"),
            ("fact_premium_earned", "month_key", "earned_amount"),
            ("fact_claims", "paid_date_key", "paid_amount"),
            ("fact_premium", "paid_date_key", "collected_amount"),
        )
    )
    totals = ", ".join(f"sum({name}) AS {name}" for name in AMOUNTS)
    columns = ", ".join(f"CAST({c.name} AS {c.type}) AS {c.name}" for c in COLUMNS)
    return f"""
        SELECT {columns}
        FROM (SELECT entity_key, product_key, month_key, {totals} FROM ({parts})
              WHERE month_key >= {first_month:%Y%m%d} GROUP BY ALL)
        JOIN (SELECT entity_key, entity FROM {gold}.dim_entity) USING (entity_key)
        JOIN (SELECT product_key, product FROM {gold}.dim_product) USING (product_key)"""
