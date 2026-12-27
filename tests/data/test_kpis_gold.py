"""The metric view and the KPI table must give the same claims ratios (ADR 0006).

Place in the flow: checks facts -> KPIs. The two are written separately, one in YAML and one in SQL,
and both read the facts. So a mistake in one of them shows here as a difference.

Exam §1: integration tests. Exam §9: metric views, additive measures.
"""

import pytest

pytestmark = pytest.mark.data
RATIOS = {
    "claims_ratio": ("incurred", "earned"),
    "paid_ratio": ("paid", "collected"),
}
MEASURES = ("incurred", "earned", "paid", "collected")


@pytest.fixture(scope="session")
def gold(bundle_vars):
    return f"{bundle_vars['catalog']}.{bundle_vars['gold_schema']}"


# Proves that both give the same amounts and ratios for every grouping, also in total. The coarse
# groupings matter most: there, an average of ratios or a repeated row would show.
@pytest.mark.parametrize(
    "fields",
    [
        ("entity", "product", "month"),
        ("entity", "month"),
        ("entity", "year", "quarter"),
        ("entity",),
        ("product",),
        (),
    ],
    ids=lambda fields: " ".join(fields) or "total",
)
def test_metric_view_equals_kpi_table(spark, gold, fields):
    periods = {
        "month": "to_date(CAST(month_key AS STRING), 'yyyyMMdd') AS month",
        "quarter": "quarter(to_date(CAST(month_key AS STRING), 'yyyyMMdd')) AS quarter",
        "year": "month_key DIV 10000 AS year",
    }
    group = [periods.get(field, field) for field in fields]
    amounts = [f"sum({name}_amount) AS {name}" for name in MEASURES]
    # Rounded, because the two divide decimals with a different number of digits.
    ratios = [
        f"round(sum({top}_amount) / nullif(sum({bottom}_amount), 0), 6) AS {name}"
        for name, (top, bottom) in RATIOS.items()
    ]
    # An aggregation without fields gives one row and needs no GROUP BY.
    group_by = "GROUP BY ALL" if fields else ""
    table = spark.sql(
        f"SELECT {', '.join([*group, *amounts, *ratios])} FROM {gold}.kpi_claims_ratio {group_by}"
    )
    measures = [f"MEASURE({name}) AS {name}" for name in MEASURES]
    rounded = [f"round(MEASURE({name}), 6) AS {name}" for name in RATIOS]
    view = spark.sql(
        f"SELECT {', '.join([*fields, *measures, *rounded])} FROM {gold}.mv_claims_ratio {group_by}"
    )

    def rows(frame):
        return sorted(map(tuple, frame.collect()), key=str)

    assert rows(view) == rows(table)
    assert rows(view)


# Prints the ratios of ADR 0006, section 6. The only source for claims ratios in the docs.
def test_figures_for_the_docs(spark, gold):
    rows = spark.sql(f"""
        SELECT entity, product, MEASURE(incurred) AS incurred, MEASURE(earned) AS earned,
            MEASURE(claims_ratio) AS claims_ratio, MEASURE(paid_ratio) AS paid_ratio
        FROM {gold}.mv_claims_ratio WHERE month = DATE'2026-01-01'
        GROUP BY GROUPING SETS ((entity), (entity, product)) ORDER BY 1, 2""").collect()
    assert rows
    for r in rows:
        ratios = [f"{r[n]:.1%}" if r[n] is not None else "-" for n in RATIOS]
        amounts = [round(r[n] / 10**6) for n in ("incurred", "earned")]
        print(r.entity, r.product or "TOTAL", *amounts, *ratios)
