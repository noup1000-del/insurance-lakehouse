"""Unit tests for the KPI table and the metric view of the claims ratio (ADR 0006).

Place in the flow: none, they run without Databricks. The values are checked in
tests/data/test_kpis_gold.py.
"""

from pathlib import Path

import pytest
import yaml

from gold.deploy_views import fill, view_statement
from gold.kpis import AMOUNTS, COLUMNS, kpi_schema, kpi_sql, load_first_month

ROOT = Path(__file__).parent.parent
METRIC_VIEW = ROOT / "src" / "gold" / "metric_views" / "mv_claims_ratio.yml"
FIRST_MONTH = load_first_month(ROOT / "config")


@pytest.fixture
# The definition with its names filled in, as the job sends it to Databricks.
def metric_view():
    values = {"catalog": "c", "gold_schema": "g", "start_date": str(FIRST_MONTH)}
    return yaml.safe_load(fill(METRIC_VIEW.read_text(encoding="utf-8"), values))


# Proves that the table stores no ratio. A stored ratio cannot be added up to another grouping.
def test_kpi_table_has_only_sums():
    assert {c.name for c in COLUMNS if c.type.startswith("DECIMAL")} == set(AMOUNTS)
    assert not [c.name for c in COLUMNS if "ratio" in c.name]


# Proves that the grain is declared: one row per entity, product and month.
def test_kpi_table_declares_its_grain():
    assert "PRIMARY KEY (entity_key, product_key, month_key)" in kpi_schema("gold")


# Proves that both use the first month of config/gold.yml, each in its own notation.
def test_both_start_in_the_first_month_of_the_config(metric_view):
    assert f"month_key >= {FIRST_MONTH:%Y%m%d}" in kpi_sql("gold", FIRST_MONTH)
    assert metric_view["filter"] == f"dim_date.date >= DATE'{FIRST_MONTH}'"


# Proves that a misspelled name stops the deployment.
def test_unknown_placeholder_is_rejected():
    with pytest.raises(KeyError, match="catalogue"):
        fill("{{catalogue}}.gold", {"catalog": "c"})


# Proves that an existing view is altered. A replaced view loses its grants and tags.
def test_existing_view_keeps_its_grants():
    assert view_statement("v", "x", exists=False).startswith("CREATE VIEW v WITH METRICS")
    assert view_statement("v", "x", exists=True).startswith("ALTER VIEW v AS")


# Proves that every ratio divides two measures, so it is calculated after the sums, and that a month
# without premium gives an empty ratio instead of an error.
def test_ratios_divide_the_sums(metric_view):
    measures = {m["name"]: m["expr"] for m in metric_view["measures"]}
    assert measures["claims_ratio"] == "MEASURE(incurred) / NULLIF(MEASURE(earned), 0)"
    assert measures["paid_ratio"] == "MEASURE(paid) / NULLIF(MEASURE(collected), 0)"


# Proves that the metric view reads the facts, and not the KPI table. Otherwise the data test that
# compares the two would compare the table with itself.
def test_metric_view_reads_the_facts(metric_view):
    assert "fact_claims" in metric_view["source"]
    assert "kpi_" not in str(metric_view)
