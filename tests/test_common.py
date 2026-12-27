"""Unit tests for the shared list of source tables, and for the row count comparison of the tests.

Place in the flow: none, they run without Databricks. See ADR 0002.
"""

from pathlib import Path

import pytest
import yaml
from reconciliation import count_differences

from common.domains import load_domains, parse_domains
from generator.sources import load_sources

CONFIG = Path(__file__).parent.parent / "config"


# Proves that the pipeline's config and the generator agree on tables, feeds and keys. The two files
# are written separately, so a mistake in one of them shows here.
def test_domains_match_what_the_generator_delivers():
    delivered = {
        (entity, domain, source.feed, table.key)
        for entity, source in load_sources().entities.items()
        for domain, table in source.tables.items()
    }
    tables = load_domains(CONFIG / "domains.yml")
    assert {(t.entity, t.domain, t.feed, t.key) for t in tables if t.feed != "event"} == delivered


# Proves that the pipeline loads every layer. A glob cannot have a wildcard for the layer, so each
# one has its own line. A forgotten line gives no error: the tables would just stop refreshing.
def test_pipeline_loads_every_layer():
    root = CONFIG.parent
    settings = yaml.safe_load((root / "resources" / "pipelines.yml").read_text())
    libraries = settings["resources"]["pipelines"]["insurance_lakehouse"]["libraries"]
    folders = {path.relative_to(root) for path in root.glob("src/*/transformations")}
    assert folders
    assert {library["glob"]["include"] for library in libraries} == {
        f"../{folder}/**" for folder in folders
    }


# Proves that a typing error in the config stops the pipeline instead of skipping an entity
# silently.
def test_unknown_feed_is_rejected():
    with pytest.raises(ValueError, match="life.*stream"):
        parse_domains({"entities": {"life": {"feed": "stream", "domains": {}}}, "events": {}})


# Proves that the comparison finds all three problems: missing, loaded twice, and unexpected.
def test_count_differences_finds_missing_duplicated_and_unexpected_files():
    source = {"a": 1, "b": 2, "c": 3}
    assert count_differences(source, dict(source)) == []
    assert count_differences(source, {"a": 1, "b": 4, "x": 5}) == [
        "b: source 2, target 4",
        "c: source 3, target 0",
        "x: source 0, target 5",
    ]
