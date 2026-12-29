"""Unit tests for the shared list of source tables, and for the row count comparison of the tests.

Place in the flow: none, they run without Databricks. See ADR 0002.
"""

import re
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


PIPELINES = yaml.safe_load((CONFIG.parent / "resources" / "pipelines.yml").read_text())[
    "resources"
]["pipelines"]


def folders_of(pipeline):
    return [item["glob"]["include"] for item in PIPELINES[pipeline]["libraries"]]


# Proves that every layer is in exactly one pipeline. A forgotten folder gives no error: its tables
# would just stop refreshing. A folder in two pipelines fails only when the second one runs.
def test_every_layer_is_in_one_pipeline():
    root = CONFIG.parent
    folders = sorted(f"../{f.relative_to(root)}/**" for f in root.glob("src/*/transformations"))
    assert folders
    assert sorted(f for pipeline in PIPELINES for f in folders_of(pipeline)) == folders


# Proves that each pipeline has exactly the settings that its files read. A missing one fails only
# in Databricks, when the pipeline starts. In SQL it is written as ${insurance.name}.
@pytest.mark.parametrize("pipeline", PIPELINES)
def test_a_pipeline_has_the_settings_that_its_files_read(pipeline):
    paths = [CONFIG.parent / f[3:].removesuffix("/**") for f in folders_of(pipeline)]
    text = "".join(p.read_text() for folder in paths for p in folder.iterdir() if p.is_file())
    read = set(re.findall(r"""conf\.get\("(insurance\.\w+)|\$\{(insurance\.\w+)\}""", text))
    settings = {name for name in PIPELINES[pipeline]["configuration"] if "insurance." in name}
    assert settings == {python or sql for python, sql in read}


# Proves that no pipeline takes its tables with it when the bundle deletes it, and that bronze keeps
# the key of the old pipeline for all layers. Another key would delete that pipeline (ADR 0010).
def test_a_deleted_pipeline_leaves_its_tables():
    assert "../src/bronze/transformations/**" in folders_of("insurance_lakehouse")
    assert all(p["cascade_on_destroy"] is False for p in PIPELINES.values())


# Proves that every event log is a table in bronze, where only the owner can read. It follows the
# default schema of the pipeline. In gold, the groups would inherit SELECT on it (ADR 0010).
def test_event_logs_stay_in_bronze():
    assert {p["schema"] for p in PIPELINES.values()} == {"${resources.schemas.bronze.name}"}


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
