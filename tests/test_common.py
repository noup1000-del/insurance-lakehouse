from pathlib import Path

import pytest

from common.domains import load_domains, parse_domains
from common.reconciliation import count_differences
from generator.sources import load_sources

CONFIG = Path(__file__).parent.parent / "config"


def test_domains_match_what_the_generator_delivers():
    delivered = {
        (entity, domain, source.feed)
        for entity, source in load_sources().entities.items()
        for domain in source.tables
    }
    tables = load_domains(CONFIG / "domains.yml")
    assert {(t.entity, t.domain, t.feed) for t in tables} == delivered


def test_unknown_feed_is_rejected():
    with pytest.raises(ValueError, match="life.*stream"):
        parse_domains({"entities": {"life": {"feed": "stream", "domains": ["customers"]}}})


def test_count_differences_finds_missing_duplicated_and_unexpected_files():
    source = {"a": 1, "b": 2, "c": 3}
    assert count_differences(source, dict(source)) == []
    assert count_differences(source, {"a": 1, "b": 4, "x": 5}) == [
        "b: source 2, target 4",
        "c: source 3, target 0",
        "x: source 0, target 5",
    ]
