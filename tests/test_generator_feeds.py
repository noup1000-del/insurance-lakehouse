"""Unit tests for generator/feeds.py: the files must tell the same story as the simulation.

Place in the flow: none, they run without Databricks. They read the rendered files back, as bronze
will do. Tests for the other feed type are skipped: Life has no CDC, the others have no snapshots.
"""

import csv
import io
import json
from dataclasses import replace

import pytest
import yaml

from generator.config import load_config
from generator.feeds import EVENT_TYPES, build_files, render, write_file
from generator.simulation import simulate
from generator.sources import DEFAULT_PATH, load_sources, parse_sources

BASE = load_config()
CONFIG = replace(
    BASE,
    days=30,
    population=replace(BASE.population, customers=150),
    daily=replace(
        BASE.daily, customer_inactive_rate=0.003, policy_cancel_rate=0.003, claim_rate=0.01
    ),
    payments=replace(BASE.payments, default_rate=0.2),
)
SOURCES = load_sources()
DOMAINS = ("customers", "policies", "claims", "payments")


@pytest.fixture(scope="module", params=list(CONFIG.entities))
def entity(request):
    return request.param


@pytest.fixture(scope="module")
def days(entity):
    """Per day: the simulated day and its files as {domain: parsed rows}."""
    result = []
    for day in simulate(CONFIG, entity):
        parsed = {}
        for file in build_files(day, entity, SOURCES):
            text = render(file).decode("utf-8")
            if file.path.endswith(".csv"):
                rows = list(csv.DictReader(io.StringIO(text)))
            else:
                rows = [json.loads(line) for line in text.splitlines()]
            parsed.setdefault(file.path.split("/")[1], []).extend(rows)
        result.append((day, parsed))
    return result


# Proves that no product fills a field that its source system does not send.
def test_config_covers_the_same_entities_and_their_attributes():
    assert set(SOURCES.entities) == set(CONFIG.entities)
    for entity, products in CONFIG.entities.items():
        mapped = set(SOURCES.entities[entity].tables["policies"].fields.values())
        assert all(set(product.attributes) <= mapped for product in products)


# Proves that a snapshot is complete every day. A missing row would mean a delete.
def test_snapshot_has_every_current_row_every_day(entity, days):
    if SOURCES.entities[entity].feed != "snapshot":
        pytest.skip("cdc entity")
    for day, files in days:
        for domain in DOMAINS:
            key = SOURCES.entities[entity].tables[domain].key
            assert [row[key] for row in files[domain]] == list(day.tables[domain])
            assert {row["snapshot_date"] for row in files[domain]} == {str(day.date)}


# Proves that the CDC files alone are enough to rebuild the final state, and that a delete holds
# only the key. This is what AUTO CDC does in silver.
def test_replaying_the_cdc_files_gives_the_final_state(entity, days):
    source = SOURCES.entities[entity]
    if source.feed != "cdc":
        pytest.skip("snapshot entity")
    for domain in DOMAINS:
        table, state = source.tables[domain], {}
        for _, files in days:
            for row in sorted(files.get(domain, []), key=lambda r: r["sequence_ts"]):
                key = row["data"][table.key]
                if row["op"] == "D":
                    assert row["data"] == {table.key: key}
                    del state[key]
                else:
                    state[key] = row["data"]
        final = days[-1][0].tables[domain]
        assert set(state) == set(final)
        amount = {"policies": "price", "payments": "amount", "claims": "claimed_amount"}
        if field := amount.get(domain):
            name = next(s for s, f in table.fields.items() if f == field)
            assert sum(r[name] for r in state.values()) == sum(
                getattr(r, field) for r in final.values()
            )


# Proves that there is one event per claim change, each with its own ID.
def test_claim_events_match_the_claim_changes(days):
    events = [event for _, files in days for event in files.get("claim_events", [])]
    changes = [c for day, _ in days for c in day.changes if c.domain == "claims" and c.op != "D"]
    assert len({event["event_id"] for event in events}) == len(events) == len(changes)
    assert [(e["claim"]["claim_id"], e["event_type"]) for e in events] == [
        (c.record.id, EVENT_TYPES[c.record.status]) for c in changes
    ]


# Proves that every erasure reaches its own feed on the right day.
def test_erasure_requests_have_their_own_feed(days):
    for day, files in days:
        requests = [row["customer_id"] for row in files.get("erasure_requests", [])]
        assert requests == [erasure.customer_id for erasure in day.erasures]


# Proves that a rerun gives byte-identical files, so an upload can be repeated.
def test_writing_twice_gives_identical_files(tmp_path, entity):
    day = next(simulate(CONFIG, entity))
    files = list(build_files(day, entity, SOURCES))
    first = {write_file(tmp_path, f.path, render(f)): render(f) for f in files}
    for file in build_files(next(simulate(CONFIG, entity)), entity, SOURCES):
        write_file(tmp_path, file.path, render(file))
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == first


# Proves that a mapping to a field that does not exist is refused.
def test_unknown_model_field_is_rejected():
    raw = yaml.safe_load(DEFAULT_PATH.read_text(encoding="utf-8"))
    raw["entities"]["life"]["tables"]["customers"]["fields"]["shoe"] = "shoe_size"
    with pytest.raises(ValueError, match=r"life\.customers.*shoe_size"):
        parse_sources(raw)
