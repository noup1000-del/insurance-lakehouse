"""Unit tests for generator/faults.py: the manifest must be exact.

Place in the flow: none, they run without Databricks. The data tests trust the manifest completely,
so it is tested here first. The rates are high, so that a short run contains every fault.
"""

import csv
import io
import json
from collections import Counter
from dataclasses import replace

import pytest
import yaml

from generator.config import load_config
from generator.faults import (
    DEFAULT_PATH,
    FaultInjector,
    load_faults,
    parse_faults,
    render_with_faults,
)
from generator.feeds import build_files
from generator.simulation import simulate
from generator.sources import load_sources

BASE = load_config()
CONFIG = replace(
    BASE,
    population=replace(BASE.population, customers=200),
    daily=replace(BASE.daily, claim_rate=0.01, customer_update_rate=0.05),
)
SOURCES = load_sources()
# High rates, so that every fault happens in a short run.
FAULTS = replace(
    load_faults(),
    rates={
        "snapshot": dict.fromkeys(("duplicate", "null_key", "invalid_code", "invalid_utf8"), 0.01),
        "cdc": dict.fromkeys(("duplicate", "late", "null_key", "invalid_code"), 0.05),
        "events": dict.fromkeys(("duplicate", "unknown_event"), 0.1),
    },
)


# Runs the whole generator in memory, with faults.
def run(entity, faults=FAULTS):
    """All files as {path: (feed, domain, bytes)}, plus the manifest."""
    injector = FaultInjector(faults, CONFIG, SOURCES, entity)
    files = {}
    for day in simulate(CONFIG, entity):
        for file in injector.inject(day, build_files(day, entity, SOURCES)):
            assert file.path not in files
            files[file.path] = (file.feed, file.domain, render_with_faults(file))
    return files, injector.manifest


def parse(path, content):
    text = content.decode("utf-8", errors="replace")
    if path.endswith(".csv"):
        return list(csv.DictReader(io.StringIO(text)))
    return [json.loads(line) for line in text.splitlines()]


def ingest_date(path):
    return path.split("ingest_date=")[1][:10]


@pytest.fixture(scope="module", params=list(CONFIG.entities))
def entity(request):
    return request.param


@pytest.fixture(scope="module")
def result(entity):
    return run(entity)


@pytest.fixture(scope="module")
def clean(entity):
    return {
        file.path: file
        for day in simulate(CONFIG, entity)
        for file in build_files(day, entity, SOURCES)
    }


# Proves that the faults are repeatable too, so the manifest fits files that were uploaded earlier.
def test_same_seed_gives_the_same_faults(entity, result):
    assert run(entity) == result


# Proves that the manifest lists exactly what is wrong in the files, by counting it a second way.
def test_manifest_matches_what_is_in_the_files(entity, result):
    files, manifest = result
    found = Counter()
    for path, (feed, domain, content) in files.items():
        rows = parse(path, content)
        found["duplicate"] += len(rows) - len({json.dumps(row) for row in rows})
        if feed == "events":
            unknown = {r["event_id"] for r in rows if r["event_type"] == "CLAIM_TELEPATHY"}
            found["unknown_event"] += len(unknown)
        if feed in ("snapshot", "cdc"):
            table = SOURCES.entities[entity].tables[domain]
            data = [row.get("data", row) for row in rows]
            found["null_key"] += sum(not row[table.key] for row in data)
            found["invalid_code"] += sum(
                row.get(table.source_name("status")) == "??" for row in data
            )
        if feed == "snapshot":
            found["invalid_utf8"] += content.count(b"\xe9")
        if feed == "cdc":
            found["late"] += sum(row["sequence_ts"][:10] < ingest_date(path) for row in rows)
    recorded = Counter(e["fault"] for e in manifest if "record_key" in e)
    assert +found == recorded
    feeds = {"events", SOURCES.entities[entity].feed}
    assert set(recorded) == {kind for feed in feeds for kind in FAULTS.rates[feed]}


# Proves that faults never lose a row, not even a late one.
def test_no_rows_are_lost(result, clean):
    files, manifest = result
    added = sum(e["fault"] in ("duplicate", "unknown_event") for e in manifest)
    total = sum(len(parse(path, content)) for path, (_, _, content) in files.items())
    assert total == sum(len(file.rows) for file in clean.values()) + added


# Proves that every fault can be traced back to a real clean row.
def test_manifest_points_at_real_clean_rows(entity, result, clean):
    keys = set()
    for file in clean.values():
        if file.feed in ("snapshot", "cdc"):
            key = SOURCES.entities[entity].tables[file.domain].key
            for row in file.rows:
                sequence = row.get("sequence_ts") or row["snapshot_date"]
                keys.add((file.domain, row.get("data", row)[key], sequence))
    for entry in result[1]:
        if "record_key" in entry and entry["domain"] != "claim_events":
            assert (entry["domain"], entry["record_key"], entry["sequence"]) in keys


# Proves that the bad byte is really invalid UTF-8, and not just an unusual character.
def test_invalid_utf8_really_fails_to_decode(result):
    for _, _, content in result[0].values():
        if b"\xe9" in content:
            with pytest.raises(UnicodeDecodeError):
                content.decode("utf-8")


# Proves that erasure requests and the keys of delete rows are never damaged. We could not carry out
# such an erasure.
def test_erasures_always_get_through(result, clean):
    files, _ = result
    for path, (feed, _, content) in files.items():
        rows = parse(path, content)
        if feed == "erasure":
            assert rows == clean[path].rows
        if feed == "cdc":
            assert all(next(iter(r["data"].values())) for r in rows if r["op"] == "D")


# Proves that the new column starts on day 10 and that a customer keeps the same value. Otherwise
# every day would look like a change of every customer.
def test_new_column_starts_on_day_10_and_is_stable():
    tiers = {}
    for path, (_, domain, content) in run("life")[0].items():
        if domain != "customers":
            continue
        for row in parse(path, content):
            assert ("loyalty_tier" in row) == (ingest_date(path) >= "2026-01-10")
            if row["customer_id"] and "loyalty_tier" in row:
                assert tiers.setdefault(row["customer_id"], row["loyalty_tier"]) in (
                    "BRONZE",
                    "SILVER",
                    "GOLD",
                )
                assert tiers[row["customer_id"]] == row["loyalty_tier"]


# Proves that both formats exist after day 15: late rows still have the old one. Silver must accept
# both in the same file.
def test_amounts_become_text_on_day_15_also_for_late_rows():
    seen = Counter()
    for path, (_, domain, content) in run("general")[0].items():
        if domain != "payments":
            continue
        for row in parse(path, content):
            if row["op"] == "D":
                continue
            amount, is_new = row["data"]["amount"], row["sequence_ts"][:10] >= "2026-01-15"
            assert isinstance(amount, str if is_new else int)
            arrived_after = ingest_date(path) >= "2026-01-15"
            seen[is_new, arrived_after] += 1
            if is_new:
                assert int(amount.replace(".", "")) >= 1000
    assert seen[False, True] > 0  # old format arriving after the change


# Proves that a fault that a feed cannot have is refused.
def test_impossible_fault_for_a_feed_is_rejected():
    raw = yaml.safe_load(DEFAULT_PATH.read_text(encoding="utf-8"))
    raw["rates"]["snapshot"]["late"] = 0.1
    with pytest.raises(ValueError, match="snapshot.*late"):
        parse_faults(raw)
