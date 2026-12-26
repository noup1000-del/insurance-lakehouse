"""Every fault in the generator's manifest must be in bronze, in the right file, and no others.

Place in the flow: compares bronze with the generator's answer sheet (ADR 0002).

Steps:
1. Read the manifest: which fault is in which file, and how often.
2. Find the same faults in bronze with one query per fault.
3. Compare per fault and file.

Needs the local manifest: python -m generator --output generator/output
"""

import json
from collections import Counter
from pathlib import Path

import pytest

from common.reconciliation import count_differences
from generator.faults import load_faults
from generator.sources import load_sources

pytestmark = pytest.mark.data
MANIFEST = Path(__file__).parents[2] / "generator" / "output" / "manifest"


def fault_queries(events: str) -> dict[str, str]:
    """One query per fault, each returning a relative file path and a row count."""
    faults = load_faults()
    entities = load_sources().entities.items()
    tables = [(e, d, s.feed, t) for e, s in entities for d, t in s.tables.items()]

    def matching(condition: str) -> str:
        return f"SELECT file, count(*) FROM {events} WHERE {condition} GROUP BY file"

    # CDC rows wrap the source row in `data`. ::string casts a VARIANT field to text.
    def value(feed: str, field: str) -> str:
        return f"payload:{'data.' if feed == 'cdc' else ''}{field}::string"

    # Key and status have other names per source, so each table gets its own condition.
    def any_table(template) -> str:
        return " OR ".join(
            f"(entity = '{e}' AND event_type = '{d}' AND {template(feed, table)})"
            for e, d, feed, table in tables
        )

    queries = {
        "null_key": matching(any_table(lambda feed, t: f"{value(feed, t.key)} IS NULL")),
        "invalid_code": matching(
            any_table(
                lambda feed, t: f"{value(feed, t.source_name('status'))} = '{faults.invalid_code}'"
            )
        ),
        "duplicate": f"""
            SELECT file, sum(copies - 1) FROM (
                SELECT file, count(*) AS copies FROM {events} GROUP BY file, to_json(payload)
            ) WHERE copies > 1 GROUP BY file""",
        # A late row was changed on an earlier day than the day on which it was delivered.
        "late": matching("to_date(sequence_ts) < ingest_date"),
        "unknown_event": matching(f"payload:event_type::string = '{faults.unknown_event_type}'"),
        # Reading replaced the invalid byte with U+FFFD, so that is what bronze holds.
        "invalid_utf8": matching("contains(to_json(payload), '\ufffd')"),
    }
    # Drift: the manifest has one entry per file, so count each file once
    columns = " OR ".join(
        f"(entity = '{d.entity}' AND event_type = '{d.domain}' "
        f"AND payload:{d.column}::string IS NOT NULL)"
        for d in faults.new_columns
    )
    queries["new_column"] = f"SELECT DISTINCT file, 1 FROM {events} WHERE {columns}"
    # schema_of_variant gives the type of the stored value. It is how a type change shows up in a
    # VARIANT.
    amounts = " OR ".join(
        f"(entity = '{d.entity}' AND event_type = '{d.domain}' "
        f"AND schema_of_variant(payload:data.{name}) = 'STRING')"
        for d in faults.text_amounts
        for name, field in load_sources().entities[d.entity].tables[d.domain].fields.items()
        if field in d.fields
    )
    queries["text_amount"] = f"SELECT DISTINCT file, 1 FROM {events} WHERE {amounts}"
    return queries


# Proves that bronze changes nothing: every injected fault arrives as it was sent, so later layers
# can find it. An extra fault would mean that loading itself damaged data.
def test_bronze_has_exactly_the_injected_faults(spark, bundle_vars, request):
    v = bundle_vars
    first = request.config.getoption("--from-date")
    last = request.config.getoption("--to-date")

    def in_range(file):
        return first <= file.split("ingest_date=")[1][:10] <= last

    paths = sorted(MANIFEST.glob("*.jsonl"))
    assert paths, f"no manifest in {MANIFEST}; run the generator first"
    entries = [json.loads(line) for p in paths for line in p.read_text("utf-8").splitlines()]
    expected = Counter(f"{e['fault']} {e['file']}" for e in entries if in_range(e["file"]))

    landing = f"/Volumes/{v['catalog']}/{v['landing_schema']}/{v['landing_volume']}/"
    events = f"""(
        SELECT *, split_part(_file_path, '{landing}', 2) AS file
        FROM {v["catalog"]}.{v["bronze_schema"]}.raw_events)"""
    queries = fault_queries(events)
    assert {key.split()[0] for key in expected} <= set(queries), "manifest has unchecked faults"
    union = " UNION ALL ".join(
        f"SELECT '{fault}' AS fault, * FROM ({query}) AS t(file, n)"
        for fault, query in queries.items()
    )
    found = {
        f"{fault} {file}": n for fault, file, n in spark.sql(union).collect() if in_range(file)
    }

    differences = count_differences(expected, found)
    assert not differences, "\n".join(differences[:20])
    totals = Counter()
    for key, n in found.items():
        totals[key.split()[0]] += n
    print(f"faults match in every file: {dict(sorted(totals.items()))}")
