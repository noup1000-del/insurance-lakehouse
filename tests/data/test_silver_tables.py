"""Silver must equal the clean data of the generator, except where a rejected row explains it.

Place in the flow: checks quality gate -> silver (ADR 0005). Needs the local files and manifest:
python -m generator --output generator/output

The expected tables are calculated here in plain Python from the generator's own changes. So a
mistake in the pipeline cannot hide in the expectation.

Exam §1: integration tests, AUTO CDC (SCD type 1 and 2).
"""

import csv
import json
from collections import Counter, defaultdict
from datetime import timedelta
from functools import cache
from pathlib import Path

import pytest
from amount_cases import AMOUNTS
from reconciliation import count_differences

from generator.config import load_config
from generator.feeds import build_files
from generator.simulation import simulate
from generator.sources import load_sources
from utilities.domains import load_domains
from utilities.quality_rules import load_quality
from utilities.silver_tables import SilverColumn, load_silver

pytestmark = pytest.mark.data
ROOT = Path(__file__).parents[2]
OUTPUT = ROOT / "generator" / "output"
SOURCES = load_domains(ROOT / "config" / "domains.yml")
CONFIGURED = load_silver(ROOT / "config", SOURCES)
TABLES, EVENTS = CONFIGURED.tables, CONFIGURED.events
REJECTED = {"null_key", "invalid_code", "invalid_utf8", "unknown_event"}
# Per domain: the columns whose change adds a version, and their names in the generator. Columns
# that one entity does not have are skipped for that entity.
TRACKED = {
    "customers": {
        "customer_name": "name",
        "national_id": "national_id",
        "birth_date": "birth_date",
        "gender": "gender",
        "email": "email",
        "phone": "phone",
        "city": "city",
        "status": "status",
    },
    "policies": {
        "customer_id": "customer_id",
        "product": "product",
        "status": "status",
        "start_date": "start_date",
        "end_date": "end_date",
        "sum_insured": "sum_insured",
        "premium_amount": "price",
        "fund_code": "fund_code",
        "tabarru_flag": "tabarru_flag",
        "vehicle_plate": "vehicle_plate",
        "property_address": "property_address",
    },
    "claims": {
        "policy_id": "policy_id",
        "loss_date": "loss_date",
        "reported_date": "reported_date",
        "status": "status",
        "loss_code": "loss_code",
        "claimed_amount": "claimed_amount",
        "approved_amount": "approved_amount",
    },
    "payments": {
        "policy_id": "policy_id",
        "due_date": "due_date",
        "paid_date": "paid_date",
        "amount": "amount",
        "method": "method",
        "status": "status",
    },
}


# {standard name: generator name} of the tracked columns that this table really has.
def tracked(table):
    names = {column.name for column in table.columns}
    return {name: field for name, field in TRACKED[table.source.domain].items() if name in names}


@pytest.fixture(scope="session")
def silver(bundle_vars):
    return f"{bundle_vars['catalog']}.{bundle_vars['silver_schema']}"


# The rejected rows of one table, from the generator's answer sheet.
def rejected_rows(entity, domain):
    lines = (OUTPUT / "manifest" / f"{entity}.jsonl").read_text("utf-8").splitlines()
    entries = map(json.loads, lines)
    return [e for e in entries if e["domain"] == domain and e["fault"] in REJECTED]


# Compared as text, so that the time zone of this computer has no influence.
def as_text(timestamp):
    return timestamp.replace(tzinfo=None).isoformat(timespec="microseconds")


# Kept between tests, because simulating 30 days takes a few seconds.
@cache
def simulated_days(entity):
    return list(simulate(load_config(), entity))


# The values of one record as text, as SQL shows them.
def as_values(record, fields):
    values = (getattr(record, field) for field in fields)
    return tuple(None if value is None else str(value) for value in values)


def expected_cdc_history(table):
    """All versions per key, as [start, end, tracked values, updated_at].

    The generator gives the changes in the right order and without duplicates. AUTO CDC gets them
    late and duplicated, and must arrive at the same result.
    """
    entity, domain, fields = table.source.entity, table.source.domain, tracked(table).values()
    rejected = {(e["record_key"], e["sequence"][:26]) for e in rejected_rows(entity, domain)}
    history = defaultdict(list)
    for day in simulated_days(entity):
        for change in day.changes:
            key, at = change.record.id, as_text(change.sequence_ts)
            if change.domain != domain or (key, at) in rejected:
                continue
            versions = history[key]
            is_open = versions and versions[-1][1] is None
            if change.op == "D":
                if is_open:
                    versions[-1][1] = at
                continue
            values = as_values(change.record, fields)
            if is_open and versions[-1][2] == values:
                versions[-1][3] = at  # only updated_at changed: no new version
                continue
            if is_open:
                versions[-1][1] = at
            versions.append([at, None, values, at])
    return history


def expected_snapshot_history(table):
    """The same for a snapshot feed, where start and end are snapshot days (ADR 0004).

    A record without a good row keeps the last good one for `gap_days`, and is then deleted. This
    follows the rules of the ADR in plain Python, without the SQL of the pipeline.
    """
    entity, domain, fields = table.source.entity, table.source.domain, tracked(table).values()
    rejected = {(e["record_key"], e["sequence"]) for e in rejected_rows(entity, domain)}
    gap = timedelta(days=load_quality(ROOT / "config" / "quality_rules.yml", SOURCES).gap_days)
    history, last_good = defaultdict(list), {}
    for day in simulated_days(entity):
        for key, record in day.tables[domain].items():
            if (key, str(day.date)) not in rejected:
                last_good[key] = (day.date, record)
        for key, (seen, record) in last_good.items():
            versions = history[key]
            is_open = versions and versions[-1][1] is None
            if day.date - seen > gap:
                if is_open:
                    versions[-1][1] = str(day.date)
                continue
            values = as_values(record, fields)
            if is_open and versions[-1][2] == values:
                versions[-1][3] = as_text(record.updated_at)
                continue
            if is_open:
                versions[-1][1] = str(day.date)
            versions.append([str(day.date), None, values, as_text(record.updated_at)])
    return history


def expected_history(table):
    feeds = {"cdc": expected_cdc_history, "snapshot": expected_snapshot_history}
    return feeds[table.source.feed](table)


def text_sql(column):
    return f"date_format({column}, \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\")"


each_table = pytest.mark.parametrize("table", TABLES, ids=lambda table: table.name)


# Proves that the comparisons below leave out no column: a new column in config/silver.yml must be
# added to TRACKED, or it would never be checked.
@each_table
def test_every_column_is_compared(table):
    compared = {table.key, *tracked(table), *table.untracked}
    assert compared == {column.name for column in table.columns}


# Proves at once: exact duplicates leave no trace, late rows end up in their right place, deletes
# close the record, and a change in only updated_at adds no version. For snapshots also that a
# rejected row is not taken for a delete.
@each_table
def test_history_equals_the_clean_changes(spark, silver, table):
    history = expected_history(table)
    expected = {(key, *version) for key, rows in history.items() for version in rows}
    # The period is a time for CDC and a day for snapshots.
    period = text_sql if table.source.feed == "cdc" else "{}::string".format
    found = spark.sql(f"""
        SELECT {table.key}, {period("__START_AT")}, {period("__END_AT")},
            {", ".join(f"{name}::string" for name in tracked(table))}, {text_sql("updated_at")}
        FROM {silver}.{table.name}_history""").collect()
    rows = [(r[0], r[1], r[2], tuple(r[3:-1]), r[-1]) for r in found]
    assert len(rows) == len(set(rows)), "the same version is stored twice"
    # Only keys in the message, no names or national IDs
    missing, extra = expected - set(rows), set(rows) - expected
    assert not missing and not extra, (
        f"{len(missing)} missing {sorted(r[:3] for r in missing)[:5]}, "
        f"{len(extra)} extra {sorted(r[:3] for r in extra)[:5]}"
    )
    print(f"{len(rows)} versions of {len(history)} keys match in {table.name}")


# Proves that the current table holds exactly the open versions of the history: one row per key, and
# no deleted records.
@each_table
def test_current_rows_equal_the_clean_state(spark, silver, table):
    history = expected_history(table)
    expected = {(k, v[-1][2], v[-1][3]) for k, v in history.items() if v[-1][1] is None}
    found = spark.sql(f"""
        SELECT {table.key}, {", ".join(f"{name}::string" for name in tracked(table))},
            {text_sql("updated_at")}
        FROM {silver}.{table.name}""").collect()
    rows = [(r[0], tuple(r[1:-1]), r[-1]) for r in found]
    assert len(rows) == len({r[0] for r in rows}), "a key has more than one current row"
    differences = {r[0] for r in set(rows) ^ expected}
    assert not differences, f"{len(differences)} keys differ: {sorted(differences)[:5]}"
    print(f"{len(rows)} current rows match in {table.name}")


# Proves that the column that was new on day 10 arrived for every current customer. It is not in the
# comparisons above, because the generator adds it to the files only.
def test_new_column_is_filled(spark, silver):
    row = spark.sql(f"SELECT count(*), count(loyalty_tier) FROM {silver}.life_customers").first()
    assert row[0] == row[1] > 0


# Proves that silver.claim_events has every event exactly once, with the right entity and values.
# Duplicates and unknown events are added to the files only, so they are not expected here.
def test_events_equal_the_clean_events(spark, silver):
    (events,) = EVENTS
    expected = set()
    for entity in events.entities:
        for day in simulated_days(entity):
            for file in build_files(day, entity, load_sources()):
                for row in file.rows if file.domain == events.name else []:
                    claim = row["claim"]
                    values = (
                        claim["claim_id"],
                        claim["policy_id"],
                        claim["loss"]["date"],
                        claim["loss"]["code"],
                        claim["amounts"]["claimed"],
                        claim["amounts"]["approved"],
                    )
                    texts = (None if value is None else str(value) for value in values)
                    at = row["event_ts"][:26]  # without the time zone, which is always UTC
                    expected.add((entity, row["event_id"], row["event_type"], at, *texts))
    found = spark.sql(f"""
        SELECT entity, event_id, event_type, {text_sql("event_ts")}, claim_id, policy_id,
            loss_date::string, loss_code, claimed_amount::string, approved_amount::string
        FROM {silver}.{events.name}""").collect()
    rows = [tuple(row) for row in found]
    assert len(rows) == len({row[1] for row in rows}), "an event is stored twice"
    missing, extra = expected - set(rows), set(rows) - expected
    assert not missing and not extra, (
        f"{len(missing)} missing {sorted(r[:3] for r in missing)[:3]}, "
        f"{len(extra)} extra {sorted(r[:3] for r in extra)[:3]}"
    )
    print(f"{len(rows)} events match: {dict(Counter(row[0] for row in rows))}")


# The rows of one landing file that hold values. Delete rows have only a key.
def value_rows(path):
    with path.open(encoding="utf-8", errors="replace", newline="") as file:
        if path.suffix == ".csv":
            return sum(1 for _ in csv.DictReader(file))
        return sum(json.loads(line).get("op") != "D" for line in file)


# Proves that every good source row is counted exactly once, under its own day: the number of
# checked rows is that of the landing files minus the rejected rows of the manifest. The
# manifest has no fault that makes a value unreadable, so there may be no failures.
def test_conversions_are_counted_once_per_source_row(spark, silver):
    expected = {}
    sources = [(t.source.entity, t.source.domain, t.columns) for t in TABLES]
    sources += [(entity, t.name, t.columns) for t in EVENTS for entity in t.entities]
    for entity, domain, columns in sources:
        rejected = Counter(e["file"] for e in rejected_rows(entity, domain))
        landing = OUTPUT / "landing"
        days = Counter()
        for path in (landing / entity / domain).rglob("*.*"):
            file = path.relative_to(landing).as_posix()
            days[file.split("ingest_date=")[1][:10]] += value_rows(path) - rejected[file]
        for day, rows in days.items():
            for column in columns:
                if column.type != "string" and rows:
                    expected[f"{entity}_{domain} {day} {column.name}"] = rows
    counts = spark.table(f"{silver}.conversion_failures").collect()
    found = {f"{r.entity}_{r.domain} {r.day} {r.column_name}": r.checked_rows for r in counts}
    assert len(found) == len(counts), "a table, day and column is counted twice"
    differences = count_differences(expected, found)
    assert not differences, "\n".join(differences[:20])
    assert not [r for r in counts if r.failed_rows]


# Proves that a failure would be counted. Without this, the zero above could mean that the condition
# never works. Missing values are not failures.
def test_conversion_failures_are_recognised(spark):
    examples = {
        "date": ("2026-01-31", "2026-02-30"),
        "timestamp": ("2026-01-31T10:00:00.000000+00:00", "yesterday"),
        "code": ("1", "9"),
    }
    for kind, (good, bad) in examples.items():
        column = SilverColumn("value", kind, "raw", {"1": "M"} if kind == "code" else {})
        sql = (
            f"SELECT raw FROM VALUES ('{good}'), ('{bad}'), (NULL) AS t(raw) WHERE {column.failed}"
        )
        assert [r.raw for r in spark.sql(sql).collect()] == [bad], kind


# Proves the amount rule on Databricks, with the same cases as the unit test: the right value, and
# counted as a failure exactly when the text is refused.
def test_amount_rule(spark):
    column = SilverColumn("value", "amount", "raw")
    values = ", ".join(f"('{text}')" for text in AMOUNTS)
    sql = f"SELECT raw, {column.sql}, {column.failed} FROM VALUES {values} AS t(raw)"
    found = {
        raw: (None if v is None else int(v), failed) for raw, v, failed in spark.sql(sql).collect()
    }
    assert found == {text: (amount, amount is None) for text, amount in AMOUNTS.items()}


# Proves that the data really has both notations, so that the comparisons above tested the rule:
# General sends numbers until day 14 and text after that.
def test_general_policies_hold_both_notations(spark, bundle_vars):
    kinds = spark.sql(f"""
        SELECT DISTINCT schema_of_variant(payload:data.sum_insured)
        FROM {bundle_vars["catalog"]}.{bundle_vars["bronze_schema"]}.checked_events
        WHERE entity = 'general' AND event_type = 'policies' AND operation <> 'D'""").collect()
    assert {row[0] for row in kinds} == {"BIGINT", "STRING"}
