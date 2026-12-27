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
from pathlib import Path

import pytest

from common.domains import load_domains
from common.reconciliation import count_differences
from common.silver import SilverColumn, load_silver
from generator.config import load_config
from generator.simulation import simulate

pytestmark = pytest.mark.data
ROOT = Path(__file__).parents[2]
OUTPUT = ROOT / "generator" / "output"
TABLES = load_silver(ROOT / "config", load_domains(ROOT / "config" / "domains.yml")).tables
REJECTED = {"null_key", "invalid_code", "invalid_utf8"}
# Columns of customers whose change adds a version, and their names in the generator.
TRACKED = {
    "customer_name": "name",
    "national_id": "national_id",
    "birth_date": "birth_date",
    "gender": "gender",
    "email": "email",
    "phone": "phone",
    "city": "city",
    "status": "status",
}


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


def expected_history(entity):
    """All versions per customer, as [start, end, tracked values, updated_at].

    The generator gives the changes in the right order and without duplicates. AUTO CDC gets them
    late and duplicated, and must arrive at the same result.
    """
    rejected = {(e["record_key"], e["sequence"][:26]) for e in rejected_rows(entity, "customers")}
    history = defaultdict(list)
    for day in simulate(load_config(), entity):
        for change in day.changes:
            key, at = change.record.id, as_text(change.sequence_ts)
            if change.domain != "customers" or (key, at) in rejected:
                continue
            versions = history[key]
            is_open = versions and versions[-1][1] is None
            if change.op == "D":
                if is_open:
                    versions[-1][1] = at
                continue
            values = tuple(str(getattr(change.record, field)) for field in TRACKED.values())
            if is_open and versions[-1][2] == values:
                versions[-1][3] = at  # only updated_at changed: no new version
                continue
            if is_open:
                versions[-1][1] = at
            versions.append([at, None, values, at])
    return history


def text_sql(column):
    return f"date_format({column}, \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\")"


# Proves for the CDC feed at once: exact duplicates leave no trace, late rows end up in their right
# place, deletes close the record, and a change in only updated_at adds no version.
def test_history_equals_the_clean_changes(spark, silver):
    expected = {
        (key, *version) for key, rows in expected_history("general").items() for version in rows
    }
    found = spark.sql(f"""
        SELECT customer_id, {text_sql("__START_AT")}, {text_sql("__END_AT")},
            {", ".join(f"{name}::string" for name in TRACKED)}, {text_sql("updated_at")}
        FROM {silver}.general_customers_history""").collect()
    rows = [(r[0], r[1], r[2], tuple(r[3:-1]), r[-1]) for r in found]
    assert len(rows) == len(set(rows)), "the same version is stored twice"
    # Only keys in the message, no names or national IDs
    missing, extra = expected - set(rows), set(rows) - expected
    assert not missing and not extra, (
        f"{len(missing)} missing {sorted(r[:3] for r in missing)[:5]}, "
        f"{len(extra)} extra {sorted(r[:3] for r in extra)[:5]}"
    )
    print(f"{len(rows)} versions of {len(expected_history('general'))} customers match")


# Proves that the current table holds exactly the open versions of the history: one row per key, and
# no deleted customers.
def test_current_rows_equal_the_clean_state(spark, silver):
    history = expected_history("general")
    expected = {(k, v[-1][2], v[-1][3]) for k, v in history.items() if v[-1][1] is None}
    found = spark.sql(f"""
        SELECT customer_id, {", ".join(f"{name}::string" for name in TRACKED)},
            {text_sql("updated_at")}
        FROM {silver}.general_customers""").collect()
    rows = [(r[0], tuple(r[1:-1]), r[-1]) for r in found]
    assert len(rows) == len({r[0] for r in rows}), "a customer has more than one current row"
    differences = {r[0] for r in set(rows) ^ expected}
    assert not differences, f"{len(differences)} customers differ: {sorted(differences)[:5]}"
    print(f"{len(rows)} current customers match")


# The rows of one landing file that hold values. Delete rows have only a key.
def value_rows(path):
    with path.open(encoding="utf-8", errors="replace", newline="") as file:
        if path.suffix == ".csv":
            return sum(1 for _ in csv.DictReader(file))
        return sum(json.loads(line)["op"] != "D" for line in file)


# Proves that every good source row is counted exactly once, under its own day: the number of
# checked rows is that of the landing files minus the rejected rows of the manifest. The
# manifest has no fault that makes a value unreadable, so there may be no failures.
def test_conversions_are_counted_once_per_source_row(spark, silver):
    expected = {}
    for table in TABLES:
        entity, domain = table.source.entity, table.source.domain
        rejected = Counter(e["file"] for e in rejected_rows(entity, domain))
        landing = OUTPUT / "landing"
        days = Counter()
        for path in (landing / entity / domain).rglob("*.*"):
            file = path.relative_to(landing).as_posix()
            days[file.split("ingest_date=")[1][:10]] += value_rows(path) - rejected[file]
        for day, rows in days.items():
            for column in table.columns:
                if column.type != "string" and rows:
                    expected[f"{table.name} {day} {column.name}"] = rows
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
