"""The quality gate must reject exactly the faulty rows, and lose none.

Place in the flow: checks bronze -> quality gate (ADR 0004), and the pipeline's event log (ADR
0003). Needs the local manifest: python -m generator --output generator/output

Exam §3: quarantine. Exam §4: pipeline event log.
"""

import json
import subprocess
from collections import Counter
from pathlib import Path

import pytest
from reconciliation import count_differences

from utilities.domains import load_domains
from utilities.quality_rules import UNKNOWN_SOURCE, broken_rules_sql, load_codes, load_quality

pytestmark = pytest.mark.data
ROOT = Path(__file__).parents[2]
MANIFEST = ROOT / "generator" / "output" / "manifest"
TABLES = load_domains(ROOT / "config" / "domains.yml")
# The other injected faults (duplicates, late rows, drift) are no reason to reject a row
REJECTED = {"null_key", "invalid_code", "invalid_utf8", "unknown_event"}


@pytest.fixture(scope="session")
def names(bundle_vars):
    v = bundle_vars
    return {
        "bronze": f"{v['catalog']}.{v['bronze_schema']}",
        "quarantine": f"{v['catalog']}.{v['quarantine_schema']}",
        "landing": f"/Volumes/{v['catalog']}/{v['landing_schema']}/{v['landing_volume']}/",
    }


# Proves that the gate loses no row and checks none twice.
def test_gate_checks_every_bronze_row_once(spark, names):
    def per_file(table):
        return dict(
            spark.table(f"{names['bronze']}.{table}").groupBy("_file_path").count().collect()
        )

    differences = count_differences(per_file("raw_events"), per_file("checked_events"))
    assert not differences, "\n".join(differences[:20])


# Proves both sides at once: every faulty row is in the right quarantine table with the right
# reason, and no good row was rejected. explode gives one row per reason.
def test_quarantine_has_exactly_the_injected_faults(spark, names):
    lines = [x for p in sorted(MANIFEST.glob("*.jsonl")) for x in p.read_text("utf-8").splitlines()]
    assert lines, f"no manifest in {MANIFEST}; run the generator first"
    entries = [e for e in map(json.loads, lines) if e["fault"] in REJECTED]
    expected = Counter(f"{e['entity']}_{e['domain']} {e['fault']} {e['file']}" for e in entries)

    union = " UNION ALL ".join(
        f"SELECT '{table}' AS source, _file_path, explode(_quarantine_reasons) AS reason "
        f"FROM {names['quarantine']}.{table}"
        for table in [*(t.name for t in TABLES), UNKNOWN_SOURCE]
    )
    rows = spark.sql(f"""
        SELECT source, reason, split_part(_file_path, '{names["landing"]}', 2), count(*)
        FROM ({union}) GROUP BY ALL""").collect()
    found = {f"{source} {reason} {file}": n for source, reason, file, n in rows}

    differences = count_differences(expected, found)
    assert not differences, "\n".join(differences[:20])
    totals = Counter()
    for _, reason, _, n in rows:
        totals[reason] += n
    print(f"quarantine matches the manifest: {dict(sorted(totals.items()))}")


# Proves that every Life day so far has enough keys. If it fails, silver is waiting: that can be
# correct, so look at the delivery first.
def test_no_snapshot_is_waiting(spark, names):
    days = spark.table(f"{names['bronze']}.snapshot_days")
    assert days.count() > 0
    assert days.where("NOT is_accepted").collect() == []


# Proves in the real SQL that the warnings for negative amounts fire, for a number and for text, and
# that a negative payment and a delete give none. The generator has no negative amounts, so the data
# itself cannot show this.
def test_negative_amounts_are_recognised(spark):
    examples = [
        ("life", "policies", None, '{"sum_insured": "-1.500", "premium_amount": "10"}'),
        ("syariah", "policies", "U", '{"data": {"sum_insured": 10, "contribution_amount": -5}}'),
        ("general", "policies", "U", '{"data": {"sum_insured": " -1 ", "premium_amount": "-2"}}'),
        ("general", "policies", "U", '{"data": {"sum_insured": 0, "premium_amount": "1.500"}}'),
        ("general", "claims", "U", '{"data": {"claimed_amount": -1, "approved_amount": null}}'),
        ("life", "claims", None, '{"claimed_amount": "1", "approved_amount": "-1"}'),
        ("life", "claim_events", None, '{"claim": {"amounts": {"claimed": -1, "approved": "-2"}}}'),
        ("life", "claim_events", None, '{"claim": {"amounts": {"claimed": 1, "approved": 0}}}'),
        ("general", "payments", "U", '{"data": {"amount": "-1.500"}}'),
        ("general", "policies", "D", '{"data": {"policy_id": "PO1"}}'),
    ]
    expected = [
        ["negative_sum_insured"],
        ["negative_premium"],
        ["negative_sum_insured", "negative_premium"],
        [],
        ["negative_claimed_amount"],
        ["negative_approved_amount"],
        ["negative_claimed_amount", "negative_approved_amount"],
        [],
        [],
        [],
    ]
    config = ROOT / "config"
    rules = load_quality(config / "quality_rules.yml", TABLES).rules
    codes = load_codes(config / "code_mappings.yml", TABLES)
    rows = spark.createDataFrame(
        [(i, *row) for i, row in enumerate(examples)],
        "i INT, entity STRING, event_type STRING, operation STRING, json STRING",
    ).selectExpr("*", "parse_json(json) AS payload", "null::string AS _rescued_data")
    warnings = rows.selectExpr("i", f"{broken_rules_sql(rules, 'warn', TABLES, codes)} AS w")
    assert [row.w for row in warnings.orderBy("i").collect()] == expected


# What a leaked row looks like: a business key, an email address or a national ID with its value.
# Column names alone are fine, because a schema change logs those.
PERSONAL = r'(CU|PO|CL|PA|ER)[0-9]{7}|@example[.]|national_id"?[:=] ?"?[0-9]'


# Proves that no customer data leaked into the event log, where we could not erase it. event_log()
# is a table function that reads the log of one pipeline.
def test_event_log_has_no_personal_data(spark, request):
    target = request.config.getoption("--target")
    command = ["databricks", "bundle", "summary", "-t", target, "-o", "json"]
    summary = json.loads(subprocess.run(command, check=True, capture_output=True).stdout)
    pipeline = summary["resources"]["pipelines"]["insurance_lakehouse"]["id"]
    # Prove that the pattern works on a row like the one that leaked in the ADR 0004 test
    leaks = spark.sql(f"""
        WITH events AS (
            SELECT event_type, concat_ws(' ', message, error::string, details::string) AS content
            FROM event_log('{pipeline}')
            UNION ALL SELECT 'example', 'Output record: {{"national_id":"9900000000000001"}}')
        SELECT event_type, count(*) FROM events WHERE content RLIKE r'{PERSONAL}' GROUP BY ALL
        """).collect()
    assert [tuple(row) for row in leaks] == [("example", 1)]
