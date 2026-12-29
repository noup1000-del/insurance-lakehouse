"""Unit tests for the daily job: its settings and the check per entity (ADR 0008).

Place in the flow: none, they run without Databricks. A wrong setting in a job often gives no error,
only a check that never runs. That is what these tests guard.
"""

import importlib.util
import json
from pathlib import Path

import pytest
import yaml

from common.domains import load_domains
from gold.check_sizes import last_accepted_sql, size_problems
from silver.check_entity import days_behind_sql, expected_keys_sql, problems
from silver.tables import load_silver

ROOT = Path(__file__).parent.parent
SOURCES = load_domains(ROOT / "config" / "domains.yml")
MONITORING = yaml.safe_load((ROOT / "resources" / "monitoring.yml").read_text())["resources"]
JOB = MONITORING["jobs"]["load_and_check"]
TASKS = {task["task_key"]: task for task in JOB["tasks"]}


# Proves that the loop of the job has every entity. A new entity in domains.yml would otherwise be
# loaded, but never checked.
def test_job_checks_every_entity():
    parameters = {p["name"]: p["default"] for p in JOB["parameters"]}
    assert set(json.loads(parameters["entities"])) == {source.entity for source in SOURCES}
    assert TASKS["check_entities"]["for_each_task"]["inputs"] == "{{job.parameters.entities}}"


# Proves that the target decides whether the schedule is active. An explicit UNPAUSED would override
# the pause of development mode, and dev would load every night. That happened on 2026-12-27.
def test_schedule_leaves_the_pause_to_the_target():
    assert "pause_status" not in JOB["schedule"]


# Proves the decision per task. On serverless, max_retries: 0 alone does not stop the retries, and
# the settings must be on the nested task: on the For Each task itself they do nothing.
def test_only_the_load_is_retried():
    assert TASKS["load"]["max_retries"] == 1
    check = TASKS["check_entities"]["for_each_task"]["task"]
    assert check["max_retries"] == 0 and check["disable_auto_optimization"] is True


# Proves that the size check also runs after a failed load, which can leave gold empty, and that it
# never needs more than the five tasks at a time that Free Edition allows: 3 entities + 2 checks.
def test_gold_sizes_are_checked_after_every_load():
    task = TASKS["check_gold"]
    assert task["run_if"] == "ALL_DONE" and task["max_retries"] == 0
    after_load = [t for t in JOB["tasks"] if t.get("depends_on") == [{"task_key": "load"}]]
    each = [t["for_each_task"]["concurrency"] if "for_each_task" in t else 1 for t in after_load]
    assert sum(each) == 5


# Proves which sizes fail: empty, too small and gone. A dimension with only its unknown member also
# counts as empty. Growth, a small drop, the limit itself and a first run are fine.
@pytest.mark.parametrize(
    ("now", "before", "expected"),
    [
        ({"f": 100}, {"f": 90}, []),
        ({"f": 90}, {"f": 100}, []),
        ({"f": 89}, {"f": 100}, ["f has 89 rows, had 100"]),
        ({"f": 0}, {"f": 100}, ["f is empty, had 100 rows"]),
        ({"dim": 1}, {}, ["dim is empty, had None rows"]),
        ({"f": 5}, {}, []),
        ({"f": 5}, {"f": 5, "old": 7}, ["old is gone, had 7 rows"]),
    ],
)
def test_size_problems(now, before, expected):
    assert size_problems(now, before, 10) == expected


# Proves that a higher limit accepts a real drop and a removed table, but never an empty table.
def test_an_empty_table_is_never_accepted():
    before = {"f": 100, "g": 100, "removed": 100}
    assert size_problems({"f": 2, "g": 0}, before, 100) == ["g is empty, had 100 rows"]


# Proves that a bad run is not the measure for the next one. Otherwise the second run after a lost
# exemption would compare empty with empty.
def test_only_accepted_runs_are_compared():
    assert "WHERE is_accepted" in last_accepted_sql("t")


# Proves that the claims ratio is only looked at when the load succeeded and no snapshot is waiting.
def test_claims_ratio_waits_for_complete_data():
    assert TASKS["all_days_loaded"]["condition_task"] == {
        "op": "EQUAL_TO",
        "left": "{{tasks.check_waiting_snapshots.output.alert_state}}",
        "right": "OK",
    }
    before = {d["task_key"]: d.get("outcome") for d in TASKS["check_claims_ratio"]["depends_on"]}
    assert before == {"load": None, "all_days_loaded": "true"}


# Proves that the DBU alert measures compute. With the free Genie tokens in it, a day of asking
# Genie questions would look like an expensive load (ADR 0008).
def test_dbu_alert_leaves_out_free_genie_usage():
    query = MONITORING["alerts"]["daily_dbus"]["query_text"]
    assert "sku_name <> 'GENIE_FREE_USAGE'" in query


# Proves that the email of the query alert cannot leak data: the text of a query and an error
# message can hold a name or an ID. Also that queries without a client name count: `<>` drops them.
def test_query_alert_sends_counts_only():
    query = MONITORING["alerts"]["query_health"]["query_text"]
    for column in ("statement_text", "error_message", "executed_by"):
        assert column not in query
    assert "compute.type = 'WAREHOUSE'" in query
    assert "client_application IS DISTINCT FROM 'Databricks CLI'" in query


# Proves that the checks that need no load run one after the other, also when the one before failed.
# Next to each other, they could be more tasks than Free Edition allows.
@pytest.mark.parametrize(
    ("name", "before"), [("check_queries", "check_dbus"), ("check_security", "check_queries")]
)
def test_checks_without_a_load_run_in_a_row(name, before):
    task = TASKS[name]
    assert [d["task_key"] for d in task["depends_on"]] == [before]
    assert task["run_if"] == "ALL_DONE"


SECURITY = MONITORING["alerts"]["security_changes"]["query_text"]


# Proves that the email says how many rules changed, but not for whom: the parameters of a grant and
# the identity are email addresses. Only the last SELECT decides what is sent.
def test_security_alert_sends_counts_only():
    sent = SECURITY.rsplit("SELECT", 1)[1].split("FROM")[0]
    columns = [line.strip().rstrip(",") for line in sent.strip().splitlines()]
    assert columns and all(column.startswith(("count(*)", "count_if(")) for column in columns)
    assert "user_identity" not in SECURITY


# Proves two ways in which the alert could be silent without an error. The events belong to the
# account, so a filter on our workspace finds nothing. And a new governed tag must be in the query.
def test_security_alert_misses_no_events():
    assert "workspace_id" not in SECURITY
    tags = yaml.safe_load((ROOT / "config" / "governance.yml").read_text())["tags"]
    assert all(f"'{tag}'" in SECURITY for tag in tags)


# Proves that each kind of feed has its own rule for the keys that silver should have.
def test_expected_keys_differ_per_feed():
    silver = load_silver(ROOT / "config", SOURCES)
    tables = {table.name: table for table in [*silver.tables, *silver.events]}

    def sql(name, entity):
        return expected_keys_sql(tables[name], entity, "events", "log", ["h1", "h2"], "days", 3)

    assert "max_by(_operation, _sequence_ts) <> 'D'" in sql("general_claims", "general")
    assert "date_sub(last_day, 3)" in sql("life_claims", "life")
    assert "entity = 'syariah'" in sql("claim_events", "syariah")
    # Every version of the erasure key is used, or an erased person would count as missing.
    assert "l0.key_hash = h1" in sql("life_claims", "life")
    assert "l1.key_hash = h2" in sql("life_claims", "life")


# Proves that a table without any row is still in the result: the list of names comes first.
def test_days_behind_starts_from_the_list_of_tables():
    sql = days_behind_sql("life", ["customers", "claims"], "events")
    assert "explode(array('customers', 'claims'))" in sql and "LEFT JOIN" in sql


# Proves which results fail the task, also at the limit, and that good results do not.
@pytest.mark.parametrize(
    ("counts", "days", "expected"),
    [
        ((10, 0, 0), 0, []),
        ((10, 0, 0), 1, ["claims: 1 days behind"]),
        ((10, 0, 0), None, ["claims: nothing ever arrived"]),
        ((10, 2, 1), 0, ["life_claims: 2 keys missing in silver, 1 too many"]),
    ],
)
def test_problems_are_reported(counts, days, expected):
    assert problems({"life_claims": counts}, {"claims": days}, max_days=0) == expected


# scripts/ is not on the Python path, because nothing else imports it. So load the file by its path.
def load_script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Proves that the report names the failed task, and not one that the If/Else left out. A run that is
# still busy has no end and no result, and must not break the report.
def test_report_names_failed_tasks():
    report = load_script("report_runs")
    tasks = [
        {"task_key": "load", "state": {"result_state": "SUCCESS"}},
        {"task_key": "check_entities", "state": {"result_state": "FAILED"}},
        {"task_key": "check_claims_ratio", "state": {"result_state": "EXCLUDED"}},
    ]
    run = {"run_name": "job", "start_time": 0, "end_time": 90000, "tasks": tasks}
    text = report.job_line(run | {"state": {"result_state": "FAILED"}})
    assert text == "1970-01-01 00:00    1.5 min  FAILED           job  failed: check_entities"
    busy = {"run_name": "job", "start_time": 0, "state": {"life_cycle_state": "RUNNING"}}
    assert "- min  RUNNING" in report.job_line(busy)


# Proves that a mistake in the code cannot use up the daily quota. The retries of the task and those
# inside the pipeline multiply: (1 + 1) x (1 + 1) = 4 updates. With the default of 5 it would be 12.
def test_a_permanent_error_stops_after_four_updates():
    text = (ROOT / "resources" / "pipelines.yml").read_text()
    pipeline = yaml.safe_load(text)["resources"]["pipelines"]["insurance_lakehouse"]
    inside = int(pipeline["configuration"]["pipelines.numUpdateRetryAttempts"])
    assert (1 + TASKS["load"]["max_retries"]) * (1 + inside) == 4
