"""Test whether one pipeline can be split into three, on a test schema (ADR 0010).

Place in the flow: none. The tables are in insurance_dev.split_test. In this folder:

    python run_experiment.py --warehouse-id <id> --steps setup,1,2,3,4,5,6,10,8,7,9
    python run_experiment.py --warehouse-id <id> --steps cleanup

The steps have the numbers of ADR 0010, but run in the order that you give. Use the order above:
step 7 goes back to one pipeline, so it comes after the steps that need three. Everything stays
until `cleanup`, so after a mistake you can go on from the step that failed.

Steps. Each check prints ok or DIFFERENT, and the script continues:
setup. Count the tables, and stop above 480. Deploy, and make the groups of the reader.
1. Load two days with one pipeline. Add tags, policies and grants per table.
2. Move the tables of silver and gold to their own pipelines, and load a third day.
3. Compare the access with step 1, also as the reader.
4. Fully refresh silver and gold. Is the content equal, and is the access still there?
5. A refused day, and then the missing rows.
6. Fully refresh checked_events, and then run silver.
7. Move everything back to one pipeline, and load a day.
8. Drop two tables. What does the pipeline make again, and what is lost?
9. Delete two pipelines by changing their key in a bundle: one was deployed with
   cascade_on_destroy: false, the other was not. Which tables stay?
10. The three pipelines in one job, in standard mode.
cleanup. Remove the schemas, pipelines, groups and rights.

Who is who: we own everything, and the policies exempt us. The reader is the service principal
governance-test. Without it we would not see that a mask or a filter is gone.

Safety:
- Every statement that changes something names the test schema, and policies go through
  create_policy(), which refuses any other schema.
- The secret of the reader is valid for one hour, stays in the memory of this script, is never
  printed, and is deleted at the end of every run.

Exam §1: moving tables between pipelines, full refresh. Exam §6: ABAC. Exam §8: bundles.
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

ROOT = Path(__file__).resolve().parents[2]
# First in the list, because this file has the same name as the module that we import from there.
sys.path.insert(0, str(ROOT / "experiments" / "governance"))
sys.path.insert(0, str(ROOT / "src"))

from run_experiment import READER, RESULTS, SCIM, Answer, Identity, check, eventually  # noqa: E402

from governance.policies import function_statements, policies  # noqa: E402

CATALOG = "insurance_dev"
S = f"{CATALOG}.split_test"
F = f"{CATALOG}.split_test_functions"
PREFIX = "split_test"
GROUPS = {name: f"{PREFIX}_{name}" for name in ("life", "general", "all_entities")}
LIMIT, OURS = 480, 30  # stop above the limit; the tables that this test adds at most
ONE, THREE = "./layers/**", "./layers/bronze/**"  # what the first pipeline builds

SILVER = [
    "life_claims_history",
    "general_claims",
    "general_claims_history",
    "claim_status_versions",
    "claim_events",
    "probe_append",
]
GOLD = ["dim_entity", "fact_claims"]
# The tables that the group of Life may read. Not general_claims, as in the real silver.
READABLE = ["life_claims_history", "claim_events", *GOLD]
TAGS = [
    ("life_claims_history", "loss_code", "data_class", "sensitive"),
    ("life_claims_history", "customer_name", "data_class", "pii"),
    ("life_claims_history", "birth_date", "data_class", "pii_date"),
    ("general_claims", "customer_name", "data_class", "pii"),
    ("claim_events", "loss_code", "data_class", "sensitive_by_entity"),
    ("claim_events", "customer_name", "data_class", "pii"),
    ("claim_events", "birth_date", "data_class", "pii_date"),
    ("claim_events", "entity", "row_scope", "entity"),
    ("fact_claims", "loss_code", "data_class", "sensitive_by_entity"),
    ("fact_claims", "entity", "row_scope", "entity"),
]


def bundle(*command: str, glob: str, folder: Path = Path(__file__).parent) -> str:
    """Run a bundle command. The variable must be the same in every command after a split."""
    variables = ["--var", f"first_glob={glob}"] if folder == Path(__file__).parent else []
    result = subprocess.run(
        ["databricks", "bundle", *command, *variables], capture_output=True, text=True, cwd=folder
    )
    if result.returncode:
        raise RuntimeError((result.stdout + result.stderr)[-2500:])
    return result.stdout + result.stderr


class Test:
    def __init__(self, us: Identity, reader: Identity, me: str, group_ids: dict[str, str]) -> None:
        self.us, self.reader, self.me, self.group_ids = us, reader, me, group_ids

    # ---- helpers ----

    def pipelines(self) -> dict[str, str]:
        """The ID per key in the bundle."""
        resources = json.loads(bundle("summary", "-o", "json", glob=THREE))["resources"]
        return {key: value["id"] for key, value in resources["pipelines"].items()}

    def run(self, *keys: str, glob: str = THREE, full: bool = False) -> None:
        for key in keys:
            started = time.monotonic()
            bundle("run", key, *(["--full-refresh-all"] if full else []), glob=glob)
            print(
                f"          ran {key}{' (full refresh)' if full else ''}:"
                f" {time.monotonic() - started:.0f} s",
                flush=True,
            )

    def insert(self, day: int, rows: list[tuple]) -> None:
        """rows: entity, claim, status, operation, hour. The hour gives the order of a CDC row."""
        values = []
        for entity, claim, status, operation, changed_at in rows:
            code = "I21" if entity == "life" else "FLOOD"
            event = f"{entity}-{claim}-{day}-{changed_at}"
            values.append(
                f"('{event}', '{entity}', DATE '2026-01-0{day}', '{operation}',"
                f" TIMESTAMP '{changed_at}', '{claim}', '{code}', '{status}', 'Test Person',"
                " DATE '1980-05-17')"
            )
        self.us.sql(f"INSERT INTO {S}.source_rows VALUES {', '.join(values)}")

    def life(self, day: int, claims: dict[str, str]) -> list[tuple]:
        """A snapshot: every claim of Life with its status on that day."""
        return [("life", c, s, "S", f"2026-01-0{day} 00:00:00") for c, s in claims.items()]

    def count(self, table: str) -> int:
        return int(self.us.sql(f"SELECT count(*) FROM {S}.{table}")[0][0])

    def content(self) -> dict[str, list[tuple]]:
        """All rows of silver and gold, without the probe."""
        tables = [table for table in SILVER + GOLD if table != "probe_append"]
        # Sorted here, because the order of the columns differs per table
        return {t: sorted(map(str, self.us.sql(f"SELECT * FROM {S}.{t}"))) for t in tables}

    def compare(self, what: str, before: dict[str, Any]) -> None:
        now = self.content()
        different = [table for table in before if before[table] != now[table]]
        check(what, str(different), "[]")

    def access(self) -> dict[str, set[tuple]]:
        """Everything about access that hangs on a table, and the keys."""
        names = ", ".join(f"'{table}'" for table in SILVER + GOLD)
        where = f"IN ({names})"
        info = f"{CATALOG}.information_schema"
        return {
            "tags": set(
                self.us.sql(f"""SELECT table_name, column_name, tag_name, tag_value
                FROM {info}.column_tags WHERE schema_name = 'split_test' AND table_name {where}""")
            ),
            "grants": set(
                self.us.sql(f"""SELECT table_name, grantee, privilege_type
                FROM {info}.table_privileges WHERE table_schema = 'split_test'
                AND inherited_from = 'NONE' AND startswith(grantee, '{PREFIX}_')
                AND table_name {where}""")
            ),
            "keys": set(
                self.us.sql(f"""SELECT table_name, constraint_name, constraint_type
                FROM {info}.table_constraints WHERE table_schema = 'split_test'
                AND table_name {where}""")
            ),
        }

    def check_access(self, when: str) -> None:
        """The same tags, grants and keys as in step 1, and the reader sees the same."""
        now = self.access()
        check(f"{when}: tags", str(now["tags"] == set(TAGS)), "True")
        wanted = {(table, GROUPS["life"], "SELECT") for table in READABLE}
        check(f"{when}: grants", str(now["grants"] == wanted), "True")
        check(f"{when}: primary and foreign keys", str(len(now["keys"])), "3")
        for what, query, expected in self.reader_checks():
            check(f"{when}: reader, {what}", self.reader.attempt(query), expected)

    def reader_checks(self) -> list[tuple[str, str, Answer]]:
        person = "customer_name, birth_date, loss_code"
        hidden = ("***", "1980-01-01", "***")
        return [
            (
                "masks",
                f"SELECT DISTINCT {person} FROM {S}.life_claims_history",
                [hidden],
            ),
            (
                "filter and masks",
                f"SELECT DISTINCT entity, {person} FROM {S}.claim_events",
                [("life", *hidden)],
            ),
            (
                "gold",
                f"SELECT DISTINCT entity, loss_code FROM {S}.fact_claims",
                [("life", "***")],
            ),
            (
                "no grant",
                f"SELECT count(*) FROM {S}.general_claims",
                "INSUFFICIENT_PERMISSIONS",
            ),
        ]

    def protect(self) -> None:
        """Tags first, then the grants, as our own scripts do."""
        for table, column, tag, value in TAGS:
            self.us.sql(f"SET TAG ON COLUMN {S}.{table}.{column} `{tag}` = `{value}`")
        for table in READABLE:
            self.us.sql(f"GRANT SELECT ON TABLE {S}.{table} TO `{GROUPS['life']}`")

    def create_policy(self, statement: str) -> None:
        """The only place that makes a policy. It can never reach the real tables."""
        assert f" ON SCHEMA {S} " in statement, statement
        self.us.sql(statement)

    def move(self, tables: list[str], pipeline: str) -> None:
        kinds = dict(
            self.us.sql(f"""SELECT table_name, table_type FROM {CATALOG}.information_schema.tables
            WHERE table_schema = 'split_test'""")
        )
        for table in tables:
            kind = kinds[table].replace("_", " ")
            found = self.us.attempt(
                f"ALTER {kind} {S}.{table}"
                f" SET TBLPROPERTIES ('pipelines.pipelineId' = '{pipeline}')"
            )
            check(f"move {table} ({kind.lower()})", found, [])

    def rows_read(self, pipeline: str) -> list[tuple]:
        """What each flow wrote in the last update, from the event log. For information only."""
        return self.us.sql(f"""
            WITH log AS (SELECT * FROM event_log('{pipeline}')),
            last AS (SELECT max_by(origin.update_id, timestamp) AS id FROM log
                WHERE event_type = 'create_update')
            SELECT regexp_extract(origin.flow_name, '[^.]+$', 0) AS flow,
                sum(details:flow_progress.metrics.num_output_rows::BIGINT) AS output,
                sum(details:flow_progress.metrics.num_upserted_rows::BIGINT) AS upserted
            FROM log JOIN last ON origin.update_id = last.id
            WHERE event_type = 'flow_progress' GROUP BY 1 ORDER BY 1""")

    # ---- the steps of ADR 0010 ----

    def step_1(self) -> None:
        self.us.sql(f"""CREATE TABLE {S}.source_rows (event_id STRING, entity STRING,
            ingest_date DATE, operation STRING, changed_at TIMESTAMP, claim_id STRING,
            loss_code STRING, status STRING, customer_name STRING, birth_date DATE)""")
        reported = dict.fromkeys(("L1", "L2", "L3", "L4"), "REPORTED")
        general = [("general", c, "REPORTED", "I", "2026-01-01 08:00:00") for c in ("G1", "G2")]
        self.insert(1, self.life(1, reported) + general)
        change = ("general", "G1", "APPROVED", "U", "2026-01-02 09:00:00")
        self.insert(2, [*self.life(2, reported | {"L1": "APPROVED"}), change])
        self.run("first", glob=ONE)
        check("versions of Life", str(self.count("life_claims_history")), "5")
        check("versions of General", str(self.count("general_claims_history")), "3")
        check("rows read by the probe", str(self.count("probe_append")), "11")
        self.protect()
        for statement in function_statements(F, PREFIX, ["general"]):
            self.us.sql(statement)
        for statement in policies(F, S, S, self.me).values():  # the test schema plays both layers
            self.create_policy(statement)
        # A new group took up to six minutes to count, in earlier tests
        for _, query, expected in self.reader_checks()[:2]:
            eventually(lambda q=query: self.reader.attempt(q), expected)
        self.check_access("one pipeline")

    def step_2(self) -> None:
        before = self.content()
        ids = self.pipelines()
        bundle("deploy", glob=THREE)
        self.move(SILVER, ids["silver"])
        self.move(GOLD, ids["gold"])
        self.compare("the move itself changes no row", before)
        claims = {"L1": "APPROVED", "L2": "APPROVED"} | dict.fromkeys(
            ("L3", "L4", "L5"), "REPORTED"
        )
        # A delete, a new claim, and a late change that belongs between two loaded versions
        general = [
            ("general", "G2", "REPORTED", "D", "2026-01-03 08:00:00"),
            ("general", "G3", "REPORTED", "I", "2026-01-03 08:00:00"),
            ("general", "G1", "PENDING", "U", "2026-01-01 20:00:00"),
        ]
        self.insert(3, self.life(3, claims) + general)
        self.run("first", "silver", "gold")
        for key in ("first", "silver", "gold"):
            print(f"          rows per flow of {key}: {self.rows_read(ids[key])}")
        # 11 rows were there. 8 new ones: a lost checkpoint would give 11 + 19 = 30
        check("only new rows are read: probe", str(self.count("probe_append")), "19")
        check("versions of Life", str(self.count("life_claims_history")), "7")
        check("versions of General", str(self.count("general_claims_history")), "5")
        check("versions from the feed", str(self.count("claim_status_versions")), "12")
        check("facts", str(self.count("fact_claims")), "7")
        real = [("general", "FLOOD"), ("life", "I21")]
        query = f"SELECT DISTINCT entity, loss_code FROM {S}.fact_claims ORDER BY 1"
        check("gold stores real values", self.us.attempt(query), real)

    def step_3(self) -> None:
        self.check_access("after the move")

    def step_4(self) -> None:
        before = self.content()
        self.run("silver", "gold", full=True)
        # A rebuild from the start gives the same as the load that went on after the move
        self.compare("a full refresh gives the same content", before)
        self.check_access("after a full refresh")

    def step_5(self) -> None:
        claims = {"L1": "APPROVED", "L2": "APPROVED", "L4": "REPORTED", "L5": "REPORTED"}
        self.insert(4, self.life(4, {"L1": "APPROVED"}))  # 1 of 5 keys: refused
        self.insert(5, self.life(5, claims | {"L3": "APPROVED", "L6": "REPORTED"}))
        self.run("first", "silver")
        check("Life waits, also for the good day after it", str(self.count(SILVER[0])), "7")
        rest = {"L2": "APPROVED", "L3": "REPORTED", "L4": "REPORTED", "L5": "REPORTED"}
        self.insert(4, self.life(4, rest))
        self.run("first", "silver", "gold")
        check("both days are loaded after the repair", str(self.count(SILVER[0])), "9")

    def step_6(self) -> None:
        before = self.content()
        probe = self.count("probe_append")
        self.run("first", full=True)
        try:
            self.run("silver")
        except RuntimeError as error:
            check("silver runs after a full refresh of its source", f"ERROR {error}", "no error")
            return
        self.compare("silver stays the same", before)
        after = self.count("probe_append")
        print(f"          probe: {probe} rows before, {after} after (an append-only reader)")

    def step_7(self) -> None:
        source = self.count("source_rows")
        # Start from a known number of rows, because step 6 can leave doubles in the probe
        self.us.sql(f"DELETE FROM {S}.probe_append")
        before = self.count("life_claims_history")
        bundle("deploy", glob=ONE)
        self.move(SILVER + GOLD, self.pipelines()["first"])
        claims = dict.fromkeys(("L1", "L2", "L3", "L4", "L5", "L6"), "APPROVED")
        self.insert(7, self.life(7, claims))  # only L6 is new, after step 10
        self.run("first", glob=ONE)
        print(f"          source had {source} rows, 6 are new")
        check("back in one pipeline: only new rows are read", str(self.count("probe_append")), "6")
        check("one new version", str(self.count("life_claims_history")), str(before + 1))
        self.check_access("after moving back")

    def step_8(self) -> None:
        """Only tables that nothing reads as a stream: such a reader would lose its source."""
        before = self.content()
        for kind, table in (("TABLE", "claim_events"), ("MATERIALIZED VIEW", "fact_claims")):
            self.us.sql(f"DROP {kind} {S}.{table}")
        self.run("silver", "gold")
        self.compare("dropped tables come back with the same content", before)
        now = self.access()
        lost_tags = {tag for tag in TAGS if tag not in now["tags"]}
        print(f"          tags lost on: {sorted({tag[0] for tag in lost_tags})}")
        print(f"          grants left on: {sorted(grant[0] for grant in now['grants'])}")
        found = self.reader.attempt(self.reader_checks()[1][1])
        print(f"          reader on claim_events: {str(found)[:160]}")
        self.protect()
        _, query, expected = self.reader_checks()[1]
        eventually(lambda: self.reader.attempt(query), expected, 300)
        self.check_access("after putting tags and grants back")

    def step_9(self) -> None:
        """A bundle of its own, in a temporary folder, because its keys must change."""

        def write(folder: Path, keys: dict[str, tuple[str, bool]]) -> None:
            made = {
                key: {
                    "name": f"split_delete_{table}_{key}",  # a name in use is refused (409)
                    "catalog": CATALOG,
                    "schema": "split_test",
                    "serverless": True,
                    "libraries": [{"file": {"path": f"{table}.py"}}],
                }
                | ({"cascade_on_destroy": False} if safe else {})
                for key, (table, safe) in keys.items()
            }
            for table, _ in keys.values():
                (folder / f"{table}.py").write_text(
                    "from pyspark import pipelines as dp\n\n\n@dp.materialized_view\n"
                    f"def {table}():\n    return spark.range(3)\n"
                )
            (folder / "databricks.yml").write_text(  # JSON is valid YAML
                json.dumps(
                    {
                        "bundle": {"name": "pipeline-delete-experiment"},
                        "targets": {"dev": {"default": True, "mode": "development"}},
                        "resources": {"pipelines": made},
                    }
                )
            )

        def exists(table: str) -> Answer:
            return self.us.attempt(f"SELECT count(*) FROM {S}.{table}")

        # One case after the other. With both pipelines deployed, Free Edition refused to start the
        # second one for about ten minutes. See the results in ADR 0010.
        for table, safe in (("kept", True), ("unprotected", False)):
            # Left over from an earlier attempt: nothing else removes a table that was kept
            self.us.sql(f"DROP MATERIALIZED VIEW IF EXISTS {S}.{table}")
            with tempfile.TemporaryDirectory() as name:
                folder = Path(name)
                write(folder, {"old_key": (table, safe)})
                bundle("deploy", glob="", folder=folder)
                try:
                    bundle("run", "old_key", glob="", folder=folder)
                    check(f"{table}: the table exists", exists(table), [("3",)])
                    # Another key, now always with the setting. For `unprotected` that is too late.
                    write(folder, {"new_key": (table, True)})
                    plan = bundle("plan", glob="", folder=folder)
                    print("          " + "\n          ".join(plan.strip().splitlines()[-4:]))
                    bundle("deploy", "--auto-approve", glob="", folder=folder)
                    # The deletion could come later, so keep looking for three minutes
                    found = eventually(lambda: exists(table), "gone", 180)  # noqa: B023
                    print(f"          setting deployed before: {safe}. Table: {str(found)[:120]}")
                    if safe:
                        check("deployed with the setting: the table stays", found, [("3",)])
                finally:
                    bundle("destroy", "--auto-approve", glob="", folder=folder)

    def step_10(self) -> None:
        self.insert(6, self.life(6, dict.fromkeys(("L1", "L2", "L3", "L4", "L5"), "APPROVED")))
        started = time.monotonic()
        bundle("run", "split_job", glob=THREE)
        print(f"          the job took {time.monotonic() - started:.0f} s")
        jobs = [j for j in self.us.client.jobs.list() if "split_job" in (j.settings.name or "")]
        run = next(iter(self.us.client.jobs.list_runs(job_id=jobs[0].job_id, expand_tasks=True)))
        for task in sorted(run.tasks or [], key=lambda t: t.start_time or 0):
            seconds = ((task.end_time or 0) - (task.start_time or 0)) / 1000
            result = task.state.result_state if task.state else None
            print(f"          {task.task_key}: {seconds:.0f} s, attempt {task.attempt_number}")
            check(f"{task.task_key} in the job", str(result).split(".")[-1], "SUCCESS")
        check("L4 and L5 have a new version", str(self.count("life_claims_history")), "11")


def main() -> None:
    parser = argparse.ArgumentParser(description="Test the split of the pipeline.")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--steps", required=True, help="such as setup,1,2,3 or cleanup")
    args = parser.parse_args()
    steps = args.steps.split(",")

    client = WorkspaceClient()
    us = Identity(client, args.warehouse_id)
    me = client.current_user.me().user_name or ""
    api = client.api_client.do
    warehouse_rights = f"/api/2.0/permissions/warehouses/{args.warehouse_id}"
    principal = next(iter(client.service_principals.list(filter=f'displayName eq "{READER}"')))
    app = principal.application_id

    def groups() -> dict[str, str]:
        found = api("GET", f"{SCIM}/Groups?count=1000").get("Resources", [])
        return {g["displayName"]: g["id"] for g in found if g["displayName"] in GROUPS.values()}

    def tables() -> int:
        metastore = client.metastores.current().metastore_id
        quota = client.resource_quotas.get_quota("metastore", metastore, "table-quota").quota_info
        minutes = (time.time() - quota.last_refreshed_at / 1000) / 60
        print(f"tables in the metastore: {quota.quota_count}, counted {minutes:.0f} minutes ago")
        return quota.quota_count

    if "cleanup" in steps:
        clean_up(us, api, warehouse_rights, app, groups())
        tables()
        return

    if "setup" in steps:
        if tables() + OURS > LIMIT:
            raise SystemExit(f"stopped: {OURS} more tables would pass {LIMIT}")
        assert not us.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'split_test*'"), "The schema exists"
        assert not groups(), "A test group already exists"
        for name in GROUPS.values():
            api("POST", f"{SCIM}/Groups", body={"displayName": name})
        operation = {"op": "add", "path": "members", "value": [{"value": principal.id}]}
        body = {
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [operation],
        }
        api("PATCH", f"{SCIM}/Groups/{groups()[GROUPS['life']]}", body=body)
        # PATCH adds a right. PUT would replace all rights.
        rule = {"service_principal_name": app, "permission_level": "CAN_USE"}
        api("PATCH", warehouse_rights, body={"access_control_list": [rule]})
        bundle("deploy", glob=ONE)
        us.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{GROUPS['life']}`")
        us.sql(f"GRANT USE SCHEMA ON SCHEMA {S} TO `{GROUPS['life']}`")

    secrets = client.service_principal_secrets_proxy
    secret = secrets.create(principal.id, lifetime="3600s")
    try:
        # auth_type is explicit, so that the login of the environment is never used by accident.
        login = WorkspaceClient(
            host=client.config.host,
            client_id=app,
            client_secret=secret.secret,
            auth_type="oauth-m2m",
        )
        test = Test(us, Identity(login, args.warehouse_id), me, groups())
        for step in steps:
            if step != "setup":
                print(f"\nStep {step} ({time.strftime('%H:%M')} UTC)", flush=True)
                getattr(test, f"step_{step}")()
    finally:
        secrets.delete(principal.id, secret.id)
        print(f"\n{sum(RESULTS)} of {len(RESULTS)} checks as expected")


def clean_up(us: Identity, api: Any, rights: str, app: str, groups: dict[str, str]) -> None:  # noqa: ANN401
    """Remove everything of this test, and only that. One failure does not stop the others."""

    def reset_warehouse() -> None:
        kept = []
        for entry in api("GET", rights)["access_control_list"]:
            name = {k: v for k, v in entry.items() if k.endswith("_name") and k != "display_name"}
            if name.get("service_principal_name") == app:
                continue
            kept += [
                name | {"permission_level": right["permission_level"]}
                for right in entry["all_permissions"]
                if not right["inherited"]
            ]
        api("PUT", rights, body={"access_control_list": kept})

    revoke = f"REVOKE USE CATALOG ON CATALOG {CATALOG} FROM `{GROUPS['life']}`"
    actions = [
        ("schemas, pipelines and job", lambda: bundle("destroy", "--auto-approve", glob=ONE)),
        ("USE CATALOG", lambda: us.sql(revoke)),
        ("right on the warehouse", reset_warehouse),
        *[
            (f"group {name}", lambda i=i: api("DELETE", f"{SCIM}/Groups/{i}"))
            for name, i in groups.items()
        ],
    ]
    for what, action in actions:
        try:
            action()
            print(f"removed   {what}")
        except Exception as error:  # noqa: BLE001
            print(f"NOT REMOVED {what}: {str(error)[:300]}")


if __name__ == "__main__":
    main()
