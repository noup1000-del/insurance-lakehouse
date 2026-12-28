"""Test the real masks and row filters with a second identity, on a test schema (ADR 0009).

Place in the flow: none. The tables are in insurance_dev.governance_test, and the functions of the
policies in insurance_dev.governance_test_functions. The policies are NOT a copy: they come from
src/governance/policies.py, the same code that protects silver and gold. In this folder:

    python run_experiment.py --warehouse-id <id>            (all steps, about 12 minutes)
    python run_experiment.py --warehouse-id <id> --quick    (steps 1 to 4 and 8)

Who is who:
- We: the owner of everything, and the identity that runs the pipeline. The policies exempt us.
- The reader: the service principal governance-test. Without a second identity, we would never see a
  mask: the owner of the pipeline must be exempt.

Steps. Each check prints ok or DIFFERENT; the script always continues, and always cleans up:
1. Load. The reader gets no rights yet, then rights on the schema.
2. Tag the columns, and add the policies. What does the reader see?
3. Load again with the policies in place. Do the change data feed and the materialized view still
   work, and do they store real values?
4. Ways around a mask: internal tables, the feed, time travel, views, the metric view.
5. The reader joins a second group. Then two policies, one per group.
6. Fully refresh. Are the tags still there, and does the reader still see masks?
7. The control: the same policies without the exemption. What does the pipeline store now?
8. Clean up: the schemas with their policies, groups, rights and the secret. The service principal
   stays, without a secret and without rights.

The number of tables is printed at the start and the end: the metastore allows 500, and a dropped
schema still counts for a while (ADR 0001).

Safety:
- Every policy goes through create_policy(), which refuses any other schema than the test schema.
- The secret is valid for one hour, stays in the memory of this script and is never printed.

Exam §6: ABAC, row filters, column masks, least privilege. Exam §7: inheritance.
"""

import argparse
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))  # the code that we test

from governance.policies import function_statements, policies  # noqa: E402

CATALOG = "insurance_dev"
S = f"{CATALOG}.governance_test"
F = f"{CATALOG}.governance_test_functions"
READER = "governance-test"
PREFIX = "gov_test"
# Nobody joins the last one. Step 7 exempts it, so that the policies exempt nobody who matters.
GROUPS = {name: f"{PREFIX}_{name}" for name in ("life", "general", "all_entities")}
SCIM = "/api/2.0/account/scim/v2"  # account groups. Workspace-local groups cannot get UC grants
RESULTS: list[bool] = []

Answer = list[tuple] | str  # the rows, or the text of an error


class Identity:
    """Runs SQL on the warehouse as one identity."""

    def __init__(self, client: WorkspaceClient, warehouse_id: str) -> None:
        self.client, self.warehouse_id = client, warehouse_id

    def sql(self, statement: str) -> list[tuple]:
        api = self.client.statement_execution
        answer = api.execute_statement(statement, self.warehouse_id, wait_timeout="50s")
        while answer.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(1)
            answer = api.get_statement(answer.statement_id)
        if answer.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(answer.status.error.message if answer.status.error else "failed")
        return [tuple(row) for row in (answer.result and answer.result.data_array) or []]

    def attempt(self, statement: str) -> Answer:
        """The rows, or the first part of the error."""
        try:
            return self.sql(statement)
        except RuntimeError as error:
            return f"ERROR {str(error)[:160]}"


def check(what: str, found: Answer, expected: Answer) -> None:
    """Expected is a value, or a part of an error message."""
    is_error = isinstance(found, str) and found.startswith("ERROR")
    good = expected in found if is_error and isinstance(expected, str) else found == expected
    RESULTS.append(good)
    print(f"{'ok       ' if good else 'DIFFERENT'} {what}: {found}", flush=True)
    if not good:
        print(f"          expected {expected}", flush=True)


def eventually(attempt: Callable[[], Answer], expected: Answer, seconds: int = 600) -> Answer:
    """New rights, groups, tags and policies can take minutes. Ask until it fits, or time is up."""
    started = time.monotonic()
    while (found := attempt()) != expected and time.monotonic() - started < seconds:
        time.sleep(5)
    print(f"          (after {time.monotonic() - started:.0f} s)", flush=True)
    return found


def bundle(*command: str) -> None:
    result = subprocess.run(
        ["databricks", "bundle", *command],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parent,
    )
    if result.returncode:
        raise RuntimeError((result.stdout + result.stderr)[-1500:])


def create_policy(us: Identity, statement: str) -> None:
    """The only place that makes a policy. It can never reach the real tables."""
    assert f" ON SCHEMA {S} " in statement, statement
    us.sql(statement)


def create_policies(us: Identity, exempt: str) -> None:
    """The real policies. Our test schema plays both silver and gold."""
    for statement in policies(F, S, S, exempt).values():
        create_policy(us, statement)


def insert_changes(us: Identity, number: int) -> None:
    """One claim per entity, that is reported and then approved."""
    rows = []
    for entity, code in (("life", "I21"), ("general", "FLOOD")):
        for hour, status in ((8, "REPORTED"), (9, "APPROVED")):
            at = f"TIMESTAMP '2026-01-0{number} 0{hour}:00:00'"
            person = "'Test Person', DATE '1980-05-17'"
            rows.append(f"('{entity}', 'CL{number}', '{code}', '{status}', {at}, {person})")
    if number == 1:  # an unknown member, as in the dimensions of gold
        at = "TIMESTAMP '2026-01-01 08:00:00'"
        rows.append(f"('Unknown', 'CL0', 'NONE', 'REPORTED', {at}, NULL, NULL)")
    us.sql(f"INSERT INTO {S}.changes VALUES {', '.join(rows)}")


EVENTS = f"SELECT DISTINCT entity, claim_id, loss_code FROM {S}.claim_events ORDER BY 1, 2"
FACTS = f"SELECT entity, claim_id, loss_code FROM {S}.fact_claims ORDER BY 1, 2"
LIFE_CODES = f"SELECT DISTINCT claim_id, loss_code FROM {S}.life_claims_history ORDER BY 1"
VERSIONS = f"SELECT entity, count(*) FROM {S}.claim_status_versions GROUP BY 1 ORDER BY 1"
METRIC = f"SELECT entity, MEASURE(claims) FROM {S}.mv_claims GROUP BY 1 ORDER BY 1"


PERSONS = f"SELECT DISTINCT customer_name, birth_date FROM {S}.life_claims_history"
UNKNOWN = ("Unknown", "CL0", "NONE")
HIDDEN = ("Unknown", "CL0", "***")  # the reader sees the row, but its code is not from General


def real(*numbers: int) -> list[tuple]:
    """The unmasked rows of all entities. Capitals sort first."""
    codes = (("general", "FLOOD"), ("life", "I21"))
    return [UNKNOWN] + [(entity, f"CL{n}", code) for entity, code in codes for n in numbers]


def tag_columns(us: Identity) -> None:
    for table, column, tag, value in (
        ("life_claims_history", "loss_code", "data_class", "sensitive"),
        ("life_claims_history", "customer_name", "data_class", "pii"),
        ("life_claims_history", "birth_date", "data_class", "pii_date"),
        ("life_claims_history", "claim_id", "data_class", "indirect"),
        ("claim_events", "loss_code", "data_class", "sensitive_by_entity"),
        ("claim_events", "entity", "row_scope", "entity"),
        ("fact_claims", "loss_code", "data_class", "sensitive_by_entity"),
        ("fact_claims", "entity", "row_scope", "entity"),
        ("claim_status_versions", "entity", "row_scope", "entity"),
    ):
        us.sql(f"SET TAG ON COLUMN {S}.{table}.{column} `{tag}` = `{value}`")


def run_tests(
    us: Identity, reader: Identity, me: str, join: Callable[[str], None], quick: bool
) -> None:
    app = reader.client.config.client_id

    print("\nStep 1: load, and rights")
    # As early as possible: it took up to six minutes before a new group counted. Until then,
    # is_account_group_member() is false, so the filter shows no rows at all.
    join("life")
    us.sql(f"""CREATE TABLE {S}.changes
        (entity STRING, claim_id STRING, loss_code STRING, status STRING, changed_at TIMESTAMP,
        customer_name STRING, birth_date DATE)""")
    insert_changes(us, 1)
    bundle("run", "governance_test")
    check("we see everything", us.attempt(EVENTS), real(1))
    # USE CATALOG gives no data: it only lets the reader pass to a schema it has rights on.
    us.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{app}`")
    check("reader without rights on the schema", reader.attempt(EVENTS), "INSUFFICIENT_PERMISSIONS")
    us.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {S} TO `{app}`")
    found = eventually(lambda: reader.attempt(EVENTS), real(1))
    check("reader with SELECT on the schema: inherited by the table", found, real(1))
    us.sql(f"CREATE TABLE {S}.made_later AS SELECT 1 AS x")
    check(
        "also a table that is made later", reader.attempt(f"SELECT * FROM {S}.made_later"), [("1",)]
    )
    other = "SELECT count(*) FROM insurance_dev.gold.dim_entity"
    check("but not the real gold", reader.attempt(other), "INSUFFICIENT_PERMISSIONS")

    print("\nStep 2: tags and policies. The reader is in the group of Life")
    for statement in function_statements(F, PREFIX, ["general"]):
        us.sql(statement)
    tag_columns(us)
    create_policies(us, me)
    life = [HIDDEN, ("life", "CL1", "***")]
    check("reader: only Life, masked", eventually(lambda: reader.attempt(EVENTS), life), life)
    check("reader: the materialized view too", reader.attempt(FACTS), life)
    # The reader has no rights on the schema with the functions, and the masks still work.
    function = f"SELECT {F}.mask_text('x')"
    check("reader: no right on the function", reader.attempt(function), "ERROR")
    masked = [("***", "1980-01-01")]
    check("reader: name hidden, only the year of birth", reader.attempt(PERSONS), masked)
    check("we: the real name", us.attempt(PERSONS), [("Test Person", "1980-05-17")])
    check("reader: history of Life masked", reader.attempt(LIFE_CODES), [("CL1", "***")])
    check("we are exempt", us.attempt(EVENTS), real(1))

    print("\nStep 3: load with the policies in place")
    insert_changes(us, 2)
    bundle("run", "governance_test")
    check(
        "the feed works for the exempt pipeline",
        us.attempt(VERSIONS),
        [("general", "4"), ("life", "4")],
    )
    check("the materialized view stored real values", us.attempt(FACTS), real(1, 2))
    life = [HIDDEN, ("life", "CL1", "***"), ("life", "CL2", "***")]
    check("reader: new rows are masked too", reader.attempt(FACTS), life)

    print("\nStep 4: ways around a mask")
    tables = us.sql(f"""SELECT table_name FROM {CATALOG}.information_schema.tables
        WHERE table_schema = 'governance_test' AND table_name LIKE '\\\\_\\\\_materialization%'
          AND table_name LIKE '%fact\\\\_claims%'""")
    print(f"          internal tables of fact_claims: {len(tables)}")
    for (table,) in tables:
        found = reader.attempt(f"SELECT entity, loss_code FROM {S}.`{table}`")
        check("reader: internal table", found, "ERROR")
    # Counting rows is not enough here: what matters is whether the real code is in the feed.
    feed = f"SELECT DISTINCT loss_code FROM table_changes('{S}.life_claims_history', 1)"
    check("reader: feed of a masked table", reader.attempt(feed), [("***",)])
    check("we: the same feed", us.attempt(feed), [("I21",)])
    feed = f"SELECT DISTINCT entity FROM table_changes('{S}.claim_status_versions', 1)"
    check("reader: feed of a filtered table", reader.attempt(feed), [("life",)])
    old = f"SELECT DISTINCT loss_code FROM {S}.life_claims_history VERSION AS OF 2"
    check("reader: time travel", reader.attempt(old), "ERROR")
    us.sql(f"CREATE VIEW {S}.v_claims AS SELECT * FROM {S}.fact_claims")
    # Two $ signs as quotes, so that the YAML needs no escaping.
    us.sql(f"""CREATE VIEW {S}.mv_claims WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: {S}.fact_claims
fields:
  - name: entity
    expr: entity
measures:
  - name: claims
    expr: count(1)
$$""")
    view = f"SELECT entity, claim_id, loss_code FROM {S}.v_claims ORDER BY 1, 2"
    check("reader: a view that we own", reader.attempt(view), life)
    check(
        "reader: a metric view that we own",
        reader.attempt(METRIC),
        [("Unknown", "1"), ("life", "2")],
    )
    check(
        "we: the metric view",
        us.attempt(METRIC),
        [("Unknown", "1"), ("general", "2"), ("life", "2")],
    )
    # The erasure job must delete and purge in tables with a policy.
    us.sql(f"DELETE FROM {S}.life_claims_history WHERE claim_id = 'CL2'")
    us.sql(f"REORG TABLE {S}.life_claims_history APPLY (PURGE)")
    check("we: delete and purge in a masked table", us.attempt(LIFE_CODES), [("CL1", "I21")])

    # What a forgotten tag does, per kind of policy. All three at once, to wait only once.
    us.sql(f"UNSET TAG ON COLUMN {S}.life_claims_history.loss_code `data_class`")
    us.sql(f"UNSET TAG ON COLUMN {S}.claim_status_versions.entity `row_scope`")
    us.sql(f"UNSET TAG ON COLUMN {S}.fact_claims.entity `row_scope`")
    open_codes = [("CL1", "I21")]
    found = eventually(lambda: reader.attempt(LIFE_CODES), open_codes)
    check("no tag on the masked column: the real value, no error", found, open_codes)
    entities = f"SELECT DISTINCT entity FROM {S}.claim_status_versions ORDER BY 1"
    everyone = [("general",), ("life",)]
    found = eventually(lambda: reader.attempt(entities), everyone)
    check("no tag on the filtered column: all rows, no error", found, everyone)
    missing = "UC_ABAC_UNMATCHED_USING_ALIAS"
    check("no tag on the second column of a mask: refused", reader.attempt(FACTS), missing)
    tag_columns(us)
    check("tags back", eventually(lambda: reader.attempt(FACTS), life), life)
    if quick:
        return

    print("\nStep 5: two groups")
    join("general")
    both = [HIDDEN, *real(1, 2)[1:3], *life[1:]]
    found = eventually(lambda: reader.attempt(FACTS), both)
    check("one policy that asks for the group: both entities, only Life masked", found, both)
    us.sql(f"DROP POLICY filter_entity ON SCHEMA {S}")
    for entity in ("life", "general"):
        group = GROUPS[entity]
        us.sql(f"""CREATE FUNCTION {F}.only_{entity}(entity STRING) RETURNS BOOLEAN
            RETURN entity = '{entity}'""")
        create_policy(
            us,
            f"""CREATE POLICY filter_{entity} ON SCHEMA {S} ROW FILTER {F}.only_{entity}
            TO `{group}` FOR TABLES
            MATCH COLUMNS has_tag_value('row_scope', 'entity') AS entity USING COLUMNS (entity)""",
        )
    time.sleep(30)
    check("a policy per group: a member of two groups", reader.attempt(FACTS), "ERROR")
    for entity in ("life", "general"):
        us.sql(f"DROP POLICY filter_{entity} ON SCHEMA {S}")
    create_policies(us, me)

    print("\nStep 6: a full refresh")
    bundle("run", "governance_test", "--full-refresh-all")
    count = f"""SELECT count(*) FROM {CATALOG}.information_schema.column_tags
        WHERE schema_name = 'governance_test' AND tag_name IN ('data_class', 'row_scope')
          AND table_name NOT LIKE '\\\\_\\\\_%'"""
    check("the nine tags are still there", us.attempt(count), [("9",)])
    check("reader: still masked", eventually(lambda: reader.attempt(FACTS), both), both)
    # Claim 2 of Life, deleted in step 4, is back: the source still has it.
    check("status versions, no row twice", us.attempt(VERSIONS), [("general", "4"), ("life", "4")])

    print("\nStep 7: the control, without our exemption. We are in no group")
    create_policies(us, GROUPS["all_entities"])
    time.sleep(30)
    insert_changes(us, 3)
    try:
        bundle("run", "governance_test")
        print("          the update succeeded")
    except RuntimeError as error:
        print(f"          the update failed: {str(error)[-900:]}")
    create_policies(us, me)
    time.sleep(30)
    print(f"          stored in the materialized view: {us.attempt(FACTS)}")
    print(f"          stored in the status versions:   {us.attempt(VERSIONS)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--quick", action="store_true", help="stop after step 4")
    args = parser.parse_args()
    warehouse = args.warehouse_id
    client = WorkspaceClient()
    us, me = Identity(client, warehouse), client.current_user.me().user_name
    api = client.api_client.do

    # Refuse to start when something with one of our names exists: the clean-up would delete it.
    names = [group["displayName"] for group in api("GET", f"{SCIM}/Groups").get("Resources", [])]
    assert not set(names) & set(GROUPS.values()), "A test group already exists"
    assert not us.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'governance_test*'"), "The schema exists"

    found = list(client.service_principals.list(filter=f'displayName eq "{READER}"'))
    principal = found[0] if found else client.service_principals.create(display_name=READER)
    undo: list[tuple[str, Callable[[], Any]]] = []  # what to clean up, newest first

    def count_tables(when: str) -> None:
        """The quota is counted again at most every 30 minutes, so the time matters."""
        metastore = client.metastores.current().metastore_id
        quota = client.resource_quotas.get_quota("metastore", metastore, "table-quota").quota_info
        minutes = (time.time() - quota.last_refreshed_at / 1000) / 60
        here = us.sql(f"""SELECT count(*) FROM {CATALOG}.information_schema.tables
            WHERE table_schema LIKE 'governance_test%'""")[0][0]
        print(
            f"tables {when}: {here} in the test schemas; metastore {quota.quota_count} of"
            f" {quota.quota_limit}, counted {minutes:.0f} minutes ago",
            flush=True,
        )

    count_tables("before")
    try:
        secret = client.service_principal_secrets_proxy.create(principal.id, lifetime="3600s")
        secrets = client.service_principal_secrets_proxy
        undo.append(("secret", lambda: secrets.delete(principal.id, secret.id)))
        path = f"/api/2.0/permissions/warehouses/{warehouse}"
        before = api("GET", path)["access_control_list"]
        rule = {"service_principal_name": principal.application_id, "permission_level": "CAN_USE"}
        # PATCH adds a right. PUT would replace all rights.
        api("PATCH", path, body={"access_control_list": [rule]})

        def reset_warehouse() -> None:
            kept = []
            for entry in before:
                name = {
                    k: v for k, v in entry.items() if k.endswith("_name") and k != "display_name"
                }
                kept += [
                    name | {"permission_level": right["permission_level"]}
                    for right in entry["all_permissions"]
                    if not right["inherited"]
                ]
            api("PUT", path, body={"access_control_list": kept})

        undo.append(("right on the warehouse", reset_warehouse))
        ids: dict[str, str] = {}
        for entity, group in GROUPS.items():
            ids[entity] = api("POST", f"{SCIM}/Groups", body={"displayName": group})["id"]
            remove = lambda i=ids[entity]: api("DELETE", f"{SCIM}/Groups/{i}")  # noqa: E731
            undo.append((f"group {group}", remove))
        revoke = f"REVOKE USE CATALOG ON CATALOG {CATALOG} FROM `{principal.application_id}`"
        undo.append(("USE CATALOG", lambda: us.sql(revoke)))
        undo.append(("schema, policies and pipeline", lambda: bundle("destroy", "--auto-approve")))
        bundle("deploy")

        def join(entity: str) -> None:
            operation = {"op": "add", "path": "members", "value": [{"value": principal.id}]}
            schema = "urn:ietf:params:scim:api:messages:2.0:PatchOp"
            body = {"schemas": [schema], "Operations": [operation]}
            api("PATCH", f"{SCIM}/Groups/{ids[entity]}", body=body)

        # auth_type is explicit, so that the login of the environment is never used by accident.
        login = WorkspaceClient(
            host=client.config.host,
            client_id=principal.application_id,
            client_secret=secret.secret,
            auth_type="oauth-m2m",
        )
        run_tests(us, Identity(login, warehouse), me, join, args.quick)
    finally:
        print("\nStep 8: clean up")
        count_tables("at the end of the test")
        for what, action in reversed(undo):
            try:
                action()
                print(f"removed   {what}")
            except Exception as error:  # noqa: BLE001 - one failure must not stop the others
                print(f"NOT REMOVED {what}: {str(error)[:300]}")
    count_tables("after the clean-up")
    print(f"\n{sum(RESULTS)} of {len(RESULTS)} checks as expected")


if __name__ == "__main__":
    main()
