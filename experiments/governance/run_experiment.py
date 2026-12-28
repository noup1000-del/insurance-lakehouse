"""Test masks, row filters and grants with a second identity, before we build them (ADR 0009).

Place in the flow: none. Everything is in its own schema, insurance_dev.governance_test. In this
folder:

    python run_experiment.py --warehouse-id <id>            (all steps, about 13 minutes)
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
6. Fully refresh. Are the tags still there?
7. The control: the same policies without the exemption. What does the pipeline store now?
8. Clean up: the schema with its policies, groups, tag, rights and the secret. The service principal
   stays, without a secret and without rights.

Safety:
- Every policy is made by create_policy(), which can only attach to the test schema.
- The secret is valid for one hour, stays in the memory of this script and is never printed.

Exam §6: ABAC, row filters, column masks, least privilege. Exam §7: inheritance.
"""

import argparse
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from databricks.sdk.service.tags import TagPolicy, Value

CATALOG = "insurance_dev"
S = f"{CATALOG}.governance_test"
READER = "governance-test"
TAG = "gov_test_class"  # account-wide, so with a name that nothing else uses
GROUPS = {"life": "gov_test_life", "general": "gov_test_general"}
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


def create_policy(us: Identity, name: str, body: str) -> None:
    """The only place that makes a policy. ON SCHEMA is fixed, so it can never reach real tables."""
    us.sql(f"CREATE OR REPLACE POLICY {name} ON SCHEMA {S} {body}")


def create_policies(us: Identity, exempt: str) -> None:
    """`exempt` is the EXCEPT clause, or empty for the control in step 7."""
    # A table with one entity: every value is a diagnosis.
    create_policy(
        us,
        "mask_diagnosis",
        f"""COLUMN MASK {S}.hide_code TO `account users` {exempt} FOR TABLES
        MATCH COLUMNS has_tag_value('{TAG}', 'diagnosis') AS code ON COLUMN code""",
    )
    # A table with all entities: the mask also gets the entity of the row. The masked column itself
    # is always the first argument, USING COLUMNS gives the rest.
    create_policy(
        us,
        "mask_diagnosis_by_entity",
        f"""COLUMN MASK {S}.hide_code_by_entity TO `account users` {exempt} FOR TABLES
        MATCH COLUMNS has_tag_value('{TAG}', 'diagnosis_by_entity') AS code,
            has_tag_value('{TAG}', 'entity') AS entity
        ON COLUMN code USING COLUMNS (entity)""",
    )
    create_policy(
        us,
        "filter_entity",
        f"""ROW FILTER {S}.may_see_entity TO `account users` {exempt} FOR TABLES
        MATCH COLUMNS has_tag_value('{TAG}', 'entity') AS entity USING COLUMNS (entity)""",
    )


def insert_changes(us: Identity, number: int) -> None:
    """One claim per entity, that is reported and then approved."""
    rows = []
    for entity, code in (("life", "I21"), ("general", "FLOOD")):
        for hour, status in ((8, "REPORTED"), (9, "APPROVED")):
            at = f"TIMESTAMP '2026-01-0{number} 0{hour}:00:00'"
            rows.append(f"('{entity}', 'CL{number}', '{code}', '{status}', {at})")
    us.sql(f"INSERT INTO {S}.changes VALUES {', '.join(rows)}")


EVENTS = f"SELECT DISTINCT entity, claim_id, loss_code FROM {S}.claim_events ORDER BY 1, 2"
FACTS = f"SELECT entity, claim_id, loss_code FROM {S}.fact_claims ORDER BY 1, 2"
LIFE_CODES = f"SELECT DISTINCT claim_id, loss_code FROM {S}.life_claims_history ORDER BY 1"
VERSIONS = f"SELECT entity, count(*) FROM {S}.claim_status_versions GROUP BY 1 ORDER BY 1"
METRIC = f"SELECT entity, MEASURE(claims) FROM {S}.mv_claims GROUP BY 1 ORDER BY 1"


def real(*numbers: int) -> list[tuple]:
    """The unmasked rows of all entities."""
    codes = (("general", "FLOOD"), ("life", "I21"))
    return [(entity, f"CL{n}", code) for entity, code in codes for n in numbers]


def tag_columns(us: Identity) -> None:
    for table, column, value in (
        ("life_claims_history", "loss_code", "diagnosis"),
        ("claim_events", "loss_code", "diagnosis_by_entity"),
        ("claim_events", "entity", "entity"),
        ("fact_claims", "loss_code", "diagnosis_by_entity"),
        ("fact_claims", "entity", "entity"),
        ("claim_status_versions", "entity", "entity"),
    ):
        us.sql(f"SET TAG ON COLUMN {S}.{table}.{column} `{TAG}` = `{value}`")


def run_tests(
    us: Identity, reader: Identity, me: str, join: Callable[[str], None], quick: bool
) -> None:
    app = reader.client.config.client_id

    print("\nStep 1: load, and rights")
    # As early as possible: it took up to six minutes before a new group counted. Until then,
    # is_account_group_member() is false, so the filter shows no rows at all.
    join("life")
    us.sql(f"""CREATE TABLE {S}.changes
        (entity STRING, claim_id STRING, loss_code STRING, status STRING, changed_at TIMESTAMP)""")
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
    us.sql(f"CREATE FUNCTION {S}.hide_code(code STRING) RETURNS STRING RETURN '***'")
    us.sql(f"""CREATE FUNCTION {S}.hide_code_by_entity(code STRING, entity STRING) RETURNS STRING
        RETURN CASE WHEN entity = 'general' THEN code ELSE '***' END""")
    us.sql(f"""CREATE FUNCTION {S}.may_see_entity(entity STRING) RETURNS BOOLEAN
        RETURN is_account_group_member(concat('gov_test_', entity))""")
    tag_columns(us)
    create_policies(us, f"EXCEPT `{me}`")
    life = [("life", "CL1", "***")]
    check("reader: only Life, masked", eventually(lambda: reader.attempt(EVENTS), life), life)
    check("reader: the materialized view too", reader.attempt(FACTS), life)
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
    life = [("life", "CL1", "***"), ("life", "CL2", "***")]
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
    check("reader: a metric view that we own", reader.attempt(METRIC), [("life", "2")])
    check("we: the metric view", us.attempt(METRIC), [("general", "2"), ("life", "2")])
    # The erasure job must delete and purge in tables with a policy.
    us.sql(f"DELETE FROM {S}.life_claims_history WHERE claim_id = 'CL2'")
    us.sql(f"REORG TABLE {S}.life_claims_history APPLY (PURGE)")
    check("we: delete and purge in a masked table", us.attempt(LIFE_CODES), [("CL1", "I21")])

    # What a forgotten tag does, per kind of policy. All three at once, to wait only once.
    us.sql(f"UNSET TAG ON COLUMN {S}.life_claims_history.loss_code `{TAG}`")
    us.sql(f"UNSET TAG ON COLUMN {S}.claim_status_versions.entity `{TAG}`")
    us.sql(f"UNSET TAG ON COLUMN {S}.fact_claims.entity `{TAG}`")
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
    both = [*real(1, 2)[:2], *life]
    found = eventually(lambda: reader.attempt(FACTS), both)
    check("one policy that asks for the group: both entities, only Life masked", found, both)
    us.sql(f"DROP POLICY filter_entity ON SCHEMA {S}")
    for entity, group in GROUPS.items():
        us.sql(f"""CREATE FUNCTION {S}.only_{entity}(entity STRING) RETURNS BOOLEAN
            RETURN entity = '{entity}'""")
        create_policy(
            us,
            f"filter_{entity}",
            f"""ROW FILTER {S}.only_{entity} TO `{group}` FOR TABLES
            MATCH COLUMNS has_tag_value('{TAG}', 'entity') AS entity USING COLUMNS (entity)""",
        )
    time.sleep(30)
    check("a policy per group: a member of two groups", reader.attempt(FACTS), "ERROR")
    for entity in GROUPS:
        us.sql(f"DROP POLICY filter_{entity} ON SCHEMA {S}")
    create_policies(us, f"EXCEPT `{me}`")

    print("\nStep 6: a full refresh")
    bundle("run", "governance_test", "--full-refresh-all")
    count = f"""SELECT count(*) FROM {CATALOG}.information_schema.column_tags
        WHERE schema_name = 'governance_test' AND tag_name = '{TAG}'
          AND table_name NOT LIKE '\\\\_\\\\_%'"""
    check("the six tags are still there", us.attempt(count), [("6",)])
    check("reader: still masked", eventually(lambda: reader.attempt(FACTS), both), both)
    # Claim 2 of Life, deleted in step 4, is back: the source still has it.
    check("status versions, no row twice", us.attempt(VERSIONS), [("general", "4"), ("life", "4")])

    print("\nStep 7: the control, without the exemption. We are in no group")
    create_policies(us, "")
    time.sleep(30)
    insert_changes(us, 3)
    try:
        bundle("run", "governance_test")
        print("          the update succeeded")
    except RuntimeError as error:
        print(f"          the update failed: {str(error)[-900:]}")
    create_policies(us, f"EXCEPT `{me}`")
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
    assert not us.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'governance_test'"), "The schema exists"
    assert TAG not in [tag.tag_key for tag in client.tag_policies.list_tag_policies()], "Tag exists"

    found = list(client.service_principals.list(filter=f'displayName eq "{READER}"'))
    principal = found[0] if found else client.service_principals.create(display_name=READER)
    undo: list[tuple[str, Callable[[], Any]]] = []  # what to clean up, newest first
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
        # A governed tag only accepts the values in its list. An empty list accepts none.
        values = [Value(name=v) for v in ("diagnosis", "diagnosis_by_entity", "entity")]
        client.tag_policies.create_tag_policy(TagPolicy(tag_key=TAG, values=values))
        undo.append((f"tag {TAG}", lambda: client.tag_policies.delete_tag_policy(TAG)))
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
        for what, action in reversed(undo):
            try:
                action()
                print(f"removed   {what}")
            except Exception as error:  # noqa: BLE001 - one failure must not stop the others
                print(f"NOT REMOVED {what}: {str(error)[:300]}")
    print(f"\n{sum(RESULTS)} of {len(RESULTS)} checks as expected")


if __name__ == "__main__":
    main()
