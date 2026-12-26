"""Create the erasure log and its secret key (ADR 0003).

Place in the flow: beside all layers. Silver (planned) will leave out everyone in
`governance.erasure_log`, and the erasure job (planned) will fill it. This script runs once per
environment, by hand:

    python scripts/setup_erasure.py --target dev

Steps:
1. Read the names of the catalog, schema and scope from the bundle.
2. Create the secret scope, if it does not exist.
3. Create a random key in it, if there is none.
4. Create the empty table, if it does not exist.

It is safe to run again: nothing that exists is changed. That matters most for the key. The log
holds hashes made with it, so a new value would silently stop blocking everyone erased before.

Why not in the bundle: the bundle could create the scope, but a random value for the key does not
belong in a file that is deployed from Git.

Exam: Ensuring Data Security and Compliance (secret scopes, right to erasure).
"""

import argparse
import json
import os
import secrets
import subprocess
from typing import Any

KEY = "erasure-hmac-v1"  # A new secret gets a new version, and the old one stays (ADR 0003)

# One row per request and key. The hashes are HMAC-SHA256 of "<entity>:<key_kind>:<id>" as uppercase
# hex. There are no plain IDs: ours are sequential, so anyone could hash them all and compare.
# IF NOT EXISTS: running the script again never touches the log.
ERASURE_LOG = """
    CREATE TABLE IF NOT EXISTS {table} (
        request_id STRING NOT NULL COMMENT 'Erasure request of the source system',
        entity STRING NOT NULL COMMENT 'Legal entity the request belongs to',
        key_kind STRING NOT NULL COMMENT 'customer, policy or national_id',
        key_hash STRING NOT NULL COMMENT 'Keyed hash of the ID, never the ID itself',
        key_version INT NOT NULL COMMENT 'Version of the secret that made the hash',
        requested_at TIMESTAMP NOT NULL COMMENT 'When the customer asked',
        landing_done_at TIMESTAMP COMMENT 'When the landing files were rewritten',
        bronze_done_at TIMESTAMP COMMENT 'When bronze and the checked events were cleaned',
        quarantine_done_at TIMESTAMP COMMENT 'When the quarantine tables were cleaned',
        silver_done_at TIMESTAMP COMMENT 'When silver was cleaned',
        gold_done_at TIMESTAMP COMMENT 'When gold was refreshed',
        closed_at TIMESTAMP COMMENT 'When VACUUM had run and the check found nothing'
    ) COMMENT 'Who must stay erased, as keyed hashes. Restricted: do not grant access to users.'
"""


# Runs a CLI command and returns its JSON. `text` goes in through standard input, so that a secret
# never shows up in the list of running processes or in the shell history.
def databricks(*args: str, text: str | None = None) -> Any:  # noqa: ANN401
    result = subprocess.run(
        ["databricks", *args, "-o", "json"], input=text, capture_output=True, text=True
    )
    if result.returncode:
        raise SystemExit(f"databricks {args[0]} {args[1]} failed: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else None


# Creates the scope and the key. Only the names are read back, never the value.
def create_key(scope: str) -> None:
    if scope not in {item["name"] for item in databricks("secrets", "list-scopes") or []}:
        # By default only the creator gets access (MANAGE). Without that, every user could test IDs.
        databricks("secrets", "create-scope", scope)
        print(f"created scope {scope}")
    if KEY in {item["key"] for item in databricks("secrets", "list-secrets", scope) or []}:
        print(f"kept the existing key {KEY}")
        return
    databricks("secrets", "put-secret", scope, KEY, text=secrets.token_hex(32))  # 256 random bits
    print(f"created key {KEY}")


# Creates the table through Databricks Connect.
def create_log(table: str) -> None:
    # On Databricks compute these point to the local session, and Connect cannot use them.
    for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
        os.environ.pop(name, None)
    from databricks.connect import DatabricksSession

    session = DatabricksSession.builder.serverless(True).getOrCreate()
    session.sql(ERASURE_LOG.format(table=table))
    print(f"{table} exists, with {session.table(table).count()} rows")


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the erasure log and its secret key.")
    parser.add_argument("--target", required=True, help="bundle target, such as dev")
    target = parser.parse_args().target
    # From the bundle, so the names are the same as those the pipeline uses.
    summary = databricks("bundle", "validate", "-t", target)
    names = {name: variable["value"] for name, variable in summary["variables"].items()}
    create_key(names["secret_scope"])
    create_log(f"{names['catalog']}.{names['governance_schema']}.erasure_log")


if __name__ == "__main__":
    main()
