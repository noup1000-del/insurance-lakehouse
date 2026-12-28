"""Run tests 3 and 4 of ADR 0005: late rows after a delete or an erasure, and a refused snapshot.

Place in the flow: none. This script plays the source systems and the erasure job; the pipeline is
the real one, in its own schemas. All people are fictional. In this folder:

    databricks bundle deploy
    python ../../scripts/setup_erasure.py --target dev   (creates the log and a key for this test)
    python run_experiment.py
    databricks bundle destroy                            (and delete the secret scope silver-test)

Everyone has a chain: customer n has policy n, with claim n and payment n. Only the policy knows the
customer, and the claim and the payment know only the policy. So the erasure log needs the hash of
the customer and that of each policy (ADR 0003). A claim event also knows only the policy, but all
entities share one table for it, silver.claim_events.

Steps. Each one ends with a check, and the first difference stops the script:
1. Load two Life days and the General changes. General deletes customer 2, and the chains 7 and 8.
2. Play the erasure job: the chains Life 3 and General 7 are logged and removed from bronze and
   silver. The chains Life 4 and General 8 are removed in the same way, but NOT logged. They are the
   control.
3. Deliver late rows for all of them, half of the Life customers of day 4, and a complete day 5.
4. Deliver the rest of day 4, and an erasure request for General 1.
5. Delete the claims of General 1 in the silver history only.
6. Fully refresh the claims history of General.

What must happen, and why:
- General 2, only deleted: stays out, because AUTO CDC remembers the delete (tombstone).
- Life 3 and General 7, erased: the whole chain stays out, because of the filter on the erasure log.
- Life 4 and General 8, the control: the whole chain comes back. Our own DELETE also removed the
  tombstone. If they stayed out too, this test would not prove that the filter does the work.
- General 3 has the same IDs as the erased Life 3, and stays: a request covers one entity.
- Policy 9 of the erased General 7 was still unknown when the request was logged. The policy stays
  out by its customer. Its claim comes THROUGH: it knows only a policy that is not in the log. The
  erasure job must therefore search again for late rows (ADR 0003, section 5).
- Late claim events for the same policies behave like the claims, in the shared table: that of an
  erased policy stays out, those of the control and of the same policy ID in another entity come in.
- Life waits at day 4 and does not jump to day 5, while General continues.
- silver.claim_status_versions equals the claims history after every load. It reads a change data
  feed, so a delete in the history must arrive there by itself (steps 3 and 5), and a full refresh
  of its source must not give rows twice (step 6).
- gold.claim_status_history has the same rows without the people who have an erasure request, also
  when that request comes after their claims were loaded (step 4). ADR 0003, section 8.

Run it only on a fresh deployment, because the pipeline remembers what it has loaded.

The results of 2026-12-27 are in ADR 0005, and those of the status history in ADR 0003.

Exam §6: right to erasure. Exam §1: AUTO CDC (tombstones, snapshots). Exam §5: Change Data Feed.
"""

import base64
import csv
import hmac
import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))  # for the field names of the sources

from databricks.connect import DatabricksSession  # noqa: E402

from generator.sources import load_sources  # noqa: E402

# The bundle in this folder creates these.
S = "insurance_dev.silver_test"
FILES = "dbfs:/Volumes/insurance_dev/silver_test/files"
SCOPE = "silver-test"
SOURCES = load_sources().entities
# Domain -> prefix of its IDs and the standard name of its key.
DOMAINS = {
    "customers": ("CU", "customer_id"),
    "policies": ("PO", "policy_id"),
    "claims": ("CL", "claim_id"),
    "payments": ("PA", "payment_id"),
}
LIFE = range(1, 61)  # 60 customers: enough to miss two and still have 95% of the keys

for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
    os.environ.pop(name, None)  # on Databricks these point to the local session
spark = DatabricksSession.builder.serverless(True).getOrCreate()


# Building the files. The formats are those of the generator (generator/feeds.py).


def key(domain: str, number: int) -> str:
    return f"{DOMAINS[domain][0]}{number:07d}"


# The codes that differ per entity.
CODES = {
    "life": {"gender": "F", "product_code": "TL", "customers": "A", "policies": "A"}
    | {"claims": "R", "payments": "D"},
    "general": {"gender": 2, "product_code": 10, "customers": 1, "policies": 1}
    | {"claims": 1, "payments": 1},
}


def record(entity: str, domain: str, number: int, **changes: object) -> dict:
    """One source row with the field names of that source. Fields we do not need stay empty."""
    codes = CODES[entity]
    values = {
        "customer_name": f"Test Person {number}",
        "full_name": f"Test Person {number}",
        "birth_date": "1980-01-01",
        "gender": codes["gender"],
        "city": "Jakarta",
        "customer_id": key("customers", number),
        "policy_id": key("policies", number),
        "product_code": codes["product_code"],
        "start_date": "2026-01-01",
        "end_date": "2026-12-31",
        "sum_insured": 1000000,
        "premium_amount": 1500,
        "loss_date": "2026-01-01",
        "reported_date": "2026-01-01",
        "claimed_amount": 1000,
        "due_date": "2026-01-01",
        "amount": 1500,
        "updated_at": "2026-01-01T08:00:00.000000+00:00",
        DOMAINS[domain][1]: key(domain, number),
        "status": codes[domain],
    } | changes
    return {field: values.get(field) for field in SOURCES[entity].tables[domain].fields}


def life_file(domain: str, day: int, numbers: list[int], suffix: str = "") -> tuple[str, str]:
    """One CSV snapshot file. Customer 1 moves on day 4 and customer 2 on day 5."""
    rows = []
    for number in numbers:
        moved = domain == "customers" and (number, day) in ((1, 4), (1, 5), (2, 5))
        at = f"2026-01-{day:02d}T08:00:00.000000+00:00"
        changes = {"city": "Medan", "updated_at": at} if moved else {}
        rows.append(
            {"snapshot_date": f"2026-01-{day:02d}", **record("life", domain, number, **changes)}
        )
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    path = f"life/{domain}/ingest_date=2026-01-{day:02d}/{domain}_202601{day:02d}{suffix}.csv"
    return path, buffer.getvalue()


def change(operation: str, domain: str, number: int, time: str, **changes: object) -> tuple:
    """One CDC row of General, with its domain. `time` is a day and an hour.

    A delete holds only the key.
    """
    day, hour = time.split()
    at = f"2026-01-{day}T{hour}:00:00.000000+00:00"
    data = record("general", domain, number, updated_at=at, **changes)
    if operation == "D":
        data = {DOMAINS[domain][1]: key(domain, number)}
    return domain, json.dumps({"op": operation, "sequence_ts": at, "data": data}) + "\n"


def general_files(day: int, changes: list[tuple]) -> list[tuple[str, str]]:
    files = []
    for domain in DOMAINS:
        if lines := [line for name, line in changes if name == domain]:
            folder = f"general/{domain}/ingest_date=2026-01-{day:02d}"
            files.append((f"{folder}/{domain}_202601{day:02d}.jsonl", "".join(lines)))
    return files


def event_file(entity: str, numbers: list[int]) -> tuple[str, str]:
    """One file of day 3 with an event for claim n of policy n, in the format of the generator."""
    lines = [
        json.dumps(
            {
                "event_id": f"{entity}-{number}",
                "event_type": "CLAIM_REPORTED",
                "event_ts": "2026-01-01T20:00:00.000000+00:00",
                "entity": entity,
                "claim": {
                    "claim_id": key("claims", number),
                    "policy_id": key("policies", number),
                    "loss": {"date": "2026-01-01", "code": "X"},
                    "amounts": {"claimed": 1000, "approved": None},
                },
            }
        )
        + "\n"
        for number in numbers
    ]
    folder = f"{entity}/claim_events/ingest_date=2026-01-03"
    return f"{folder}/claim_events_20260103T00.jsonl", "".join(lines)


def request_file(number: int) -> tuple[str, str]:
    """An erasure request for one customer of General. Gold leaves such a person out."""
    row = {"request_id": f"ER{number:07d}", "customer_id": key("customers", number)}
    row["requested_at"] = "2026-01-03T00:00:00.000000+00:00"
    folder = "general/erasure_requests/ingest_date=2026-01-03"
    return f"{folder}/erasure_requests_{number}.jsonl", json.dumps(row) + "\n"


# The same operation for the whole chain of some customers.
def chain(operation: str, numbers: list[int], time: str) -> list[tuple]:
    return [change(operation, domain, n, time) for domain in DOMAINS for n in numbers]


# Running and checking.


def run(*command: str) -> str:
    result = subprocess.run(command, capture_output=True, text=True, cwd=Path(__file__).parent)
    if result.returncode:
        raise SystemExit(
            f"{' '.join(command[:4])} failed:\n{(result.stdout + result.stderr)[-3000:]}"
        )
    return result.stdout


def deliver_and_load(files: list[tuple[str, str]], *options: str) -> None:
    """Upload the files and run one update of the pipeline."""
    with tempfile.TemporaryDirectory() as folder:
        for path, text in files:
            target = Path(folder, path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8", newline="\n")
        if files:
            run("databricks", "fs", "cp", "-r", folder, FILES)
    run("databricks", "bundle", "run", "silver_test", *options)


def check(what: str, query: str, expected: list) -> None:
    found = [tuple(row) if len(row) > 1 else row[0] for row in spark.sql(query).collect()]
    if found != expected:
        raise SystemExit(f"FAILED {what}\n  expected {expected}\n  found    {found}")
    print(f"ok     {what}: {found}")


# How many current rows, versions and open versions each number has in one silver table.
def presence(entity: str, domain: str, numbers: list[int]) -> str:
    ids = ", ".join(f"({n}, '{key(domain, n)}')" for n in numbers)
    table, column = f"{S}.{entity}_{domain}", DOMAINS[domain][1]
    return f"""
        SELECT n, (SELECT count(*) FROM {table} t WHERE t.{column} = id) AS now,
            (SELECT count(*) FROM {table}_history h WHERE h.{column} = id) AS versions,
            (SELECT count(*) FROM {table}_history h WHERE h.{column} = id
                AND __END_AT IS NULL) AS open_versions
        FROM VALUES {ids} AS v(n, id) ORDER BY n"""


# The same expectation for the customers, policies, claims and payments of a chain.
def check_chain(what: str, entity: str, expected: dict[int, tuple[int, int, int]]) -> None:
    rows = [(number, *counts) for number, counts in expected.items()]
    for domain in DOMAINS:
        check(f"{what} [{domain}]", presence(entity, domain, list(expected)), rows)


def check_status(what: str, left_out: list[int]) -> None:
    """silver.claim_status_versions must equal the claims history. Gold must have the same rows,
    but without some claims of General.
    """
    silver = " UNION ALL ".join(
        f"""SELECT '{entity}' AS entity, claim_id, policy_id, status,
            CAST(__START_AT AS TIMESTAMP) AS status_from, CAST(__END_AT AS TIMESTAMP) AS status_to
            FROM {S}.{entity}_claims_history"""
        for entity in ("life", "syariah", "general")
    )
    ids = ", ".join(f"'{key('claims', n)}'" for n in left_out) or "''"
    kept = f"SELECT * FROM ({silver}) WHERE NOT (entity = 'general' AND claim_id IN ({ids}))"
    for table, expected in (("claim_status_versions", silver), ("claim_status_history", kept)):
        found = f"SELECT * FROM {S}.{table}"
        # EXCEPT ALL and not EXCEPT: that one removes duplicates first, and would hide a double row.
        check(
            f"{table}: {what}",
            f"""SELECT (SELECT count(*) FROM (({expected}) EXCEPT ALL {found})) AS missing,
                (SELECT count(*) FROM ({found} EXCEPT ALL ({expected}))) AS extra,
                (SELECT count(*) > 0 FROM {S}.{table}) AS has_rows""",
            [(0, 0, True)],
        )


def statuses(entity: str, number: int, table: str = "claim_status_history") -> str:
    return f"""SELECT status, status_to IS NULL AS now FROM {S}.{table}
        WHERE entity = '{entity}' AND claim_id = '{key("claims", number)}' ORDER BY status_from"""


def log_erasure(entity: str, number: int) -> None:
    """Log the customer and their policy. Hash in Python: SQL refuses to store a value that was made
    with secret() (ADR 0003).
    """
    secret = json.loads(
        run("databricks", "secrets", "get-secret", SCOPE, "erasure-hmac-v1", "-o", "json")
    )["value"]
    rows = []
    for kind, domain in (("customer", "customers"), ("policy", "policies")):
        text = f"{entity}:{kind}:{key(domain, number)}"
        digest = hmac.new(base64.b64decode(secret), text.encode(), "sha256").hexdigest().upper()
        rows.append(f"('ER{number}', '{entity}', '{kind}', '{digest}', 1, current_timestamp())")
    spark.sql(f"""INSERT INTO {S}.erasure_log
            (request_id, entity, key_kind, key_hash, key_version, requested_at)
        VALUES {", ".join(rows)}""")


def remove(entity: str, numbers: list[int]) -> None:
    """Delete the whole chains from bronze and silver, as the erasure job will do."""
    data = "data." if entity == "general" else ""
    for domain, (_, column) in DOMAINS.items():
        ids = ", ".join(f"'{key(domain, n)}'" for n in numbers)
        for table in ("raw_events", "checked_events"):
            spark.sql(f"""DELETE FROM {S}.{table} WHERE entity = '{entity}'
                AND event_type = '{domain}' AND payload:{data}{column}::string IN ({ids})""")
        for table in (f"{entity}_{domain}", f"{entity}_{domain}_history"):
            spark.sql(f"DELETE FROM {S}.{table} WHERE {column} IN ({ids})")


def main() -> None:
    there, closed, gone = (1, 1, 1), (0, 1, 0), (0, 0, 0)

    print("Step 1: first load")
    first = [*chain("I", [1, 3, 7, 8], "01 08"), change("I", "customers", 2, "01 08")]
    # Claim 10 moves a step within this load. Only the history has both statuses.
    first += [change("I", "claims", 10, "01 08", policy_id=key("policies", 1))]
    deletes = [*chain("D", [7, 8], "02 10"), change("D", "customers", 2, "02 10")]
    deletes += [change("U", "claims", 10, "02 09", policy_id=key("policies", 1), status=2)]
    files = [life_file(domain, day, LIFE) for domain in DOMAINS for day in (1, 2)]
    deliver_and_load([*files, *general_files(1, first), *general_files(2, deletes)])
    check_chain("Life 3 and 4 are there", "life", {3: there, 4: there})
    check_chain(
        "General 7 and 8 are deleted, with a closed version",
        "general",
        {1: there, 3: there, 7: closed, 8: closed},
    )
    check_status("equals silver", [])
    both = [("REPORTED", False), ("UNDER_REVIEW", True)]
    check("status history: two steps in one load", statuses("general", 10), both)

    print("Step 2: erase Life 3 and General 7; remove Life 4 and General 8 without logging them")
    log_erasure("life", 3)
    log_erasure("general", 7)
    remove("life", [3, 4])
    remove("general", [7, 8])
    check_chain("Life 3 and 4 are gone", "life", {3: gone, 4: gone})
    check_chain("General 7 and 8 are gone", "general", {7: gone, 8: gone})
    check(
        "status history: Life 3 is still there until the next load",
        statuses("life", 3),
        [("REPORTED", True)],
    )

    print("Step 3: late rows, half of the Life customers of day 4, and a complete day 5")
    remaining = [number for number in LIFE if number not in (3, 4)]  # the source deleted them
    files = [life_file(domain, 3, remaining) for domain in DOMAINS]
    files += [life_file(domain, 3, [3, 4], "_late") for domain in DOMAINS]
    files += [life_file("customers", 4, remaining[::2]), life_file("customers", 5, remaining)]
    # Changed on day 1, before the deletes of day 2, but delivered on day 3.
    late = [*chain("U", [7, 8], "01 20"), change("U", "customers", 2, "01 20", city="Medan")]
    # New on day 3: customer 5, and policy 9 of the erased customer 7 with its claim.
    new = [change("I", "customers", 5, "03 08"), change("I", "claims", 9, "01 21")]
    new += [change("I", "policies", 9, "01 21", customer_id=key("customers", 7))]
    # Policy 3 is erased at Life but not at General, and policy 7 the other way round.
    files += [event_file("life", [3, 4, 7]), event_file("general", [3, 7, 8, 9])]
    new += [change("U", "claims", 10, "03 09", policy_id=key("policies", 1), status=3)]
    # The control General 8 comes back in silver. With a request, gold must leave it out.
    files += [request_file(8)]
    deliver_and_load([*files, *general_files(3, [*late, *new])])
    check(
        "the late rows passed the gate, so only silver can have stopped them",
        f"""SELECT entity, count(*) FROM {S}.checked_events
            WHERE ingest_date = '2026-01-03' AND size(_quarantine_reasons) = 0
              AND (operation = 'U' OR _file_path LIKE '%_late.csv')
            GROUP BY entity ORDER BY entity""",
        [("general", 10), ("life", 8)],
    )
    check_status("follows the deletes in silver, and leaves out General 8", [8])
    check("status history: the erased Life 3 is gone", statuses("life", 3), [])
    three = [("REPORTED", False), ("UNDER_REVIEW", False), ("APPROVED", True)]
    check("status history: a later step closes the one before", statuses("general", 10), three)
    check_chain(
        "test 3, General: erased 7 stays out, control 8 is back",
        "general",
        {1: there, 3: there, 7: gone, 8: there},
    )
    check_chain("test 3, Life: erased 3 stays out, control 4 is back", "life", {3: gone, 4: there})
    check(
        "test 3, General: deleted 2 stays out, new 5 is loaded",
        presence("general", "customers", [2, 5]),
        # The late change of 2 is a real version from before the delete: history, but not current.
        [(2, 0, 2, 0), (5, 1, 1, 1)],
    )
    check(
        "known gap: the unknown policy 9 of erased customer 7 stays out",
        presence("general", "policies", [9]),
        [(9, *gone)],
    )
    check(
        "known gap: but its claim comes through",
        presence("general", "claims", [9]),
        [(9, *there)],
    )
    check(
        "the late events passed the gate too",
        f"""SELECT entity, count(*) FROM {S}.checked_events
            WHERE event_type = 'claim_events' AND size(_quarantine_reasons) = 0
            GROUP BY entity ORDER BY entity""",
        [("general", 4), ("life", 3)],
    )
    check(
        "test 3, claim_events: erased Life 3 and General 7 stay out; the control, the same IDs in "
        "the other entity and the known gap (General 9) come in",
        f"SELECT event_id FROM {S}.claim_events ORDER BY event_id",
        ["general-3", "general-8", "general-9", "life-4", "life-7"],
    )
    check(
        "test 4: only Life day 4 is refused",
        f"SELECT domain, day::string FROM {S}.snapshot_days WHERE NOT is_accepted",
        [("customers", "2026-01-04")],
    )
    state = f"""
        SELECT count_if(__END_AT IS NULL) AS now, count_if(__END_AT IS NOT NULL) AS closed,
            max(__START_AT)::string AS last_start FROM {S}.life_customers_history"""
    # 59 = 60 without the erased one. Day 3 is the start of the control, who came back that day.
    check("test 4: Life waits at day 3, nobody is deleted", state, [(59, 0, "2026-01-03")])

    print("Step 4: the rest of day 4")
    # The same day under another name: Auto Loader reads each path only once.
    deliver_and_load([life_file("customers", 4, remaining[1::2], "_rest"), request_file(1)])
    # The claims of General 1 were loaded before the request. Gold drops them, silver waits for the
    # erasure job.
    check("status history: a later request cleans gold", statuses("general", 10), [])
    in_silver = statuses("general", 10, "claim_status_versions")
    check("status versions: silver still has them", in_silver, three)
    check_status("only General 1 and 8 are left out", [1, 8, 10])
    check(
        "test 4: Life loaded day 4 and then day 5",
        f"""SELECT customer_id, city, __START_AT::string, __END_AT::string
            FROM {S}.life_customers_history WHERE customer_id IN
            (SELECT customer_id FROM {S}.life_customers_history WHERE __END_AT IS NOT NULL)
            ORDER BY customer_id, __START_AT""",
        [
            (key("customers", 1), "Jakarta", "2026-01-01", "2026-01-04"),
            (key("customers", 1), "Medan", "2026-01-04", None),
            (key("customers", 2), "Jakarta", "2026-01-01", "2026-01-05"),
            (key("customers", 2), "Medan", "2026-01-05", None),
        ],
    )
    check("test 4: still 59 current", f"SELECT count(*) FROM {S}.life_customers", [59])
    check_chain("the erased chain is still out", "life", {3: gone})

    print("Step 5: delete the claims of General 1 in the silver history only")
    ids = f"'{key('claims', 1)}', '{key('claims', 10)}'"
    spark.sql(f"DELETE FROM {S}.general_claims_history WHERE claim_id IN ({ids})")
    deliver_and_load([])
    check("status versions: the delete arrives through the feed", in_silver, [])
    check_status("equals silver", [8])

    print("Step 6: fully refresh the claims history of General")
    target = f"{S}.general_claims_history"
    # The flag is repeated per table: the CLI refuses a list with commas.
    refresh = [f"--refresh={S}.{t}" for t in ("claim_status_versions", "claim_status_history")]
    deliver_and_load([], f"--full-refresh={target}", *refresh)
    # The claims 1 and 10 are back in silver, because bronze still had them.
    check_status("no row twice, and the person with a request stays out", [1, 8, 10])
    print("All checks passed.")


if __name__ == "__main__":
    main()
