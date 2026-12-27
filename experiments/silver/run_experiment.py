"""Run tests 3 and 4 of ADR 0005: late rows after a delete or an erasure, and a refused snapshot.

Place in the flow: none. This script plays the source systems and the erasure job; the pipeline is
the real one, in its own schemas. All people are fictional. In this folder:

    databricks bundle deploy
    python ../../scripts/setup_erasure.py --target dev   (creates the log and a key for this test)
    python run_experiment.py
    databricks bundle destroy                            (and delete the secret scope silver-test)

Steps. Each one ends with a check, and the first difference stops the script:
1. Load two Life days and the General changes. General deletes customers 2, 7 and 8.
2. Play the erasure job: Life 3 and General 7 are logged and removed from bronze and silver. Life 4
   and General 8 are removed in the same way, but NOT logged. They are the control.
3. Deliver late rows for all of them, half of Life day 4, and a complete day 5.
4. Deliver the rest of day 4.

What must happen, and why:
- General 2, only deleted: stays out, because AUTO CDC remembers the delete (tombstone).
- Life 3 and General 7, erased: stay out, because of the filter on the erasure log.
- Life 4 and General 8, the control: come back. Our own DELETE also removed the tombstone. If they
  stayed out too, this test would not prove that the filter does the work.
- General 3 has the same ID as the erased Life 3, and stays: a request covers one entity.
- Life waits at day 4 and does not jump to day 5, while General continues.

Run it only on a fresh deployment, because the pipeline remembers what it has loaded.

All checks passed on 2026-12-27. The results are in ADR 0005.

Exam §6: right to erasure. Exam §1: AUTO CDC (tombstones, snapshots).
"""

import base64
import csv
import hmac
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
FIELDS = {name: list(t.fields) for name, t in load_sources().entities["life"].tables.items()}
LIFE = range(1, 61)  # 60 customers: enough to miss two and still have 95% of the keys

for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
    os.environ.pop(name, None)  # on Databricks these point to the local session
spark = DatabricksSession.builder.serverless(True).getOrCreate()


# Building the files. The formats are those of the generator (generator/feeds.py).


def customer_id(number: int) -> str:
    return f"CU{number:07d}"


def life_customers(day: int, numbers: list[int], *, late: bool = False) -> tuple[str, str]:
    """One CSV snapshot file. Customer 1 moves on day 4 and customer 2 on day 5."""
    rows = []
    for number in numbers:
        moved = (number == 1 and day >= 4) or (number == 2 and day >= 5)
        row = dict.fromkeys(FIELDS["customers"], "")
        row |= {
            "customer_id": customer_id(number),
            "full_name": f"Test Person {number}",
            "birth_date": "1980-01-01",
            "gender": "F",
            "city": "Medan" if moved else "Jakarta",
            "status": "A",
            "updated_at": f"2026-01-{day if moved else 1:02d}T08:00:00.000000+00:00",
        }
        rows.append(row)
    return csv_file("customers", day, rows, "_late" if late else "")


def csv_file(domain: str, day: int, rows: list[dict], suffix: str = "") -> tuple[str, str]:
    lines = [["snapshot_date", *FIELDS[domain]]]
    lines += [[f"2026-01-{day:02d}", *row.values()] for row in rows]
    with tempfile.TemporaryFile("w+", encoding="utf-8", newline="") as file:
        csv.writer(file, lineterminator="\n").writerows(lines)
        file.seek(0)
        text = file.read()
    path = f"life/{domain}/ingest_date=2026-01-{day:02d}/{domain}_202601{day:02d}{suffix}.csv"
    return path, text


# Bronze has one flow per Life table, and Auto Loader fails on a folder that does not exist.
def other_life_tables() -> list[tuple[str, str]]:
    files = []
    for domain, status in (("policies", "A"), ("claims", "R"), ("payments", "D")):
        row = dict.fromkeys(FIELDS[domain], "")
        row |= {FIELDS[domain][0]: "X0000001", "status": status}
        files.append(csv_file(domain, 1, [row]))
    return files


def change(operation: str, number: int, time: str, city: str = "Jakarta") -> str:
    """One CDC row of General. `time` is a day and an hour. A delete holds only the key."""
    data = {"customer_id": customer_id(number)}
    day, hour = time.split()
    at = f"2026-01-{day}T{hour}:00:00.000000+00:00"
    if operation != "D":
        data |= {"customer_name": f"Test Person {number}", "national_id": "", "gender": 2}
        data |= {"birth_date": "1980-01-01", "city": city, "status": 1, "updated_at": at}
    return json.dumps({"op": operation, "sequence_ts": at, "data": data}) + "\n"


def general_customers(day: int, changes: list[str]) -> tuple[str, str]:
    folder = f"general/customers/ingest_date=2026-01-{day:02d}"
    return f"{folder}/customers_202601{day:02d}.jsonl", "".join(changes)


# Running and checking.


def run(*command: str) -> str:
    result = subprocess.run(command, capture_output=True, text=True, cwd=Path(__file__).parent)
    if result.returncode:
        raise SystemExit(
            f"{' '.join(command[:4])} failed:\n{(result.stdout + result.stderr)[-3000:]}"
        )
    return result.stdout


def deliver_and_load(files: list[tuple[str, str]]) -> None:
    """Upload the files and run one update of the pipeline."""
    with tempfile.TemporaryDirectory() as folder:
        for path, text in files:
            target = Path(folder, path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8", newline="\n")
        run("databricks", "fs", "cp", "-r", folder, FILES)
    run("databricks", "bundle", "run", "silver_test")


def check(what: str, query: str, expected: list) -> None:
    found = [tuple(row) if len(row) > 1 else row[0] for row in spark.sql(query).collect()]
    if found != expected:
        raise SystemExit(f"FAILED {what}\n  expected {expected}\n  found    {found}")
    print(f"ok     {what}: {found}")


# How many current rows and versions each customer has, for the customers this test is about.
def presence(entity: str, numbers: list[int]) -> str:
    ids = ", ".join(f"({n}, '{customer_id(n)}')" for n in numbers)
    table = f"{S}.{entity}_customers"
    return f"""
        SELECT n, (SELECT count(*) FROM {table} t WHERE t.customer_id = id) AS now,
            (SELECT count(*) FROM {table}_history h WHERE h.customer_id = id) AS versions,
            (SELECT count(*) FROM {table}_history h WHERE h.customer_id = id
                AND __END_AT IS NULL) AS open_versions
        FROM VALUES {ids} AS v(n, id) ORDER BY n"""


def log_erasure(entity: str, number: int) -> None:
    """Hash in Python: SQL refuses to store a value that was made with secret() (ADR 0003)."""
    secret = json.loads(
        run("databricks", "secrets", "get-secret", SCOPE, "erasure-hmac-v1", "-o", "json")
    )["value"]
    text = f"{entity}:customer:{customer_id(number)}"
    digest = hmac.new(base64.b64decode(secret), text.encode(), "sha256").hexdigest().upper()
    spark.sql(f"""INSERT INTO {S}.erasure_log
            (request_id, entity, key_kind, key_hash, key_version, requested_at)
        VALUES ('ER{number}', '{entity}', 'customer', '{digest}', 1, current_timestamp())""")


def remove(entity: str, numbers: list[int]) -> None:
    """Delete from bronze and silver, as the erasure job will do."""
    ids = ", ".join(f"'{customer_id(n)}'" for n in numbers)
    field = "payload:data.customer_id" if entity == "general" else "payload:customer_id"
    for table in ("raw_events", "checked_events"):
        spark.sql(f"""DELETE FROM {S}.{table} WHERE entity = '{entity}'
            AND event_type = 'customers' AND {field}::string IN ({ids})""")
    for table in (f"{entity}_customers", f"{entity}_customers_history"):
        spark.sql(f"DELETE FROM {S}.{table} WHERE customer_id IN ({ids})")


def main() -> None:
    print("Step 1: first load")
    first = [change("I", number, "01 08") for number in (1, 2, 3, 7, 8)]
    deletes = [change("D", number, "02 10") for number in (2, 7, 8)]
    files = [life_customers(1, LIFE), life_customers(2, LIFE), *other_life_tables()]
    deliver_and_load([*files, general_customers(1, first), general_customers(2, deletes)])
    check("Life 3 and 4 are there", presence("life", [3, 4]), [(3, 1, 1, 1), (4, 1, 1, 1)])
    check(
        "General 2, 7 and 8 are deleted, with a closed version",
        presence("general", [1, 2, 3, 7, 8]),
        [(1, 1, 1, 1), (2, 0, 1, 0), (3, 1, 1, 1), (7, 0, 1, 0), (8, 0, 1, 0)],
    )

    print("Step 2: erase Life 3 and General 7; remove Life 4 and General 8 without logging them")
    log_erasure("life", 3)
    log_erasure("general", 7)
    remove("life", [3, 4])
    remove("general", [7, 8])
    check("Life 3 and 4 are gone", presence("life", [3, 4]), [(3, 0, 0, 0), (4, 0, 0, 0)])
    check("General 7 and 8 are gone", presence("general", [7, 8]), [(7, 0, 0, 0), (8, 0, 0, 0)])

    print("Step 3: late rows, half of Life day 4, and a complete day 5")
    remaining = [number for number in LIFE if number not in (3, 4)]  # the source deleted them
    # Changed on day 1, before the deletes of day 2, but delivered on day 3. 5 is a new customer.
    late = [change("U", number, "01 20", "Medan") for number in (2, 7, 8)]
    files = [life_customers(3, remaining), life_customers(3, [3, 4], late=True)]
    files += [life_customers(4, remaining[::2]), life_customers(5, remaining)]
    deliver_and_load([*files, general_customers(3, [*late, change("I", 5, "03 08")])])
    check(
        "the late rows passed the gate, so only silver can have stopped them",
        f"""SELECT entity, count(*) FROM {S}.checked_events WHERE event_type = 'customers'
            AND ingest_date = '2026-01-03' AND size(_quarantine_reasons) = 0
            AND coalesce(payload:data.customer_id, payload:customer_id)::string IN
                ('{customer_id(2)}', '{customer_id(3)}', '{customer_id(4)}', '{customer_id(7)}',
                 '{customer_id(8)}') AND (entity = 'general' OR _file_path LIKE '%_late.csv')
            GROUP BY entity ORDER BY entity""",
        [("general", 3), ("life", 2)],
    )
    check(
        "test 3, General: 2 stays deleted, erased 7 stays out, control 8 is back",
        presence("general", [1, 2, 3, 5, 7, 8]),
        # The late change of 2 is a real version from before the delete: history, but not current.
        [(1, 1, 1, 1), (2, 0, 2, 0), (3, 1, 1, 1), (5, 1, 1, 1), (7, 0, 0, 0), (8, 1, 1, 1)],
    )
    check(
        "test 3, Life: erased 3 stays out, control 4 is back",
        presence("life", [3, 4]),
        [(3, 0, 0, 0), (4, 1, 1, 1)],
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
    deliver_and_load([life_customers_rest(remaining[1::2])])
    check(
        "test 4: Life loaded day 4 and then day 5",
        f"""SELECT customer_id, city, __START_AT::string, __END_AT::string
            FROM {S}.life_customers_history WHERE customer_id IN
            (SELECT customer_id FROM {S}.life_customers_history WHERE __END_AT IS NOT NULL)
            ORDER BY customer_id, __START_AT""",
        [
            (customer_id(1), "Jakarta", "2026-01-01", "2026-01-04"),
            (customer_id(1), "Medan", "2026-01-04", None),
            (customer_id(2), "Jakarta", "2026-01-01", "2026-01-05"),
            (customer_id(2), "Medan", "2026-01-05", None),
        ],
    )
    check("test 4: still 59 current", f"SELECT count(*) FROM {S}.life_customers", [59])
    check("the erased customer is still out", presence("life", [3]), [(3, 0, 0, 0)])
    print("All checks passed.")


# The same day as the refused file, under another name: Auto Loader reads each path only once.
def life_customers_rest(numbers: list[int]) -> tuple[str, str]:
    path, text = life_customers(4, numbers)
    return path.replace(".csv", "_rest.csv"), text


if __name__ == "__main__":
    main()
