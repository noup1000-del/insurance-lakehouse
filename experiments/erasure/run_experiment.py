"""Run the tests for ADR 0003. Carol (3) is erased; Dave (4) is deleted while still in the source.

Needs a secret scope `erasure-test` with a random value under `key`, and in this folder:

    databricks bundle deploy
    python run_experiment.py seed1     then: databricks bundle run erasure_test
    python run_experiment.py seed2     then: databricks bundle run erasure_test
    python run_experiment.py erase
    python run_experiment.py seed3     then: databricks bundle run erasure_test
    python run_experiment.py seed4     then: databricks bundle run erasure_test
    python run_experiment.py seed5     then: databricks bundle run erasure_test

Use `python run_experiment.py show` after each run. In the original test the erasure log was
only added at seed4. Now the filter is there from the start, so to see Carol come back after
seed3, first take `not_erased` out of pipeline.py.
"""

# This script plays the source systems and the erasure job. It only changes tables of its own
# schema; the pipeline runs separately, between the steps. It is not part of the lakehouse flow. See
# ADR 0003.
import base64
import hmac
import json
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

from databricks.connect import DatabricksSession

# The bundle in this folder creates this schema and volume.
S = "insurance_dev.erasure_test"
FILES = "/Volumes/insurance_dev/erasure_test/files"
TARGETS = ("snapshot_scd1", "snapshot_scd2", "cdc_scd1", "cdc_scd2")

# On Databricks compute these variables point to the local Spark session. Databricks Connect must
# start its own serverless session, so they are removed for this process.
for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
    os.environ.pop(name, None)
spark = DatabricksSession.builder.serverless(True).getOrCreate()


# Runs one statement and returns the rows or the error as text: some steps are expected to fail.
def sql(query: str) -> str:
    try:
        return str([tuple(row) for row in spark.sql(query).collect()])
    except Exception as error:
        return "ERROR " + str(error).split("JVM stacktrace")[0].strip()[:300]


# Runs independent statements at the same time, because each one waits on the server.
def many(queries: list[str]) -> None:
    with ThreadPoolExecutor(6) as pool:
        for query, result in zip(queries, pool.map(sql, queries), strict=True):
            print(f"{query.replace(S + '.', '')[:95]}\n    {result[:900]}")


# Overwrites a file in the volume under the same name, as an erasure in landing would do.
def put_file(name: str, lines: str) -> None:
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, name)
        with open(path, "w", encoding="utf-8", newline="\n") as file:
            file.write(lines)
        command = ["databricks", "fs", "cp", "--overwrite", path, f"dbfs:{FILES}/{name}"]
        subprocess.run(command, check=True, capture_output=True)


def log_erasure(customer_id: int) -> None:
    """Hash in Python: SQL refuses to store a value that was made with secret()."""
    command = ["databricks", "secrets", "get-secret", "erasure-test", "key", "-o", "json"]
    secret = json.loads(subprocess.run(command, check=True, capture_output=True).stdout)["value"]
    key = base64.b64decode(secret)
    digest = hmac.new(key, f"customer:{customer_id}".encode(), "sha256").hexdigest().upper()
    print("log", sql(f"INSERT INTO {S}.erasure_log VALUES ('{digest}')"))


# The contents of all targets, to compare before and after a step.
def show() -> None:
    order = {"1": "id", "2": "id, __START_AT"}
    many([f"SELECT * FROM {S}.{t} ORDER BY {order[t[-1]]}" for t in TARGETS])
    many([f"SELECT * FROM {S}.raw_files ORDER BY id, file"])


# The first data: two snapshots, and the same history as CDC rows. Alice and Carol change.
def seed1() -> None:
    sql(f"CREATE TABLE {S}.snapshots (version INT, id INT, name STRING)")
    sql(f"CREATE TABLE {S}.cdc_events (seq INT, op STRING, id INT, name STRING)")
    sql(f"CREATE TABLE IF NOT EXISTS {S}.erasure_log (customer_hash STRING)")
    many(
        [
            f"""INSERT INTO {S}.snapshots VALUES
                (1,1,'Alice'),(1,2,'Bob'),(1,3,'Carol'),(1,4,'Dave'),
                (2,1,'Alicia'),(2,2,'Bob'),(2,3,'Caroline'),(2,4,'Dave')""",
            f"""INSERT INTO {S}.cdc_events VALUES
                (1,'I',1,'Alice'),(1,'I',2,'Bob'),(1,'I',3,'Carol'),
                (1,'I',4,'Dave'),(3,'U',1,'Alicia'),(3,'U',3,'Caroline')""",
        ]
    )
    put_file("p1.json", '{"id":1,"name":"Alice"}\n{"id":3,"name":"Carol"}\n')


def seed2() -> None:
    """The source deletes Carol."""
    many(
        [
            f"INSERT INTO {S}.snapshots VALUES (3,1,'Alicia'),(3,2,'Bob'),(3,4,'Dave')",
            f"INSERT INTO {S}.cdc_events VALUES (4,'D',3,NULL)",
        ]
    )


# The erasure itself, in the order of ADR 0003: clean the file, delete in every table, then remove
# the data from storage. DELETE only marks rows (deletion vectors); REORG ... APPLY (PURGE) rewrites
# the files without them; VACUUM removes the old files once they are older than the retention of 7
# days.
# Exam: Ensuring Data Security and Compliance (REORG PURGE, VACUUM, time travel).
def erase() -> None:
    put_file("p1.json", '{"id":1,"name":"Alice"}\n')
    tables = ("snapshots", "cdc_events", "raw_files", *TARGETS)
    many([f"DELETE FROM {S}.{t} WHERE id = 3" for t in tables])
    many([f"DELETE FROM {S}.{t} WHERE id = 4" for t in TARGETS])
    many([f"REORG TABLE {S}.{t} APPLY (PURGE)" for t in tables])
    many([f"VACUUM {S}.{t} DRY RUN" for t in tables])
    many([f"VACUUM {S}.{t}" for t in tables])


def seed3() -> None:
    """Normal changes, plus a late change of Carol from before her deletion."""
    many(
        [
            f"INSERT INTO {S}.snapshots VALUES (4,1,'Alicia'),(4,2,'Bobby'),(4,4,'Dave')",
            f"INSERT INTO {S}.cdc_events VALUES (5,'U',2,'Bobby'),(2,'U',3,'Carol late')",
        ]
    )
    put_file("p2.json", '{"id":2,"name":"Bobby"}\n')


def seed4() -> None:
    """Log Carol's erasure as a keyed hash and delete her again. No new snapshot.

    Erin (5) is the control: deleted by the source, but not erased by us.
    """
    log_erasure(3)
    many(
        [
            f"INSERT INTO {S}.cdc_events VALUES (6,'I',5,'Erin'),(8,'D',5,NULL)",
            f"DELETE FROM {S}.cdc_scd1 WHERE id = 3",
            f"DELETE FROM {S}.cdc_scd2 WHERE id = 3",
        ]
    )


def seed5() -> None:
    """Late rows for both, and Carol back in a snapshot."""
    many(
        [
            f"""INSERT INTO {S}.cdc_events VALUES
                (7,'U',5,'Erin late'),(2,'U',3,'Carol again')""",
            f"""INSERT INTO {S}.snapshots VALUES
                (5,1,'Alicia'),(5,2,'Bobby'),(5,3,'Carol again'),(5,4,'Dave')""",
        ]
    )


def check_vacuum() -> None:
    """At least 7 days after `erase`: VACUUM again. Reading the old version must then fail."""
    many([f"VACUUM {S}.{t}" for t in ("cdc_scd2", "snapshot_scd2")])
    many(
        [
            f"SELECT * FROM {S}.{t} VERSION AS OF 3 WHERE id = 3"
            for t in ("cdc_scd2", "snapshot_scd2")
        ]
    )


if __name__ == "__main__":
    globals()[sys.argv[1]]()
