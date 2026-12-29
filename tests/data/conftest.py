"""Data tests run against deployed tables: pytest -m data --target dev

Place in the flow: they compare layers with each other and with the generator's manifest (ADR 0002,
ADR 0004). They only read. This file gives them:
1. bundle_vars: the catalog and schema names of the chosen target.
2. pipeline_ids: the three pipelines of that target.
3. spark: a session on serverless compute, through Databricks Connect.
"""

import json
import os
import subprocess

import pytest


@pytest.fixture(scope="session")
def bundle_vars(request) -> dict[str, str]:
    """Catalog, schema and volume names, from the same bundle that deploys them.

    So the tests can never look at other names than the pipeline uses.
    """
    target = request.config.getoption("--target")
    result = subprocess.run(
        ["databricks", "bundle", "validate", "-t", target, "-o", "json"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return {name: v["value"] for name, v in json.loads(result.stdout)["variables"].items()}


@pytest.fixture(scope="session")
def pipeline_ids(request) -> dict[str, str]:
    """The ID per pipeline: bronze, silver and gold (ADR 0010). Fails when one is not deployed."""
    target = request.config.getoption("--target")
    command = ["databricks", "bundle", "summary", "-t", target, "-o", "json"]
    result = subprocess.run(command, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    found = json.loads(result.stdout)["resources"]["pipelines"]
    assert len(found) == 3 and all("id" in pipeline for pipeline in found.values())
    return {key: pipeline["id"] for key, pipeline in found.items()}


@pytest.fixture(scope="session")
def spark():
    # Databricks Connect sends the Spark plan to serverless compute and returns only the result.
    # Imported here, so that the unit tests do not need it.
    # Exam §1: integration tests (Databricks Connect).
    from databricks.connect import DatabricksSession

    # On Databricks compute these point at the local session, and Connect cannot use them.
    for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
        os.environ.pop(name, None)
    session = DatabricksSession.builder.serverless(True).getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")  # the source systems use UTC
    return session
