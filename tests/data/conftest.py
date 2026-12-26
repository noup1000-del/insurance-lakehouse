"""Data tests run against deployed tables: pytest -m data --target dev"""

import json
import os
import subprocess

import pytest


@pytest.fixture(scope="session")
def bundle_vars(request) -> dict[str, str]:
    """Catalog, schema and volume names, from the same bundle that deploys them."""
    target = request.config.getoption("--target")
    result = subprocess.run(
        ["databricks", "bundle", "validate", "-t", target, "-o", "json"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return {name: v["value"] for name, v in json.loads(result.stdout)["variables"].items()}


@pytest.fixture(scope="session")
def spark():
    from databricks.connect import DatabricksSession

    # On Databricks compute these point at the local session, and Connect cannot use them.
    for name in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED", "DATABRICKS_CLUSTER_ID"):
        os.environ.pop(name, None)
    session = DatabricksSession.builder.serverless(True).getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")  # the source systems use UTC
    return session
