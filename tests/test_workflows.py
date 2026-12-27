"""Unit tests for the safety rules of the GitHub workflows (ADR 0007).

Place in the flow: none, they read the workflow files and run without Databricks or GitHub.
The repo is public, so a mistake in a workflow can show the secrets to everybody.
"""

from pathlib import Path

import pytest
import yaml

WORKFLOWS = sorted((Path(__file__).parent.parent / ".github" / "workflows").glob("*.y*ml"))


# Proves that the tests below check something. Without files, they would pass without a check.
def test_there_are_workflows():
    assert WORKFLOWS


# Proves that no workflow runs with our secrets on code from a fork. Both events do that:
# pull_request_target directly, and workflow_run after a workflow of the fork.
@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda path: path.name)
def test_forks_never_reach_secrets(path):
    # YAML reads the key `on` as the value true.
    events = yaml.safe_load(path.read_text())[True]
    assert not {"pull_request_target", "workflow_run"} & set(
        [events] if isinstance(events, str) else events
    )


# Proves that every call of the Databricks CLI throws its output away. The output has the workspace
# URL, and the logs are public.
@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda path: path.name)
def test_databricks_output_is_hidden(path):
    jobs = yaml.safe_load(path.read_text())["jobs"].values()
    lines = [
        line for job in jobs for step in job["steps"] for line in step.get("run", "").splitlines()
    ]
    calls = [
        line
        for line in lines
        if line.strip().startswith(("databricks ", "if databricks ", "if ! databricks "))
    ]
    assert calls or path.name != "validate.yml"
    assert [line for line in calls if "> /dev/null 2>&1" not in line] == []
