"""Options for the data tests, shared by all test files. pytest reads this file by itself.

Place in the flow: none for the unit tests, which run without Databricks. The data tests in
tests/data check the deployed tables: landing -> bronze -> quality gate.

    pytest                               only the unit tests
    pytest -m data --target dev          the data tests against dev
    ... --from-date and --to-date        only the days that were loaded so far

Exam: Debugging and Deploying (unit tests and integration tests).
"""

import pytest


# pytest looks for a function with exactly this name. The default dates include every day.
def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("data tests")
    group.addoption("--target", default="dev", help="bundle target to test")
    group.addoption("--from-date", default="0000-00-00", help="first ingest date, yyyy-mm-dd")
    group.addoption("--to-date", default="9999-99-99", help="last ingest date, yyyy-mm-dd")
