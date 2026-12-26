import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("data tests")
    group.addoption("--target", default="dev", help="bundle target to test")
    group.addoption("--from-date", default="0000-00-00", help="first ingest date, yyyy-mm-dd")
    group.addoption("--to-date", default="9999-99-99", help="last ingest date, yyyy-mm-dd")
