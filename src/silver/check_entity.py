"""Check one entity after a load: did all good rows reach silver, and did all tables arrive?

Place in the flow: landing -> bronze -> quality gate -> silver. Runs after the pipeline, as a task
of the job load_and_check, once per entity (ADR 0008). It only reads.

Steps:
1. Per table: which keys should silver have, according to the checked rows? Compare them with the
   keys that silver has. This finds a stream that skipped rows, or a flow that wrote too many.
2. Per table: is the newest day as new as the newest day of all entities? This finds a delivery that
   did not arrive at all, which the quality gate cannot see: it only checks rows that did arrive.
3. Fail when something is wrong, with a message that holds only names and counts.

The data tests check more, but they need the answers of the generator. This check does not, so it
also works in prod.

Exam §1: For Each task, unit-testable job code. Exam §4: monitoring data quality.
"""

import argparse
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Only for the type hints. A job adds src/ to the path later, in main().
    from silver.tables import EventTable, SilverTable


def _typed(table: "SilverTable | EventTable", events: str, log: str, hashes: list[str]) -> str:
    """The good rows of a table with standard names, without the people in the erasure log.

    The same rows as the typed views of the pipeline, which exist only inside the pipeline.
    LEFT ANTI JOIN keeps a row whose hash is null, such as a delete with only a key. The pipeline
    does the same.
    """
    joins = "".join(
        f" LEFT ANTI JOIN (SELECT key_hash FROM {log}) AS l{i} ON l{i}.key_hash = {key_hash}"
        for i, key_hash in enumerate(hashes)
    )
    return f"""
        SELECT * FROM (
            SELECT {", ".join(table.select_list)} FROM {events}
            WHERE {table.good_rows}) AS t{joins}"""


def expected_keys_sql(
    table: "SilverTable | EventTable",
    entity: str,
    events: str,
    log: str,
    hashes: list[str],
    snapshot_days: str,
    gap_days: int,
) -> str:
    """SQL for the keys that silver should have now. Each kind of feed has its own rule."""
    rows = _typed(table, events, log, hashes)
    source = getattr(table, "source", None)
    if source is None:  # an event feed: every event, once
        return f"SELECT DISTINCT {table.key} AS id FROM ({rows}) WHERE entity = '{entity}'"
    if source.feed == "cdc":  # the last change of a key decides, unless it is a delete
        return f"""
            SELECT {table.key} AS id FROM ({rows}) GROUP BY ALL
            HAVING max_by(_operation, _sequence_ts) <> 'D'"""
    # A snapshot: silver stops before the first refused day, and keeps a missing key for gap_days.
    return f"""
        SELECT DISTINCT {table.key} AS id FROM ({rows}), (
            SELECT max(day) AS last_day FROM {snapshot_days} AS d
            WHERE entity = '{entity}' AND domain = '{source.domain}' AND NOT EXISTS (
                SELECT 1 FROM {snapshot_days} AS refused WHERE NOT refused.is_accepted
                AND refused.entity = d.entity AND refused.domain = d.domain
                AND refused.day <= d.day))
        WHERE _day BETWEEN date_sub(last_day, {gap_days}) AND last_day"""


def compare_sql(table: "SilverTable | EventTable", entity: str, expected: str, silver: str) -> str:
    """SQL that counts the keys that match, are missing in silver, or should not be there."""
    own = f" WHERE entity = '{entity}'" if not hasattr(table, "source") else ""
    return f"""
        SELECT count(e.id) AS expected, count_if(s.id IS NULL) AS missing,
            count_if(e.id IS NULL) AS extra
        FROM ({expected}) AS e
        FULL OUTER JOIN (SELECT {table.key} AS id FROM {silver}.{table.name}{own}) AS s
        ON e.id = s.id"""


def days_behind_sql(entity: str, domains: list[str], events: str) -> str:
    """SQL with, per table, how many days it is behind the newest day of all entities.

    Compared with the other entities and not with today. So it does not notice when nothing at all
    arrives, but it also gives no false alarm on a holiday.

    A table without any row gives null. Claim events are left out: a day without claims is normal.
    """
    names = ", ".join(f"'{domain}'" for domain in domains)
    return f"""
        SELECT domain, datediff(
            (SELECT max(ingest_date) FROM {events} WHERE event_type IN ({names})),
            max(ingest_date)) AS days_behind
        FROM (SELECT explode(array({names})) AS domain)
        LEFT JOIN {events} ON entity = '{entity}' AND event_type = domain
        GROUP BY domain"""


def problems(
    counts: dict[str, tuple[int, int, int]], behind: dict[str, int | None], max_days: int
) -> list[str]:
    """What is wrong, in words. Only names and counts: a job log may not hold personal data."""
    found = [
        f"{name}: {missing} keys missing in silver, {extra} too many"
        for name, (_, missing, extra) in counts.items()
        if missing or extra
    ]
    found += [
        f"{domain}: nothing ever arrived" if days is None else f"{domain}: {days} days behind"
        for domain, days in behind.items()
        if days is None or days > max_days
    ]
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description="Check one entity after a load.")
    # All values come from resources/monitoring.yml.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    parser.add_argument("--entity", required=True)
    parser.add_argument("--max-days-behind", type=int, required=True)
    for name in ("--bronze", "--silver", "--governance"):
        parser.add_argument(name, required=True, help="catalog.schema")
    parser.add_argument("--secret-scope", required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for the pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from quality.rules import load_quality
    from silver.tables import erasure_hash, load_silver

    config = args.root / "config"
    sources = load_domains(config / "domains.yml")
    silver = load_silver(config, sources)
    gap_days = load_quality(config / "quality_rules.yml", sources).gap_days
    tables = [table for table in silver.tables if table.source.entity == args.entity]
    if not tables:
        # Otherwise a misspelled entity would have nothing to check, and pass.
        raise ValueError(f"unknown entity {args.entity!r}")
    events = f"{args.bronze}.checked_events"

    spark = SparkSession.builder.getOrCreate()
    counts = {}
    for table in [*tables, *silver.events]:
        hashes = [erasure_hash(table, args.secret_scope, v) for v in silver.key_versions]
        expected = expected_keys_sql(
            table,
            args.entity,
            events,
            f"{args.governance}.erasure_log",
            hashes,
            f"{args.bronze}.snapshot_days",
            gap_days,
        )
        counts[table.name] = tuple(
            spark.sql(compare_sql(table, args.entity, expected, args.silver)).first()
        )
        print(f"{table.name}: {counts[table.name][0]} keys expected in silver")
    domains = [table.source.domain for table in tables]
    behind = {
        r.domain: r.days_behind
        for r in spark.sql(days_behind_sql(args.entity, domains, events)).collect()
    }
    if found := problems(counts, behind, args.max_days_behind):
        # An exception, because only that makes the task fail.
        raise RuntimeError(f"{args.entity}: " + "; ".join(found))
    print(f"{args.entity}: all good")


if __name__ == "__main__":
    main()
