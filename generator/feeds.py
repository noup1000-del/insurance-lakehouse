"""Turn simulated days into source files.

Place in the flow: this creates what lands in the volume. The path decides what bronze knows about
a row: `<entity>/<domain>/ingest_date=<day>/<file>` (ADR 0001).

Steps, kept separate so that faults can be injected into the rows or into the bytes:
1. build_files  makes the rows of each file, with the field names and codes of the source.
2. render       turns the rows into bytes (CSV or JSON Lines).
3. write_file   writes the bytes.

The feed types, and what each one asks of the pipeline:
- snapshot (Life, CSV): every row, every day. A deleted record is simply missing, so finding
  changes is our job: AUTO CDC FROM SNAPSHOT.
- cdc (Syariah and General, JSON Lines): only changes, with an operation and a sequence timestamp:
  AUTO CDC.
- events (claim events, nested JSON): each status change of a claim, in small files over the day.
- erasure: one row per customer who asked to be forgotten (ADR 0003).

Exam: Data Ingestion & Acquisition (file formats, Auto Loader), Data Transformation (CDC versus
snapshots).
"""

import csv
import io
import json
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from generator.model import Change, Claim, Day, Record
from generator.sources import Source, SourcesConfig, SourceTable

# Claim status -> event name. The quality gate has its own handwritten list in
# config/code_mappings.yml, and a unit test compares the two.
EVENT_TYPES = {
    "REPORTED": "CLAIM_REPORTED",
    "UNDER_REVIEW": "CLAIM_REVIEW_STARTED",
    "APPROVED": "CLAIM_APPROVED",
    "REJECTED": "CLAIM_REJECTED",
    "PAID": "CLAIM_PAID",
}


@dataclass(frozen=True)
class SourceFile:
    """One file in memory, before it is written. Faults change these rows, not files on disk."""

    feed: str  # snapshot, cdc, events or erasure
    domain: str
    path: str  # relative to the landing root, with forward slashes
    rows: list[dict[str, Any]]
    columns: tuple[str, ...] = ()  # CSV header; empty for JSON Lines


# All files of one entity for one day.
def build_files(day: Day, entity: str, sources: SourcesConfig) -> Iterator[SourceFile]:
    source = sources.entities[entity]
    yield from (_snapshot if source.feed == "snapshot" else _cdc)(day, entity, source)
    yield from _claim_events(day, entity, sources.event_batch_hours)
    if day.erasures:
        rows = [
            {
                "request_id": request.id,
                "customer_id": request.customer_id,
                "requested_at": _text(request.requested_at),
            }
            for request in day.erasures
        ]
        path = source_path(entity, "erasure_requests", day.date, "jsonl")
        yield SourceFile("erasure", "erasure_requests", path, rows)


# JSON Lines has one complete object per line, so Spark can split a file and read it in parallel.
# ensure_ascii=False writes real UTF-8 characters instead of \u escapes, as most systems do.
def render(file: SourceFile) -> bytes:
    if not file.columns:
        return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in file.rows).encode()
    buffer = io.StringIO()
    # A fixed line ending. The default of this module is \r\n, whatever the operating system.
    writer = csv.DictWriter(buffer, file.columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(file.rows)
    return buffer.getvalue().encode()


def write_file(root: Path, path: str, content: bytes) -> Path:
    """Write one file. A rerun overwrites it with the same content."""
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


# `ingest_date=...` is Hive-style partitioning. Auto Loader would add it as a column by itself;
# bronze switches that off and reads the date from the path instead (src/bronze/raw_events.py).
def source_path(entity: str, domain: str, day: date, extension: str, suffix: str = "") -> str:
    return f"{entity}/{domain}/ingest_date={day}/{domain}_{day:%Y%m%d}{suffix}.{extension}"


def _text(value: Any) -> Any:  # noqa: ANN401
    """Dates and timestamps as ISO 8601 text, always with microseconds; the rest unchanged."""
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    return value.isoformat() if isinstance(value, date) else value


# Neutral record -> row of one source system: rename the fields and translate the codes.
def _source_row(record: Record, table: SourceTable) -> dict[str, Any]:
    row = {}
    for name, field in table.fields.items():
        value = getattr(record, field)
        if field in table.codes and value is not None:
            value = table.codes[field][value]
        row[name] = _text(value)
    return row


def _snapshot(day: Day, entity: str, source: Source) -> Iterator[SourceFile]:
    """Every row of every table. A deleted record is simply no longer there.

    This is why a rejected row is dangerous in a snapshot feed: missing means deleted (ADR 0004).
    """
    for domain, table in source.tables.items():
        rows = [
            {"snapshot_date": _text(day.date), **_source_row(record, table)}
            for record in day.tables[domain].values()
        ]
        columns = ("snapshot_date", *table.fields)
        path = source_path(entity, domain, day.date, "csv")
        yield SourceFile("snapshot", domain, path, rows, columns)


def _cdc(day: Day, entity: str, source: Source) -> Iterator[SourceFile]:
    """Only the changes, in order. No file for a table without changes."""
    for domain, table in source.tables.items():
        rows = [_cdc_row(change, table) for change in day.changes if change.domain == domain]
        if rows:
            path = source_path(entity, domain, day.date, "jsonl")
            yield SourceFile("cdc", domain, path, rows)


def _cdc_row(change: Change, table: SourceTable) -> dict[str, Any]:
    # A delete carries only the key, so that an erasure does not resend personal data.
    data = {table.key: change.record.id} if change.op == "D" else _source_row(change.record, table)
    return {"op": change.op, "sequence_ts": _text(change.sequence_ts), "data": data}


def _claim_events(day: Day, entity: str, batch_hours: int) -> Iterator[SourceFile]:
    """One event per claim status change, in small files spread over the day."""
    batches: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for change in day.changes:
        claim = change.record
        if isinstance(claim, Claim) and change.op != "D":
            batch = change.sequence_ts.hour // batch_hours * batch_hours
            batches[batch].append(_claim_event(claim, entity, change.sequence_ts))
    for hour, rows in batches.items():
        path = source_path(entity, "claim_events", day.date, "jsonl", f"T{hour:02d}")
        yield SourceFile("events", "claim_events", path, rows)


# One nested event. Bronze keeps it as VARIANT, so the nesting needs no schema there.
def _claim_event(claim: Claim, entity: str, event_ts: datetime) -> dict[str, Any]:
    event_type = EVENT_TYPES[claim.status]
    return {
        # Derived from the content, so a rerun gives the same id.
        "event_id": str(uuid5(NAMESPACE_URL, f"{entity}/{claim.id}/{event_type}")),
        "event_type": event_type,
        "event_ts": _text(event_ts),
        "entity": entity,
        "claim": {
            "claim_id": claim.id,
            "policy_id": claim.policy_id,
            "loss": {"date": _text(claim.loss_date), "code": claim.loss_code},
            "amounts": {"claimed": claim.claimed_amount, "approved": claim.approved_amount},
        },
    }
