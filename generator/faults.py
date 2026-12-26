"""Inject faults into the clean source files, and record each one in a manifest.

Place in the flow: the last step before landing. It gives the quality gate something to find
(ADR 0004), and the manifest says exactly what it should find.

Steps per file:
1. Drift: from a certain day, a whole file gets a new column, or its amounts become text.
2. Row faults: each row gets at most one fault, chosen by the rates in config/faults.yml.
3. Late rows: CDC rows held back earlier are added to the file of the day on which they arrive.
4. Every fault is recorded with its file, record key and sequence.

At most one fault per row, so that the counts in the manifest are exact.

| Fault | Who must handle it |
|---|---|
| duplicate, late | silver: deduplication and AUTO CDC ordering |
| null_key, invalid_code, invalid_utf8, unknown_event | quality gate: quarantine |
| new column, text amounts | bronze: schema evolution and VARIANT |

Exam: Data Transformation, Cleansing, and Quality (quarantine, deduplication, late data).
"""

from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import date, timedelta
from pathlib import Path
from random import Random
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import yaml

from generator.config import GeneratorConfig
from generator.feeds import SourceFile, render, source_path
from generator.model import Day
from generator.sources import MODELS, SourcesConfig

DEFAULT_PATH = Path(__file__).parent.parent / "config" / "faults.yml"
# Which faults can happen in which feed. A snapshot has no late rows: every day is complete again.
FAULTS_PER_FEED = {
    "snapshot": {"duplicate", "null_key", "invalid_code", "invalid_utf8"},
    "cdc": {"duplicate", "late", "null_key", "invalid_code"},
    "events": {"duplicate", "unknown_event"},
}
# Stands in for a bad byte until the file is rendered. Private-use, so never in real data.
BAD_BYTE_MARK = "\ue000"
BAD_BYTE = b"\xe9"  # "é" in Latin-1, invalid in UTF-8 when an ASCII letter follows

Row = dict[str, Any]


@dataclass(frozen=True)
class NewColumn:
    """Schema drift: an extra column from a certain day.

    Auto Loader stops once and restarts with it.
    """

    entity: str
    domain: str
    column: str
    from_day: int
    values: list[str]


@dataclass(frozen=True)
class TextAmounts:
    """Schema drift: a type change from number to text, such as 1500000 to "1.500.000"."""

    entity: str
    domain: str
    fields: list[str]
    from_day: int


@dataclass(frozen=True)
class FaultsConfig:
    """The checked settings. Rates of one feed may not add up to more than 1."""

    rates: dict[str, dict[str, float]]  # feed -> fault -> rate
    late_days: tuple[int, int]
    invalid_code: str
    unknown_event_type: str
    new_columns: list[NewColumn]
    text_amounts: list[TextAmounts]

    def __post_init__(self) -> None:
        if set(self.rates) != set(FAULTS_PER_FEED):
            raise ValueError(f"rates must be given for exactly {sorted(FAULTS_PER_FEED)}")
        for feed, rates in self.rates.items():
            if unknown := set(rates) - FAULTS_PER_FEED[feed]:
                raise ValueError(f"{feed}: faults not possible in this feed {sorted(unknown)}")
            if min(rates.values(), default=0) < 0 or sum(rates.values()) > 1:
                raise ValueError(f"{feed}: rates must not be negative or add up to more than 1")
        low, high = self.late_days
        if not 1 <= low <= high:
            raise ValueError("late_days must be a [low, high] range of at least 1 day")
        for drift in (*self.new_columns, *self.text_amounts):
            if drift.domain not in MODELS:
                raise ValueError(f"drift: unknown domain {drift.domain!r}")


def parse_faults(raw: dict[str, Any]) -> FaultsConfig:
    raw = dict(raw)
    drift = raw.pop("drift")
    return FaultsConfig(
        **{**raw, "late_days": tuple(raw["late_days"])},
        new_columns=[NewColumn(**item) for item in drift["new_columns"]],
        text_amounts=[TextAmounts(**item) for item in drift["text_amounts"]],
    )


# Reads and checks config/faults.yml.
def load_faults(path: Path = DEFAULT_PATH) -> FaultsConfig:
    return parse_faults(yaml.safe_load(path.read_text(encoding="utf-8")))


# The bad byte goes in after rendering, because Python text cannot hold an invalid byte.
def render_with_faults(file: SourceFile) -> bytes:
    return render(file).replace(BAD_BYTE_MARK.encode(), BAD_BYTE)


class FaultInjector:
    """Processes the days of one entity in order. Late rows wait here until they arrive."""

    def __init__(
        self, faults: FaultsConfig, config: GeneratorConfig, sources: SourcesConfig, entity: str
    ) -> None:
        self.faults = faults
        self.config = config
        self.entity = entity
        self.source = sources.entities[entity]
        self.last_day = config.start_date + timedelta(days=config.days - 1)
        self.manifest: list[Row] = []
        self._late: dict[tuple[date, str], list[tuple[Row, date]]] = defaultdict(list)

    def inject(self, day: Day, files: Iterator[SourceFile]) -> Iterator[SourceFile]:
        """Damage the files of one day and yield them, in the same order.

        A CDC file that ends up empty is not written, like a real source with nothing to send. A
        snapshot file always has a header, so it is always written.
        """
        for file in files:
            if file.feed not in self.faults.rates:
                yield file
                continue
            # Drift first: a late row keeps the format of the day it was made.
            file = self._drift(file, day.date)
            # Seeded per file, so adding a fault to one file does not shift the faults in all
            # others.
            rng = Random(f"{self.config.seed}:faults:{file.path}")
            file = self._row_faults(file, day.date, rng)
            file = self._add_late_rows(file, day.date)
            if file.rows or file.columns:
                yield file
        # Late rows for tables without a file of their own today
        for domain in [domain for due, domain in self._late if due == day.date]:
            path = source_path(self.entity, domain, day.date, "jsonl")
            yield self._add_late_rows(SourceFile("cdc", domain, path, []), day.date)

    def _record(self, fault: str, file: SourceFile, row: Row | None = None, **extra: Any) -> None:  # noqa: ANN401
        """Describe the row as it was before the fault, so tests can find it in the clean data."""
        entry: Row = {"fault": fault, "entity": self.entity, "domain": file.domain}
        entry["file"] = file.path
        if row is not None:
            if file.feed == "events":
                entry["record_key"], entry["sequence"] = row["event_id"], row["event_ts"]
            else:
                key = self.source.tables[file.domain].key
                entry["record_key"] = row.get("data", row)[key]
                entry["sequence"] = row.get("sequence_ts") or row["snapshot_date"]
        self.manifest.append({**entry, **extra})

    # Schema drift: whole files

    # Whole-file changes, as when a source system gets a new release.
    # Exam: Data Ingestion & Acquisition (schema evolution).
    def _drift(self, file: SourceFile, day: date) -> SourceFile:
        day_number = (day - self.config.start_date).days + 1

        def applies(drift: NewColumn | TextAmounts) -> bool:
            target = (drift.entity, drift.domain)
            return target == (self.entity, file.domain) and day_number >= drift.from_day

        for drift in filter(applies, self.faults.new_columns):
            key = self.source.tables[file.domain].key
            rows = [
                self._with_values(row, {drift.column: self._stable_choice(drift, row, key)})
                for row in file.rows
            ]
            columns = (*file.columns, drift.column) if file.columns else ()
            file = replace(file, rows=rows, columns=columns)
            self._record("new_column", file, rows=len(rows), fields=[drift.column])
        for drift in filter(applies, self.faults.text_amounts):
            table = self.source.tables[file.domain]
            names = [name for name, field in table.fields.items() if field in drift.fields]
            rows = [
                self._with_values(
                    row,
                    {n: _as_text(v) for n in names if (v := row.get("data", row).get(n))},
                )
                for row in file.rows
            ]
            file = replace(file, rows=rows)
            self._record("text_amount", file, rows=len(rows), fields=names)
        return file

    def _stable_choice(self, drift: NewColumn, row: Row, key: str) -> str | None:
        """The same record gets the same value every day."""
        if row.get("op") == "D":
            return None
        record_key = row.get("data", row)[key]
        rng = Random(f"{self.config.seed}:{drift.column}:{self.entity}:{record_key}")
        return rng.choice(drift.values)

    @staticmethod
    def _with_values(row: Row, values: Row) -> Row:
        """A changed copy. CDC rows keep their values under "data"; deletes stay key-only."""
        if row.get("op") == "D":
            return row
        if "data" in row:
            return {**row, "data": {**row["data"], **values}}
        return {**row, **values}

    # Faults in single rows

    # Chooses one fault or none per row. None gets the rest of the probability.
    def _row_faults(self, file: SourceFile, day: date, rng: Random) -> SourceFile:
        rates = self.faults.rates[file.feed]
        kinds = [*rates, None]
        weights = [*rates.values(), 1 - sum(rates.values())]
        rows, extra = [], []
        for row in file.rows:
            kind = rng.choices(kinds, weights)[0]
            changed = row
            if kind == "late":
                arrives = day + timedelta(days=rng.randint(*self.faults.late_days))
                # A row that would arrive after the last day is delivered on time, so that no row is
                # ever lost.
                if arrives <= self.last_day:
                    self._late[arrives, file.domain].append((row, day))
                    continue
            elif kind == "duplicate":
                extra.append(row)
                self._record(kind, file, row)
            elif kind == "unknown_event":
                extra.append(self._unknown_event(row))
                self._record(kind, file, extra[-1])
            elif kind is not None:
                changed = self._corrupt(kind, file, row, rng)
                if changed != row:
                    self._record(kind, file, row)
            rows.append(changed)
        return replace(file, rows=rows + extra)

    # Damages one value. Returns the row unchanged when the fault does not fit this table.
    def _corrupt(self, kind: str, file: SourceFile, row: Row, rng: Random) -> Row:
        table = self.source.tables[file.domain]
        if kind == "null_key":
            return self._with_values(row, {table.key: None})
        if kind == "invalid_code":
            name = table.source_name("status")
            return self._with_values(row, {name: self.faults.invalid_code})
        if file.domain != "customers":  # invalid_utf8 needs a name
            return row
        name = table.source_name("name")
        text = row[name]
        # Never the last letter: the bad byte must be followed by an ASCII letter.
        at = rng.randrange(1, len(text) - 1)
        return self._with_values(row, {name: text[:at] + BAD_BYTE_MARK + text[at + 1 :]})

    # An extra event, so that the real one still arrives. Its ID is derived, to keep reruns
    # identical.
    def _unknown_event(self, row: Row) -> Row:
        event_type = self.faults.unknown_event_type
        event_id = str(uuid5(NAMESPACE_URL, f"{row['event_id']}/{event_type}"))
        return {**row, "event_id": event_id, "event_type": event_type}

    # Late rows go at the end of the file: older sequence_ts after newer ones. AUTO CDC must sort it
    # out.
    def _add_late_rows(self, file: SourceFile, day: date) -> SourceFile:
        late = self._late.pop((day, file.domain), []) if file.feed == "cdc" else []
        for row, made_on in late:
            self._record("late", file, row, original_date=str(made_on))
        return replace(file, rows=file.rows + [row for row, _ in late])


def _as_text(amount: int) -> str:
    """Indonesian notation, with dots between thousands.

    A plain cast of "1.500.000" to a number fails, so silver must remove the dots first.
    """
    return f"{amount:,}".replace(",", ".")
