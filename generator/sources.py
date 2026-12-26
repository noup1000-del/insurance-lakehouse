"""Load and validate config/sources.yml: field names and codes per source system.

Place in the flow: before landing. It holds the knowledge that makes the three entities different:
the same customer status is `A` in Life, `AKTIF` in Syariah and `1` in General.

Steps:
1. Read the YAML file.
2. Check that every mapped field exists in model.py, and that each entity has all four tables.
3. Offer lookups in both directions, such as the source name of the business key.

Gotcha: the pipeline must not use this file. Its own mappings are written by hand in
config/code_mappings.yml. If both sides read the same file, a mistake would cancel itself out and
no test would notice.
"""

from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

import yaml

from generator.model import Claim, Customer, Payment, Policy

DEFAULT_PATH = Path(__file__).parent.parent / "config" / "sources.yml"
# Which record type belongs to which domain.
MODELS = {"customers": Customer, "policies": Policy, "claims": Claim, "payments": Payment}


@dataclass(frozen=True)
class SourceTable:
    """How one source table names its fields and codes its values."""

    fields: dict[str, str]  # source field name -> model field
    codes: dict[str, dict[str, str | int]]  # model field -> model value -> source code

    @property
    def key(self) -> str:
        """Source name of the business key."""
        return self.source_name("id")

    def source_name(self, model_field: str) -> str:
        return next(source for source, field in self.fields.items() if field == model_field)


@dataclass(frozen=True)
class Source:
    """One source system. `feed` says how it delivers: full snapshots or only changes (cdc)."""

    feed: str
    tables: dict[str, SourceTable]


@dataclass(frozen=True)
class SourcesConfig:
    """All source systems. `event_batch_hours` sets how many small claim event files a day has."""

    event_batch_hours: int
    entities: dict[str, Source]


# Checks one table. The messages name the entity and domain, because the config is long.
def _table(where: str, domain: str, raw: dict[str, Any]) -> SourceTable:
    table = SourceTable(fields=raw["fields"], codes=raw.get("codes", {}))
    known = {field.name for field in fields(MODELS[domain])}
    if unknown := set(table.fields.values()) - known:
        raise ValueError(f"{where}: unknown model fields {sorted(unknown)}")
    if "id" not in table.fields.values():
        raise ValueError(f"{where}: the model field 'id' must be mapped")
    if unused := set(table.codes) - set(table.fields.values()):
        raise ValueError(f"{where}: codes for fields that are not mapped {sorted(unused)}")
    return table


# Checks the whole file and builds the config.
def parse_sources(raw: dict[str, Any]) -> SourcesConfig:
    hours = raw["event_batch_hours"]
    # Batches are cut at whole hours from midnight. 5 would leave a shorter last batch.
    if hours not in (1, 2, 3, 4, 6, 8, 12, 24):
        raise ValueError(f"event_batch_hours must divide a day evenly, got {hours}")
    entities = {}
    for entity, spec in raw["entities"].items():
        if spec["feed"] not in ("snapshot", "cdc"):
            raise ValueError(f"{entity}: unknown feed {spec['feed']!r}")
        if set(spec["tables"]) != set(MODELS):
            raise ValueError(f"{entity}: tables must be exactly {sorted(MODELS)}")
        entities[entity] = Source(
            feed=spec["feed"],
            tables={d: _table(f"{entity}.{d}", d, t) for d, t in spec["tables"].items()},
        )
    return SourcesConfig(event_batch_hours=hours, entities=entities)


def load_sources(path: Path = DEFAULT_PATH) -> SourcesConfig:
    return parse_sources(yaml.safe_load(path.read_text(encoding="utf-8")))
