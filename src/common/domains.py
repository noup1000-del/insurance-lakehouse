"""Read config/domains.yml: which source tables exist, how they arrive and what their key is."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SourceTable:
    entity: str
    domain: str
    feed: str  # snapshot, cdc or event
    key: str  # source name of the business key

    @property
    def name(self) -> str:
        """Table name in quarantine and silver (ADR 0001)."""
        return f"{self.entity}_{self.domain}"

    def value(self, field: str) -> str:
        """SQL that reads a source field as text. CDC rows wrap the source row in `data`."""
        return f"payload:{'data.' if self.feed == 'cdc' else ''}{field}::string"


def parse_domains(raw: dict[str, Any]) -> list[SourceTable]:
    tables = []
    for entity, spec in raw["entities"].items():
        if spec["feed"] not in ("snapshot", "cdc"):
            raise ValueError(f"{entity}: unknown feed {spec['feed']!r}")
        tables += [
            SourceTable(entity, domain, spec["feed"], table["key"])
            for domain, table in spec["domains"].items()
        ]
        # Event feeds have one format, so config lists them once instead of per entity
        tables += [
            SourceTable(entity, name, "event", event["key"])
            for name, event in raw["events"].items()
        ]
    return tables


def load_domains(path: Path) -> list[SourceTable]:
    return parse_domains(yaml.safe_load(path.read_text(encoding="utf-8")))
