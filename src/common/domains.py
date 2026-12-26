"""Read config/domains.yml."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SourceTable:
    entity: str
    domain: str
    feed: str  # snapshot or cdc


def parse_domains(raw: dict[str, Any]) -> list[SourceTable]:
    tables = []
    for entity, spec in raw["entities"].items():
        if spec["feed"] not in ("snapshot", "cdc"):
            raise ValueError(f"{entity}: unknown feed {spec['feed']!r}")
        tables += [SourceTable(entity, domain, spec["feed"]) for domain in spec["domains"]]
    return tables


def load_domains(path: Path) -> list[SourceTable]:
    return parse_domains(yaml.safe_load(path.read_text(encoding="utf-8")))
