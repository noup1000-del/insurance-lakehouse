"""Read config/domains.yml: which source tables exist, how they arrive and what their key is.

Place in the flow: every layer after landing starts from this list. Bronze creates one CSV flow per
snapshot table from it, and the quality gate one quarantine table per entry (ADR 0002, ADR 0004).

Steps:
1. Read the YAML file.
2. Make one SourceTable per entity and domain, plus one per entity for each event feed.

It is the only module that all layers share. Code for one layer is in the folder of that layer.

This is what "metadata-driven" means here: a new domain is a new line in config, not new code.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SourceTable:
    """One source table or event feed of one entity.

    It is frozen, so a flow that is defined in a loop cannot be changed by a later round of that
    loop.
    """

    entity: str
    domain: str
    feed: str  # snapshot, cdc or event
    key: str  # source name of the business key

    @property
    def name(self) -> str:
        """Table name in quarantine and silver (ADR 0001)."""
        return f"{self.entity}_{self.domain}"

    def value(self, field: str) -> str:
        """SQL that reads a source field as text. CDC rows wrap the source row in `data`.

        `payload:field` reads a field from a VARIANT column, and `::string` casts it. A field that
        does not exist gives null, not an error. That is why schema drift does not break the query,
        but also why a misspelled field name goes unnoticed.

        Exam §3: VARIANT (querying semi-structured data).
        """
        return f"payload:{'data.' if self.feed == 'cdc' else ''}{field}::string"


def is_table(table: SourceTable) -> str:
    """SQL that is true for the rows of one source table."""
    return f"entity = '{table.entity}' AND event_type = '{table.domain}'"


# Turns the parsed YAML into the list. Separate from reading, so tests need no file.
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


# Reads the file. In the pipeline, the path comes from the bundle (`insurance.config_path`).
def load_domains(path: Path) -> list[SourceTable]:
    return parse_domains(yaml.safe_load(path.read_text(encoding="utf-8")))
