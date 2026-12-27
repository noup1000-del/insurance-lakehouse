"""The fields of a claim event as the generator really sends it, for the unit tests of the config.

Place in the flow: none. Events are nested, so a field is a path such as claim.amounts.claimed. A
misspelled path in a VARIANT gives null and no error, so the tests compare the config with a real
event.
"""

from typing import Any

from generator.config import load_config
from generator.feeds import build_files
from generator.simulation import simulate
from generator.sources import load_sources


def paths(value: Any, prefix: str = "") -> set[str]:  # noqa: ANN401
    """The paths of all values in a nested object. A list does not occur in our events."""
    if not isinstance(value, dict):
        return {prefix}
    return {path for k, v in value.items() for path in paths(v, f"{prefix}.{k}".lstrip("."))}


def event_fields(entity: str) -> set[str]:
    """The paths in the first claim event of this entity."""
    for day in simulate(load_config(), entity):
        for file in build_files(day, entity, load_sources()):
            if file.domain == "claim_events" and file.rows:
                return paths(file.rows[0])
    raise ValueError(f"the generator has no claim event for {entity}")
