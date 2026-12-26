"""Preview the clean simulation: python -m generator [entity ...]. Writes no files."""

import argparse
from collections import Counter

from generator.config import load_config
from generator.simulation import simulate


def main() -> None:
    config = load_config()
    parser = argparse.ArgumentParser(prog="python -m generator", description=__doc__)
    parser.add_argument("entities", nargs="*", help="default: all entities")
    entities = parser.parse_args().entities or list(config.entities)
    if unknown := set(entities) - set(config.entities):
        parser.error(f"unknown entities: {', '.join(sorted(unknown))}")

    for entity in entities:
        print(f"\n{entity}\n{'date':<12}{'I':>7}{'U':>7}{'D':>7}   rows at end of day")
        for day in simulate(config, entity):
            ops = Counter(change.op for change in day.changes)
            rows = ", ".join(f"{domain} {len(table)}" for domain, table in day.tables.items())
            print(f"{day.date!s:<12}{ops['I']:>7}{ops['U']:>7}{ops['D']:>7}   {rows}")


if __name__ == "__main__":
    main()
