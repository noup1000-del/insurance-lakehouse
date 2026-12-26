"""Generate synthetic insurance source data, without faults.

Without --output, only prints a preview and writes no files.
"""

import argparse
from collections import Counter
from pathlib import Path

from generator.config import load_config
from generator.feeds import build_files, write_file
from generator.simulation import simulate
from generator.sources import load_sources


def main() -> None:
    config, sources = load_config(), load_sources()
    parser = argparse.ArgumentParser(prog="python -m generator", description=__doc__)
    parser.add_argument("entities", nargs="*", help="default: all entities")
    parser.add_argument("--output", type=Path, help="write the source files to this folder")
    args = parser.parse_args()
    entities = args.entities or list(config.entities)
    if unknown := set(entities) - set(config.entities):
        parser.error(f"unknown entities: {', '.join(sorted(unknown))}")

    for entity in entities:
        written: set[Path] = set()
        print(f"\n{entity}\n{'date':<12}{'I':>7}{'U':>7}{'D':>7}   rows at end of day")
        for day in simulate(config, entity):
            ops = Counter(change.op for change in day.changes)
            rows = ", ".join(f"{domain} {len(table)}" for domain, table in day.tables.items())
            print(f"{day.date!s:<12}{ops['I']:>7}{ops['U']:>7}{ops['D']:>7}   {rows}")
            if args.output:
                files = build_files(day, entity, sources)
                written.update(write_file(args.output, file) for file in files)
        if args.output:
            folder = args.output / entity
            size = sum(path.stat().st_size for path in written) / 1_000_000
            print(f"Wrote {len(written)} files ({size:.1f} MB) to {folder}")
            if stale := {p for p in folder.rglob("*") if p.is_file()} - written:
                print(f"WARNING: {len(stale)} other files in {folder}, such as {min(stale)}.")
                print("They may come from a run with other settings. Delete the folder and rerun.")


if __name__ == "__main__":
    main()
