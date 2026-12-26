"""Generate synthetic insurance source data.

Without --output, only prints a preview and writes no files. With it, source files go to
<output>/landing and the list of injected faults to <output>/manifest.
"""

import argparse
import json
from collections import Counter
from pathlib import Path

from generator.config import GeneratorConfig, load_config
from generator.faults import FaultInjector, load_faults, render_with_faults
from generator.feeds import build_files, write_file
from generator.simulation import simulate
from generator.sources import SourcesConfig, load_sources


def preview(config: GeneratorConfig, entity: str) -> None:
    print(f"\n{entity}\n{'date':<12}{'I':>7}{'U':>7}{'D':>7}   rows at end of day")
    for day in simulate(config, entity):
        ops = Counter(change.op for change in day.changes)
        rows = ", ".join(f"{domain} {len(table)}" for domain, table in day.tables.items())
        print(f"{day.date!s:<12}{ops['I']:>7}{ops['U']:>7}{ops['D']:>7}   {rows}")


def generate(
    config: GeneratorConfig, sources: SourcesConfig, entity: str, output: Path, faults: bool
) -> None:
    landing = output / "landing"
    injector = FaultInjector(load_faults(), config, sources, entity)
    written: set[Path] = set()
    for day in simulate(config, entity):
        files = build_files(day, entity, sources)
        if faults:
            files = injector.inject(day, files)
        for file in files:
            written.add(write_file(landing, file.path, render_with_faults(file)))
    manifest = "".join(json.dumps(entry) + "\n" for entry in injector.manifest)
    write_file(output, f"manifest/{entity}.jsonl", manifest.encode())

    folder = landing / entity
    size = sum(path.stat().st_size for path in written) / 1_000_000
    print(f"\n{entity}: wrote {len(written)} files ({size:.1f} MB) to {folder}")
    for fault, count in sorted(Counter(entry["fault"] for entry in injector.manifest).items()):
        unit = "files" if fault in ("new_column", "text_amount") else "rows"
        print(f"  {fault:<14}{count:>6} {unit}")
    if stale := {path for path in folder.rglob("*") if path.is_file()} - written:
        print(f"WARNING: {len(stale)} other files in {folder}, such as {min(stale)}.")
        print("They may come from a run with other settings. Delete the folder and rerun.")


def main() -> None:
    config, sources = load_config(), load_sources()
    parser = argparse.ArgumentParser(
        prog="python -m generator",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("entities", nargs="*", help="default: all entities")
    parser.add_argument("--output", type=Path, help="write source files and manifest here")
    parser.add_argument("--no-faults", action="store_true", help="write clean files")
    args = parser.parse_args()
    entities = args.entities or list(config.entities)
    if unknown := set(entities) - set(config.entities):
        parser.error(f"unknown entities: {', '.join(sorted(unknown))}")

    for entity in entities:
        if args.output:
            generate(config, sources, entity, args.output, faults=not args.no_faults)
        else:
            preview(config, entity)


if __name__ == "__main__":
    main()
