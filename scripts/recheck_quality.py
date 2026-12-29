"""Check all bronze rows again, after a change of the quality rules (ADR 0004).

Place in the flow: bronze -> quality gate. A streaming table checks each row once, so a new rule
applies to new rows only. This script runs a full refresh of the gate and everything that belongs to
it:

    python scripts/recheck_quality.py --target dev

Steps:
1. Fully refresh `bronze.checked_events` and all quarantine tables, in one update. That empties
   them, and reads bronze.raw_events from the beginning.
2. Run a normal update of bronze, so that snapshot_days follows.
3. Run silver and then gold. They are pipelines of their own (ADR 0010), so nothing starts them.

Why the quarantine tables too: they read checked_events as a stream. With skipChangeCommits, such a
stream does not fail when its source is emptied and filled again. It sees the new rows as additions,
and would store every rejected row a second time.

Why not silver: its CDC flows read the rows again as well, but AUTO CDC knows them by key and
sequence. The Life flows remember the last day, not the rows.

Never add bronze.raw_events here. It would read all landing files again, and files that are no
longer there would be lost.

Exam §1: full refresh of streaming tables, downstream effects.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from common.domains import load_domains  # noqa: E402
from quality.rules import UNKNOWN_SOURCE  # noqa: E402

# The keys in resources/pipelines.yml, in the order of the data. The first is bronze with the gate.
PIPELINES = ("insurance_lakehouse", "insurance_silver", "insurance_gold")


def tables_to_refresh(names: dict[str, str]) -> list[str]:
    """Full names of the gate and its quarantine tables, from the same config as the pipeline."""
    sources = [table.name for table in load_domains(ROOT / "config" / "domains.yml")]
    quarantine = f"{names['catalog']}.{names['quarantine_schema']}"
    return [
        f"{names['catalog']}.{names['bronze_schema']}.checked_events",
        *(f"{quarantine}.{name}" for name in [*sources, UNKNOWN_SOURCE]),
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Check all bronze rows again.")
    parser.add_argument("--target", required=True, help="bundle target, such as dev")
    target = parser.parse_args().target
    bundle = ["databricks", "bundle"]
    result = subprocess.run(
        [*bundle, "validate", "-t", target, "-o", "json"], capture_output=True, text=True, cwd=ROOT
    )
    if result.returncode:
        raise SystemExit(result.stderr)
    names = {key: v["value"] for key, v in json.loads(result.stdout)["variables"].items()}
    selection = " ".join(f"table:{table}" for table in tables_to_refresh(names))
    refresh = [*bundle, "run", PIPELINES[0], "-t", target, "--full-refresh", selection]
    subprocess.run(refresh, check=True, cwd=ROOT)
    # One after the other: `bundle run` waits until the update is done, and check=True stops at the
    # first failure. Free Edition would refuse a second pipeline at the same time.
    for pipeline in PIPELINES:
        subprocess.run([*bundle, "run", pipeline, "-t", target], check=True, cwd=ROOT)


if __name__ == "__main__":
    main()
