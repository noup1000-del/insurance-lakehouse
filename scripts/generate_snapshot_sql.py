"""Write src/transformations/03_silver/snapshot_tables.sql from config (ADR 0005).

Place in the flow: none, it runs on your own computer. The file it writes builds silver for the
snapshot feeds. Run it after a change in config/silver.yml, or of gap_days in
config/quality_rules.yml, and commit the result:

    python scripts/generate_snapshot_sql.py

Steps:
1. Read the config, with the same functions as the pipeline.
2. Write the SQL that utilities/silver_tables.py makes from it.

Why the result is in Git: a pipeline reads SQL files as they are, and nothing runs before it that
could make them. It also makes a change in the SQL visible in a review.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
# The pipeline gets the folders in src/ through root_path, and pytest through pyproject.toml. A
# script does not.
sys.path.insert(0, str(ROOT / "src"))

from utilities.domains import load_domains  # noqa: E402
from utilities.quality_rules import load_quality  # noqa: E402
from utilities.silver_tables import load_silver, snapshot_flows_sql  # noqa: E402

TARGET = ROOT / "src" / "transformations" / "03_silver" / "snapshot_tables.sql"


def main() -> None:
    config = ROOT / "config"
    sources = load_domains(config / "domains.yml")
    gap_days = load_quality(config / "quality_rules.yml", sources).gap_days
    # A fixed line ending, so that the file is the same on every operating system.
    sql = snapshot_flows_sql(load_silver(config, sources).tables, gap_days)
    TARGET.write_text(sql, encoding="utf-8", newline="\n")
    print(f"wrote {TARGET.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
