"""Create the governed tags and the groups, and let the groups into the catalog (ADR 0009).

Place in the flow: beside silver and gold. Tags and groups belong to the whole account, and the
catalog is made by hand, so the bundle cannot hold them. Run it once per environment, by hand,
BEFORE the first deployment: the bundle gives rights to these groups.

    python scripts/setup_access.py --target dev

Steps:
1. Read the names of the catalog and the groups from the bundle and config/governance.yml.
2. Create the governed tags with their allowed values, or add the values that are missing.
3. Create the groups, if they do not exist. Without members: those come after the policies.
4. Give each group USE CATALOG. That shows no data: rights on a schema come from the bundle.

It is safe to run again: nothing is removed, and no member is added or removed.

Why the account API for the groups: a group that is made with `databricks groups create` belongs to
the workspace only, and Unity Catalog does not accept it for a grant.

Exam §6: least privilege. Exam §7: governed tags, inherited privileges.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # for our own modules, as in the job

from common.domains import load_domains  # noqa: E402
from governance.classification import load_governance  # noqa: E402

GROUPS = "/api/2.0/account/scim/v2/Groups"


def databricks(*args: str) -> Any:  # noqa: ANN401
    """Run a CLI command and return its JSON."""
    result = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True)
    if result.returncode:
        raise SystemExit(f"databricks {' '.join(args[:3])} failed: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else None


def create_tags(tags: dict[str, list[str]]) -> None:
    existing = {
        tag["tag_key"]: {value["name"] for value in tag.get("values", [])}
        for tag in databricks("tag-policies", "list-tag-policies")
    }
    for key, values in tags.items():
        if key not in existing:
            body = {
                "tag_key": key,
                "description": "Insurance lakehouse: see config/governance.yml",
                "values": [{"name": value} for value in values],
            }
            databricks("tag-policies", "create-tag-policy", "--json", json.dumps(body))
            print(f"created governed tag {key}")
        elif missing := sorted(set(values) - existing[key]):
            # The update replaces the whole list, so the old values must be in it. We never remove
            # one: a column may still have it.
            body = {"values": [{"name": value} for value in sorted(existing[key]) + missing]}
            databricks(
                "tag-policies", "update-tag-policy", key, "values", "--json", json.dumps(body)
            )
            print(f"added {', '.join(missing)} to governed tag {key}")
        else:
            print(f"kept governed tag {key}")


def create_groups(names: list[str]) -> None:
    answer = databricks("api", "get", f"{GROUPS}?count=1000")
    existing = {group["displayName"] for group in answer.get("Resources", [])}
    for name in names:
        if name not in existing:
            databricks("api", "post", GROUPS, "--json", json.dumps({"displayName": name}))
        print(f"{'kept' if name in existing else 'created'} group {name}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the governed tags and the groups.")
    parser.add_argument("--target", required=True, help="bundle target, such as dev")
    target = parser.parse_args().target
    summary = databricks("bundle", "validate", "-t", target)
    names = {name: variable["value"] for name, variable in summary["variables"].items()}
    config = ROOT / "config"
    governance = load_governance(config, load_domains(config / "domains.yml"))
    groups = [f"{names['group_prefix']}_{group}" for group in governance.groups]
    create_tags(governance.tags)
    create_groups(groups)
    # `update` adds these rights and leaves all others alone.
    changes = [{"principal": group, "add": ["USE_CATALOG"]} for group in groups]
    body = json.dumps({"changes": changes})
    databricks("grants", "update", "catalog", names["catalog"], "--json", body)
    print(f"{len(groups)} groups have USE CATALOG on {names['catalog']}")


if __name__ == "__main__":
    main()
