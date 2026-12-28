"""Create or change the masks and row filters. Run by the job deploy_views (ADR 0009).

Place in the flow: silver and gold -> tags -> this script. The bundle has no resource for a policy,
so a job does it.

Steps:
1. Create the functions in the schema governance.
2. Create the policies on the schemas silver and gold.

It runs after the tags: a policy without tags protects nothing, and gives no error. Safe to run
again.

Gotcha: a policy that is no longer in policies.py stays where it is. The data test
test_policies_equal_the_code notices that; remove it by hand with DROP POLICY.

Exam §6: ABAC. Exam §8: deployment.
"""

import argparse
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the masks and row filters.")
    # All values come from resources/views.yml, which gets them from the bundle variables.
    parser.add_argument("--root", type=Path, required=True, help="folder with src/ and config/")
    schemas = ("silver_schema", "gold_schema", "governance_schema")
    for name in ("catalog", *schemas, "group_prefix", "exempt"):
        parser.add_argument(f"--{name.replace('_', '-')}", required=True)
    args = parser.parse_args()

    # A job does not add src/ to the Python path, as root_path does for the pipeline.
    sys.path.insert(0, str(args.root / "src"))
    from pyspark.sql import SparkSession

    from common.domains import load_domains
    from governance.classification import load_governance
    from governance.policies import function_statements, policies

    config = args.root / "config"
    governance = load_governance(config, load_domains(config / "domains.yml"))
    silver, gold, functions = (f"{args.catalog}.{getattr(args, name)}" for name in schemas)
    spark = SparkSession.builder.getOrCreate()
    for statement in function_statements(
        functions, args.group_prefix, governance.not_sensitive_for
    ):
        spark.sql(statement)
    for (schema, name), statement in policies(functions, silver, gold, args.exempt).items():
        spark.sql(statement)
        print(f"policy {name} on {schema}")


if __name__ == "__main__":
    main()
