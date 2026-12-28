"""Make the parts of silver.claim_status_versions: how a change in the feed becomes a row.

Place in the flow: silver -> silver. transformations/claim_status.py uses what is made here.
Everything here is text out, so it can be tested without Spark. See ADR 0003, section 8.

Exam §5: Change Data Feed.
"""

from common.domains import SourceTable

NAME = "claim_status_versions"
COMMENT = (
    "Every version of every claim with its status, from the feed of the claims history. "
    "Holds erased people until the erasure job has run: use gold.claim_status_history for reports"
)
# A version is one claim from one moment. A change in silver to that version updates the same row.
KEYS = ["entity", "claim_id", "status_from"]

# What the change feed adds to a row: the kind of change, and the version of the source table.
CHANGE, VERSION = "_change_type", "_commit_version"

# An update gives two rows, with the values before and after. Only the last one is needed. Deletes
# must pass: they are what cleans this table after an erasure.
IS_WANTED = f"{CHANGE} <> 'update_preimage'"
IS_DELETE = f"{CHANGE} = 'delete'"


def claim_tables(sources: list[SourceTable]) -> list[SourceTable]:
    """The claims of every entity. A new entity in domains.yml gets its flow by itself."""
    return [source for source in sources if source.domain == "claims"]


def version_columns(source: SourceTable) -> list[str]:
    """Select list for one entity. Life has days and the others have times, so both are cast.

    The policy is kept because a claim only knows its person through the policy. The loss code is
    left out: for health claims it is a diagnosis.
    """
    return [
        f"'{source.entity}' AS entity",
        "claim_id",
        "policy_id",
        "status",
        "CAST(__START_AT AS TIMESTAMP) AS status_from",
        "CAST(__END_AT AS TIMESTAMP) AS status_to",
    ]
