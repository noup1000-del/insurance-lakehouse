"""Make the parts of gold.claim_status_history: its columns, and how a change becomes a row.

Place in the flow: silver -> gold. transformations/claim_status.py uses what is made here.
Everything here is text out, so it can be tested without Spark. See ADR 0003, section 8.

One row per version of a claim: which status did it have, from when until when? fact_claims only
knows the current status.

Exam §5: Change Data Feed.
"""

from common.domains import SourceTable
from gold.dimensions import Column
from gold.facts import erased_policies_sql

NAME = "claim_status_history"
COMMENT = (
    "One row per version of a claim, with its status. Filled from the change data feed of silver. "
    "A correction of another field gives a new row with the same status"
)
# A version is one claim from one moment. A change in silver to that version updates the same row.
KEYS = ["entity", "claim_id", "status_from"]
COLUMNS = [
    Column("entity", "STRING", "Legal entity: life, syariah or general"),
    Column("claim_id", "STRING", "Business key of the claim"),
    # Kept so that an erasure and the tests can find the rows of a person, who is only known through
    # the policy. The loss code is left out: for health claims it is a diagnosis.
    Column("policy_id", "STRING", "Business key of the policy"),
    Column("status", "STRING", "REPORTED, UNDER_REVIEW, APPROVED, REJECTED or PAID"),
    Column("status_from", "TIMESTAMP", "When the source recorded it. Life only knows the day"),
    Column("status_to", "TIMESTAMP", "Start of the next version. Empty = current"),
]

# What the change feed adds to a row: the kind of change, and the version of the source table.
CHANGE, VERSION = "_change_type", "_commit_version"

# An update gives two rows, with the values before and after. Only the last one is needed.
IS_WANTED = f"{CHANGE} <> 'update_preimage'"
IS_DELETE = f"{CHANGE} = 'delete'"

# The people who are left out, as the condition of an anti join on the policies of erased people.
# Gotcha: a delete must always pass. An erasure deletes the claims in silver, and those deletes are
# what cleans this table. Without the last line, the filter would stop exactly the rows it is about.
LEAVE_OUT = f"""change.entity = erased.entity AND change.policy_id = erased.policy_id
    AND NOT change.{IS_DELETE}"""


def table_schema() -> str:
    """Column types and comments for the table definition."""
    return ", ".join(f"{c.name} {c.type} COMMENT '{c.comment}'" for c in COLUMNS)


def claim_tables(sources: list[SourceTable]) -> list[SourceTable]:
    """The claims of every entity. A new entity in domains.yml gets its flow by itself."""
    return [source for source in sources if source.domain == "claims"]


def change_columns(source: SourceTable) -> list[str]:
    """Select list for one entity. Life has days and the others have times, so both are cast."""
    return [
        f"'{source.entity}' AS entity",
        "claim_id",
        "policy_id",
        "status",
        "CAST(__START_AT AS TIMESTAMP) AS status_from",
        "CAST(__END_AT AS TIMESTAMP) AS status_to",
        CHANGE,
        VERSION,
    ]


def erased_sql(sources: list[SourceTable], silver: str, events: str) -> str:
    """SQL for the policies of erased people, the same as for the facts."""
    return f"WITH {erased_policies_sql(sources, silver, events)} SELECT * FROM erased_policies"
