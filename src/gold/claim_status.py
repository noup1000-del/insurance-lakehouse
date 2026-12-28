"""Make the parts of gold.claim_status_history: its columns and its query.

Place in the flow: silver -> gold. transformations/claim_status.py runs what is made here.
Everything here is text out, so it can be tested without Spark. See ADR 0003, section 8.

One row per version of a claim: which status did it have, from when until when? fact_claims only
knows the current status.

Exam §6: right to erasure.
"""

from common.domains import SourceTable
from gold.dimensions import Column
from gold.facts import erased_policies_sql

NAME = "claim_status_history"
COMMENT = (
    "One row per version of a claim, with its status, without erased people. "
    "A correction of another field gives a new row with the same status"
)
COLUMNS = [
    Column("entity", "STRING", "Legal entity: life, syariah or general"),
    Column("claim_id", "STRING", "Business key of the claim"),
    Column("policy_id", "STRING", "Business key of the policy"),
    Column("status", "STRING", "REPORTED, UNDER_REVIEW, APPROVED, REJECTED or PAID"),
    Column("status_from", "TIMESTAMP", "When the source recorded it. Life only knows the day"),
    Column("status_to", "TIMESTAMP", "Start of the next version. Empty = current"),
]


def table_schema() -> str:
    """Column types and comments for the table definition."""
    return ", ".join(f"{c.name} {c.type} COMMENT '{c.comment}'" for c in COLUMNS)


def history_sql(sources: list[SourceTable], silver: str, events: str) -> str:
    """All versions, without the policies of erased people: the same rule as for the facts."""
    return f"""
        WITH {erased_policies_sql(sources, silver, events)}
        SELECT {", ".join(c.name for c in COLUMNS)} FROM {silver}.claim_status_versions
        LEFT ANTI JOIN erased_policies USING (entity, policy_id)"""
