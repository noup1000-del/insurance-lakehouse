"""Make the SQL of the gold fact tables (ADR 0006).

Place in the flow: silver and the dimensions -> facts -> KPIs. transformations/facts.py runs what is
made here. Everything here is config in, SQL text out, so it can be tested without Spark.

The facts:
1. fact_premium: one row per payment. What was billed, and what was collected?
2. fact_premium_earned: one row per policy and month. Which part of the premium belongs to the days
   that were covered? This is the denominator of the claims ratio.
3. fact_claims: one row per claim, in its current state. It is an accumulating snapshot: the row is
   updated when the claim moves on, and it has a date for each step.

Every fact gets its keys in the same way (`_with_keys`):
1. The policy version that was valid on the date of the fact.
2. Through that policy, the customer version of that date, and the product.
3. What is not found gets the unknown member, -1. A fact is never dropped, and it keeps its
   policy_id, so that the totals equal silver.

Exam §9: fact tables, star schema. Exam §3: joins on a period.
"""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

from common.domains import SourceTable
from gold.dimensions import ENTITY, UNKNOWN_KEY, Column, erased_sql, key_sql

# The dimensions that every fact points to: column of the fact -> dimension and its key.
CONFORMED = {
    "entity_key": ("dim_entity", "entity_key"),
    "policy_key": ("dim_policy", "policy_key"),
    "customer_key": ("dim_customer", "customer_key"),
    "product_key": ("dim_product", "product_key"),
}
CONFORMED_COLUMNS = [
    ENTITY,
    Column("entity_key", "BIGINT", "Key of dim_entity"),
    Column("policy_key", "BIGINT", "Key of dim_policy, the version of that date. -1 = unknown"),
    Column("customer_key", "BIGINT", "Key of dim_customer, the version of that date. -1 = unknown"),
    Column("product_key", "BIGINT", "Key of dim_product. -1 = unknown"),
    Column("policy_id", "STRING", "Business key of the policy, also when the policy is unknown"),
]


@dataclass(frozen=True)
class Fact:
    """One fact table. The first column is its own key."""

    name: str
    comment: str
    columns: list[Column]
    query: str
    dates: list[str] = field(default_factory=list)  # columns that point to dim_date

    @property
    def key(self) -> str:
        return self.columns[0].name

    @property
    def references(self) -> dict[str, tuple[str, str]]:
        """Column -> the dimension and the key that it points to."""
        return CONFORMED | {name: ("dim_date", "date_key") for name in self.dates}

    def schema(self, gold: str) -> str:
        """The column list, with an informational primary key and foreign keys.

        Databricks does not check them, so a data test does. They tell people and BI tools how to
        join. Every key is NOT NULL: a missing parent is -1 and never null, because a join on null
        finds nothing and would silently drop the fact from a report.

        Exam §9: informational constraints.
        """
        keys = {self.key, *self.references}
        lines = [
            f"{column.name} {column.type}{' NOT NULL' if column.name in keys else ''}"
            f" COMMENT '{column.comment}'"
            for column in self.columns
        ]
        lines.append(f"CONSTRAINT {self.name}_pk PRIMARY KEY ({self.key})")
        lines += [
            f"CONSTRAINT {self.name}_{column}_fk FOREIGN KEY ({column})"
            f" REFERENCES {gold}.{table} ({key})"
            for column, (table, key) in self.references.items()
        ]
        return ", ".join(lines)

    @property
    def sql(self) -> str:
        """The query with exactly the column types of the schema, or the table would refuse it."""
        names = ", ".join(f"CAST({c.name} AS {c.type}) AS {c.name}" for c in self.columns)
        return f"SELECT {names} FROM ({self.query})"


def _union(sources: list[SourceTable], domain: str, columns: str, silver: str) -> str:
    """The same columns of one domain, for all entities together."""
    return " UNION ALL ".join(
        f"SELECT '{source.entity}' AS entity, {columns} FROM {silver}.{source.name}"
        for source in sources
        if source.domain == domain
    )


def erased_policies_sql(sources: list[SourceTable], silver: str, events: str) -> str:
    """Common table expressions with the policies of erased people, whose facts are left out.

    The source normally deletes these facts itself. But a request can arrive first, and then the
    policy is already gone from dim_policy, while its payments would stay with an unknown policy.
    """
    policies = " UNION ALL ".join(
        f"SELECT '{s.entity}' AS entity, policy_id, customer_id FROM {silver}.{s.name}_history"
        for s in sources
        if s.domain == "policies"
    )
    return f"""
        erased AS ({erased_sql(events)}),
        erased_policies AS (
            SELECT DISTINCT entity, policy_id FROM ({policies})
            LEFT SEMI JOIN erased USING (entity, customer_id))"""


def _date_keys(dates: dict[str, str]) -> tuple[str, str]:
    """Select list and joins for the date keys, from {key column: date column of the fact}.

    The key comes from dim_date and is not calculated from the date. So a date outside the calendar
    gets -1, and not a key that does not exist.
    """
    selected = ", ".join(f"coalesce(d_{key}.date_key, {UNKNOWN_KEY}) AS {key}" for key in dates)
    joins = " ".join(
        f"LEFT JOIN {{gold}}.dim_date d_{key} ON d_{key}.date = f.{column}"
        for key, column in dates.items()
    )
    return selected, joins


def _with_keys(facts: str, on: str, dates: dict[str, str], gold: str) -> str:
    """Add the keys of all dimensions to `facts`, for the date in column `on`.

    Every join is a LEFT JOIN, so a fact without a match stays. And every join finds at most one
    row, or a fact would be counted twice: periods do not overlap, and a data test checks that.

    The customer is found through the policy (p.customer_id), because a payment or a claim does not
    know the customer. So an unknown policy also has an unknown customer and product.
    """
    selected, joins = _date_keys(dates)
    return f"""
        SELECT f.*, {selected},
            coalesce(e.entity_key, {UNKNOWN_KEY}) AS entity_key,
            coalesce(p.policy_key, {UNKNOWN_KEY}) AS policy_key,
            coalesce(c.customer_key, {UNKNOWN_KEY}) AS customer_key,
            coalesce(r.product_key, {UNKNOWN_KEY}) AS product_key
        FROM {facts} f
        LEFT JOIN {gold}.dim_entity e ON e.entity = f.entity
        LEFT JOIN {gold}.dim_policy p ON p.entity = f.entity AND p.policy_id = f.policy_id
            AND p.valid_from <= f.{on} AND f.{on} < p.valid_to
        LEFT JOIN {gold}.dim_customer c ON c.entity = p.entity AND c.customer_id = p.customer_id
            AND c.valid_from <= f.{on} AND f.{on} < c.valid_to
        LEFT JOIN {gold}.dim_product r ON r.entity = p.entity AND r.product = p.product
        {joins.format(gold=gold)}"""


def premium_fact(sources: list[SourceTable], silver: str, gold: str, events: str) -> Fact:
    """Every payment is a premium: the feed holds no claim payouts (ADR 0006, section 5)."""
    dates = {"due_date_key": "due_date", "paid_date_key": "paid_date"}
    columns = "payment_id, policy_id, due_date, paid_date, amount, method, status"
    query = f"""
        WITH {erased_policies_sql(sources, silver, events)},
        payments AS (
            SELECT * FROM ({_union(sources, "payments", columns, silver)})
            LEFT ANTI JOIN erased_policies USING (entity, policy_id))
        SELECT *, {key_sql("entity", "payment_id")} AS payment_key, amount AS billed_amount,
            CASE WHEN status = 'PAID' THEN amount ELSE 0 END AS collected_amount
        FROM ({_with_keys("payments", "due_date", dates, gold)})"""
    return Fact(
        "fact_premium",
        "One row per premium payment (contribution for Syariah), billed and collected",
        [
            Column("payment_key", "BIGINT", "Hash of entity and payment_id"),
            *CONFORMED_COLUMNS,
            Column("payment_id", "STRING", "Business key of the payment"),
            Column("due_date_key", "INT", "Day on which the premium was billed"),
            Column("paid_date_key", "INT", "Day of payment. -1 = not paid"),
            Column("status", "STRING", "DUE, OVERDUE or PAID"),
            Column("method", "STRING", "How it was paid"),
            Column("billed_amount", "DECIMAL(18,0)", "Premium in rupiah, in the month of due_date"),
            Column("collected_amount", "DECIMAL(18,0)", "The same if paid, otherwise 0"),
        ],
        query,
        list(dates),
    )


def claims_fact(sources: list[SourceTable], silver: str, gold: str, events: str) -> Fact:
    """The amounts come from the claims, and the dates of the steps from the claim events.

    How it works:
    1. `steps` turns the events of a claim into one row, with a column per kind of event. FILTER
       limits an aggregation to some rows. It works like a pivot, but keeps the types and names.
    2. `claims` adds them to the current claim, and calculates the amounts.

    The diagnosis is left out: health data does not belong in a table that many people read.

    Exam §3: aggregations (FILTER). Exam §9: accumulating snapshot.
    """
    dates = {
        "loss_date_key": "loss_date",
        "reported_date_key": "reported_date",
        "decided_date_key": "decided_date",
        "paid_date_key": "paid_date",
    }
    columns = (
        "claim_id, policy_id, loss_date, reported_date, status, claimed_amount, approved_amount"
    )
    step = "min(event_ts) FILTER (WHERE event_type {condition}) AS {name}"
    steps = ", ".join(
        step.format(condition=condition, name=name)
        for name, condition in {
            "reported_at": "= 'CLAIM_REPORTED'",
            "decided_at": "IN ('CLAIM_APPROVED', 'CLAIM_REJECTED')",
            "paid_at": "= 'CLAIM_PAID'",
            "closed_at": "IN ('CLAIM_PAID', 'CLAIM_REJECTED')",
        }.items()
    )
    query = f"""
        WITH {erased_policies_sql(sources, silver, events)},
        steps AS (SELECT entity, claim_id, {steps} FROM {silver}.claim_events GROUP BY ALL),
        claims AS (
            SELECT *, to_date(decided_at) AS decided_date, to_date(paid_at) AS paid_date,
                -- Incurred: what the claim costs as far as we know now (ADR 0006, section 6).
                -- Without a decision, that is the claimed amount. No IBNR.
                CASE WHEN status = 'REJECTED' THEN 0
                    WHEN status IN ('APPROVED', 'PAID')
                        THEN coalesce(approved_amount, claimed_amount)
                    ELSE claimed_amount END AS incurred_amount,
                CASE WHEN status = 'PAID' THEN approved_amount ELSE 0 END AS paid_amount,
                -- In days with decimals. datediff() would only count midnights.
                timestampdiff(SECOND, reported_at, closed_at) / 86400 AS handling_days
            FROM ({_union(sources, "claims", columns, silver)})
            LEFT ANTI JOIN erased_policies USING (entity, policy_id)
            LEFT JOIN steps USING (entity, claim_id))
        SELECT *, {key_sql("entity", "claim_id")} AS claim_key
        FROM ({_with_keys("claims", "loss_date", dates, gold)})"""
    return Fact(
        "fact_claims",
        "One row per claim in its current state, with the date of each step",
        [
            Column("claim_key", "BIGINT", "Hash of entity and claim_id"),
            *CONFORMED_COLUMNS,
            Column("claim_id", "STRING", "Business key of the claim"),
            Column("loss_date_key", "INT", "Day on which the loss happened"),
            Column("reported_date_key", "INT", "Day on which the customer reported it"),
            Column("decided_date_key", "INT", "Day of approval or rejection. -1 = no decision"),
            Column("paid_date_key", "INT", "Day of payout. -1 = not paid"),
            Column("status", "STRING", "REPORTED, UNDER_REVIEW, APPROVED, REJECTED or PAID"),
            Column("claimed_amount", "DECIMAL(18,0)", "What the customer asked, in rupiah"),
            Column("approved_amount", "DECIMAL(18,0)", "Empty = no decision, 0 = rejected"),
            Column(
                "incurred_amount",
                "DECIMAL(18,0)",
                "Approved amount, 0 if rejected, claimed amount without a decision. No IBNR",
            ),
            Column("paid_amount", "DECIMAL(18,0)", "Approved amount if paid, otherwise 0"),
            Column("handling_days", "DECIMAL(9,2)", "Reported to paid or rejected. Empty = open"),
        ],
        query,
        list(dates),
    )


def earned_fact(gold: str, events: str, first_month: str) -> Fact:
    """The premium of each month, spread over the days that a policy was covered.

    How it works:
    1. `delivered` finds the last delivered day per entity. Not current_date(): the result would
       then change without new data, and a rerun of an old load would give other numbers.
    2. `months` makes one row per entity and month.
    3. `covered` cuts each active policy version to the days in that month. greatest() is the
       latest start and least() the earliest end, so what is left is the overlap of all periods.
       A cancelled or lapsed policy stops, because its next version is not ACTIVE.
    4. `earned` adds the versions of one policy and month. max_by() takes the keys of the last one.

    A monthly premium covers one calendar month, a single premium the days from start to end date.
    That difference is our assumption, see dim_product.

    Gotcha: first multiply and then divide. The other way round, the price of one day is rounded and
    the error is multiplied by the number of days.
    """
    query = f"""
        WITH delivered AS (
            SELECT entity, max(ingest_date) AS delivered_until FROM {events}
            WHERE event_type = 'policies' GROUP BY entity),
        months AS (
            SELECT entity, delivered_until, explode(sequence(DATE'{first_month}',
                greatest(DATE'{first_month}', trunc(delivered_until, 'MM')), INTERVAL 1 MONTH))
                AS month_start
            FROM delivered),
        covered AS (
            SELECT p.*, m.month_start, r.assumed_payment_frequency AS frequency,
                greatest(p.valid_from, p.start_date, m.month_start) AS from_day,
                least(p.valid_to, p.end_date, add_months(m.month_start, 1),
                    date_add(m.delivered_until, 1)) AS to_day
            FROM {gold}.dim_policy p
            JOIN months m ON m.entity = p.entity
            JOIN {gold}.dim_product r ON r.entity = p.entity AND r.product = p.product
            WHERE p.status = 'ACTIVE'),
        earned AS (
            SELECT entity, policy_id, month_start,
                max(date_sub(to_day, 1)) AS last_covered,
                sum(datediff(to_day, from_day)) AS covered_days,
                sum(premium_amount * datediff(to_day, from_day) / CASE frequency
                    WHEN 'monthly' THEN day(last_day(month_start))
                    WHEN 'single' THEN datediff(end_date, start_date) END) AS earned_amount
            FROM covered WHERE from_day < to_day GROUP BY ALL)
        SELECT *, {key_sql("entity", "policy_id", "month_start")} AS premium_earned_key
        FROM ({_with_keys("earned", "last_covered", {"month_key": "month_start"}, gold)})"""
    return Fact(
        "fact_premium_earned",
        "One row per policy and month: the premium for the days covered in that month",
        [
            Column("premium_earned_key", "BIGINT", "Hash of entity, policy_id and month"),
            *CONFORMED_COLUMNS,
            Column("month_key", "INT", "First day of the month, key of dim_date"),
            Column("covered_days", "INT", "Days in this month on which the policy was active"),
            Column("earned_amount", "DECIMAL(18,2)", "Premium for those days, in rupiah"),
        ],
        query,
        ["month_key"],
    )


def load_facts(
    folder: Path, sources: list[SourceTable], silver: str, gold: str, events: str
) -> list[Fact]:
    """All facts. `silver` and `gold` are schemas, and `events` the checked events table."""
    raw = yaml.safe_load((folder / "gold.yml").read_text(encoding="utf-8"))
    first_month = raw["earned_premium"]["first_month"]
    if first_month.day != 1:
        raise ValueError("gold.yml: first_month must be the first day of a month")
    return [
        premium_fact(sources, silver, gold, events),
        claims_fact(sources, silver, gold, events),
        earned_fact(gold, events, str(first_month)),
    ]
