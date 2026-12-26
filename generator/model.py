"""Neutral business records, before any source-specific field names or codes.

Place in the flow: before landing. The simulation works with these records only. sources.py and
feeds.py translate them into what each source system would really send, such as `participant_id`
instead of `customer_id` for Syariah.

Contents, in order:
1. The four domains: Customer, Policy, Claim, Payment.
2. Change: one insert, update or delete. This is what a CDC feed reports.
3. ErasureRequest: a customer who wants to be forgotten (ADR 0003).
4. Day: the changes of one day plus the full state at its end. Both feed types come from the same
   Day, so a snapshot feed and a CDC feed can never contradict each other.

The records are frozen: an update creates a new record, so earlier days keep their old values.

Exam: Data Modelling (business keys, slowly changing data).
"""

from dataclasses import dataclass
from datetime import date, datetime


@dataclass(frozen=True)
class Customer:
    """A customer.

    Every customer has a status; hard deletes only happen through an erasure request.
    """

    id: str
    name: str
    national_id: str
    birth_date: date
    gender: str
    email: str
    phone: str
    city: str
    status: str  # ACTIVE, INACTIVE
    updated_at: datetime


@dataclass(frozen=True)
class Policy:
    """An insurance contract. The four optional fields depend on the product."""

    id: str
    customer_id: str
    product: str
    status: str  # ACTIVE, LAPSED, CANCELLED, EXPIRED
    start_date: date
    end_date: date
    sum_insured: int
    price: int  # premium or contribution per payment
    fund_code: str | None
    tabarru_flag: str | None
    vehicle_plate: str | None
    property_address: str | None
    updated_at: datetime


@dataclass(frozen=True)
class Claim:
    """A claim on a policy. Its status moves forward through a fixed process."""

    id: str
    policy_id: str
    loss_date: date
    reported_date: date
    status: str  # REPORTED, UNDER_REVIEW, APPROVED, REJECTED, PAID
    loss_code: str
    claimed_amount: int
    approved_amount: int | None
    updated_at: datetime


@dataclass(frozen=True)
class Payment:
    """One premium or contribution that is due, and when it was paid."""

    id: str
    policy_id: str
    due_date: date
    paid_date: date | None
    amount: int
    method: str | None
    status: str  # DUE, OVERDUE, PAID
    updated_at: datetime


# Shared type names, used in the other modules.
Record = Customer | Policy | Claim | Payment
Tables = dict[str, dict[str, Record]]  # domain -> id -> record


@dataclass(frozen=True)
class Change:
    """One row change in a source system.

    `sequence_ts` is the moment of the change at the source. AUTO CDC later orders by this value and
    not by arrival, which is why out-of-order files do not corrupt silver.

    Exam: Data Transformation, Cleansing, and Quality (change data capture, sequencing).
    """

    domain: str
    op: str  # I, U or D
    sequence_ts: datetime
    record: Record  # for a delete: the last known values


@dataclass(frozen=True)
class ErasureRequest:
    """A customer's request to be forgotten. Holds no personal data beyond the key."""

    id: str
    customer_id: str
    requested_at: datetime


@dataclass(frozen=True)
class Day:
    """One day in one entity: what changed, and the full state at the end of the day."""

    date: date
    changes: list[Change]
    tables: Tables
    erasures: list[ErasureRequest]
