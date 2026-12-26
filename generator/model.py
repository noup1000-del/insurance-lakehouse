"""Neutral business records, before any source-specific field names or codes."""

from dataclasses import dataclass
from datetime import date, datetime


@dataclass(frozen=True)
class Customer:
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
    id: str
    policy_id: str
    due_date: date
    paid_date: date | None
    amount: int
    method: str | None
    status: str  # DUE, OVERDUE, PAID
    updated_at: datetime


Record = Customer | Policy | Claim | Payment
Tables = dict[str, dict[str, Record]]  # domain -> id -> record


@dataclass(frozen=True)
class Change:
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
