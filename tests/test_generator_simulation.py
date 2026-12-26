"""Unit tests for generator/simulation.py: the clean data must be consistent.

Place in the flow: none, they run without Databricks. If the clean data were wrong, nobody could
tell whether a difference in silver comes from the pipeline or from the source.

The fixtures run once per entity, so every test runs three times: life, syariah and general.
"""

from dataclasses import replace
from datetime import timedelta

import pytest

from generator.config import load_config
from generator.simulation import simulate

BASE = load_config()
# Small, with high rates, so that every kind of change happens in a short run.
CONFIG = replace(
    BASE,
    days=45,
    population=replace(BASE.population, customers=150),
    daily=replace(
        BASE.daily, customer_inactive_rate=0.003, policy_cancel_rate=0.003, claim_rate=0.01
    ),
    payments=replace(BASE.payments, default_rate=0.2),
)
NEXT_CLAIM_STATUS = {
    "REPORTED": {"UNDER_REVIEW"},
    "UNDER_REVIEW": {"APPROVED", "REJECTED"},
    "APPROVED": {"PAID"},
}


@pytest.fixture(scope="module", params=list(CONFIG.entities))
def entity(request):
    return request.param


@pytest.fixture(scope="module")
def days(entity):
    return list(simulate(CONFIG, entity))


# Proves that a rerun gives the same data. Reruns and backfills depend on it.
def test_same_seed_gives_the_same_data(entity, days):
    assert list(simulate(CONFIG, entity)) == days


# Proves that more days can be added later without changing the days already loaded.
def test_shorter_run_is_a_prefix_of_a_longer_one(entity, days):
    assert list(simulate(replace(CONFIG, days=10), entity)) == days[:10]


# The most important test. Proves that the changes and the daily snapshots tell the same story:
# replaying all I, U and D changes gives every snapshot. AUTO CDC must do the same in silver.
def test_replaying_the_changes_rebuilds_every_snapshot(days):
    state = {domain: {} for domain in days[0].tables}
    for day in days:
        for change in day.changes:
            table, key = state[change.domain], change.record.id
            assert (key in table) == (change.op != "I")
            if change.op == "D":
                del table[key]
            else:
                table[key] = change.record
        assert state == day.tables


# Proves that AUTO CDC always has a clear order: no two changes share a timestamp.
def test_sequence_is_strictly_increasing_and_within_the_day(days):
    stamps = [change.sequence_ts for day in days for change in day.changes]
    assert all(a < b for a, b in zip(stamps, stamps[1:], strict=False))
    assert all(change.sequence_ts.date() == day.date for day in days for change in day.changes)


# Proves that the clean data has no orphans, so an orphan in gold is caused by a fault or by us.
def test_there_are_no_orphans(days):
    for day in days:
        t = day.tables
        assert all(p.customer_id in t["customers"] for p in t["policies"].values())
        for domain in ("claims", "payments"):
            assert all(r.policy_id in t["policies"] for r in t[domain].values())


# Proves that rows disappear only through an erasure request (ADR 0003).
def test_hard_deletes_only_come_from_erasure_requests(days):
    assert sum(len(day.erasures) for day in days) == CONFIG.days // CONFIG.erasure_every_days
    for before, after in zip(days, days[1:], strict=False):
        deleted = [c.record for c in after.changes if c.op == "D"]
        erased = {e.customer_id for e in after.erasures}
        assert {r.id for r in deleted if hasattr(r, "national_id")} == erased
        policies = before.tables["policies"]
        for record in deleted:
            if hasattr(record, "policy_id"):
                record = policies[record.policy_id]
            assert getattr(record, "customer_id", record.id) in erased


# Proves the business rule: an inactive customer has no active policy.
def test_inactive_customers_have_no_active_policies(days):
    inactive = {c.id for c in days[-1].tables["customers"].values() if c.status == "INACTIVE"}
    assert inactive
    for policy in days[-1].tables["policies"].values():
        assert not (policy.customer_id in inactive and policy.status == "ACTIVE")


# Proves that the data covers every operation and status. A case that never occurs is never tested.
def test_every_kind_of_change_and_status_occurs(entity, days):
    changes = [change for day in days for change in day.changes]
    assert {c.op for c in changes} == {"I", "U", "D"}
    seen = {d: {c.record.status for c in changes if c.domain == d} for d in ("policies", "claims")}
    assert {"ACTIVE", "LAPSED", "CANCELLED"} <= seen["policies"]
    assert seen["claims"] == {"REPORTED", "UNDER_REVIEW", "APPROVED", "REJECTED", "PAID"}
    if entity == "general":  # short travel policies end within the run
        assert "EXPIRED" in seen["policies"]


# Proves that a claim moves one step at a time and falls within the policy period.
def test_claims_follow_the_process_and_the_policy_period(days):
    for before, after in zip(days, days[1:], strict=False):
        for key, claim in after.tables["claims"].items():
            old = before.tables["claims"].get(key)
            if old and old.status != claim.status:
                assert claim.status in NEXT_CLAIM_STATUS[old.status]
            policy = after.tables["policies"][claim.policy_id]
            assert policy.start_date <= claim.loss_date <= policy.end_date
            assert claim.loss_date <= claim.reported_date
            assert claim.approved_amount is None or claim.approved_amount <= claim.claimed_amount


# Proves that the status and the dates of a payment never contradict each other.
def test_payment_status_matches_its_dates(days):
    rules = CONFIG.payments
    for day in days:
        for payment in day.tables["payments"].values():
            assert (payment.status == "PAID") == (payment.paid_date is not None)
            if payment.paid_date:
                assert payment.due_date <= payment.paid_date <= day.date
            else:
                late = day.date - payment.due_date > timedelta(days=rules.overdue_after_days)
                assert payment.status == ("OVERDUE" if late else "DUE")


# Proves that each product fills only its own fields, for example a plate only for motor.
def test_only_the_configured_attributes_are_filled(entity, days):
    products = {p.code: p for p in CONFIG.entities[entity]}
    for policy in days[-1].tables["policies"].values():
        for name in ("fund_code", "tabarru_flag", "vehicle_plate", "property_address"):
            filled = getattr(policy, name) is not None
            assert filled == (name in products[policy.product].attributes)
