"""Clean, consistent simulation of one insurer. Faults are injected later, not here.

Place in the flow: before landing. It produces the truth; feeds.py decides how each source system
reports it, and faults.py damages it.

Steps:
1. Day 1: an initial load of customers, policies, claims and payment history.
2. Every later day: expire policies, process payments, move claims forward, update, cancel and
   deactivate, sometimes erase a customer, and add new business.
3. At the end of each day: put all changes in order with a timestamp, and copy the full state.

What this data is made for:
- Replaying the changes must rebuild every daily state. AUTO CDC must do the same in silver.
- Most "deletes" are status changes. A real delete happens only for an erasure request (ADR 0003).
- All entities use the same ID ranges, so a join without `entity` gives visibly wrong results.
"""

from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from random import Random

from generator.config import GeneratorConfig, Product
from generator.model import (
    Change,
    Claim,
    Customer,
    Day,
    ErasureRequest,
    Payment,
    Policy,
    Record,
    Tables,
)

# Record type -> domain name. The domain is also the folder name in landing.
DOMAINS = {Customer: "customers", Policy: "policies", Claim: "claims", Payment: "payments"}

# Fictional names and places. Plain ASCII on purpose: a � in bronze can then only come from an
# injected fault.
FIRST_NAMES = {
    "F": ("Siti", "Dewi", "Putri", "Ayu", "Rina", "Wulan", "Fitri", "Indah", "Lestari", "Maya"),
    "M": ("Budi", "Agus", "Andi", "Rizky", "Dimas", "Eko", "Hendra", "Joko", "Fajar", "Yusuf"),
}
LAST_NAMES = (
    "Santoso",
    "Wijaya",
    "Saputra",
    "Hidayat",
    "Kusuma",
    "Pratama",
    "Siregar",
    "Nasution",
    "Halim",
    "Setiawan",
    "Rahman",
    "Gunawan",
)
CITIES = ("Jakarta", "Surabaya", "Bandung", "Medan", "Semarang", "Makassar", "Denpasar", "Padang")
STREETS = ("Jl. Merdeka", "Jl. Sudirman", "Jl. Diponegoro", "Jl. Melati", "Jl. Kenanga")
FUNDS = ("EQUITY", "BALANCED", "FIXED_INCOME", "MONEY_MARKET")
METHODS = ("BANK_TRANSFER", "VIRTUAL_ACCOUNT", "CREDIT_CARD", "E_WALLET")


def is_payment_due(policy: Policy, product: Product, day: date) -> bool:
    """First payment on the start date; monthly policies then pay on that day, at most the 28th."""
    if day == policy.start_date:
        return True
    return (
        product.payment_frequency == "monthly"
        and policy.start_date < day <= policy.end_date
        and day.day == min(policy.start_date.day, 28)
    )


def payment_price(product: Product, sum_insured: int, term_days: int) -> int:
    """Price per payment, rounded to whole thousands of rupiah."""
    yearly = sum_insured * product.annual_rate
    share = 1 / 12 if product.payment_frequency == "monthly" else term_days / 365
    return max(1000, round(yearly * share / 1000) * 1000)


# Holds the current state of one entity and changes it day by day. All randomness comes from one
# generator per day (see _start_day), never from the global one, so that runs are repeatable.
class Simulator:
    def __init__(self, config: GeneratorConfig, entity: str) -> None:
        self.config = config
        self.entity = entity
        self.products = {p.code: p for p in config.entities[entity]}
        self.tables: Tables = {domain: {} for domain in DOMAINS.values()}
        self._counters = dict.fromkeys(self.tables, 0)
        # The simulator knows the outcome in advance; the source data shows a payment only once it
        # happens.
        self._pay_on: dict[str, date | None] = {}  # None: this payment is never made
        # Changes of today, in the order in which they happen. They get their timestamp in _end_day.
        self._pending: list[tuple[str, Record]] = []
        self._erasures: list[ErasureRequest] = []
        self._start_day(config.start_date)

    # A generator that yields one Day at a time, so only one day has to be in memory for the files.
    def run(self) -> Iterator[Day]:
        self._initial_load()
        yield self._end_day()
        for offset in range(1, self.config.days):
            self._start_day(self.config.start_date + timedelta(days=offset))
            self._simulate_day()
            yield self._end_day()

    # Day handling

    def _start_day(self, day: date) -> None:
        self.day = day
        self.midnight = datetime.combine(day, time(), tzinfo=UTC)
        # Seeded per entity and day, so a longer run repeats the same first days.
        self.rng = Random(f"{self.config.seed}:{self.entity}:{day}")

    def _end_day(self) -> Day:
        """Spread the day's changes over 24 hours, in order, and stamp each record.

        Returns both views of the same day: the changes (for a CDC feed) and the full tables (for a
        snapshot feed).
        """
        # Strictly increasing timestamps within the day. Two changes with the same timestamp for the
        # same key would have no defined order in AUTO CDC.
        step = timedelta(days=1) / (len(self._pending) + 1)
        changes = []
        for i, (op, record) in enumerate(self._pending, start=1):
            domain, sequence_ts = DOMAINS[type(record)], self.midnight + i * step
            stamped = replace(record, updated_at=sequence_ts)
            changes.append(Change(domain, op, sequence_ts, stamped))
            if op != "D":
                self.tables[domain][stamped.id] = stamped
        # Deletes last. In the loop above, an updated row of an erased customer would come back.
        for change in changes:
            if change.op == "D":
                self.tables[change.domain].pop(change.record.id, None)
        self._pending = []
        # A copy. Without it, every earlier Day would change together with the current state.
        tables = {domain: dict(t) for domain, t in self.tables.items()}
        erasures = [e for e in self._erasures if e.requested_at == self.midnight]
        return Day(self.day, changes, tables, erasures)

    # Writing records

    def _write(self, op: str, record: Record) -> None:
        # Change the state now, so that later steps of the same day see it, and remember the change.
        table = self.tables[DOMAINS[type(record)]]
        if op == "D":
            del table[record.id]
        else:
            table[record.id] = record
        self._pending.append((op, record))

    def _next_id(self, domain: str) -> str:
        # Entities use the same id ranges on purpose: keys are only unique within an entity.
        self._counters[domain] += 1
        return f"{domain[:2].upper()}{self._counters[domain]:07d}"

    def _rows(self, domain: str) -> list:
        """A copy, so that rows can be changed while looping."""
        return list(self.tables[domain].values())

    def _active_customers(self) -> list[Customer]:
        return [c for c in self._rows("customers") if c.status == "ACTIVE"]

    def _active_policies(self) -> list[Policy]:
        return [p for p in self._rows("policies") if p.status == "ACTIVE"]

    def _days_ago(self, days: int) -> date:
        return self.day - timedelta(days=days)

    # Day 1

    def _initial_load(self) -> None:
        population = self.config.population
        for _ in range(population.customers):
            customer = self._add_customer()
            for _ in range(2 if self.rng.random() < population.second_policy_share else 1):
                self._add_policy(customer, initial=True)
        for policy in self._rows("policies"):
            for days_ago in range(population.payment_history_days, -1, -1):
                due = self._days_ago(days_ago)
                if is_payment_due(policy, self.products[policy.product], due):
                    self._add_payment(policy, due)
            if self.rng.random() < population.open_claim_share:
                self._add_claim(policy)

    # Day 2 onwards

    def _simulate_day(self) -> None:
        self._expire_policies()
        self._process_payments()
        self._progress_claims()
        self._report_claims()
        self._update_customers()
        self._cancel_policies()
        self._deactivate_customers()
        # Before adding customers, so that no one is created and erased on the same day.
        day_number = (self.day - self.config.start_date).days + 1
        if day_number % self.config.erasure_every_days == 0:
            self._erase_customer()
        for _ in range(self.config.daily.new_customers):
            self._sell_policy(self._add_customer())
        for customer in self._sample_customers(self.config.daily.new_policies):
            self._sell_policy(customer)

    # The end date has passed. No delete: the row stays, with another status.
    def _expire_policies(self) -> None:
        for policy in self._active_policies():
            if policy.end_date < self.day:
                self._write("U", replace(policy, status="EXPIRED"))

    # Pays, marks as overdue and lets policies lapse, and then creates the payments due today.
    def _process_payments(self) -> None:
        rules = self.config.payments
        for payment in self._rows("payments"):
            if payment.status == "PAID":
                continue
            if self._pay_on[payment.id] == self.day:
                self._write("U", self._as_paid(payment, self.day))
                continue
            if payment.status == "DUE" and payment.due_date < self._days_ago(
                rules.overdue_after_days
            ):
                payment = replace(payment, status="OVERDUE")
                self._write("U", payment)
            policy = self.tables["policies"][payment.policy_id]
            if policy.status == "ACTIVE" and payment.due_date < self._days_ago(
                rules.lapse_after_days
            ):
                self._write("U", replace(policy, status="LAPSED"))
        for policy in self._active_policies():
            if is_payment_due(policy, self.products[policy.product], self.day):
                self._add_payment(policy, self.day)

    # Moves open claims at most one step per day: REPORTED -> UNDER_REVIEW -> APPROVED or REJECTED,
    # and APPROVED -> PAID. Gives SCD2 a history to show, and later the claim handling time.
    def _progress_claims(self) -> None:
        daily = self.config.daily
        for claim in self._rows("claims"):
            if claim.status in ("REJECTED", "PAID"):
                continue
            if self.rng.random() >= daily.claim_progress_rate:
                continue
            if claim.status == "REPORTED":
                claim = replace(claim, status="UNDER_REVIEW")
            elif claim.status == "APPROVED":
                claim = replace(claim, status="PAID")
            elif self.rng.random() < daily.claim_reject_rate:
                claim = replace(claim, status="REJECTED", approved_amount=0)
            else:
                approved = int(claim.claimed_amount * self.rng.uniform(0.6, 1))
                claim = replace(claim, status="APPROVED", approved_amount=approved)
            self._write("U", claim)

    # Only active policies can have a new claim.
    def _report_claims(self) -> None:
        for policy in self._active_policies():
            if self.rng.random() < self.config.daily.claim_rate:
                self._add_claim(policy)

    # Changes a phone number or city. These are the changes that SCD2 keeps and SCD1 overwrites.
    # Exam §1: SCD type 1 and type 2.
    def _update_customers(self) -> None:
        for customer in self._active_customers():
            if self.rng.random() >= self.config.daily.customer_update_rate:
                continue
            field = self.rng.choice(("phone", "city"))
            if field == "phone":
                customer = replace(customer, phone=self._phone())
            else:
                others = [city for city in CITIES if city != customer.city]
                customer = replace(customer, city=self.rng.choice(others))
            self._write("U", customer)

    # A business end: the policy keeps existing with the status CANCELLED.
    def _cancel_policies(self) -> None:
        for policy in self._active_policies():
            if self.rng.random() < self.config.daily.policy_cancel_rate:
                self._write("U", replace(policy, status="CANCELLED"))

    # An inactive customer has no active policies, so those are cancelled first.
    def _deactivate_customers(self) -> None:
        for customer in self._active_customers():
            if self.rng.random() >= self.config.daily.customer_inactive_rate:
                continue
            for policy in self._active_policies():
                if policy.customer_id == customer.id:
                    self._write("U", replace(policy, status="CANCELLED"))
            self._write("U", replace(customer, status="INACTIVE"))

    def _erase_customer(self) -> None:
        """Hard delete one customer with everything they own, children first.

        Children first, because then there is never a policy without a customer or a payment without
        a policy, not even halfway through the day. This is the only place that creates D changes.

        Exam §6: right to erasure. See ADR 0003.
        """
        customer = self.rng.choice(self._rows("customers"))
        self._erasures.append(
            ErasureRequest(f"ER{len(self._erasures) + 1:07d}", customer.id, self.midnight)
        )
        policies = [p for p in self._rows("policies") if p.customer_id == customer.id]
        policy_ids = {p.id for p in policies}
        for domain in ("payments", "claims"):
            for record in self._rows(domain):
                if record.policy_id in policy_ids:
                    self._write("D", record)
        for record in (*policies, customer):
            self._write("D", record)

    # Creating records

    # A number range that is clearly not real.
    def _phone(self) -> str:
        return f"+62 899-0000-{self.rng.randrange(10_000):04d}"

    def _sample_customers(self, count: int) -> list[Customer]:
        customers = self._active_customers()
        return self.rng.sample(customers, min(count, len(customers)))

    def _add_customer(self) -> Customer:
        rng = self.rng
        customer_id = self._next_id("customers")
        gender = rng.choice(("F", "M"))
        first, last = rng.choice(FIRST_NAMES[gender]), rng.choice(LAST_NAMES)
        customer = Customer(
            id=customer_id,
            name=f"{first} {last}",
            # 99 is not a province code, so this can never be a real national id.
            national_id=f"99{rng.randrange(10**14):014d}",
            birth_date=self.config.start_date - timedelta(days=rng.randint(21 * 366, 70 * 365)),
            gender=gender,
            email=f"{first}.{last}.{customer_id}@example.com".lower(),
            phone=self._phone(),
            city=rng.choice(CITIES),
            status="ACTIVE",
            updated_at=self.midnight,
        )
        self._write("I", customer)
        return customer

    # `initial` policies started in the past, so that day 1 looks like a running insurer.
    def _add_policy(self, customer: Customer, initial: bool = False) -> Policy:
        rng = self.rng
        product = rng.choice(list(self.products.values()))
        term = rng.randint(*product.term_days)
        start = self.day
        if initial:  # already running, and still active today
            start = self._days_ago(
                rng.randint(0, min(term, self.config.population.policy_history_days))
            )
        low, high = product.sum_insured
        sum_insured = rng.randint(low // 1_000_000, high // 1_000_000) * 1_000_000
        policy = Policy(
            id=self._next_id("policies"),
            customer_id=customer.id,
            product=product.code,
            status="ACTIVE",
            start_date=start,
            end_date=start + timedelta(days=term),
            sum_insured=sum_insured,
            price=payment_price(product, sum_insured, term),
            fund_code=self._attribute(product, "fund_code"),
            tabarru_flag=self._attribute(product, "tabarru_flag"),
            vehicle_plate=self._attribute(product, "vehicle_plate"),
            property_address=self._attribute(product, "property_address"),
            updated_at=self.midnight,
        )
        self._write("I", policy)
        return policy

    # Fields that only some products have. Empty for all others, as in real policy systems.
    def _attribute(self, product: Product, name: str) -> str | None:
        if name not in product.attributes:
            return None
        rng = self.rng
        if name == "fund_code":
            return rng.choice(FUNDS)
        if name == "tabarru_flag":
            return "Y" if rng.random() < 0.9 else "N"
        if name == "vehicle_plate":
            letters = "".join(rng.choices("ABCDEFGHJKLMNPRSTUVWXYZ", k=3))
            return f"{rng.choice('BDLN')} {rng.randint(1000, 9999)} {letters}"
        return f"{rng.choice(STREETS)} No. {rng.randint(1, 200)}, {rng.choice(CITIES)}"

    # A new policy always comes with its first payment.
    def _sell_policy(self, customer: Customer) -> None:
        self._add_payment(self._add_policy(customer), self.day)

    # Decides at once whether and when the customer will pay, and hides that until the day comes.
    def _add_payment(self, policy: Policy, due: date) -> None:
        rules, rng = self.config.payments, self.rng
        pay_on: date | None = due + timedelta(days=rng.randint(0, rules.max_delay_days))
        # Older defaults would already have lapsed the policy, so history has none.
        if rng.random() < rules.default_rate and due >= self._days_ago(rules.lapse_after_days):
            pay_on = None
        payment = Payment(
            id=self._next_id("payments"),
            policy_id=policy.id,
            due_date=due,
            paid_date=None,
            amount=policy.price,
            method=None,
            status="OVERDUE" if due < self._days_ago(rules.overdue_after_days) else "DUE",
            updated_at=self.midnight,
        )
        if pay_on is not None and pay_on <= self.day:
            payment = self._as_paid(payment, pay_on)
        self._pay_on[payment.id] = pay_on
        self._write("I", payment)

    def _as_paid(self, payment: Payment, paid_date: date) -> Payment:
        method = self.rng.choice(METHODS)
        return replace(payment, status="PAID", paid_date=paid_date, method=method)

    # The loss is at most 14 days old and never before the start of the policy.
    def _add_claim(self, policy: Policy) -> None:
        rng, product = self.rng, self.products[policy.product]
        earliest = max(policy.start_date, self._days_ago(14))
        loss_date = self._days_ago(rng.randint(0, (self.day - earliest).days))
        self._write(
            "I",
            Claim(
                id=self._next_id("claims"),
                policy_id=policy.id,
                loss_date=loss_date,
                reported_date=self.day,
                status="REPORTED",
                loss_code=rng.choice(product.loss_codes),
                # The range belongs to the product, because the price does too. One range for all
                # gave claims ratios far above 100% (ADR 0006).
                claimed_amount=int(policy.sum_insured * rng.uniform(*product.claim_share)),
                approved_amount=None,
                updated_at=self.midnight,
            ),
        )


def simulate(config: GeneratorConfig, entity: str) -> Iterator[Day]:
    """Yield one Day per simulated date, starting with the initial load."""
    return Simulator(config, entity).run()
