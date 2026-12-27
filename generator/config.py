"""Load and validate config/generator.yml.

Place in the flow: before landing. Decides how much source data exists and how fast it changes.

Steps:
1. Read the YAML file.
2. Turn each section into a frozen dataclass, so that a missing or misspelled setting fails at
   once instead of silently using a default.
3. Check the values: rates between 0 and 1, valid ranges, known products.

Why this matters for a metadata-driven project: when behaviour lives in config, a typing error in
config is a bug. Validation at the start turns it into a clear message.
"""

from dataclasses import dataclass, fields
from datetime import date
from pathlib import Path
from typing import Any

import yaml

# Found relative to this file, so the generator runs from any working directory.
DEFAULT_PATH = Path(__file__).parent.parent / "config" / "generator.yml"
# Optional policy fields that only some products have. A product lists the ones it fills.
KNOWN_ATTRIBUTES = {"fund_code", "tabarru_flag", "vehicle_plate", "property_address"}


class _Checked:
    """Checks that shares and rates are probabilities and that counts are not negative.

    It works on field names: every field that ends in _rate or _share is a probability. A new
    setting is checked automatically if it follows that naming.
    """

    def __post_init__(self) -> None:
        for field in fields(self):  # type: ignore[arg-type]
            value = getattr(self, field.name)
            if field.name.endswith(("_rate", "_share")):
                if not 0 <= value <= 1:
                    raise ValueError(f"{field.name} must be between 0 and 1, got {value}")
            elif isinstance(value, int) and value < 0:
                raise ValueError(f"{field.name} must not be negative, got {value}")


@dataclass(frozen=True)
class Population(_Checked):
    """The initial load: what exists on day 1, including earlier policies and payments."""

    customers: int
    second_policy_share: float
    policy_history_days: int
    payment_history_days: int
    open_claim_share: float


@dataclass(frozen=True)
class Daily(_Checked):
    """What happens on every later day. These rates decide how large the CDC files are."""

    new_customers: int
    new_policies: int
    customer_update_rate: float
    customer_inactive_rate: float
    policy_cancel_rate: float
    claim_rate: float
    claim_progress_rate: float
    claim_reject_rate: float


@dataclass(frozen=True)
class PaymentRules(_Checked):
    """When a payment becomes overdue, and when an unpaid policy lapses.

    The check below keeps the order logical: a policy may only lapse after its payment could have
    been paid late and was marked as overdue.
    """

    max_delay_days: int
    overdue_after_days: int
    lapse_after_days: int
    default_rate: float

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.lapse_after_days <= max(self.max_delay_days, self.overdue_after_days):
            raise ValueError("lapse_after_days must exceed max_delay_days and overdue_after_days")


@dataclass(frozen=True)
class Product:
    """One insurance product: its term, price and claim causes.

    `term_days` and `sum_insured` are ranges, and so is `claim_share`: the claimed amount as a share
    of the sum insured.
    """

    code: str
    term_days: tuple[int, int]
    payment_frequency: str
    sum_insured: tuple[int, int]
    annual_rate: float
    claim_share: tuple[float, float]
    loss_codes: tuple[str, ...]
    attributes: tuple[str, ...]

    def __post_init__(self) -> None:
        for name in ("term_days", "sum_insured"):
            low, high = getattr(self, name)
            if not 0 < low <= high:
                raise ValueError(f"{self.code}: {name} must be a positive [low, high] range")
        low, high = self.claim_share
        if not 0 < low <= high <= 1:
            raise ValueError(f"{self.code}: claim_share must be a [low, high] range within 0 and 1")
        if self.payment_frequency not in ("monthly", "single"):
            raise ValueError(f"{self.code}: unknown payment_frequency {self.payment_frequency!r}")
        if not self.loss_codes:
            raise ValueError(f"{self.code}: needs at least one loss code")
        if unknown := set(self.attributes) - KNOWN_ATTRIBUTES:
            raise ValueError(f"{self.code}: unknown attributes {sorted(unknown)}")


@dataclass(frozen=True)
class GeneratorConfig:
    """All settings together.

    `seed` makes the data repeatable. With the same seed and settings, every run gives the same
    files, which is what makes reruns and the comparison with the manifest possible.
    """

    seed: int
    start_date: date
    days: int
    population: Population
    daily: Daily
    erasure_every_days: int
    payments: PaymentRules
    entities: dict[str, tuple[Product, ...]]

    def __post_init__(self) -> None:
        if self.days < 1:
            raise ValueError("days must be at least 1")
        if self.erasure_every_days < 1:
            raise ValueError("erasure_every_days must be at least 1")
        for entity, products in self.entities.items():
            if not products:
                raise ValueError(f"{entity}: needs at least one product")


# YAML gives lists; tuples cannot be changed by accident and fit a frozen dataclass.
def _product(raw: dict[str, Any]) -> Product:
    return Product(**{k: tuple(v) if isinstance(v, list) else v for k, v in raw.items()})


def parse_config(raw: dict[str, Any]) -> GeneratorConfig:
    """Build the config. Missing or misspelled settings raise an error."""
    return GeneratorConfig(
        **{
            **raw,
            "population": Population(**raw["population"]),
            "daily": Daily(**raw["daily"]),
            "payments": PaymentRules(**raw["payments"]),
            "entities": {
                entity: tuple(_product(p) for p in spec["products"])
                for entity, spec in raw["entities"].items()
            },
        }
    )


# Reading and parsing are separate, so that tests can parse a changed copy without a file.
def load_config(path: Path = DEFAULT_PATH) -> GeneratorConfig:
    return parse_config(yaml.safe_load(path.read_text(encoding="utf-8")))
