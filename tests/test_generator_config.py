"""Unit tests for generator/config.py: wrong settings must be refused.

Place in the flow: none, they run without Databricks.
"""

import pytest
import yaml

from generator.config import DEFAULT_PATH, load_config, parse_config


@pytest.fixture
# A fresh copy of the real config for each test, so that a test can damage it safely.
def raw():
    return yaml.safe_load(DEFAULT_PATH.read_text(encoding="utf-8"))


# Proves that the config in the repo is valid and complete.
def test_default_config_has_the_three_entities():
    assert set(load_config().entities) == {"life", "syariah", "general"}


# Proves that a rate must be a probability.
def test_rate_above_one_is_rejected(raw):
    raw["daily"]["claim_rate"] = 1.5
    with pytest.raises(ValueError, match="claim_rate"):
        parse_config(raw)


# Proves that a typing error is not ignored. The data would then silently use other numbers.
def test_misspelled_setting_is_rejected(raw):
    raw["daily"]["clam_rate"] = 0.1
    with pytest.raises(TypeError, match="clam_rate"):
        parse_config(raw)


# Proves that a product can only fill policy fields that exist.
def test_unknown_product_attribute_is_rejected(raw):
    raw["entities"]["life"]["products"][0]["attributes"] = ["shoe_size"]
    with pytest.raises(ValueError, match="shoe_size"):
        parse_config(raw)
