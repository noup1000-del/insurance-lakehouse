"""The amount rule of ADR 0005 as examples: source text -> whole rupiah, or None when refused.

Two tests use this list, so that they cannot drift apart: a unit test for the pattern
(tests/test_silver.py), and a data test for the SQL on Databricks
(tests/data/test_silver_tables.py).
"""

AMOUNTS = {
    # Only digits
    "1500000": 1500000,
    "0": 0,  # General still sends 0 as a number after its amounts became text (docs/backlog.md)
    # Dots between groups of three digits
    "1.500": 1500,
    "1.500.000": 1500000,
    "150.000": 150000,
    # Spaces around it have no meaning
    " 1.500 ": 1500,
    # Negative: the notation is clear. Whether it is allowed is a rule for the quality gate.
    "-1.500": -1500,
    "-1500": -1500,
    # Decimals: rounding would silently change the amount
    "1.500,50": None,
    "1500,50": None,
    "1500.50": None,
    "1.500,00": None,
    # Dots or commas in other places: unclear, so no guess
    "1.50": None,
    "15.00": None,
    "1,500": None,
    "1500.000": None,
    "1.500.00": None,
    "0.500": None,  # nobody writes 500 like this, so it is probably a decimal
    ".500": None,
    # A prefix or suffix: the source changed its format, and the next one could be USD
    "Rp 1.500": None,
    "Rp1.500": None,
    "USD 1.500": None,
    "1.500 IDR": None,
    # Other ways to write a negative amount
    "- 1.500": None,
    "1.500-": None,
    "(1.500)": None,
    # No amount at all
    "": None,
    "-": None,
    "abc": None,
    "1 500": None,
    "1.5E6": None,
    # 19 digits do not fit in decimal(18,0)
    "1000000000000000000": None,
}
