"""Synthetic insurance source data: the systems that would exist outside Databricks.

Place in the flow: before landing. This package plays the three source systems and writes the
files that Auto Loader later picks up (landing -> bronze -> silver -> gold).

Order of the modules:
1. config.py      reads config/generator.yml: how much data, which products, which rates.
2. model.py       defines the neutral business records (customer, policy, claim, payment).
3. simulation.py  simulates clean, consistent days: the changes and the end state of each day.
4. sources.py     reads config/sources.yml: field names and codes of each source system.
5. feeds.py       turns a day into files: CSV snapshots, CDC as JSON Lines, claim events.
6. faults.py      damages some rows on purpose, and records every fault in a manifest.
7. __main__.py    the command line that connects the steps.

It is plain Python without Spark, so it runs and is tested on a laptop.
See docs/adr/0002-multiplex-bronze.md for how the files are loaded.
"""
