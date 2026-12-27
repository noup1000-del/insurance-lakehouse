"""Code that the pipeline imports: config in, SQL text or a DataFrame out. It can be unit-tested.

domains.py is the list of source tables, and the only module that the others may import. The rest
belongs to one layer, which is the first word of its name: bronze_events.py, quality_rules.py, and
so on. The tables and flows themselves are in transformations/.

The pipeline can import this folder because resources/pipelines.yml sets `root_path: ../src`.

Exam §1: modular project structure, testable code.
"""
