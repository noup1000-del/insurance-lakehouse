"""Code shared by the pipeline layers.

Place in the flow: used by bronze and the quality gate, and later by silver and gold. The pipeline
can import it as `common` because resources/pipelines.yml sets `root_path: ../src`.

- domains.py         which source tables exist, how they arrive and what their key is.
- raw_events.py      the layout of the multiplex bronze table.
- quality.py         turns the quality rules from config into SQL.
- reconciliation.py  compares row counts between layers, for the data tests.

The functions are small and take plain values, so most of them are tested without a cluster.
Exam: Developing Code for Data Processing (modular, testable code).
"""
