"""Code shared by all layers: only domains.py, the list of source tables.

Code for one layer is in the folder of that layer: its helper modules, such as silver/tables.py, and
next to them transformations/, with the tables and flows that the pipeline loads. Helpers are config
in, SQL text or a DataFrame out, so they can be unit-tested.

The pipeline can import these folders because resources/pipelines.yml sets `root_path: ../src`.

Exam §1: modular project structure, testable code.
"""
