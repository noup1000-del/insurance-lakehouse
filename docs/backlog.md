# Backlog

Decisions and work that are planned but not started.

## Before silver

- **Right to erasure:** [ADR 0003](adr/0003-right-to-erasure.md) is proposed, and can be accepted after the VACUUM check:
  - From 2027-01-02: run `python run_experiment.py check_vacuum` in `experiments/erasure`, then remove the experiment with `databricks bundle destroy` and `databricks secrets delete-scope erasure-test`.
- **Quality gate, quarantine and snapshots:** [ADR 0004](adr/0004-quarantine-and-snapshots.md) is proposed, waiting for review and for the tests it lists.
