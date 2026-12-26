# Backlog

Decisions and work that are planned but not started.

## Before silver

- **Right to erasure:** [ADR 0003](adr/0003-right-to-erasure.md) is proposed, with two open points:
  - From 2027-01-02: run `python run_experiment.py check_vacuum` in `experiments/erasure`, then remove the experiment with `databricks bundle destroy` and `databricks secrets delete-scope erasure-test`.
  - Decide on question 4, old versions of overwritten landing files: ask Databricks or accept it as a known limit.
- **ADR: quarantine and snapshots.** A quarantined snapshot row looks like a deleted record to AUTO CDC from snapshot. Decide how to prevent false deletes in Life.
