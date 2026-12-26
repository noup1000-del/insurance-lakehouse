# Backlog

Decisions and work that are planned but not started.

## Before silver

- **Right to erasure:** [ADR 0003](adr/0003-right-to-erasure.md) is proposed, and can be accepted after the VACUUM check:
  - From 2027-01-02: run `python run_experiment.py check_vacuum` in `experiments/erasure`, then remove the experiment with `databricks bundle destroy` and `databricks secrets delete-scope erasure-test`.
- **Release from quarantine:** send rows through the gate again after the cause is fixed ([ADR 0004](adr/0004-quarantine-and-snapshots.md)).
- **Missing delivery:** notice it when a snapshot does not arrive at all. The gate only compares days that did arrive.

## Known and accepted

- **Amount 0 stays a number:** after day 15, General sends amounts as text, but the generator leaves an approved amount of 0 as a number (`generator/faults.py`). Silver accepts both formats, so this is not fixed.
