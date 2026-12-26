# Backlog

Decisions and work that are planned but not started.

## Before silver

- **Right to erasure:** proposed in [ADR 0003](adr/0003-right-to-erasure.md), waiting for review. It must be decided before silver is built, because it affects how silver reads bronze.
- **ADR: quarantine and snapshots.** A quarantined snapshot row looks like a deleted record to AUTO CDC from snapshot. Decide how to prevent false deletes in Life.
