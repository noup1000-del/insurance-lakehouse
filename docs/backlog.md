# Backlog

Decisions and work that are planned but not started.

## Before silver

- **ADR: right to erasure.** Must be decided before silver is built, because it affects how silver reads bronze. To cover:
  - **Bronze rows:** how to find and delete one person's rows in `raw_events`, including claims and payments that only refer to them through a policy. Rows with a blank key cannot be found by key.
  - **Late rows:** a change held back at the source can arrive after the erasure and bring personal data back.
  - **Streaming readers:** a streaming read of a Delta table fails by default when rows in it are deleted or updated. Choose how silver handles this, for example with `skipChangeCommits`, and how the deletion then reaches silver and gold.
  - **VACUUM:** deleted rows stay in old files, and in time travel, until VACUUM removes them. Choose the retention period, and check what predictive optimization already does.
  - **Landing files:** they are kept (ADR 0002), so they must be rewritten or removed too.
- **ADR: quarantine and snapshots.** A quarantined snapshot row looks like a deleted record to AUTO CDC from snapshot. Decide how to prevent false deletes in Life.
