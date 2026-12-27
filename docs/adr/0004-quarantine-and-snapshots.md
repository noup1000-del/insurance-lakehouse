# ADR 0004: Quality gate, quarantine and snapshots

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

Bronze keeps every row, including faulty ones (ADR 0002). Before silver, a quality gate must set aside the rows we cannot trust, with the reason, so that someone can look at them.

For CDC feeds that is simple: a rejected row is a change we miss. For the daily snapshots of Life it is not. AUTO CDC from snapshot [deletes every key](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes-from-snapshot) that is no longer in the snapshot. **A rejected row therefore looks like a deleted record.** Its history is closed, and opened again the next day.

We measured this on the 30 days in bronze, for a gate that rejects blank keys, invalid status codes and invalid UTF-8:

| Life table | False deletes that reopen | Still deleted on the last day |
|---|---|---|
| Customers | 46 | 3 |
| Policies | 38 | 2 |
| Claims | 2 | 0 |
| Payments | 84 | 3 |
| **Total** | **170** | **8** |

- Only three customers were really deleted in that period.
- Every gap that closed lasted exactly one day.
- Letting faulty rows through is no solution. A name with an invalid byte would create a false version in the history, and a row with a blank key cannot be matched at all.

## Options

| | Approach | Assessment |
|---|---|---|
| A | Reject rows and accept false deletes | Wrong history and wrong counts every day |
| B | Reject the whole snapshot if one row is faulty | Safe, but all 30 days have at least one faulty row, so nothing would load |
| C | Load snapshots as inserts and updates only, with deletes only from erasure requests | Life would work like CDC. But a record that disappears for any other reason is never noticed |
| D | Fill the gaps: use the last good version of a missing record for a few days | No false deletes, and real deletes still arrive, a few days late |

## Decision

Option D for snapshots, behind one quality gate for all feeds.

### 1. One gate, driven by config

The rules are in `config/quality_rules.yml`. Each rule has a name, a condition and an action. The gate checks each bronze row once and adds a list with the names of the rules it broke.

| Rule | Action |
|---|---|
| Business key is blank | Quarantine |
| Landing folder has no valid delivery date | Quarantine |
| Status code is not in the code list | Quarantine |
| Text contains `U+FFFD`, the mark of an invalid byte | Quarantine |
| Event type is unknown, or the landing folder is not in config | Quarantine |
| CDC row without a valid operation or change time | Quarantine |
| Erasure request without a customer ID | Quarantine |
| Row could not be parsed (`_corrupt_record`) | Quarantine |
| Values were rescued (`_rescued_data`) | Warn: load and count |
| Negative sum insured, premium, claimed or approved amount (also in claim events) | Warn: valid notation, but suspicious |
| Negative payment | Not a quality fault: it can be a legitimate reversal |
| Exact duplicate | Not a quality fault: silver removes it |
| Late row | Not a quality fault: AUTO CDC orders it |

- Rows without a quarantine reason continue to silver. The others go to `quarantine.<entity>_<domain>`, with the payload, all reasons, the file and the load time.
- Delete rows contain only a key, so only the rules about the key, the change itself and unreadable rows apply to them.
- The same rules are also declared as expectations that only warn, so that the pipeline records how often each one fails. Expectations alone cannot do this job: they can drop a row, but not store it with a reason.
- They are declared on the gate itself, because AUTO CDC from snapshot [does not support expectations](https://docs.databricks.com/aws/en/ldp/expectations).

### 2. Completing the snapshot

AUTO CDC from snapshot gets a completed snapshot instead of the raw one. For each day, that is the **latest good version of each key from that day and the three days before it**, without people in the erasure log.

| Situation | Result |
|---|---|
| Row rejected for a day | The last good version is used, so nothing changes |
| Row is good again | A real change is applied, one day late |
| Record gone for more than three days | Deleted, three days late |
| Person erased (ADR 0003) | Left out at once |
| Exact duplicates | One version per key remains |

Three days is a setting. It also limits how much history each run reads.

This does not need to know which key a blank row belongs to. The key is simply missing that day, and the gap is filled.

### 3. How the completed snapshot reaches AUTO CDC

AUTO CDC from snapshot can get its snapshot in three ways. We tested all three on the Life data in dev:

| | A. Python function | B. Materialized view, by name | C. SQL with a version query |
|---|---|---|---|
| Reads a table of its own pipeline | **Refused**, the whole update fails | Yes | Yes |
| Pipeline sees the dependency | No | Yes | Yes |
| New rows used in the same run | Not possible | Yes | Yes |
| 28 days loaded in one run | Not possible | **Only the last day** | All days, in order |
| Start and end dates in the history | Not possible | Time of the run | Snapshot date |
| Full refresh of silver | Not possible | **History is lost** | History is rebuilt from the gate |

**We use C:** `CREATE FLOW ... AS AUTO CDC INTO ... FROM SNAPSHOT (query) WITH VERSION (query)`. The version query picks the next day after `last_snapshot_version()`. The snapshot query builds the completed snapshot for that day. Databricks repeats this until no day is left.

- **Why not A:** a function runs outside the pipeline's graph, so it may not read the pipeline's own tables. The error is `REFERENCE_DLT_DATASET_OUTSIDE_QUERY_DEFINITION`. It appears with and without a `collect`, so the read itself is the problem. We did not test `depends_on`, because it only sets the order. A function works only for data from outside the pipeline.
- **Why not B:** the view makes the dependency visible, but it holds one snapshot at a time. For the 30 historical days we would need 30 runs with a changing date, and again after every full refresh. If a daily run is skipped, that day's changes are merged into the next one.
- **No `collect` needed:** the version is chosen in a query, not in Python. The erasure log is applied with a `LEFT ANTI JOIN` inside the snapshot query, on the keyed hash of ADR 0003.
- The SQL is generated per table from config, so that Life stays metadata-driven like the rest.

### 4. A stop for damaged snapshots

If a file is cut off, many keys disappear at once. Filling the gaps would hide that for three days and then delete them all. So a day is only accepted when it has at least 95% of the keys of the day before. The percentage is a setting.

The version query returns nothing for a day that is not accepted. Silver then keeps its last good state and **waits**, while bronze, the gate and the other entities continue. When the missing rows arrive, the next run picks the day up by itself.

- **Waiting is silent:** the run ends as completed. So `bronze.snapshot_days` shows per table and day whether it was accepted, and the job `load_and_check` runs the pipeline and then an alert on that table. The alert sends an email with table names, dates and counts only.
- **A failing expectation is not used for this.** It stops the update, but the error message in the event log contained a full customer row, with name and national ID.
- If a drop is real, for example after a sold portfolio, someone must be able to accept that day by hand. That is done with `accepted_days` in `config/quality_rules.yml`, with a reason, so that it is reviewed and stays in the Git history.

### 5. Rejected CDC rows

Syariah and General send complete rows, so the next change to a record repairs a missed one. If the rejected row was the last change, the record stays out of date: for example, a cancelled policy remains active. In our data, 102 CDC rows have an invalid status code.

Rows can therefore be released from quarantine after the cause is fixed, for example by adding a missing code. They go through the gate again, and AUTO CDC puts them in the right place because it orders by `sequence_ts`. The release process is built after silver.

## Consequences

- Real deletes in Life that do not come from an erasure are seen three days late, and the end date in the history is three days late as well.
- A record that is rejected on its first day is missing until the next day. Its policies or claims point to the unknown member in gold until then.
- The alert runs only as part of the job. A pipeline run started on its own does not send one.
- The gate does not notice a day that is not delivered at all, because it compares the days that did arrive. The daily job does, when the other entities did deliver ([ADR 0008](0008-daily-job.md)).
- `bronze.checked_events` is a second copy of bronze, so it holds personal data and is part of every erasure.
- The comparison with the previous snapshot is still done by Databricks. We only decide what it compares.
- While a day waits, a new entry in the erasure log has no effect on silver yet. The erasure job deletes directly from silver (ADR 0003), so it does not depend on this.
- Quarantine tables contain personal data and are part of every erasure. Rows with a blank customer key are found by national ID.
- Streams from bronze into the gate and quarantine use `skipChangeCommits` (ADR 0003).

## Test results

Tested in dev on 2026-12-26 with the four Life tables, in a separate schema ([experiments/snapshots](../../experiments/snapshots)). Option A was refused before it could load anything, so the results are for B and C.

| Test | B. Materialized view | C. SQL with a version query |
|---|---|---|
| 1. Order within one run | New days were used in the same run | New days were used in the same run |
| 2. False deletes over 30 days | Cannot show it: the days were not loaded one by one | **None.** 3 customers, 4 policies and 12 payments are gone, all of the three erased customers |
| 3. Quarantine against the manifest | Same gate | **Equal per file:** 187 faults (84 blank keys, 75 invalid codes, 28 invalid UTF-8), none missing or extra |
| 4. Snapshot with half of its rows | With a failing expectation the update stopped and the target was unchanged. Without one, the damaged day was loaded | Silver unchanged, the update completed. The day was loaded after the rest arrived |

Also checked:

- A customer in the erasure log before the load never appeared. One added later was gone after the next accepted snapshot, without waiting three days.
- After a full refresh of the customers table, C had the same 2,707 versions as before. B had only current rows.
- The event log had no warnings about unsupported operations.

After the gate was built, we checked it in dev on all 30 days and all three entities:

| Check | Result |
|---|---|
| Every bronze row is checked once | 496 files and 438,386 rows, equal per file |
| Quarantine against the manifest, all feeds | Equal per file: 184 blank keys, 177 invalid codes, 28 invalid UTF-8, 28 unknown events, and no other reasons |
| Alert | State `TRIGGERED` with a threshold that was too high on purpose, and `OK` after it was restored |
| Accepting a day by hand | The accepted day was not reported, the other refused days were |
| Personal data in the event log | None |

Silver also waits in the real pipeline: see test 4 in [ADR 0005](0005-silver.md).

## References

- [AUTO CDC from snapshot](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes-from-snapshot)
- [AUTO CDC in SQL, including `WITH VERSION`](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-streaming-table-auto-cdc)
- [`last_snapshot_version`](https://docs.databricks.com/aws/en/sql/language-manual/functions/last_snapshot_version)
- [Expectations](https://docs.databricks.com/aws/en/ldp/expectations)
- [Expectation patterns, including quarantine](https://docs.databricks.com/aws/en/ldp/expectation-patterns)
