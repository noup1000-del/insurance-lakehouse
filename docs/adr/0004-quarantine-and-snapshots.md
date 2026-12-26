# ADR 0004: Quality gate, quarantine and snapshots

- **Status:** Proposed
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
| Status code is not in the code list | Quarantine |
| Text contains `U+FFFD`, the mark of an invalid byte | Quarantine |
| Event type is unknown | Quarantine |
| Row could not be parsed (`_corrupt_record`) | Quarantine |
| Values were rescued (`_rescued_data`) | Warn: load and count |
| Exact duplicate | Not a quality fault: silver removes it |
| Late row | Not a quality fault: AUTO CDC orders it |

- Rows without a quarantine reason continue to silver. The others go to `quarantine.<entity>_<domain>`, with the payload, all reasons, the file and the load time.
- Delete rows contain only a key, so only the key rule applies to them.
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

### 3. A stop for damaged snapshots

If a file is cut off, many keys disappear at once. Filling the gaps would hide that for three days and then delete them all. So the run stops when a snapshot has fewer than 95% of the keys of the last accepted one. Someone must then check the file. The percentage is a setting.

### 4. Rejected CDC rows

Syariah and General send complete rows, so the next change to a record repairs a missed one. If the rejected row was the last change, the record stays out of date: for example, a cancelled policy remains active. In our data, 102 CDC rows have an invalid status code.

Rows can therefore be released from quarantine after the cause is fixed, for example by adding a missing code. They go through the gate again, and AUTO CDC puts them in the right place because it orders by `sequence_ts`. The release process is built after silver.

## Consequences

- Real deletes in Life that do not come from an erasure are seen three days late, and the end date in the history is three days late as well.
- A record that is rejected on its first day is missing until the next day. Its policies or claims point to the unknown member in gold until then.
- The comparison with the previous snapshot is still done by Databricks. We only decide what it compares.
- Quarantine tables contain personal data and are part of every erasure. Rows with a blank customer key are found by national ID.
- Streams from bronze into the gate and quarantine use `skipChangeCommits` (ADR 0003).

## To test before this is accepted

1. **Order within one run.** The snapshot function reads tables that the same pipeline is filling. Does Databricks wait for them, or does Life run a day behind? If it does not wait, the `depends_on` setting (Public Preview) may solve it.
2. **False deletes.** With the completed snapshots, are there zero false deletes over the 30 days, and are only the three erased customers gone?
3. **Quarantine against the manifest.** Do the quarantine tables contain exactly the faults that the generator injected?
4. **Stop.** Does a snapshot with half of its rows stop the run without changing silver?

## References

- [AUTO CDC from snapshot](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes-from-snapshot)
- [Expectations](https://docs.databricks.com/aws/en/ldp/expectations)
- [Expectation patterns, including quarantine](https://docs.databricks.com/aws/en/ldp/expectation-patterns)
