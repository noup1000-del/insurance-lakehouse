# ADR 0005: Silver with typed tables and history

- **Status:** Accepted, and built: the twelve tables with their history, `claim_events` and `conversion_failures`
- **Date:** 2026-12-26

## Context

Silver turns the checked rows of twelve source tables into typed tables with standard names and codes. It must handle two kinds of feeds, late rows, duplicates, two amount formats and erasures. Gold needs both the current state and the history.

## Decision

### 1. Two tables per entity and domain, filled from config

| Table | Content | Filled by |
|---|---|---|
| `silver.<entity>_<domain>` | Current state (SCD1) | AUTO CDC |
| `silver.<entity>_<domain>_history` | Every version (SCD2) | AUTO CDC |
| `silver.claim_events` | One row per event, all entities | AUTO CDC on `event_id` (SCD1), see section 6 |

Entities stay in separate tables, so that access can be granted per entity (ADR 0001). Columns, types and renamed fields are in `config/silver.yml`, codes in `config/code_mappings.yml`.

We considered one SCD2 table per domain and a view for the current rows. That is half the number of tables, but every reader of the current state would then scan the history.

### 2. AUTO CDC per feed

| | Syariah and General (CDC) | Life (snapshots) |
|---|---|---|
| Method | `create_auto_cdc_flow` in Python | SQL with a version query ([ADR 0004](0004-quarantine-and-snapshots.md)) |
| Order | `sequence_ts` | Delivery date |
| Deletes | `operation = 'D'` | Key missing from the completed snapshot |
| Start of a version | Time of the change | Day of the snapshot |

- **Both feeds read a typed temporary view, made in Python from config.** It converts, translates codes and leaves out erased people. So this logic exists once, and the secret name stays out of the SQL.
- **The Life SQL is generated from config and committed**, because the version query exists only in SQL and SQL cannot loop over config. It only fills the gaps and picks the day (ADR 0004). `scripts/generate_snapshot_sql.py` writes the file, and a unit test checks that it is up to date.
- **Deleted keys are remembered for 7 days.** Our rows arrive up to 3 days late, and the default is 2 days.

### 3. Values that do not fit

- Types are converted with `try_cast`. A value that does not fit becomes null, and is counted in `silver.conversion_failures`.
- Amounts follow the rule below.
- An unknown gender or product becomes null and is counted. An unknown status never reaches silver, because the gate rejects it.

**The amount rule.** Amounts are whole rupiah, `decimal(18,0)`. We accept a notation only if it can mean just one amount, and does not hide a change of format at the source. Anything else becomes null and is counted.

| Input | Result | Why |
|---|---|---|
| `1500000`, `0` | The same number | Only digits |
| `1.500`, `1.500.000` | 1500, 1500000 | Dots, but only between groups of three digits |
| `" 1.500 "` | 1500 | Spaces around it have no meaning |
| `-1.500` | -1500 | The notation is clear. Whether it is allowed is decided per column in the quality gate ([ADR 0004](0004-quarantine-and-snapshots.md)): a warning for policies and claims, none for payments |
| `1.500,50`, `1500.50` | Null | Rounding would silently change the amount, and leaving out the comma would make it 150050 |
| `1.50`, `1,500`, `0.500` | Null | Could be a decimal or a thousand, so we do not guess |
| `Rp 1.500`, `USD 1.500` | Null | The source changed its format. A prefix can also announce another currency |
| `(1.500)`, `1.500-` | Null | No source writes negative amounts like this |

All cases are in [`tests/amount_cases.py`](../../tests/amount_cases.py), and are tested both without Databricks and in the real SQL. A known limit: the rule reads every value as text, so a JSON *number* with exactly three decimals, such as `1.234`, would become 1234. No source sends decimals.

`silver.conversion_failures` is a materialized view with the number of checked and failed values per table, column and delivery day. It holds no personal data.

- **Why not expectations:** AUTO CDC from snapshot [does not support them](https://docs.databricks.com/aws/en/ldp/expectations). On the typed view, a Life row could be counted up to four times, because each day also reads the three days before it.
- **Each source row counts once**, under its own delivery day, because the view reads `bronze.checked_events` and not the typed views. An exact duplicate is a source row too, so the counts can be compared with the landing files and the generator's manifest.

### 4. History only for real changes

A change in only `loyalty_tier` or `updated_at` updates the current version and adds no new one. Otherwise all Life customers would get a new version on the day `loyalty_tier` first arrives. The trade-off is that silver does not show when a customer moved to another tier.

### 5. Erased people never enter silver

Every flow leaves out the keys in `governance.erasure_log` with a left anti join on the keyed hash ([ADR 0003](0003-right-to-erasure.md)), from the first version on.

### 6. Claim events: one table, without history

All entities send events in the same format, so they share one table with an `entity` column. Access per entity then needs a row filter, as in gold.

| Choice | Why |
|---|---|
| AUTO CDC on `event_id`, not `dropDuplicates()` | `dropDuplicates()` keeps every ID in the state of the stream, or needs a watermark and then drops very late events. AUTO CDC compares with the table itself |
| Current state only | An event never changes. The history of a claim is in `<entity>_claims_history` |
| Order by load time, not by `event_ts` | AUTO CDC [does not support an empty sequence](https://docs.databricks.com/aws/en/ldp/cdc), and an `event_ts` that cannot be read becomes null. The order does not matter, because copies of an event are the same |
| `entity` from the landing folder, not from the payload | A source cannot write into the rows of another entity |
| Blocked by policy ID | An event does not hold the customer, just like a claim ([ADR 0003](0003-right-to-erasure.md), section 5) |

## Consequences

- 26 silver tables in one pipeline: 12 current, 12 with history, `claim_events` and `conversion_failures`.
- The history of Life starts at a date and that of the other entities at a timestamp. Gold makes them the same.
- A rejected last change leaves a record out of date until it is released from quarantine (ADR 0004).
- Silver cannot run without the erasure log and its secret.

## To test while building

1. Are exact duplicates with the same sequence removed? The documentation does not say. Bronze has 346 such CDC rows.
2. Does a column without history really keep the version count the same, for both methods?
3. Does a late row stay out after a delete?
4. Does Life wait at a refused day in the real pipeline, and continue after the repair?
5. Does the final state equal the generator's clean data, except where a rejected row explains the difference?

## Test results

Tested in dev on 2026-12-27 with the 30 days of all twelve tables and the claim events. The expected tables were calculated in Python from the generator's own data, without the rejected rows ([test](../../tests/data/test_silver_tables.py)).

| Test | Result |
|---|---|
| 1. Exact duplicates | **Removed**, in both tables. General has 28 of them |
| 2. Column without history | **Adds no version**, for both methods. The arrival of `loyalty_tier` on day 10 gave Life no extra versions |
| 5. Final state | **Equal**, for the current rows and for every version with its start and end: see the table below |
| Amounts | **No failures.** The change of General from `1500000` to `1.500.000` on day 15 gave no extra versions |
| Full refresh of `checked_events` | The CDC flows read all rows again, and **every table stayed the same** |
| Claim events | **Equal:** 2,141 events, of which 711 for Life, 831 for Syariah and 599 for General. The 51 duplicates are gone, and the 28 unknown events are in quarantine |
| `conversion_failures` | The checked rows equal the landing files minus the rejected rows, per day and column, for all twelve tables and the events. No failures, as the manifest says |
| SQL snapshot flow on a Python temporary view | **Works.** A temporary flow loaded three Life days in order, with a date as `__START_AT` and no false deletes |

| Current rows / versions | Life | Syariah | General |
|---|---|---|---|
| Customers | 2,142 / 2,744 | 2,136 / 2,748 | 2,135 / 2,752 |
| Policies | 2,784 / 2,990 | 2,835 / 3,075 | 2,815 / 3,944 |
| Claims | 206 / 711 | 252 / 826 | 174 / 597 |
| Payments | 9,823 / 12,618 | 10,026 / 12,895 | 4,430 / 6,054 |

The first load of 30 days of a Life table takes about three minutes, because the days are loaded one by one. Several tables load at the same time. A normal run loads one day.

Tests 3 and 4 need prepared data. They ran on the same day with the real pipeline code, for the full chain of customer, policy, claim and payment, in schemas of their own ([experiments/silver](../../experiments/silver)):

| Test | Result |
|---|---|
| 3. Late row after a delete | **Stays out** of the current table. In the history it becomes a closed version, from before the delete |
| 3. Late row of an erased customer | **The whole chain stays out** of all tables of General and Life, current and history |
| 3. Control: wiped in the same way, but not in the erasure log | **The whole chain comes back**, in both. So the filter on the erasure log does the work, not the tombstone |
| 3. Late policy that was unknown when the request was logged | The policy stays out, by its customer. **Its claim comes through**, because its policy is not in the log. The erasure job must find and log such policies ([ADR 0003](0003-right-to-erasure.md), section 5) |
| 3. Same IDs in another entity | Not affected by the erasure |
| 3. Late claim events, in the table that all entities share | The same results: blocked for the erased policy, not for the control or the same policy ID in another entity. The event of the late, unknown policy comes through as well |
| 4. Life at a refused day | **Waits**, and does not jump to the complete day after it. General continues. After the missing rows arrived, both days were loaded in order, without false deletes |

## References

- [create_auto_cdc_flow](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes)
- [AUTO CDC in SQL](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-streaming-table-auto-cdc)
