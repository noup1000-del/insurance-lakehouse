# ADR 0005: Silver with typed tables and history

- **Status:** Accepted. Built so far: the customers of General and Life, with their history, and `conversion_failures`
- **Date:** 2026-12-26

## Context

Silver turns the checked rows of twelve source tables into typed tables with standard names and codes. It must handle two kinds of feeds, late rows, duplicates, two amount formats and erasures. Gold needs both the current state and the history.

## Decision

### 1. Two tables per entity and domain, filled from config

| Table | Content | Filled by |
|---|---|---|
| `silver.<entity>_<domain>` | Current state (SCD1) | AUTO CDC |
| `silver.<entity>_<domain>_history` | Every version (SCD2) | AUTO CDC |
| `silver.claim_events` | One row per event, all entities | AUTO CDC on `event_id` (SCD1), which removes duplicates |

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
- Amounts accept both formats: `1500000` and `"1.500.000"`.
- An unknown gender or product becomes null and is counted. An unknown status never reaches silver, because the gate rejects it.

`silver.conversion_failures` is a materialized view with the number of checked and failed values per table, column and delivery day. It holds no personal data.

- **Why not expectations:** AUTO CDC from snapshot [does not support them](https://docs.databricks.com/aws/en/ldp/expectations). On the typed view, a Life row could be counted up to four times, because each day also reads the three days before it.
- **Each source row counts once**, under its own delivery day, because the view reads `bronze.checked_events` and not the typed views. An exact duplicate is a source row too, so the counts can be compared with the landing files and the generator's manifest.

### 4. History only for real changes

A change in only `loyalty_tier` or `updated_at` updates the current version and adds no new one. Otherwise all Life customers would get a new version on the day `loyalty_tier` first arrives. The trade-off is that silver does not show when a customer moved to another tier.

### 5. Erased people never enter silver

Every flow leaves out the keys in `governance.erasure_log` with a left anti join on the keyed hash ([ADR 0003](0003-right-to-erasure.md)), from the first version on.

## Consequences

- 25 tables in one pipeline. We start with one table per feed type, to measure run time and quota.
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

Tested in dev on 2026-12-27 with the 30 days of `general_customers` and `life_customers`. The expected tables were calculated in Python from the generator's own data, without the rejected rows (11 and 49) ([test](../../tests/data/test_silver_tables.py)).

| Test | Result |
|---|---|
| 1. Exact duplicates | **Removed**, in both tables. General has 28 of them |
| 2. Column without history | **Adds no version**, for both methods. The arrival of `loyalty_tier` on day 10 gave Life no extra versions |
| 5. Final state | **Equal**, for the current rows and for every version with its start and end. General: 2,135 customers and 2,752 versions. Life: 2,142 and 2,744 |
| `conversion_failures` | The checked rows equal the landing files minus the rejected rows, per day and column, for General and Life. No failures, as the manifest says |
| SQL snapshot flow on a Python temporary view | **Works.** A temporary flow loaded three Life days in order, with a date as `__START_AT` and no false deletes |

Tests 3 and 4 need prepared data. They ran on the same day with the real pipeline code, in schemas of their own ([experiments/silver](../../experiments/silver)):

| Test | Result |
|---|---|
| 3. Late row after a delete | **Stays out** of the current table. In the history it becomes a closed version, from before the delete |
| 3. Late row of an erased customer | **Stays out** of all four tables of General and Life |
| 3. Control: wiped in the same way, but not in the erasure log | **Comes back**, in both. So the filter on the erasure log does the work, not the tombstone |
| 3. Same customer ID in another entity | Not affected by the erasure |
| 4. Life at a refused day | **Waits**, and does not jump to the complete day after it. General continues. After the missing rows arrived, both days were loaded in order, without false deletes |

## References

- [create_auto_cdc_flow](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes)
- [AUTO CDC in SQL](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-streaming-table-auto-cdc)
