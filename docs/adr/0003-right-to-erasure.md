# ADR 0003: Right to erasure

- **Status:** Proposed
- **Date:** 2026-12-26

## Context

A customer can ask to be forgotten. The source system then deletes the customer with their policies, claims and payments, and sends an erasure request with only the customer ID. We must remove the same data from every place where the lakehouse keeps it.

This must be decided before silver is built, because deleting rows in bronze breaks any stream that reads bronze in the default way.

What we measured in bronze after 30 days, for nine erased customers (three per entity):

| Entity | Rows | Landing files with those rows |
|---|---|---|
| Life (snapshot) | 231 | 69 of 160 |
| Syariah (CDC) | 26 | 13 of 164 |
| General (CDC) | 18 | 10 of 172 |

- Daily snapshots repeat a person every day, so Life is by far the most work.
- More than half of these rows are claims, payments and claim events, which refer to the person only through a policy.
- 31 customer rows in bronze have a blank key, so they cannot be found by customer ID.
- No row of an erased customer arrived after the erasure in this data, but late rows make it possible.

## Options

The main question is how a deletion in bronze gets past the streams that read it, and into silver.

| | Approach | Assessment |
|---|---|---|
| A | Delete in every layer; silver reads bronze with `skipChangeCommits` | [Recommended by Databricks](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta). Streams keep running, but we must delete in silver ourselves |
| B | Delete in landing and bronze, then fully refresh silver | Simple and complete, but reprocesses everything for each request and costs the most quota |
| C | Silver reads the change data feed of bronze | Deletes arrive by themselves, but SCD2 only closes the history on a delete; the personal data stays |
| D | Encrypt personal data per person and destroy the key | Also covers old files, but the payload is no longer the row as received, and key management is a project of its own |

## Decision

Option A, with option B as the fallback if a silver table cannot be cleaned directly.

### 1. An erasure log drives everything

A table `governance.erasure_log` holds one row per request: entity, customer ID, the related policy IDs, the request time, and the completion time per layer. It contains keys only, no names or national IDs. This adds a `governance` schema to ADR 0001.

The log is needed for as long as landing files are kept, because it is what prevents erased data from coming back.

### 2. Finding the rows

Within the entity of the request:

1. Customers and policies by customer ID.
2. Claims, payments and claim events by the policy IDs found in step 1.
3. Customer rows with a blank key by the national ID found in step 1.

The keys are collected and saved in the log **before** anything is deleted, because the policies are the only link to the claims and payments.

A request covers one entity. The same person can be a customer of another entity, which is a separate legal entity and needs its own request.

### 3. Order of work

A scheduled job, at most once a day and only when there are open requests:

1. **Run the pipeline**, so that silver has processed the source's own delete rows.
2. **Landing files:** rewrite the files without the person's rows, under the same name. Auto Loader does not read a changed file again by default ([docs](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq)). This comes before bronze, because a full refresh would otherwise load the data again.
3. **Bronze, quarantine and silver:** `DELETE` the rows of the keys in the log. Databricks supports this on streaming tables and on [AUTO CDC targets](https://docs.databricks.com/aws/en/ldp/cdc-advanced).
4. **Gold:** refresh. Materialized views process deletions in their sources by themselves.
5. **Purge:** `REORG TABLE ... APPLY (PURGE)` on each changed table. Deletion vectors are on, so `DELETE` only marks rows as removed.
6. **Verify**, and record the completion time in the log.

Delete rows from the source (`op = D`) and the erasure request itself stay in bronze. They contain only a key, and show that the erasure happened.

### 4. Streaming readers

Every stream that reads `bronze.raw_events` uses `skipChangeCommits`. This rule holds from the first silver table, not only once erasure is built.

The option skips whole commits that change or delete existing rows. That is safe for bronze, because the pipeline only appends to it, and all other commits come from this job or from table maintenance.

It is **not** safe for silver tables that AUTO CDC writes to, because there it would also skip normal updates. Gold therefore reads silver through materialized views, not streams.

### 5. Late rows

A row held back at the source can arrive after the erasure. Two measures:

- Silver leaves out rows whose customer or policy is in the erasure log, except delete rows.
- The job repeats the search for recent requests, so late rows also disappear from landing and bronze.

AUTO CDC remembers deleted keys for a limited time, two days by default ([docs](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes)). Our late rows can take three days, so silver sets this to seven days. This is also needed without erasure.

### 6. VACUUM and retention

Deleted rows remain in old files, and in time travel, until VACUUM removes those files.

- **Retention stays at the default of 7 days.** For streaming tables and materialized views, 7 days is also the minimum that [predictive optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization) keeps.
- **Predictive optimization runs VACUUM.** It is enabled on our bronze schema. Its documentation does not mention `REORG ... PURGE`, so the job does that itself.
- **An erasure is complete only when VACUUM has run**, so at least 7 days after the purge. The job checks this before it closes the request.

## Consequences

- Data disappears from queries within a day, and from storage after a little over a week. Whether that meets the legal deadline must be checked by a legal expert. The same goes for insurance records that must be kept by law; here we follow the source, which deletes everything.
- Removing claims and payments changes past totals in gold. Reports from before and after an erasure can differ.
- The count check still works, because the same rows leave landing and bronze. The fault check needs to leave out erased records.
- Landing files are no longer strictly unchangeable: an erasure is the only process that may rewrite them.
- Copies outside the lakehouse, such as exports or the planned external sink, are not covered and need their own process.

## To test before this is built

The documentation does not answer these questions clearly:

1. Direct deletes are documented for AUTO CDC targets, but not for targets of AUTO CDC **from snapshot**, which Life uses. Do they work there, without the next run failing or restoring the rows? If not, option B applies to those tables.
2. Do the remembered deleted keys in an AUTO CDC target contain more than the key?
3. Can VACUUM be run by hand on a pipeline's streaming table, or only by predictive optimization?
4. Does overwriting a file in a managed volume leave an old version behind in storage?

## References

- [Prepare your data for GDPR compliance](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)
- [Delta table streaming reads and writes](https://docs.databricks.com/aws/en/structured-streaming/delta-lake)
- [Use Unity Catalog with pipelines](https://docs.databricks.com/aws/en/ldp/unity-catalog)
- [REORG TABLE](https://docs.databricks.com/aws/en/sql/language-manual/delta-reorg-table)
