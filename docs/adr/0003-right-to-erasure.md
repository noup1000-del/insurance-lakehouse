# ADR 0003: Right to erasure

- **Status:** Proposed
- **Date:** 2026-12-26, section 8 added on 2026-12-28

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

### 1. An erasure log with keyed hashes drives everything

A table `governance.erasure_log` holds one row per request and key: entity, kind of key, keyed hash, key version, request time, and completion time per layer. The `governance` schema is added to ADR 0001.

**No plain IDs.** Each ID is stored as `HMAC-SHA256(secret, "<entity>:<kind>:<id>")`. A plain hash would not protect anything here: our IDs are sequential, so anyone could hash all of them and compare. With a secret key that is not possible.

- The secret lives in a secret scope, one per environment, never in code.
- The hashes are still personal data in the legal sense, because whoever has the secret can test a known ID. The log is therefore restricted as well.
- **The secret cannot simply be replaced**, because the plain IDs are gone and the hashes cannot be recalculated. A new secret gets a new key version and is used for new entries only. **Old secret versions must be kept as long as their log entries need to block people**, which is as long as landing files or late rows could bring those people back. Silver checks each ID against every version still in use. If an old version is deleted or lost too early, its entries silently stop blocking.
- Databricks refuses to store a value made with `secret()` through SQL `INSERT`, so the job calculates the hashes in Python. Reading and deleting can use `hmac()` in SQL.

**Restricted access.** Only the identity that runs the pipeline and the erasure job can read the `governance` schema and the secret scope. Privileges are inherited downwards in Unity Catalog, so nobody may get `SELECT` on the whole catalog; access is granted per schema.

The log is needed for as long as landing files are kept, because it is what prevents erased data from coming back.

### 2. Finding the rows

Within the entity of the request:

1. Customers and policies by customer ID.
2. Claims, payments and claim events by the policy IDs found in step 1.
3. Customer rows with a blank key by the national ID found in step 1.

The hashes of these keys are saved in the log **before** anything is deleted, because the policies are the only link to the claims and payments. The hash of the national ID is removed when the request is closed.

Claims and payments are deleted too, as the source does. A request covers one entity: the same person can be a customer of another entity, which is a separate legal entity and needs its own request.

### 3. Order of work

A scheduled job, at most once a day and only when there are open requests:

1. **Run the pipeline**, so that silver has processed the source's own delete rows. In our test, someone deleted from a snapshot table while still in the source came back in the next run.
2. **Landing files:** rewrite the files without the person's rows, under the same name. Auto Loader does not read a changed file again by default ([docs](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq)). This comes before bronze, because a full refresh would otherwise load the data again.
3. **Bronze, quarantine and silver:** `DELETE` the rows of the keys in the log. Databricks supports this on streaming tables and on [AUTO CDC targets](https://docs.databricks.com/aws/en/ldp/cdc-advanced).
4. **Gold:** refresh. Materialized views process deletions in their sources by themselves. The same load passes the deletes on to `silver.claim_status_versions`, through a change data feed; the job checks that, and deletes the rows itself if any are left (section 8).
5. **Purge:** `REORG TABLE ... APPLY (PURGE)` on each changed table, `silver.claim_status_versions` included. Deletion vectors are on, so `DELETE` only marks rows as removed.
6. **Verify**, including the event log (section 7), and record the completion time in the log.

**Before the first request is closed, gold must filter on this log.** It now uses the requests in bronze, because the log is still empty ([ADR 0006](0006-gold.md), section 1).

When the request is closed, the erasure request itself and the source's delete rows for the customer and policies are removed from landing and bronze as well. They contain plain IDs, which would undo the hashing in the log. From then on, the log is the proof that the erasure happened.

### 4. Streaming readers

Every stream that reads `bronze.raw_events` uses `skipChangeCommits`. This rule holds from the first silver table, not only once erasure is built.

The option skips whole commits that change or delete existing rows. That is safe for bronze, because the pipeline only appends to it, and all other commits come from this job or from table maintenance.

It is **not** safe for silver tables that AUTO CDC writes to, because there it would also skip normal updates. Gold therefore reads silver through materialized views, not streams. The one stream on silver reads a change data feed (section 8).

### 5. Late rows

A row held back at the source can arrive after the erasure. AUTO CDC normally blocks such a row, because it keeps a hidden marker for each deleted key. **Our own `DELETE` removes that marker.** In our test, one late row then brought an erased customer back as an active customer. Two measures:

- Silver leaves out rows whose customer or policy is in the erasure log. This filter is essential, not an extra safety. It applies to CDC and snapshots.
- The job repeats the search for recent requests, so late rows also disappear from landing and bronze.
- **That search must also find new policies of an erased customer**, log their hashes, and delete their claims and payments from every layer, silver included. Tested in [ADR 0005](0005-silver.md): silver blocks a late policy by its customer, but lets its claim through as long as the policy is not in the log. The table below compares this with blocking such a claim in the pipeline.

**Who closes the gap for claims, payments and claim events of a late policy?** A map from policy to customer can be built from `bronze.checked_events`, which holds every policy ever received, including the ones that silver blocks. Silver could then block a claim by the customer of its policy.

| | Erasure job only | Policy map as well |
|---|---|---|
| Claim arrives with or after its late policy | In silver until the next job, at most a day | Blocked at once |
| Claim arrives **before** its policy | Removed by the next job after the policy arrives | **Not covered:** the map does not know the policy yet, and a CDC flow reads each row only once. The job must still remove it |
| After the job has run | The policy is in the log, so its rows stay blocked | The same. The job has also deleted the policy from `checked_events`, so the map no longer knows it |
| Cost | None extra: the job is needed anyway | An extra join in every flow for claims, payments and claim events, on a map that grows with all policies |

**Decision: the job closes the gap, and we do not build the map.** The map can only shorten the exposure, not replace the job, and "gone from queries within a day" is what we promise below. Reconsider it if a day is too long, for example because claims contain health data, or if silver or gold is served near real time.

The markers for normal deletes are kept for a limited time, two days by default ([docs](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes)). Our late rows can take three days, so silver sets this to seven days. This is also needed without erasure.

### 6. VACUUM and retention

Deleted rows remain in old files, and in time travel, until VACUUM removes those files.

- **Retention stays at the default of 7 days.** For streaming tables and materialized views, 7 days is also the minimum that [predictive optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization) keeps.
- **Predictive optimization runs VACUUM.** It is enabled on our bronze schema. Its documentation does not mention `REORG ... PURGE`, so the job does that itself.
- **An erasure is complete only when VACUUM has run** on every changed table, so at least 7 days after the purge. That includes the change data files (section 8). The job checks this before it closes the request. `VACUUM` can also be run by hand on these tables, but a shorter period than the retention is refused.

### 7. The pipeline event log

Personal data can also end up in the pipeline's event log. In a test for ADR 0004, a failing expectation wrote a complete customer row to it, with name and national ID. Databricks keeps pipeline events in two places:

| Place | What it held in our test | Retention |
|---|---|---|
| Event log of the pipeline, a hidden table in the pipeline's own schema (`bronze`) | The full customer row, in two error events | [The documentation](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) names no period, and we found no setting for it. We treat it as **kept for as long as the pipeline exists** |
| Copy in `system.lakeflow.pipeline_events` | The same two events, but only the error code, without the row | [395 days](https://docs.databricks.com/aws/en/admin/system-tables/pipeline-events), and its rows are never changed or deleted |

We cannot count on removing a row from either of them. Databricks warns that a pipeline can fail when its event log is deleted, and does not describe how to delete single events. So we keep personal data out:

- **No failing expectations** (`expect_or_fail`, `ON VIOLATION FAIL`) in pipeline code. Databricks documents no setting to hide the row. A unit test refuses them.
- **Other expectations only count.** In the quality gate they look at the names of the broken rules, not at source values.
- **Conversions use `try_cast` or `try_to_timestamp`**, because the message of a failing cast contains the value.
- **A data test searches the event log** for business keys and customer fields after a load.
- The erasure job does the same search before it closes a request. A hit is handled as an incident. The last resort is to remove and rebuild the pipeline, because bronze can be rebuilt from the landing files. Whether the old event log then disappears with it must be tested first.
- By default only the pipeline's owner can read the event log. It is not published or shared.

### 8. The change data feed and the claim status tables

`silver.claim_status_versions` is the only table that reads other silver tables as a stream: through the change data feed of the claims histories. It has one row per version of a claim, with the policy ID, so it holds personal data and **an erasure must clean it too**. `gold.claim_status_history` is a materialized view on it, for reports.

| Question | Answer |
|---|---|
| What about a request before the job has run? | Gold leaves the person out at once, meaning from the next load, like the rest of gold. The silver table still has the rows, like the rest of silver |
| How does an erasure reach the silver table? | The job deletes the claims in the silver history. The feed passes each delete on, and the next load removes the rows. If the job left out this load, they would stay |
| Is the data gone after the delete? | **No.** See below |

**Why two tables (changed 2026-12-28):** first, the feed filled the gold table directly, with a filter on erased people. A streaming table handles each source row once, so that filter stopped new rows but never removed the rows that were loaded before the request. A materialized view always equals its query on the data of now, so it does. The price is one extra small table.

**The feed is one more place that keeps deleted rows.** AUTO CDC sets `delta.enableChangeDataFeed` on its targets, so Databricks writes the old values of updated and deleted rows to separate change data files. In our test, `table_changes()` still returned an erased claim after the `DELETE`, and also after `REORG ... PURGE`. They [follow the retention of the table](https://docs.databricks.com/aws/en/tables/features/change-data-feed), and only `VACUUM` removes them. So:

- **An erasure counts as complete only after `VACUUM` has run on silver, `claim_status_versions` included, and on gold**, not when queries no longer show the person.
- This holds for every AUTO CDC target, so also for the silver tables that nobody reads as a feed.
- **AUTO CDC keeps a marker with the key of a deleted row** in `claim_status_versions` too, here the claim ID. The job must check that it is gone before it closes the request.
- Whoever may read the silver tables can read their feed. Masks and row filters also work in this feed, and the exempt pipeline can still read it ([ADR 0009](0009-access-and-masking.md)). Databricks [refuses the automatic feed](https://docs.databricks.com/aws/en/delta/delta-change-data-feed) of such tables for everyone who is not exempt.

**Why AUTO CDC and not an append-only log of changes:** a log would keep the deleted person as a row with the change type `delete`, and a full refresh of silver would add every row again.

**Why a feed at all:** a materialized view on the silver histories would give the same gold table with less to clean, and it stays our default. We use the feed here to have one worked example of it, and because a consumer outside the pipeline would need it.

## Consequences

- Data disappears from queries within a day, and from storage after a little over a week. Whether that meets the legal deadline must be checked by a legal expert. The same goes for insurance records that must be kept by law; here we follow the source, which deletes everything.
- Removing claims and payments changes past totals in gold. Reports from before and after an erasure can differ.
- The count check still works, because the same rows leave landing and bronze. The fault check needs to leave out erased records.
- Silver depends on the erasure log and the secret: without them, the pipeline cannot run.
- Landing files are no longer strictly unchangeable: an erasure is the only process that may rewrite them.
- Copies outside the lakehouse, such as exports or the planned external sink, are not covered and need their own process.

## Test results

Tested in dev on 2026-12-26 with small tables and fictional people ([experiments/erasure](../../experiments/erasure)). This ADR stays Proposed until the 7-day VACUUM check has passed.

| Question | Result |
|---|---|
| 1. Do direct deletes work on AUTO CDC targets, including those filled **from snapshot**? | **Yes**, for SCD1 and SCD2. The next runs succeeded and did not restore the person, as long as the source no longer had them |
| 2. Do hidden markers keep more than the key? | **Could not be seen, but does not matter:** `DELETE` also removes the hidden marker. That is why late rows need the filter (section 5) |
| 3. Can VACUUM be run by hand on a pipeline's streaming table? | **Yes**, it is accepted. **Open:** whether the old data is really gone can only be checked after 7 days, from 2027-01-02 |
| 4. Does overwriting a file in a managed volume leave an old version in storage? | **Accepted as a known limit of Free Edition.** It cannot be seen from the workspace, and the [documentation](https://docs.databricks.com/aws/en/data-governance/unity-catalog/object-storage-lifecycle) only describes dropping a whole volume |
| 5. Does an erasure in silver reach the claim status tables by itself? (2026-12-28, [experiments/silver](../../experiments/silver)) | **Yes**, with the next load. A full refresh of the source gave no double rows |
| 6. Does gold drop a person whose request comes after their claims were loaded? (2026-12-28, same experiment) | **Yes**, with the next load. The silver table keeps the rows until the job runs |
| 7. Does the change data feed still hold the deleted rows after the purge? (2026-12-28) | **Yes.** That `VACUUM` removes them is what the documentation says; we did not test it yet |

Also confirmed:

- With the keyed-hash filter, late rows and a returning snapshot row stayed out of all four tables.
- The snapshot function in this test used a `collect`, which Databricks warns about in the event log. Silver uses SQL with a version query and a `LEFT ANTI JOIN` instead, tested in [ADR 0004](0004-quarantine-and-snapshots.md).
- A person who was deleted by the source but not erased by us was handled correctly by AUTO CDC, which confirms the cause in section 5.
- After a landing file was rewritten under the same name, a normal run did not read it again, and a full refresh loaded only the cleaned version.
- `skipChangeCommits` kept the stream running after rows were deleted from its source.

### What to check on real storage

On Free Edition the files are in Databricks default storage, which we cannot inspect. With customer-managed storage, the cloud settings can keep a rewritten or deleted file long after we removed it. Check these for the buckets behind the landing volume and the tables:

- **Bucket versioning:** does an overwritten or deleted file stay as an older version?
- **Soft delete:** can deleted files be restored, and for how long?
- **Lifecycle rules:** do they permanently remove older versions, and within the promised period?
- **Copies:** do replication, backups or retention locks keep the file elsewhere, or prevent its removal?

If versioning or soft delete is on, a lifecycle rule must remove old versions within the period promised for erasures, and that period must be added to the 7 days of VACUUM.

## References

- [Prepare your data for GDPR compliance](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)
- [Delta table streaming reads and writes](https://docs.databricks.com/aws/en/structured-streaming/delta-lake)
- [Use Unity Catalog with pipelines](https://docs.databricks.com/aws/en/ldp/unity-catalog)
- [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs)
- [System table for pipeline events](https://docs.databricks.com/aws/en/admin/system-tables/pipeline-events)
- [REORG TABLE](https://docs.databricks.com/aws/en/sql/language-manual/delta-reorg-table)
