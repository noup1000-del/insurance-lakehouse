# Common traps: answers that look right

Study material often lags behind the product. These are statements that we found in unofficial material and compared with the Databricks docs on 2026-12-28. Open the link to check a row yourself. See the [exam coverage](../docs/exam-coverage.md).

| Exam | Trap | What the docs say | Check |
|---|---|---|---|
| §1 | Write `LIVE.` in front of a table of the same pipeline | Only for the old publishing mode, and deprecated. In the default mode it is ignored: use the plain name | [LIVE schema](https://docs.databricks.com/aws/en/ldp/live-schema) |
| §1 | `mapGroupsWithState` for your own state, kept in the HDFS state store | Legacy. Use `transformWithState`. RocksDB is the default store since runtime 17.3 | [Stateful applications](https://docs.databricks.com/aws/en/stateful-applications/) |
| §1 | `ignoreChanges` skips updates and deletes in the source | Deprecated. It sends every rewritten file again, so unchanged rows arrive twice. `skipChangeCommits` really skips those commits | [Delta as a streaming source](https://docs.databricks.com/aws/en/structured-streaming/delta-lake) |
| §1, §2 | Auto Loader: list the directory when there are few files, set up notifications when there are many | Listing is the default, but file notification with **file events** is recommended for most workloads | [File detection modes](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/file-detection-modes) |
| §3 | A new constraint only checks new rows | `CHECK` and `NOT NULL` also check the existing rows. If one breaks the rule, adding the constraint fails | [Constraints](https://docs.databricks.com/aws/en/tables/constraints) |
| §5 | Files should be 1 GB | Databricks chooses: 256 MB for tables below 2.56 TB, growing to 1 GB at 10 TB | [File size](https://docs.databricks.com/aws/en/delta/tune-file-size) |
| §5, §6 | `VACUUM ... RETAIN` decides how long deleted files stay | Since runtime 18 only the table property `delta.deletedFileRetentionDuration` counts. `RETAIN` is ignored, except for 0 hours | [Runtime 18.0](https://docs.databricks.com/aws/en/release-notes/runtime/18.0) |

## Where our code shows it

- **`skipChangeCommits` or the change feed:** we need the deletes, so the claim status flow reads the feed: [claim_status.py](../src/silver/transformations/claim_status.py).
- **`VACUUM`:** an erasure only counts as complete after it: [ADR 0003](../docs/adr/0003-right-to-erasure.md), section 8.
- **Constraints or expectations:** a primary or foreign key in Unity Catalog is informational and checks nothing. `CHECK` and `NOT NULL` do, and an expectation can also only count.
