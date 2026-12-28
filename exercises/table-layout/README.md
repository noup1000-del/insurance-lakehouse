# Exercise: file layout, deletion vectors and caching

For exam §5 and §9. [run_exercise.py](run_exercise.py) makes 20 million invented payments (about 0.5 GB) in a temporary schema, measures, and drops the schema. It takes about 1.5 minutes. Find the ID of the warehouse with `databricks warehouses list`, then run from the root of the project:

```bash
python exercises/table-layout/run_exercise.py --warehouse-id <id>
```

The same for Iceberg tables: [iceberg.md](iceberg.md).

## Which layout to choose

| Choose | When | Remember |
|---|---|---|
| **Liquid clustering**, `CLUSTER BY (a, b)` | The default for a new table, when you know the columns that queries filter on. Also with many different values, skew, or writers at the same time | At most 4 keys. Keys can change without rewriting the table: only `OPTIMIZE ... FULL` rearranges old data |
| **`CLUSTER BY AUTO`** | You do not know the filters yet, or they change | Needs Predictive Optimization, so a managed table. Chooses keys later, from the queries it has seen |
| **Partitioning with ZORDER** | An existing table that already has it, or a very large one where whole partitions are deleted or replaced | [Not below 1 TB](https://docs.databricks.com/aws/en/tables/partitions), and at least 1 GB per partition. Another partition column means rewriting the table |
| **Nothing** | Small tables, such as all of ours | One file leaves nothing to skip |

- **Liquid clustering [cannot be combined](https://docs.databricks.com/aws/en/delta/clustering) with partitioning or ZORDER.** To migrate, use the old partition and ZORDER columns as keys.
- **ZORDER is not incremental in the way liquid clustering is:** you name the columns in every `OPTIMIZE`, and the table does not remember them.
- **A small write is not clustered.** Below about 1 GB per write, `OPTIMIZE` or Predictive Optimization does it later.

## Results (2026-12-28)

Files of about 8 MB, set on purpose to get enough of them. In a real table, leave the file size to Databricks.

| Layout | Files | One entity, one month | One policy | A column without layout |
|---|---|---|---|---|
| None, random order | 48 | 48 files, 101 MB | 48 files, 118 MB | 48 files, 68 MB |
| Partition by entity, ZORDER by day and policy | 48 | 4 files, 8 MB | 12 files, 34 MB | 48 files, 70 MB |
| Partition by day | 1,096 | 31 files, 10 MB | **1,096 files, 341 MB** | 898 files, 273 MB |
| Liquid by entity, day and policy | 60 | **3 files, 5 MB** | 18 files, 43 MB | 60 files, 74 MB |
| `CLUSTER BY AUTO` | 4 | 4 files, 76 MB | 4 files, 95 MB | 4 files, 45 MB |

- **Layout helps only for the columns in it.** On another column every layout reads nearly everything.
- **Too many partitions hurt every other query.** A partition per day reads three times as much as no layout to find one policy.
- **Liquid and ZORDER are close here.** The reason to prefer liquid is maintenance: keys can change, and there are no small partitions.
- **`CLUSTER BY AUTO` had no keys yet**, because the table was a minute old. This test says nothing about how well it works later.

**Deletion vectors:** delete 500 of 5 million rows, spread over all 4 files.

| Step | Files rewritten | MB written |
|---|---|---|
| `DELETE` with deletion vectors | 0, plus 4 vectors | 0 |
| `DELETE` without | 4 | 37 |
| `REORG ... APPLY (PURGE)` afterwards | 4 | 38 |

They postpone the rewriting, they do not avoid it. Until the purge **and** a `VACUUM`, the deleted rows are still in the files. That matters for erasure ([ADR 0003](../../docs/adr/0003-right-to-erasure.md)).

**Caches:** the same query on 382 MB.

| Run | Read from | Time |
|---|---|---|
| First | Storage | 2.4 s |
| Same files, other query text | Disk cache | 1.6 s |
| Same query text | Result cache | 0.1 s |

- **Result cache:** answers, for 24 hours or until the table changes. **Disk cache:** files, until the warehouse stops.
- **Testing a layout?** Switch the result cache off with `SET use_cached_result = false`.
- **Photon** did 99% of the work. It is always on in serverless, so there is nothing to compare with.

## What it cost

Estimated: 5 DBUs. Calculated: **1.1 DBUs**, from 16.7 minutes of warehouse at 4 DBUs per hour. Billing is some hours behind; query 1 of [monitoring.sql](../../src/explorations/monitoring.sql) shows the final number.

| Part | Estimate | Calculated |
|---|---|---|
| Step 1: the cost queries | 0.5 | 0.1 |
| Steps 2 to 5: this script, run twice | 3.5 | 0.3 |
| Waiting until the warehouse stops | 1 | 0.7 |

The estimate assumed that steps run one by one, with pauses. **The waiting costs more than the work**, so do small tests in one go.

## Do it yourself: the query profile

Done on 2026-12-28.

The queries stay in the history after the tables are gone.

1. Open **Query History**, and filter on your own queries of the time you ran the script.
2. Open the one-policy query on `partition_per_day`, and then the one on `liquid`. Choose **See query profile**.
3. Find in the scan: files read, files pruned and bytes read. They are the numbers above.
4. Which operator takes the most time?
