# ADR 0010: one pipeline per layer

- **Status:** Proposed. Test approved for 2026-12-31. Nothing is built
- **Date:** 2026-12-29

## Context

One pipeline builds all layers ([ADR 0002](0002-multiplex-bronze.md), decision 3). Every run, retry and check of the code therefore covers all of them. A mistake in one gold table repeats the load of bronze and silver too.

Three facts shape the choice:

- **Free Edition allows [one active pipeline per type](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).** So several pipelines must run one after the other.
- **Prod is still empty.** It can start with any split, without moving a table.
- **Dev holds synthetic data**, which we can load again.

## Options

| | Pipelines | Split |
|---|---|---|
| A | 1 | As it is now |
| B | 2 | Bronze, gate and silver / gold |
| **C** | **3** | **Bronze and gate / silver / gold** |

| | A | B | C |
|---|---|---|---|
| Tables that change pipeline in dev | 0 | 10, all materialized views | 37: the same 10, and 27 in silver, of which 26 streaming tables |
| Checkpoints involved in dev | None | None | Those of all silver flows |
| Change in prod | None | None, it is empty | None, it is empty |
| Pipeline starts per daily run | 1 | 2 | 3 |
| Extra DBUs per daily run, estimate | 0 | 0.25 to 0.4 | 0.5 to 0.8 |
| Extra time per daily run, estimate | 0 | 2 to 4 minutes | 5 to 8 minutes |
| A mistake in gold repeats | Everything | Only gold | Only gold |
| A mistake in silver repeats | Everything | Bronze and silver | Only silver |
| Silver can be refreshed or checked without bronze | By naming its tables | By naming its tables | Yes |

## Proposal

**Option C**, if the test succeeds. Each layer can then be run, repaired and checked by itself, and the boundary is the same as that of the schemas and the rights.

**What it costs, honestly:** B gives the largest part of the gain, a separate gold, for half of the extra starts and without touching a checkpoint. C is worth the difference because moving costs little now: prod is empty and dev can be rebuilt. After the first prod deploy, C would mean moving 26 streaming tables with real history.

| Pipeline | Builds | Tables | Key in the bundle |
|---|---|---|---|
| `insurance_bronze` | `raw_events`, `checked_events`, `snapshot_days`, quarantine | 3 + 19 | `insurance_lakehouse`, the existing one |
| `insurance_silver` | Current, history, `claim_events`, `claim_status_versions`, `conversion_failures` | 27 | New |
| `insurance_gold` | Dimensions, facts, `claim_status_history`, `kpi_claims_ratio` | 10 | New |

**The existing pipeline must keep its key, and becomes bronze.** With another key, the bundle would delete it and make a new one, **and by default its tables are deleted too**, with all of bronze. The [API](https://docs.databricks.com/api/workspace/pipelines/delete) and the CLI say so. The [page on Unity Catalog](https://docs.databricks.com/aws/en/ldp/unity-catalog) says that tables are kept by default. The sources contradict each other, so we never rely on the default. Only the name that people see changes.

**`cascade_on_destroy: false` on all three pipelines** is the safety net: a deleted pipeline then leaves its tables behind. Confirmed on 2026-12-29 in the [docs](https://docs.databricks.com/aws/en/dev-tools/bundles/resources), the schema of the bundle and the [source of the CLI](https://github.com/databricks/cli/blob/v1.33.0/bundle/direct/dresources/pipeline.go). Not tried with a real delete.

- **It only counts after a deployment.** At a delete, the CLI reads the value of the *last deployment*, not that of the files. So deploy this setting first, by itself. In the same deployment as a wrong key, it would come too late.
- **It says nothing about a table that we drop ourselves**, or that is no longer in the code.

**What `bundle plan` shows**, tried on 2026-12-29 with copies of the bundle that were not deployed:

| Key of the existing pipeline | Plan for the pipelines |
|---|---|
| Kept: `insurance_lakehouse` | 2 created, 1 updated, **0 deleted** |
| Changed to `insurance_bronze` | 3 created, **1 deleted** |

**The plan does not show tables:** the pipelines make those, not the bundle. So we also compare a list of all tables before and after.

## The move in dev

**No reload from landing is needed.** Bronze and the gate stay in their pipeline, so Auto Loader keeps its checkpoints. Silver reads `checked_events`, which stays filled. This also respects our rule to never fully refresh `raw_events`.

| | 1. Move | 2. Drop and rebuild |
|---|---|---|
| How | [`ALTER ... SET TBLPROPERTIES ("pipelines.pipelineId" = ...)`](https://docs.databricks.com/aws/en/ldp/move-table), per table | `DROP` the 37 tables. The new pipelines make them again from `checked_events` |
| Checkpoints | Should move along. The docs do not say so: test | Lost. Silver reads all of `checked_events` |
| Tags and grants on tables | To test | Lost. `deploy_views` puts them back |
| Policies | Stay, they are on the schema | Stay, but do nothing until the tags are back |
| Time | One statement per table | At most 9 minutes |
| DBUs | Only the warehouse | At most the full load below |

**The reload cost.** The full refresh of everything on 2026-12-27, landing included, took 542 seconds and 1.07 DBUs. The real total was higher: on that day, 65% of the DBUs of this pipeline had no update ID. Dropping silver and gold leaves out the part of bronze and the gate.

**Proposal: 1 in dev if the test shows that it works, otherwise 2.** With 2, nobody can read silver or gold between the drop and `deploy_views`: the grants are gone, so it fails on the safe side.

**Order:**

1. Pause the job. Deploy only `cascade_on_destroy: false` on the existing pipeline.
2. Save a list of all tables with their pipeline and number of rows.
3. Make `bundle plan` for the split, and wait for approval. Stop at any `delete` or `recreate`.
4. Deploy the new code. Do not run a pipeline yet: bronze would mark the tables that it no longer knows as inactive.
5. Move or drop the tables, with the list of statements approved in step 3.
6. Run the three pipelines, then `deploy_views`, and compare with the list of step 2.

## Extra starts per daily run

Measured on our pipelines:

| | Measured |
|---|---|
| Run by the job, standard mode, few or no new files | 235 to 257 seconds, 0.11 to 0.16 DBU with an update ID |
| Run in the faster mode, few or no new files | 82 to 118 seconds, 0.13 to 0.21 DBU |
| Only checking the code (`--validate-only`) | 39 to 54 seconds, about 0.1 DBU |
| Small test pipelines, all DBUs divided by the number of updates | 0.24 to 0.38 |

- **An extra start costs about 0.25 to 0.4 DBU.** That is the last row, which includes the DBUs without an update ID. It is on the high side, because those updates also loaded data.
- **Waiting costs time, not DBUs.** Standard mode takes 2 to 3 minutes longer per run, mostly before it starts. With three pipelines in a row, a load goes from about 4 to roughly 10 minutes. Nobody waits for it at 06:00.
- **A normal day goes from 1.5 to 2.5 DBUs to about 2 to 3.3** ([ADR 0008](0008-daily-job.md#what-a-day-costs)), far below the limit of 50.

## Reading across pipelines

A table of another pipeline is an ordinary Delta table: it is read as it is at that moment. Within one pipeline, Databricks knows the order. Across pipelines, **only the job guarantees it.**

| Reader | Reads from the other pipeline | How | Works? |
|---|---|---|---|
| CDC flows and `claim_events` | `checked_events` | Stream, with `skipChangeCommits` | Yes: a streaming table can be the source of a stream |
| `typed_life_*`, used by the snapshot SQL | `checked_events` | Batch | Yes. The view itself is private to a pipeline, so it moves to silver together with the flows |
| Version query in the snapshot SQL | `snapshot_days`, a materialized view | Batch | Yes. The [docs](https://docs.databricks.com/aws/en/ldp/unity-catalog) forbid it only as the source of a *stream* |
| `claim_status_versions` | Nothing: the histories are in silver too | Change data feed | No change |
| `conversion_failures` | `checked_events` | Batch | Yes |
| Gold | Silver, and the erasure requests in `checked_events` | Batch | Yes, all are materialized views |

### The snapshot SQL

- **The SQL does not change.** `${insurance.bronze_schema}.snapshot_days` has no catalog, and all three pipelines have the same default catalog. The silver pipeline needs the same `configuration` values.
- **New days are used in the same daily run only if bronze has finished.** Inside one pipeline this came by itself ([ADR 0004](0004-quarantine-and-snapshots.md), section 3). Silver started by hand uses the days of the last bronze run. It gives no error, and catches up on the next run.
- **Waiting at a refused day stays the same.** `last_snapshot_version()` is the progress of the silver flow, and `snapshot_days` only has to be readable.
- **If `checked_events` is loaded but `snapshot_days` fails**, bronze fails, and the job does not start silver. Started by hand, silver would not see the new day, and wait. Both are safe.
- **A new possibility:** ADR 0004 rejected a Python function for the snapshots, only because it may not read a table of its *own* pipeline. After this split, `checked_events` is in another one. That could replace the generated SQL. We keep the SQL: it is tested and works.

### What we lose

- **One graph.** The UI shows the lineage per pipeline. `--validate-only` on silver does not notice that gold breaks: check all three.
- **A full refresh of `checked_events`** no longer reaches quarantine and silver in one update. Quarantine is in the same pipeline, so `recheck_quality.py` keeps working for it. Silver then reads the rows again in its own run: safe inside one pipeline ([ADR 0005](0005-silver.md)), to be tested across two.
- **Masks:** each pipeline must run as the identity that the policies exempt. Gold reads silver under those policies, and a wrong identity [stores masked data](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements).

## What changes in the job

```mermaid
flowchart LR
    bronze["load_bronze"] --> silver["load_silver"] --> gold["load_gold"]
    bronze --> waiting["check_waiting_snapshots"]
    silver --> entities["check_entities"]
    gold --> sizes["check_gold"]
    gold --> ratio["check_claims_ratio"]
    waiting --> complete{"all_days_loaded?"} -->|yes| ratio
```

- **Each load has its own retry.** A mistake still costs at most 4 updates, because the next layers do not start. It repeats one layer instead of all.
- **A repair starts at the layer that failed.**
- **Also to change:** `pipelines.yml`, `recheck_quality.py`, and the tests that expect one pipeline: `test_pipeline_loads_every_layer`, `test_a_permanent_error_stops_after_four_updates`, `test_the_pipeline_identity_is_exempt` and `test_event_log_has_no_personal_data`. The last two must check all three pipelines.

## The test on 2026-12-31

A small copy with the same patterns, in a schema of its own: `checked_events` and `snapshot_days`, one Life table with the snapshot SQL, one CDC table with its history, `claim_status_versions`, one table for all entities, a dimension and a fact with a foreign key.

**First the table count.** About 20 objects are added. Stop if the count would pass 480 ([ADR 0001](0001-naming-convention.md#the-limit-of-500-tables)). On 2026-12-29 it was 138.

| Step | Question |
|---|---|
| 1. Load two days with one pipeline. Add tags, masks, the row filter and grants per table | The starting point, seen by us and by `governance-test` |
| 2. Move the tables to three pipelines. Load a third day | Are only the new rows read? Are the rows and versions the same as without a move? |
| 3. Look at the access again | **Do grants, tags, masks and the row filter survive a move?** |
| 4. Fully refresh silver, then gold | **Do they survive a full refresh?** Known for tags and policies ([ADR 0009](0009-access-and-masking.md)), not for grants on a table |
| 5. A refused day, then the missing rows | Does Life wait and continue across pipelines? |
| 6. Fully refresh `checked_events`, then run silver | Does silver stay the same, without errors? |
| 7. Move one streaming table and one materialized view back | Is there a way back? |
| 8. Drop a table, let the pipeline make it again | What is lost? Do our scripts put it back? |
| 9. Delete a test pipeline that was deployed with `cascade_on_destroy: false` | Do its tables stay? |
| 10. All three from one job, in standard mode | Do they never overlap for Free Edition? What do the starts really cost? |

- **For steps 3, 4 and 8, `governance-test` reads the data.** We are exempt, so we would not see a lost mask. A lost grant fails on the safe side, a lost tag does not: it shows the real value.
- **Estimate:** 6 to 9 DBUs, for about 16 updates and an hour of the warehouse. The actual DBUs come with the results.

**C is accepted if** steps 2, 5, 6 and 10 succeed. If only the move fails, dev is dropped and rebuilt. If reading across the first boundary fails, B is the fallback.

## References

- [Move tables between pipelines](https://docs.databricks.com/aws/en/ldp/move-table)
- [Unity Catalog with pipelines](https://docs.databricks.com/aws/en/ldp/unity-catalog)
- [Requirements of ABAC policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements)
