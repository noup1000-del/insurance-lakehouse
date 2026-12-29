# ADR 0010: one pipeline per layer

- **Status:** Accepted on 2026-12-29: option C, after the test. Deployed to dev, and the 37 tables moved, on 2026-12-29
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
| Extra time per daily run | 0 | About 2 to 3 minutes, estimate | About 4.5 minutes, tested |
| A mistake in gold repeats | Everything | Only gold | Only gold |
| A mistake in silver repeats | Everything | Bronze and silver | Only silver |
| Silver can be refreshed or checked without bronze | By naming its tables | By naming its tables | Yes |

## Decision

**Option C.** Each layer can then be run, repaired and checked by itself, and the boundary is the same as that of the schemas and the rights.

**What it costs, honestly:** B gives the largest part of the gain, a separate gold, for half of the extra starts and without touching a checkpoint. C is worth the difference because moving costs little now: prod is empty and dev can be rebuilt. After the first prod deploy, C would mean moving 26 streaming tables with real history.

| Pipeline | Builds | Tables | Key in the bundle |
|---|---|---|---|
| `insurance_bronze` | `raw_events`, `checked_events`, `snapshot_days`, quarantine | 3 + 19 | `insurance_lakehouse`, the existing one |
| `insurance_silver` | Current, history, `claim_events`, `claim_status_versions`, `conversion_failures` | 27 | New |
| `insurance_gold` | Dimensions, facts, `claim_status_history`, `kpi_claims_ratio` | 10 | New |

**The existing pipeline must keep its key, and becomes bronze.** With another key, the bundle deletes it and makes a new one. Bronze then has no pipeline any more. If the name stays the same, the deployment also fails halfway: the old one is deleted, and the new one is refused because its name is still in use (409). Only the name that people see changes.

**What happens to the tables of a deleted pipeline?** The sources contradict each other: the [API](https://docs.databricks.com/api/workspace/pipelines/delete) and the CLI say that they are deleted by default, the [page on Unity Catalog](https://docs.databricks.com/aws/en/ldp/unity-catalog) says that they are kept. **In our test they were kept, with and without the setting.**

**We still set [`cascade_on_destroy: false`](https://docs.databricks.com/aws/en/dev-tools/bundles/resources) on all three pipelines.** Then we do not depend on a default that is documented in two ways.

- **It only counts after a deployment.** At a delete, the CLI reads the value of the *last deployment*, not that of the files ([source](https://github.com/databricks/cli/blob/v1.33.0/bundle/direct/dresources/pipeline.go)). So deploy it first, by itself.
- **It says nothing about a table that we drop ourselves**, or that is no longer in the code.

**What `bundle plan` shows**, tried on 2026-12-29 with copies of the bundle that were not deployed:

| Key of the existing pipeline | Plan for the pipelines |
|---|---|
| Kept: `insurance_lakehouse` | 2 created, 1 updated, **0 deleted** |
| Changed to `insurance_bronze` | 3 created, **1 deleted** |

**Run it without the variable `DATABRICKS_CLUSTER_ID`**, which the VS Code extension sets: `env -u DATABRICKS_CLUSTER_ID databricks bundle plan -t dev`. In dev, the CLI otherwise replaces serverless with that cluster in the jobs, and the plan shows changes that are not in the files. The same holds for `deploy`.

**The plan does not show tables:** the pipelines make those, not the bundle. So we also compare a list of all tables before and after.

## The move in dev

**No reload from landing is needed.** Bronze and the gate stay in their pipeline, so Auto Loader keeps its checkpoints. Silver reads `checked_events`, which stays filled. This also respects our rule to never fully refresh `raw_events`.

| | 1. Move | 2. Drop and rebuild |
|---|---|---|
| How | [`ALTER ... SET TBLPROPERTIES ("pipelines.pipelineId" = ...)`](https://docs.databricks.com/aws/en/ldp/move-table), per table | `DROP` the 37 tables. The new pipelines make them again from `checked_events` |
| Checkpoints | Move along (tested) | Lost. Silver reads all of `checked_events` |
| Tags and grants on tables | Stay (tested) | Lost. `deploy_views` puts them back |
| Policies | Stay, they are on the schema | Stay, but do nothing until the tags are back |
| Time | One statement per table | At most 9 minutes |
| DBUs | Only the warehouse | At most the full load below |

**The reload cost.** The full refresh of everything on 2026-12-27, landing included, took 542 seconds and 1.07 DBUs. The real total was higher: on that day, 65% of the DBUs of this pipeline had no update ID. Dropping silver and gold leaves out the part of bronze and the gate.

**Proposal: 1.** The test shows that it works, and nothing is lost.

**Option 2 is not safe in gold.** Dropped tables come back without their tags. In silver the grants are gone too, so a reader gets an error. In gold, `SELECT` is on the schema, and a new table inherits it: without the tag there is no row filter, and every reader would see **all entities** until `deploy_views` has run. We conclude this from the test and [ADR 0009](0009-access-and-masking.md), and did not try it on gold. It also holds for every new gold table. Today the groups have no members.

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

## The test

The plan as approved. It ran on 2026-12-29, because the table count was already back at 138. The results are in the next section.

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

## Results

On 2026-12-29, with [experiments/pipeline_split](../../experiments/pipeline_split). The metastore count went from 138 to 167. Everything is removed again.

| Step | Result |
|---|---|
| 2. Move 6 streaming tables and 2 materialized views | **Works.** Afterwards only the 8 new rows were read, so the checkpoints moved along. A delete and a late change ended up in the right place |
| 3. Access after the move | **Grants, tags, masks, row filter and keys are all still there**, also for `governance-test` |
| 4. Full refresh of silver and gold | **The same**, and the content is equal to that before |
| 5. A refused day | Life waits, also for the good day after it. After the repair, both days are loaded |
| 6. Full refresh of `checked_events`, then silver | No error, and every silver table stays the same. A test table that only appends **got every row twice** |
| 7. Back to one pipeline | **Works**, with checkpoints and access |
| 8. Drop two tables | The content comes back. **Tags and grants are gone**, until our scripts put them back |
| 9. Delete a pipeline | The table stays and can be read, **with and without** `cascade_on_destroy: false`. We looked for three minutes after the delete |
| 10. Three pipelines in one job, standard mode | **All succeed at the first try.** 152, 193 and 172 seconds, 522 in total. One pipeline takes 235 to 257 |

**What to remember:**

- **Never add an append-only streaming table to silver** that reads `checked_events`: `recheck_quality.py` would double it. AUTO CDC is safe, because it knows the keys.
- **Free Edition can refuse a pipeline** with `RESOURCE_EXHAUSTED`, after many starts in a short time. It happened at step 9, never in the job, and lasted about 10 minutes. It ended within a minute after the SQL warehouse had stopped, so the limit probably counts all serverless compute together. That is not proven. In the daily job, `check_dbus` starts the warehouse next to the load. The retry was 5 minutes then, and is now 15. Watch this in the first runs.

**DBUs:** the system table had no usage of that day yet when the test ended, so the actual number is still open. Calculated: 10 to 14, more than the estimate of 6 to 9.

| Part | DBUs, calculated |
|---|---|
| SQL warehouse, about 57 minutes with the idle time at the end | 3.8 |
| 26 pipeline updates, at 0.24 to 0.38 | 6 to 10 |

The delete test cost the most extra: it needed several attempts because of the refusals and the name conflict.

## What is built

- **Three pipelines** in [pipelines.yml](../../resources/pipelines.yml). Each gets only the settings that its own files read.
- **Three tasks in a row** in [monitoring.yml](../../resources/monitoring.yml): `load_bronze`, `load_silver`, `load_gold`. Each has one retry, 15 minutes after the start of the first try, because a refused start lasted about 10. Inside each pipeline, the retries stay at 1.
- **`check_gold_access`** ([code](../../src/governance/check_gold_access.py)) fails the job when a gold table misses a tag, or when the row filter is gone or changed. It runs right after gold, also after a failed load.
- **The default schema of all three pipelines is `bronze`**, because that is where their event logs go. See the first run below.

**The check reports, it does not close.** A gold table that is made again can be read without its filter until the check has failed and somebody has run `deploy_views`. To really close it, gold needs rights per table, as silver has ([ADR 0009](0009-access-and-masking.md), decision 8): then a new table has no reader. See the [backlog](../backlog.md).

**Tested on 2026-12-29, without touching the tables of dev:**

| Test | Result |
|---|---|
| The real code in three temporary pipelines, `--validate-only`, reading the real layer below | All three succeed, in 43 to 68 seconds |
| The check on the real gold | Passes |
| The check on copies without tags and filter | Fails, and names all nine tables with a column `entity`, and the filter |
| Tags and filter put back, then one table dropped and made again | Fails for that table only |
| The check with another exempt identity | Fails |

The copies had no metric view, which the check also reported.

## The move in dev, on 2026-12-29

- **All 37 statements succeeded.** Every table had the right pipeline, and no row count differed, both after the move and after the first run of the job.
- **The checkpoints moved along, except for three flows.** All others kept their flow ID and read no old rows. The three `claim_status` flows read the whole change feed again and wrote the same 2,134 versions: no harm, because AUTO CDC knows the keys. The cause is the first mistake below.
- **The first run took 621 seconds,** with every load succeeding at the first try: bronze 182, silver 222, gold 182.

**It also showed two mistakes in our code:**

| Mistake | Effect | Fix |
|---|---|---|
| The default schema of the gold pipeline was `gold` | The event log of a pipeline is a table in its default schema. So `gold` got a table `event_log_...`, where the groups have `SELECT` on the schema. `check_gold_access` failed on it. Silver had the same, without a right on the schema. **A flow without a schema in its name also gets the default schema:** `bronze.claim_status_life` became `silver.claim_status_life`, a new flow with a new checkpoint | Default schema `bronze` for all three. Tested: at the next run, the event log moves along by itself, and nothing stays behind. The three flows get their old names back |
| `check_gold` came after `check_gold_access` | Only the last tasks of a job decide its result. The failed check was followed by a successful one, so the run succeeded, without an email | Both checks directly after `load_gold`. `check_entities` runs two entities at a time instead of three, to stay within five tasks |

**The second run, with both fixes:** all tasks succeeded, in 595 seconds. Every row count was the same as before the move. The event logs are in `bronze`. The three flows found their old checkpoints and wrote nothing. `deploy_views` had no tag and no right to repair, and all 97 data tests passed.

The first run also stored the size of the event log in `governance.gold_sizes`. `check_gold` therefore now looks only at the gold tables of `governance.yml` ([ADR 0008](0008-daily-job.md)).

## References

- [Move tables between pipelines](https://docs.databricks.com/aws/en/ldp/move-table)
- [Unity Catalog with pipelines](https://docs.databricks.com/aws/en/ldp/unity-catalog)
- [Requirements of ABAC policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements)
