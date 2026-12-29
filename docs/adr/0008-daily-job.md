# ADR 0008: the daily job and its monitoring

- **Status:** Accepted. Runs in dev, by hand. The schedule becomes active with the prod deploy
- **Date:** 2026-12-27

## Context

The pipeline loaded all layers, but someone had to start it, and only a refused snapshot gave a signal. The daily job must load, check the result, and tell the right person what is wrong. Free Edition sets the limits: one active pipeline, five tasks at the same time and a daily quota.

## The job

```mermaid
flowchart LR
    load --> entities["check_entities<br/>For Each entity"]
    load --> sizes["check_gold"]
    load --> waiting["check_waiting_snapshots<br/>alert"]
    waiting --> complete{"all_days_loaded?"}
    complete -->|yes| ratio["check_claims_ratio<br/>alert"]
    load --> ratio
    dbus["check_dbus<br/>alert"] --> queries["check_queries<br/>alert"] --> security["check_security<br/>alert"]
```

It is defined in [monitoring.yml](../../resources/monitoring.yml).

## Decision 1: what fails the run, and what only sends an email

| Signal | Kind | Why |
|---|---|---|
| Keys lost or added between the gate and silver | Fails | The load is wrong |
| An entity is behind the others | Fails | A delivery is missing. The gate cannot see that: it only checks rows that arrived |
| A gold table is empty, or lost more than `max_gold_drop_percent` (10%) of its rows | Fails | A lost exemption from the row filters empties gold without an error ([ADR 0009](0009-access-and-masking.md)) |
| A snapshot day waits | Email | Silver waits as designed ([ADR 0004](0004-quarantine-and-snapshots.md)) |
| Claims ratio above `claims_ratio_limit` (100%) | Email | A signal for the business. The load is fine |
| More DBUs yesterday than `daily_dbu_limit` (50), without free Genie usage | Email | A signal about cost |
| Yesterday, a query on the warehouse took longer than `slow_query_seconds` (60), or more than `failed_query_limit` (10) failed | Email | A signal about the use of the warehouse |
| Yesterday, somebody changed a grant, policy, tag or group | Email | It can be a deployment, or somebody who opens data ([ADR 0009](0009-access-and-masking.md)) |

- **The claims ratio alert is not the 20–100% check** in the data tests. That one only tests whether the *generated* data is plausible. This one is for real use, where a bad month above 100% is possible and worth an email.
- **The size check (added 2026-12-28) compares with the last accepted run**, not simply the previous one. Otherwise a second bad run would compare empty with empty, and pass. It also runs after a failed load. The counts are in `governance.gold_sizes`.
- **10% is our choice.** Gold only grows, except for an erasure. For a real drop, run the job once with `max_gold_drop_percent=100`. An empty or missing table is never accepted.
- **It checks the gold tables of `governance.yml`** (changed 2026-12-29), not every table in the schema, so an event log or helper table cannot fail it. A table removed on purpose also leaves that file. A new table cannot be forgotten: `check_gold_access` fails when it is not in the file.
- **It does not notice** a slow loss of less than 10% per run, or wrong values in the right number of rows.
- **It is left out while a snapshot day waits.** Life would then miss days that the others have, and the ratio could be wrong. The If/Else task reads the state of the first alert for this.
- **An alert task succeeds, also when the alert is triggered.** So an alert never fails the load.
- **The query alert (added 2026-12-28) leaves out the CLI**, which we use for tests: 9 of the 14 failed queries on 2026-12-27 came from it. It also leaves out pipelines and notebooks on serverless compute. The slowest warehouse query so far took 33 seconds, so 60 only catches something unusual.
- **The query alert sends counts only.** The text of a query or an error message can contain personal data. Query 9 of [monitoring.sql](../../src/explorations/monitoring.sql) shows which queries they were.
- **Not noticed:** a day on which no entity delivers anything. The check compares the entities with each other, not with the calendar, because the generated data ends on a fixed day.

## Decision 2: retries per task

| Task | Retries | Why |
|---|---|---|
| `load_bronze`, `load_silver`, `load_gold` ([ADR 0010](0010-pipeline-split.md)) | 1 each, at least 15 minutes after the start of the first try | A start that Free Edition refuses, a temporary serverless problem, or another update that is still running. Trying again is safe: checkpoints remember what was loaded |
| Update inside each load | 1 (`pipelines.numUpdateRetryAttempts`) | See below. The default is 5 |
| `check_entities`, `check_gold_access`, `check_gold` | 0, with `disable_auto_optimization` | The same data gives the same answer |
| Alerts and If/Else | Not set | An alert that cannot run is a failure we want to see |

**Two kinds of retry multiply.** The [docs](https://docs.databricks.com/aws/en/ldp/properties) describe the retries of an update as meant for errors that can be temporary. In our test, a missing table was also tried again five times. With one retry of the task, a mistake in the code would have cost 12 updates. Now it costs at most 4, also with three pipelines: the next ones do not start.

## Decision 3: standard performance mode

`performance_target: STANDARD` starts more slowly than the default, and uses fewer DBUs. Nobody waits for a load at 06:00. In dev, the load took 263 seconds against 162 before: one run each, so only an indication.

## Decision 4: the target decides whether the schedule is active

The schedule has no `pause_status`. Development mode then pauses it in dev, and it is active in prod. With an explicit `UNPAUSED`, it was also active in dev. A unit test guards this.

## What a day costs

The DBU alert fired on 2026-12-28, for 95.9 DBUs on 2026-12-27. Measured with query 1 of [monitoring.sql](../../src/explorations/monitoring.sql):

| DBUs | Development day (2026-12-27) | Normal day (estimate) |
|---|---|---|
| Genie Code, free tokens (`GENIE_FREE_USAGE`) | 35.6 | 0 |
| SQL warehouse | 21.5 | 1.1 |
| Pipelines: ours 14.7, tests 6.9 | 21.5 | 0.3 |
| VS Code connection (`ssh-server-bootstrap`) | 15.3 | 0 |
| Predictive Optimization | 0.9 | up to 0.9 |
| Job tasks and the rest | 1.2 | 0.1 |
| **Total** | **95.9** | **1.5 to 2.5** |

- **The daily job did not cause it.** Its two runs in standard mode used about 0.7 DBUs together, without the warehouse.
- **A normal day is an estimate:** no day had only the job. It is one run in standard mode without new files, plus about 17 minutes of warehouse. New files add to it: a full refresh of everything took 1.1 DBUs.
- **The warehouse is the largest part of a normal day.** It uses 4 DBUs per hour while it is on, also when idle, and stops after 10 minutes without a query. **Free Edition does not let us shorten that.** We tried 1 minute on 2026-12-28, which would have saved more than half of the warehouse cost of 2026-12-26 and 27 (10.6 instead of 28.4 DBUs, calculated). The API refused: "Editing warehouse is not available to free users".
- **Genie Code is not compute.** Databricks [does not bill it](https://docs.databricks.com/aws/en/genie/monitor-cost) up to 150 DBUs per user per month. The docs do not say whether it counts for the quota of Free Edition.
- **Most of the warehouse time is waiting.** On 2026-12-27 it was on for 323 minutes, and a query ran in 91 of them (query 7).

**Decision (2026-12-28):** keep the limit at 50, and leave `GENIE_FREE_USAGE` out of the alert. Query 1 shows it on its own line. 2026-12-27 would still fire, with 60.4. The next highest day, 2026-12-26, would be 26.9. A higher limit would only hide compute. The limit guards the shared quota: a daily job that becomes ten times as expensive stays below it. Query 6 shows the cost per load.

## Proof

Tested on 2026-12-27 with the real code in separate schemas, which are removed again.

| Case | Result |
|---|---|
| Normal run in dev | All tasks succeed |
| Half a Life snapshot, and a General delivery missing | Only the check of General fails; the claims ratio is left out |
| Limit of the claims ratio at 0 | Alert `TRIGGERED`, task succeeds |
| Wrong value for `entities`, then a repair with the right one | The run succeeds. The load does not run again, all three checks do |
| Size check, 2026-12-28, small tables in a temporary schema | 5% fewer rows passes. Half the rows fails, also the second time, and passes with the limit at 100. An empty table fails even then |
| A table that the load needs is gone | 4 updates, then the run fails. The check of the entities does not start |

## Consequences

- **A repair cannot run one entity again**, only the whole For Each task. That is cheap here.
- **A new environment needs one run of the three pipelines and of `deploy_views` first**, because the claims ratio reads the metric view, and `check_gold_access` needs the tags.
- **All emails go to whoever deploys**, also when a run fails. Before the prod deploy they need their own address ([ADR 0007](0007-ci-cd.md), decision 3).
- **The DBU alert looks at yesterday** and at the whole workspace: the system table is some hours behind, and the quota is shared.
- **Monitoring by hand:** [monitoring.sql](../../src/explorations/monitoring.sql) for history and cost, [report_runs.py](../../scripts/report_runs.py) for what is running now.
