# ADR 0008: the daily job and its monitoring

- **Status:** Accepted. Runs in dev, by hand. The schedule becomes active with the prod deploy
- **Date:** 2026-12-27

## Context

The pipeline loaded all layers, but someone had to start it, and only a refused snapshot gave a signal. The daily job must load, check the result, and tell the right person what is wrong. Free Edition sets the limits: one active pipeline, five tasks at the same time and a daily quota.

## The job

```mermaid
flowchart LR
    load --> entities["check_entities<br/>For Each entity"]
    load --> waiting["check_waiting_snapshots<br/>alert"]
    waiting --> complete{"all_days_loaded?"}
    complete -->|yes| ratio["check_claims_ratio<br/>alert"]
    load --> ratio
    dbus["check_dbus<br/>alert"]
```

It is defined in [monitoring.yml](../../resources/monitoring.yml).

## Decision 1: what fails the run, and what only sends an email

| Signal | Kind | Why |
|---|---|---|
| Keys lost or added between the gate and silver | Fails | The load is wrong |
| An entity is behind the others | Fails | A delivery is missing. The gate cannot see that: it only checks rows that arrived |
| A snapshot day waits | Email | Silver waits as designed ([ADR 0004](0004-quarantine-and-snapshots.md)) |
| Claims ratio above `claims_ratio_limit` (100%) | Email | A signal for the business. The load is fine |
| More DBUs yesterday than `daily_dbu_limit` (50) | Email | A signal about cost |

- **The claims ratio alert is not the 20–100% check** in the data tests. That one only tests whether the *generated* data is plausible. This one is for real use, where a bad month above 100% is possible and worth an email.
- **It is left out while a snapshot day waits.** Life would then miss days that the others have, and the ratio could be wrong. The If/Else task reads the state of the first alert for this.
- **An alert task succeeds, also when the alert is triggered.** So an alert never fails the load.
- **Not noticed:** a day on which no entity delivers anything. The check compares the entities with each other, not with the calendar, because the generated data ends on a fixed day.

## Decision 2: retries per task

| Task | Retries | Why |
|---|---|---|
| `load` | 1, at least 5 minutes after the start of the first try | A temporary serverless problem, or another update that is still running. Trying again is safe: checkpoints remember what was loaded |
| Update inside `load` | 1 (`pipelines.numUpdateRetryAttempts`) | See below. The default is 5 |
| `check_entities` | 0, with `disable_auto_optimization` | The same data gives the same answer |
| Alerts and If/Else | Not set | An alert that cannot run is a failure we want to see |

**Two kinds of retry multiply.** The [docs](https://docs.databricks.com/aws/en/ldp/properties) describe the retries of an update as meant for errors that can be temporary. In our test, a missing table was also tried again five times. With one retry of the task, a mistake in the code would have cost 12 updates. Now it costs at most 4.

## Decision 3: standard performance mode

`performance_target: STANDARD` starts more slowly than the default, and uses fewer DBUs. Nobody waits for a load at 06:00. In dev, the load took 263 seconds against 162 before: one run each, so only an indication.

## Decision 4: the target decides whether the schedule is active

The schedule has no `pause_status`. Development mode then pauses it in dev, and it is active in prod. With an explicit `UNPAUSED`, it was also active in dev. A unit test guards this.

## Proof

Tested on 2026-12-27 with the real code in separate schemas, which are removed again.

| Case | Result |
|---|---|
| Normal run in dev | All tasks succeed |
| Half a Life snapshot, and a General delivery missing | Only the check of General fails; the claims ratio is left out |
| Limit of the claims ratio at 0 | Alert `TRIGGERED`, task succeeds |
| Wrong value for `entities`, then a repair with the right one | The run succeeds. The load does not run again, all three checks do |
| A table that the load needs is gone | 4 updates, then the run fails. The check of the entities does not start |

## Consequences

- **A repair cannot run one entity again**, only the whole For Each task. That is cheap here.
- **A new environment needs one run of the pipeline and of `deploy_views` first**, because the claims ratio reads the metric view.
- **All emails go to whoever deploys**, also when a run fails. Before the prod deploy they need their own address ([ADR 0007](0007-ci-cd.md), decision 3).
- **The DBU alert looks at yesterday** and at the whole workspace: the system table is some hours behind, and the quota is shared.
- **Monitoring by hand:** [monitoring.sql](../../src/explorations/monitoring.sql) for history and cost, [report_runs.py](../../scripts/report_runs.py) for what is running now.
