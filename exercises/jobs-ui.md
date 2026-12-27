# Exercise: Lakeflow Jobs in the UI

For exam §1 (jobs through the UI, API and CLI), §4 (Jobs UI and Jobs API) and §8 (repair with other parameters). About 30 minutes, most of it waiting. Use dev only. The names of buttons can change.

**It starts two loads at most**, which use some of the daily quota.

## 1. Look at a run

1. Open **Jobs & Pipelines** and choose `load_and_check`. The **Runs** tab shows a matrix: one column per run, one row per task.
2. Open the last run. Find in the graph: the For Each task, the If/Else task and the outcome it chose.
3. Switch to the timeline. Which task decides how long the run takes?
4. Open `check_entities`. It lists one run per entity, each with its own output.

## 2. Make it fail, and repair it

1. Choose **Run now with different settings**, and set `max_days_behind` to `-1`. No entity can be less than 0 days behind, so every check fails.
2. Read the error of one check. It holds only names and counts, no personal data.
3. Choose **Repair run**. Which tasks does Databricks select? Set `max_days_behind` back to `0` and start the repair.
4. Compare the two attempts. `load` ran once; all three entities ran again.

## 3. The same through the CLI and the REST API

```bash
databricks jobs list-runs --limit 5
databricks api get "/api/2.2/jobs/runs/list?limit=5"
python scripts/report_runs.py --days 1
```

To start a run through the API, fill in the ID of the job:

```bash
databricks api post /api/2.2/jobs/run-now --json '{"job_id": <job id>}'
```

## 4. Make a job in the UI

1. Create a job with two tasks, where the second one depends on the first.
2. Look at **Edit as YAML**, and compare it with [monitoring.yml](../resources/monitoring.yml).
3. Delete the job. Real jobs belong in the bundle: the next deploy overwrites a change made in the UI.

## To remember

| Question | Answer |
|---|---|
| Rerun only what failed | Repair run: successful tasks are kept |
| Rerun one iteration of a For Each | Not possible, the whole task runs again |
| A task must also run after a failure | `run_if: ALL_DONE` |
| No retries at all on serverless | `max_retries: 0` **and** `disable_auto_optimization: true` |
| Start one job from another system | `jobs/run-now`, with `job_parameters` |

When you are done, change the two rows about the Jobs UI in the [exam coverage](../docs/exam-coverage.md) to covered.
