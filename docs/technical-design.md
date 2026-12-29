# Technical design

How the system is built. What it does and for whom: [functional design](functional-design.md).

## Architecture

Solid lines exist in dev. Dashed lines and boxes are planned.

```mermaid
flowchart LR
    gen["Data generator<br/>3 entities"] --> landing[("Landing<br/>volume")]
    landing -->|Auto Loader| bronze["Bronze<br/>raw_events"]
    bronze --> gate["Quality gate<br/>checked_events"]
    gate -->|rejected rows| quarantine["Quarantine<br/>1 table per source table"]
    gate --> days["snapshot_days"]
    gate -->|"good rows, AUTO CDC"| silver["Silver<br/>current + history,<br/>claim_events"]
    days -.->|"wait at a refused day"| silver
    silver --> dims["Gold<br/>dimensions"]
    gate -->|"erasure requests"| dims
    dims --> facts["Gold<br/>facts"]
    facts --> gold["Gold<br/>KPI table,<br/>metric view"]
    silver --> facts
    silver -->|"change data feed"| versions["Silver<br/>claim_status_versions"]
    versions --> statuses["Gold<br/>claim_status_history"]
    gate -->|"erasure requests"| statuses
    gold -.-> dash["Dashboard"]
    silver --> checks["Daily job<br/>checks + alerts"]
    days --> checks
    gold --> checks
    checks --> mail["Email"]

    subgraph governance ["Governance: erasure"]
        log["erasure_log<br/>(keyed hashes)"]
        job["Erasure job"]
    end
    bronze -.->|"erasure requests"| job
    job -.-> log
    log -->|"leave out erased people"| silver
    job -.->|"delete in every layer"| landing

    classDef planned stroke-dasharray: 5 5
    class dash,job planned
```

## Catalogs, schemas and main tables

One catalog per environment, `insurance_dev` and `insurance_prod`, with the same schemas ([ADR 0001](adr/0001-naming-convention.md)).

| Schema | Main objects | Status |
|---|---|---|
| `landing` | Volume `files`: `<entity>/<domain>/ingest_date=<day>/` | Dev |
| `bronze` | `raw_events`: every row, payload as `VARIANT` ([ADR 0002](adr/0002-multiplex-bronze.md)) | Dev |
| `bronze` | `checked_events`: the same rows with the rules they broke; `snapshot_days`: accepted or refused days ([ADR 0004](adr/0004-quarantine-and-snapshots.md)) | Dev |
| `quarantine` | `<entity>_<domain>`, and `unknown_source` for unexpected folders | Dev |
| `governance` | `gold_sizes`: rows per gold table after each load ([ADR 0008](adr/0008-daily-job.md)) | Dev |
| `governance` | `erasure_log`: who must stay erased, no access for users ([ADR 0003](adr/0003-right-to-erasure.md)) | Dev, empty |
| `silver` | `<entity>_<domain>`, `<entity>_<domain>_history`, `claim_events` ([ADR 0005](adr/0005-silver.md)) | Dev |
| `silver` | `claim_status_versions`: every version of a claim with its status, from the change data feed of the claims histories ([ADR 0003](adr/0003-right-to-erasure.md), section 8) | Dev |
| `silver` | `conversion_failures`: checked and failed values per table, column and day | Dev |
| `gold` | `dim_date`, `dim_entity`, `dim_product`, `dim_customer`, `dim_policy`, `fact_premium`, `fact_premium_earned`, `fact_claims` ([ADR 0006](adr/0006-gold.md)) | Dev |
| `gold` | `claim_status_history`: the same versions, without erased people | Dev |
| `gold` | `kpi_claims_ratio`: sums per entity, product and month; `mv_claims_ratio`: metric view with the ratios | Dev |
| `silver`, `gold` | Tags on personal data and on `entity`, read rights for five groups without members (in silver per table), column masks in silver and row filters per entity ([ADR 0009](adr/0009-access-and-masking.md)) | Dev |

## Pipeline and jobs

| Object | What it does |
|---|---|
| Pipeline `insurance_bronze` | `raw_events`, the quality gate and quarantine. **Its key in the bundle is still `insurance_lakehouse`** ([ADR 0010](adr/0010-pipeline-split.md)) |
| Pipeline `insurance_silver` | All silver tables |
| Pipeline `insurance_gold` | Dimensions, facts and the KPI table |
| Job `load_and_check` | The daily job: loads, checks and alerts, at 06:00 Jakarta time. Paused in dev |
| Job `deploy_views` | Creates or changes the metric views ([ADR 0006](adr/0006-gold.md), section 7), then the tags of `governance.yml`, then the masks and row filters, then the rights per table in silver. **Fails on a column without a class** ([ADR 0009](adr/0009-access-and-masking.md)) |

### The daily job

Defined in [monitoring.yml](../resources/monitoring.yml). Why it works this way, and what it costs: [ADR 0008](adr/0008-daily-job.md).

| Task | Runs | Result |
|---|---|---|
| `load_bronze`, `load_silver`, `load_gold` | First, one after the other | One update of each pipeline, in standard performance mode. One retry each, after 15 minutes |
| `check_entities` | After `load_silver`, once per entity | [check_entity.py](../src/silver/check_entity.py) **fails the run** when keys are lost or added, or when an entity is behind the others |
| `check_gold_access` | After `load_gold`, also when that failed | [check_gold_access.py](../src/governance/check_gold_access.py) **fails the run** when a gold table misses its tags, or the row filter is gone or changed. **Repair it with `deploy_views`**: until then, readers can see all entities in that table |
| `check_gold` | After `load_gold`, also when that failed | [check_sizes.py](../src/gold/check_sizes.py) **fails the run** when a gold table of `governance.yml` is missing, empty or more than `max_gold_drop_percent` smaller |
| `check_waiting_snapshots` | After `load_bronze`, also when that failed | Alert `waiting_snapshots`: email when a snapshot day was refused |
| `all_days_loaded` | After that alert | If/Else: continues only when no day is waiting |
| `check_claims_ratio` | After `load_gold`, only when all days are loaded | Alert `claims_ratio`: email when the newest month of an entity is above `claims_ratio_limit`. A business signal |
| `check_dbus` | At the start, needs no load | Alert `daily_dbus`: email when the whole workspace used more than `daily_dbu_limit` DBUs yesterday, without free Genie usage |
| `check_queries` | After `check_dbus`, also when that failed | Alert `query_health`: email when a warehouse query took longer than `slow_query_seconds` yesterday, or more than `failed_query_limit` failed |
| `check_security` | After `check_queries`, also when that failed | Alert `security_changes`: email when somebody changed a grant, policy, tag or group yesterday. Also after a run of `deploy_views` |

Emails go to whoever deploys, also when a run fails.

### Monitoring by hand

| Question | Where |
|---|---|
| What is running, and which task failed? | `python scripts/report_runs.py` |
| Cost per day, load and warehouse hour, run times, retries, and who read personal data | [monitoring.sql](../src/explorations/monitoring.sql), on the system tables. These are some hours behind |
| What did Predictive Optimization do? Which queries were slow or failed? | [monitoring.sql](../src/explorations/monitoring.sql), queries 8 and 9 |
| Who changed a grant, policy, tag or group? | [monitoring.sql](../src/explorations/monitoring.sql), query 10, on the audit log |
| How many rows broke each quality rule? | [monitoring.sql](../src/explorations/monitoring.sql), query 4, on the event log of the pipeline |
| Why did an update fail, or where is a row? | [How to debug](#how-to-debug) |

- **Start a load with the job, not a pipeline:** only the job runs them in the right order, with the checks and the alerts.
- **The limits** are variables in [databricks.yml](../databricks.yml), so each target can have its own.
- **Only tasks that no other task waits for decide whether a run fails.** So nothing may come after a check that must fail it.
- **A failed check:** fix the cause and repair the run. The loads that succeeded are not repeated.
- **Do not rename flows:** a renamed flow reads all files again.

### Code layout

| Place | Holds |
|---|---|
| `src/<layer>/transformations/` | Tables and flows of `bronze`, `quality`, `silver` and `gold`. The pipelines load only these folders, and nothing imports them |
| `src/<layer>/*.py` | Helper modules of that layer, with unit tests. The docstring of each transformation names its helper |
| `src/gold/metric_views/` | One YAML file per metric view, put in place by `src/gold/deploy_views.py` |
| `src/governance/` | The class of every column, the tags that follow from it, the masks and row filters, and who may read which silver table. Also the check of gold in the daily job. Used by the jobs and the tests, not by the pipelines |
| `src/common/` | `domains.py`, the only module that all layers share |
| `src/explorations/` | Queries to run by hand, for example to debug. Never part of the pipeline |

The order of the data is bronze, quality, silver, gold. Within a pipeline, Databricks derives it from the tables that each query reads, not from the folders. Between the pipelines, only the job guarantees it. A new layer needs its own line in `resources/pipelines.yml`.

### Driven by config

| File in `config/` | Decides |
|---|---|
| `domains.yml` | Source tables, feed types and keys. Creates the CSV flows and quarantine tables |
| `quality_rules.yml` | Quality rules, snapshot limits, days accepted by hand |
| `code_mappings.yml` | Source codes and their standard meaning |
| `silver.yml` | Silver columns, types and history, which tables are built (`enabled`), and the event feeds |
| `gold.yml` | Calendar, names of entities and products, columns of the dimensions, first month of the earned premium and the KPIs. **`assumed_payment_frequency` is an assumption**, not source data |
| `governance.yml` | The class of every column in silver and gold, the governed tags and the groups |
| `generator.yml`, `sources.yml`, `faults.yml` | The synthetic data and its injected faults |

## Deployment

| | Dev | Prod |
|---|---|---|
| Catalog | `insurance_dev` | `insurance_prod` |
| Status | Deployed | Validated, never deployed |
| Protection | Can be removed and rebuilt | Schemas and volume cannot be destroyed by the bundle |
| Deployed by | Hand | GitHub Actions, started by hand *(planned)* |

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run load_and_check -t dev
```

- **In a new environment**, first run the pipelines `insurance_lakehouse` (bronze), `insurance_silver` and `insurance_gold`, in that order, and then `deploy_views`. The metric view needs the facts, and the job needs the metric view. Later, `deploy_views` is needed when a table or column is new, or when `governance.yml`, a file in `metric_views/` or `first_month` has changed. Load first: only a column that exists can get a tag.
- **Deploying from a Databricks terminal:** run `unset DATABRICKS_CLUSTER_ID` first. In dev, the bundle otherwise moves the Python tasks of the jobs from serverless to that cluster.
- **After a change in `silver.yml` or `gap_days`:** run `python scripts/generate_snapshot_sql.py` and commit the SQL. A unit test fails if you forget.
- **After a change in `quality_rules.yml`:** old rows keep their old result until `checked_events` is fully refreshed. Always do that **together with all quarantine tables**, in one update:

  ```bash
  python scripts/recheck_quality.py --target dev
  ```

  The script then runs silver and gold too.

  Quarantine reads `checked_events` as a stream with `skipChangeCommits`. Without its own full refresh it does not fail, but silently gets every rejected row twice. Silver reads the same rows again too, but AUTO CDC recognises them.
- **After a change of the generator's settings:** see [Resetting the test data](#resetting-the-test-data).
- **By hand, once per environment:** create the catalog, then run `python scripts/setup_access.py --target dev` **before the first deployment**, because the bundle gives rights to its groups. Then `python scripts/setup_erasure.py --target dev`.
- **Tests:** `pytest` runs without Databricks. `pytest -m data --target dev` checks the deployed tables and needs the generator's manifest.
- **CI/CD** ([ADR 0007](adr/0007-ci-cd.md)): GitHub runs lint, unit tests, a search for secrets and `bundle validate` on each pull request. Run the data tests by hand before you open one. The log of `validate` only shows passed or failed, because it is public: run the command yourself to see an error. The prod deploy, started by hand, is *planned*.
- **Access:** only the owner and the admins may use the SQL warehouse. Every other user or service principal needs `CAN_USE` explicitly ([ADR 0007](adr/0007-ci-cd.md)). On the data, only the groups of [ADR 0009](adr/0009-access-and-masking.md) have rights. They have no members yet. Whoever runs the pipeline must be `pipeline_identity` in [databricks.yml](../databricks.yml), or the masks change the stored data.
- **After a change of the dependencies:** run `uv lock` and commit `uv.lock`, or the checks fail.

### Resetting the test data

**This is a deliberate reset of synthetic data in dev, not something a real source does.** A real source sends a correction as a new row in a new file, and never rewrites a file that it already delivered.

1. Generate the files again, and replace the changed ones in the landing volume.
2. Fully refresh the three pipelines, one after the other: `databricks bundle run insurance_lakehouse -t dev --full-refresh-all`, then the same for `insurance_silver` and `insurance_gold`.
3. Run all data tests.

- **Why a normal run is not enough:** Auto Loader remembers the path of every file it has read. It skips a changed file with the same name, unless `cloudFiles.allowOverwrites` is set. We do not set it: Auto Loader would then read the whole file again and add its rows to the old ones, because bronze only appends.
- **Why this is an exception:** our rule is to never fully refresh `raw_events`. A full refresh empties the table and reads landing again, so rows whose file is gone would be lost for good. Here every file is still in landing, and the generator can make each one again from its seed. In prod, neither may be assumed.
- **Not touched:** the erasure log and its key, which the pipeline does not own.

Done once, on 2026-12-27, for the smaller claim amounts ([ADR 0006](adr/0006-gold.md), section 6).

## How to debug

[debug_pipeline.sql](../src/explorations/debug_pipeline.sql) has the queries for the steps marked with a number.

| Problem | Where to look |
|---|---|
| A run of the job failed | `python scripts/report_runs.py` names the tasks that failed. The error of `check_entity` names the table |
| The load tries again and again | A mistake that cannot succeed is also retried, up to 4 updates ([ADR 0008](adr/0008-daily-job.md)). Cancel the run, and look at query 1 |
| The update failed | Query 1: the errors of the last update. The first error is usually the cause, later ones follow from it |
| The code does not load, or a table is not found | `databricks bundle run insurance_silver -t dev --validate-only` checks the definitions and dependencies of one pipeline without loading data. The others are `insurance_lakehouse` (bronze) and `insurance_gold`: check every layer after the changed one too |
| A table is slow, or suddenly reads much more | Query 2: time and rows per flow. Then open the query profile from the query history |
| A row is missing in silver | Query 3: was it rejected, and why? If not, is a Life day refused (query 4)? |
| A value is null in silver | Query 5: values that could not be converted |
| A fact has an unknown customer or policy | The parent is probably in quarantine: query 3 with the ID of the parent |
| The logic of one table | Print the SQL that the helper module makes, and run it in the SQL editor. It is plain text |

- **Prove a change before the full run:** `pytest` first, then `--validate-only`, then `--refresh <table>` for one table.
- **A full refresh is not a way to debug.** Never do it for `raw_events` (the only exception is a [test-data reset](#resetting-the-test-data)), and use `recheck_quality.py` for the gate.
- **Low Photon use is not always a problem.** The refresh of `silver.syariah_policies` with 26% Photon read one row, and used 0.3 seconds of task time: mostly the fixed work of a stream and a merge. Our code has no Python UDFs, and `EXPLAIN` reports the generated SQL as fully supported by Photon. The large batch queries, such as the gate, run for about 80% in Photon.

## Free Edition constraints

| Constraint | What it means here |
|---|---|
| Serverless only, with a daily quota | Small data set, triggered runs |
| One active pipeline per type | All layers in one pipeline ([ADR 0002](adr/0002-multiplex-bronze.md)) |
| Five job tasks at the same time | The check per entity runs three at a time, beside two others ([ADR 0008](adr/0008-daily-job.md)) |
| The SQL warehouse cannot be edited | Its auto stop stays at 10 minutes ([ADR 0008](adr/0008-daily-job.md#what-a-day-costs)) |
| No price list in the system tables | Cost is reported in DBUs, not in money |
| 500 tables in the metastore, 100 per schema | Prod fits beside dev, but not on a day with many test schemas: check the count first ([ADR 0001](adr/0001-naming-convention.md#the-limit-of-500-tables)) |
| One workspace | Dev and prod are separated by catalog only ([ADR 0001](adr/0001-naming-convention.md)) |
| No account console | GitHub logs in with a secret that expires, not with OIDC ([ADR 0007](adr/0007-ci-cd.md)) |
| Default storage only | No external locations; old file versions in storage cannot be checked ([ADR 0003](adr/0003-right-to-erasure.md)) |
