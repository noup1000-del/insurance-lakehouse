# Exam coverage

Where this project covers the objectives of the [Databricks Certified Data Engineer Professional exam guide](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf) (9 October 2026). "Exam §5" in a code comment means section 5 of that guide.

| Status | Meaning |
|---|---|
| covered | Built and explained in the code |
| planned | Fits the insurance case, not built yet. What already exists is named |
| exercise | Does not fit the case: a small separate exercise under `exercises/`, not built yet |
| not possible | Not supported on [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations): study the docs |

*(check)* = we have not confirmed that it works on Free Edition.

## Where we stand (2026-12-27)

All 45 objectives of the guide have a row below. Compared line by line with the guide, which was still the current version on the [certification page](https://www.databricks.com/learn/certification/data-engineer-professional). Check that again two weeks before the exam.

| Section | Weight | Covered | Planned | Exercise | Not possible |
|---|---|---|---|---|---|
| §1 | 23% | 6 | 2 | 4 | 0 |
| §2 | 12% | 1 | 2 | 1 | 1 |
| §3 | 12% | 3 | 1 | 0 | 0 |
| §4 | 10% | 3 | 2 | 0 | 0 |
| §5 | 15% | 0 | 4 | 2 | 0 |
| §6 | 8% | 0 | 5 | 0 | 0 |
| §7 | 5% | 0 | 2 | 0 | 0 |
| §8 | 10% | 2 | 1 | 1 | 0 |
| §9 | 5% | 1 | 1 | 0 | 0 |
| **Total** | 100% | **16** | **20** | **8** | **1** |

## Order of work

Every open objective that Free Edition can run belongs to one package. We build them in this order.

| Package | Objectives | Count | Waits for |
|---|---|---|---|
| 1. Daily job and monitoring | Built. Left: the [exercise in the Jobs UI](../exercises/jobs-ui.md), for one objective of §1 and one of §4 | 2 | - |
| 2. Cost and performance, on dev data | All of §5, of which caching and partitioning are exercises; §9 table layout | 7 | - |
| 3. Governance | All of §6 and §7; §4 alerts, of which only the security alert is left | 8 | The erasure job waits for the VACUUM check |
| 4. Prod deploy | §8 CI/CD and Git folders | 1 | The VACUUM check, from 2027-01-02 |
| 5. Silver and gold extras | §1 test functions; §3 AI functions | 2 | - |
| 6. Sharing and federation | §2 OpenSharing, federation | 2 | - |
| 7. Other exercises | §1 libraries, UDFs, Structured Streaming (2); §2 formats; §8 Spark UI | 6 | - |

## §1 Developing code with Python and SQL (23%)

| Objective | Where | Status |
|---|---|---|
| Project structure for bundles | [databricks.yml](../databricks.yml), [src](../src/) | covered |
| Library conflicts and failed installs: PyPI, local wheels, source archives | `exercises/dependencies`, on serverless, in a pipeline and from a bundle | exercise |
| UDFs: Python, pandas, SQL, Unity Catalog | `exercises/udfs`; the masks of §6 are SQL functions in Unity Catalog | exercise |
| Streaming with Lakeflow Pipelines and Auto Loader | [raw_events.py](../src/bronze/transformations/raw_events.py) | covered |
| Lakeflow Jobs through UI, API and CLI | [monitoring.yml](../resources/monitoring.yml): a scheduled job, started from the CLI. Still to do: the [exercise](../exercises/jobs-ui.md) in the UI and through the API | planned |
| Streaming table or materialized view | [gate.py](../src/quality/transformations/gate.py), at `snapshot_days` | covered |
| AUTO CDC, SCD type 1 and 2 | [entity_tables.py](../src/silver/transformations/entity_tables.py); from snapshots in [snapshot_tables.sql](../src/silver/transformations/snapshot_tables.sql); removing duplicate events with `claim_events`; [ADR 0005](adr/0005-silver.md) | covered |
| Structured Streaming or declarative pipelines | `exercises/streaming-state` | exercise |
| If/Else and For Each in jobs | [monitoring.yml](../resources/monitoring.yml): For Each entity, [check the load](../src/silver/check_entity.py); If/Else on the state of an alert ([ADR 0008](adr/0008-daily-job.md)) | covered |
| Compute, environments, performance mode, retries | [monitoring.yml](../resources/monitoring.yml): standard performance mode, a serverless environment, and retries decided per task ([ADR 0008](adr/0008-daily-job.md)). Only to study: high memory exists [only for notebook tasks](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs), which we do not use | covered |
| Tests with `assertDataFrameEqual`, `assertSchemaEqual`, `transform` | Gold transformations. Unit and integration [tests](../tests/) exist, but use plain pytest so far | planned |
| Watermarks, output modes, `foreachBatch`, checkpoints | `exercises/streaming-state` | exercise |

## §2 Data ingestion and acquisition (12%)

| Objective | Where | Status |
|---|---|---|
| File formats and message buses | [raw_events.py](../src/bronze/transformations/raw_events.py) reads CSV and JSON. Delta, Parquet, Iceberg and binary in `exercises/file-formats`. Kafka, Kinesis and Pub/Sub: probably only to study, because Free Edition limits outbound internet access *(check)* | exercise |
| Incremental CDC into Delta or Iceberg | [entity_tables.py](../src/silver/transformations/entity_tables.py) | covered |
| Database CDC with Lakeflow Connect | Needs classic compute: [study note](../exercises/study-notes.md) | not possible |
| OpenSharing (D2D and Databricks-to-Open) and Clean Rooms | Share gold totals with a reinsurer. Sharing outside the account is off in this metastore *(check if we can turn it on)*. Clean Rooms are not possible: [study note](../exercises/study-notes.md) | planned |
| Lakehouse Federation, with its permissions and credentials | Migration phase: a connection to the legacy Postgres database, with `USE CONNECTION` *(check)* | planned |

## §3 Data manipulation (12%)

| Objective | Where | Status |
|---|---|---|
| Window functions, joins, aggregations | Silver and its gate: `lag()` in [quality/rules.py](../src/quality/rules.py), `row_number()` with `QUALIFY` in [snapshot_tables.sql](../src/silver/transformations/snapshot_tables.sql), a broadcast anti join in [entity_tables.py](../src/silver/transformations/entity_tables.py), counts per group in [silver/tables.py](../src/silver/tables.py). Gold adds joins on a period | covered |
| VARIANT | Storing: [bronze/events.py](../src/bronze/events.py), [ADR 0002](adr/0002-multiplex-bronze.md). Reading, also nested fields: [silver/tables.py](../src/silver/tables.py), [silver.yml](../config/silver.yml). We read with `payload:field::type`; know also `parse_json` and `variant_get`, which do the same as functions | covered |
| AI functions, `ai_query` | Silver: classify a claim description, which the generator must add first. `ai_query` works on Free Edition, see below | planned |
| Expectations: quarantine, drop, fail | Quarantine is built; the code explains why we do not drop or fail: [gate.py](../src/quality/transformations/gate.py), [ADR 0004](adr/0004-quarantine-and-snapshots.md) | covered |

**Test of `ai_query` on Free Edition (2026-12-27):** it works on the serverless SQL warehouse. Six invented claims were classified correctly as motor, property or travel by `gpt-oss-20b`, `llama-3-3-70b` and `gemma-3-12b`; `ai_classify` did the same. Not tested: inside a pipeline, and how many rows the quota allows. To remember when building:

- `databricks-meta-llama-3-1-8b-instruct` is still listed, but is refused as deprecated.
- With `failOnError => false`, the answer is in the field `result`, not `response`.
- Models answer `Motor`, `motor` or `Motor.`: clean the answer, or use `ai_classify`, which returned exactly the given labels.

## §4 Monitoring and alerting (10%)

| Objective | Where | Status |
|---|---|---|
| System tables: billing, compute, access, lakeflow | [monitoring.sql](../src/explorations/monitoring.sql): DBUs and run times per job and pipeline, and who read personal data. See the check below | covered |
| REST API, CLI and SDK for monitoring | [report_runs.py](../scripts/report_runs.py), with the same question for the CLI and the REST API | covered |
| Pipeline event log | Quality counts per update in [monitoring.sql](../src/explorations/monitoring.sql), errors and time per flow in [debug_pipeline.sql](../src/explorations/debug_pipeline.sql) | covered |
| Alerts: data quality, business metrics, cost, queries, security, job branching | [monitoring.yml](../resources/monitoring.yml): a waiting snapshot, the claims ratio from the metric view, DBUs, and a job that branches on an alert. Still to do: a security alert, with the governance package. Only to study: query health and the quality of AI agents | planned |
| Jobs UI and Jobs API | The API in [report_runs.py](../scripts/report_runs.py). Still to do: the [exercise](../exercises/jobs-ui.md) in the UI | planned |

**Check of the system tables (2026-12-27):** `billing.usage`, `compute.warehouse_events`, `access.audit`, `lakeflow.*` and `query.history` have data. `compute.clusters` is empty, because we only use serverless. `billing.list_prices` and `access.table_lineage` gave an error that the share is not active. So we can report DBUs but not money, and lineage only in Catalog Explorer.

## §5 Cost and performance optimization (15%)

| Objective | Where | Status |
|---|---|---|
| Managed tables, Predictive Optimization, Liquid Clustering | All tables are managed, bronze [is clustered](../src/bronze/transformations/raw_events.py), and Predictive Optimization is on: it has already clustered and compacted tables in dev. Still to do: explain and measure it in the performance phase | planned |
| Deletion vectors, Liquid Clustering, `CLUSTER BY AUTO` | Gold facts; deletion vectors in [ADR 0003](adr/0003-right-to-erasure.md) | planned |
| Caching | `exercises/table-layout` | exercise |
| Change Data Feed | Silver claims to a table of status changes in gold | planned |
| Query profile | Performance phase: a gold query before and after clustering | planned |
| Liquid Clustering or partitioning and ZORDER | `exercises/table-layout` | exercise |

## §6 Data security and compliance (8%)

| Objective | Where | Status |
|---|---|---|
| Least privilege, on data and workspace resources | [ADR 0007](adr/0007-ci-cd.md): `ci-validate` has only workspace access, and the group `users` has no warehouse. Still to do: grants per schema, with a second group *(check)* | planned |
| ABAC with governed tags | `pii` tag on silver columns with one mask policy; row filter per entity in gold. Governed tags exist here; creating our own *(check)* | planned |
| Anonymization and pseudonymization: hashing, tokenization, suppression, generalization | Built: hashing in the [erasure log](../scripts/setup_erasure.py), suppression (gold has no names or contact details) and generalization (birth year) in [gold.yml](../config/gold.yml). Still to do: tokenization, and masks in silver | planned |
| PII detection and masking, batch and streaming | Test that every personal column in `silver.yml` has the `pii` tag; Data Classification *(check)* | planned |
| Purging, retention and right to erasure | Erasure job ([ADR 0003](adr/0003-right-to-erasure.md)); tried in an [experiment](../experiments/erasure/run_experiment.py). Gold already leaves out erased people. Silver has the filter, but the erasure log is empty until the job exists | planned |

## §7 Data governance (5%)

| Objective | Where | Status |
|---|---|---|
| Tags and comments | Tags on silver; [comments](../resources/unity_catalog.yml) exist | planned |
| Permission inheritance | Same grants as §6 | planned |

## §8 Debugging and deploying (10%)

| Objective | Where | Status |
|---|---|---|
| Spark UI, logs, system tables, query profile | `exercises/diagnostics`. Spark UI and cluster logs need classic compute | exercise |
| Job repair and parameter overrides | A failed check, repaired with another parameter value ([ADR 0008](adr/0008-daily-job.md)); do it yourself in the [exercise](../exercises/jobs-ui.md). A repair runs the whole For Each task again, [not one iteration](https://docs.databricks.com/aws/en/jobs/repair-job-failures) | covered |
| Declarative Automation Bundles | [databricks.yml](../databricks.yml), [resources](../resources/) | covered |
| CI/CD with Git folders | [Checks](../.github/workflows/checks.yml) and [bundle validate](../.github/workflows/validate.yml) as a service principal on each pull request, and why OIDC is preferred ([ADR 0007](adr/0007-ci-cd.md)). Still to do: GitHub Actions deploys the bundle; try a Git folder next to it | planned |

## §9 Data modeling (5%)

| Objective | Where | Status |
|---|---|---|
| Table layout, clustering, compaction, for Delta and Iceberg | Gold facts, clustered on the keys they are joined by; file sizes before and after | planned |
| Dimensional model, materialized views, metric views | Gold: star schema, KPIs, claims ratio as metric view ([ADR 0006](adr/0006-gold.md)). The [dimensions](../src/gold/dimensions.py) and [facts](../src/gold/facts.py) exist: SCD2, hash keys, informational primary and foreign keys, unknown member. [Metric view](../src/gold/metric_views/mv_claims_ratio.yml) on the facts, and a [KPI table](../src/gold/kpis.py) with only sums | covered |
