# Exam coverage

Where this project covers the objectives of the [Databricks Certified Data Engineer Professional exam guide](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf) (9 October 2026). "Exam §5" in a code comment means section 5 of that guide.

| Status | Meaning |
|---|---|
| covered | Built and explained in the code |
| planned | Fits the insurance case, not built yet. What already exists is named |
| exercise | Does not fit the case: a small separate exercise under `exercises/`, not built yet |
| not possible | Not supported on [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations): study the docs |

*(check)* = we have not confirmed that it works on Free Edition.

## §1 Developing code with Python and SQL (23%)

| Objective | Where | Status |
|---|---|---|
| Project structure for bundles | [databricks.yml](../databricks.yml), [src](../src/) | covered |
| Library conflicts and failed installs | `exercises/dependencies` | exercise |
| UDFs: Python, pandas, SQL, Unity Catalog | `exercises/udfs`; the masks of §6 are SQL functions in Unity Catalog | exercise |
| Streaming with Lakeflow Pipelines and Auto Loader | [raw_events.py](../src/bronze/transformations/raw_events.py) | covered |
| Lakeflow Jobs through UI, API and CLI | [monitoring.yml](../resources/monitoring.yml) runs from the CLI; still to do: a schedule, and a run through the API | planned |
| Streaming table or materialized view | [gate.py](../src/quality/transformations/gate.py), at `snapshot_days` | covered |
| AUTO CDC, SCD type 1 and 2 | [entity_tables.py](../src/silver/transformations/entity_tables.py); from snapshots in [snapshot_tables.sql](../src/silver/transformations/snapshot_tables.sql); removing duplicate events with `claim_events`; [ADR 0005](adr/0005-silver.md) | covered |
| Structured Streaming or declarative pipelines | `exercises/streaming-state` | exercise |
| If/Else and For Each in jobs | Daily job: For Each entity, run the checks; If/Else on refused snapshots | planned |
| Compute, environments, retries | Erasure job: serverless environment, no automatic retries. High memory *(check)* | planned |
| Tests with `assertDataFrameEqual`, `transform` | Gold transformations; [tests](../tests/) use plain pytest so far | planned |
| Watermarks, output modes, `foreachBatch`, checkpoints | `exercises/streaming-state` | exercise |

## §2 Data ingestion and acquisition (12%)

| Objective | Where | Status |
|---|---|---|
| File formats and message buses | [raw_events.py](../src/bronze/transformations/raw_events.py) reads CSV and JSON; the other formats in `exercises/file-formats`. Kafka *(check)* | exercise |
| Incremental CDC into Delta or Iceberg | [entity_tables.py](../src/silver/transformations/entity_tables.py) | covered |
| Database CDC with Lakeflow Connect | Needs classic compute: [study note](../exercises/study-notes.md) | not possible |
| OpenSharing and Clean Rooms | Share gold totals with a reinsurer *(check)*. Clean Rooms are not possible: [study note](../exercises/study-notes.md) | planned |
| Lakehouse Federation | Migration phase: the legacy Postgres database *(check)* | planned |

## §3 Data manipulation (12%)

| Objective | Where | Status |
|---|---|---|
| Window functions, joins, aggregations | Silver and its gate: `lag()` in [quality/rules.py](../src/quality/rules.py), `row_number()` with `QUALIFY` in [snapshot_tables.sql](../src/silver/transformations/snapshot_tables.sql), a broadcast anti join in [entity_tables.py](../src/silver/transformations/entity_tables.py), counts per group in [silver/tables.py](../src/silver/tables.py). Gold adds joins on a period | covered |
| VARIANT | Storing: [bronze/events.py](../src/bronze/events.py), [ADR 0002](adr/0002-multiplex-bronze.md). Reading, also nested fields: [silver/tables.py](../src/silver/tables.py), [silver.yml](../config/silver.yml) | covered |
| AI functions, `ai_query` | Silver: classify a claim description, which the generator must add first. `ai_query` works on Free Edition, see below | planned |
| Expectations: quarantine, drop, fail | [gate.py](../src/quality/transformations/gate.py), [ADR 0004](adr/0004-quarantine-and-snapshots.md) | covered |

**Test of `ai_query` on Free Edition (2026-12-27):** it works on the serverless SQL warehouse. Six invented claims were classified correctly as motor, property or travel by `gpt-oss-20b`, `llama-3-3-70b` and `gemma-3-12b`; `ai_classify` did the same. Not tested: inside a pipeline, and how many rows the quota allows. To remember when building:

- `databricks-meta-llama-3-1-8b-instruct` is still listed, but is refused as deprecated.
- With `failOnError => false`, the answer is in the field `result`, not `response`.
- Models answer `Motor`, `motor` or `Motor.`: clean the answer, or use `ai_classify`, which returned exactly the given labels.

## §4 Monitoring and alerting (10%)

| Objective | Where | Status |
|---|---|---|
| System tables | Cost and run time per job and pipeline *(check)* | planned |
| REST API, CLI and SDK for monitoring | Script that reports recent runs and failures | planned |
| Pipeline event log | Quality counts per run; [test_quality_gate.py](../tests/data/test_quality_gate.py) already checks it for personal data | planned |
| Alerts | `waiting_snapshots` in [monitoring.yml](../resources/monitoring.yml) | covered |
| Jobs UI and Jobs API | Same script as the REST API | planned |

## §5 Cost and performance optimization (15%)

| Objective | Where | Status |
|---|---|---|
| Managed tables, Predictive Optimization, Liquid Clustering | Performance phase; bronze [is clustered](../src/bronze/transformations/raw_events.py) | planned |
| Deletion vectors, Liquid Clustering, `CLUSTER BY AUTO` | Gold facts; deletion vectors in [ADR 0003](adr/0003-right-to-erasure.md) | planned |
| Caching | `exercises/table-layout` | exercise |
| Change Data Feed | Silver claims to a table of status changes in gold | planned |
| Query profile | Performance phase: a gold query before and after clustering | planned |
| Liquid Clustering or partitioning and ZORDER | `exercises/table-layout` | exercise |

## §6 Data security and compliance (8%)

| Objective | Where | Status |
|---|---|---|
| Least privilege | Grants per schema; needs a second user or group *(check)* | planned |
| ABAC with governed tags | `pii` tag on silver columns with one mask policy; row filter per entity in gold *(check)* | planned |
| Anonymization and pseudonymization | Masks in silver, birth year in gold; the [erasure log](../scripts/setup_erasure.py) has keyed hashes, and silver blocks rows with them | planned |
| PII detection and masking in pipelines | Test that every personal column in `silver.yml` has the `pii` tag; Data Classification *(check)* | planned |
| Purging and right to erasure | Erasure job ([ADR 0003](adr/0003-right-to-erasure.md)); tried in an [experiment](../experiments/erasure/run_experiment.py) | planned |

## §7 Data governance (5%)

| Objective | Where | Status |
|---|---|---|
| Tags and comments | Tags on silver; [comments](../resources/unity_catalog.yml) exist | planned |
| Permission inheritance | Same grants as §6 | planned |

## §8 Debugging and deploying (10%)

| Objective | Where | Status |
|---|---|---|
| Spark UI, logs, system tables, query profile | `exercises/diagnostics`. Spark UI and cluster logs need classic compute | exercise |
| Job repair and parameter overrides | Daily job: a day as parameter, one failed entity repaired | planned |
| Declarative Automation Bundles | [databricks.yml](../databricks.yml), [resources](../resources/) | covered |
| CI/CD with Git folders | [Checks](../.github/workflows/checks.yml) and [bundle validate](../.github/workflows/validate.yml) as a service principal on each pull request, and why OIDC is preferred ([ADR 0007](adr/0007-ci-cd.md)). Still to do: GitHub Actions deploys the bundle; try a Git folder next to it | planned |

## §9 Data modeling (5%)

| Objective | Where | Status |
|---|---|---|
| Table layout, clustering, compaction | Gold facts, clustered on the keys they are joined by | planned |
| Dimensional model, materialized views, metric views | Gold: star schema, KPIs, claims ratio as metric view ([ADR 0006](adr/0006-gold.md)). The [dimensions](../src/gold/dimensions.py) and [facts](../src/gold/facts.py) exist: SCD2, hash keys, informational primary and foreign keys, unknown member. [Metric view](../src/gold/metric_views/mv_claims_ratio.yml) on the facts, and a [KPI table](../src/gold/kpis.py) with only sums | covered |
