# Exam coverage

Where this project covers the objectives of the [Databricks Certified Data Engineer Professional exam guide](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf) (9 October 2026). "Exam §5" in a code comment means section 5 of that guide.

| Status | Meaning |
|---|---|
| covered | Built and explained in the code |
| partly | A part is built. "To do" names the rest |
| planned | Fits the insurance case, not built yet |
| exercise | Does not fit the case: a small separate exercise under `exercises/`, not built yet |
| not possible | Not supported on [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations): study the docs |

**How to read a row:** file → function, table or flow. "Proven by" names the data test in `tests/data/`. *(unit)* is a test that runs without Databricks, and – means that no test covers it. *(check)* = we have not confirmed that it works on Free Edition.

## Where we stand (2026-12-29)

All 45 objectives of the guide have a row below. Check two weeks before the exam that the guide is still the current version on the [certification page](https://www.databricks.com/learn/certification/data-engineer-professional).

| Section | Weight | Covered | Partly | Planned | Exercise | Not possible |
|---|---|---|---|---|---|---|
| §1 | 23% | 7 | 1 | 0 | 4 | 0 |
| §2 | 12% | 1 | 1 | 2 | 0 | 1 |
| §3 | 12% | 3 | 0 | 1 | 0 | 0 |
| §4 | 10% | 5 | 0 | 0 | 0 | 0 |
| §5 | 15% | 6 | 0 | 0 | 0 | 0 |
| §6 | 8% | 2 | 3 | 0 | 0 | 0 |
| §7 | 5% | 2 | 0 | 0 | 0 | 0 |
| §8 | 10% | 2 | 1 | 0 | 1 | 0 |
| §9 | 5% | 2 | 0 | 0 | 0 | 0 |
| **Total** | 100% | **30** | **6** | **3** | **5** | **1** |

## Order of work

Every open objective that Free Edition can run belongs to one package. We build them in this order.

| Package | Objectives | Count | Waits for |
|---|---|---|---|
| 1. Daily job and monitoring | Done | 0 | - |
| 2. Cost and performance, on dev data | Done | 0 | - |
| 3. Governance | The rest of §6: tokenization, Data Classification, erasure | 3 | The erasure job waits for the VACUUM check |
| 4. Prod deploy | §8 CI/CD and Git folders | 1 | The VACUUM check, from 2027-01-02 |
| 5. Silver and gold extras | §1 test functions; §3 AI functions | 2 | - |
| 6. Sharing and federation | §2 OpenSharing, federation | 2 | - |
| 7. Other exercises | §1 libraries, UDFs, Structured Streaming (2); §2 formats; §8 Spark UI | 6 | - |

### To do inside the exercises

Details the guide asks for that a row below does not show yet. They do not change a status. Wrong answers to recognise: [common traps](../exercises/common-traps.md).

| Exercise | To do | Objective | DBUs, estimate |
|---|---|---|---|
| `exercises/streaming-state` | Stream joins, deduplication, `transformWithState`, `MERGE` in `foreachBatch` | §1 Structured Streaming | 1 |
| `exercises/dependencies` | Build a wheel; why a job can keep running old code (`dynamic_version`) | §1 libraries | 0.5 |
| `exercises/job-triggers` | Task values; file arrival and table update triggers *(check)* | §1 Lakeflow Jobs | 0.5 |
| `exercises/variant` | `parse_json`, `variant_get`, `try_variant_get` | §3 VARIANT | 0.3 |
| `exercises/diagnostics` | Join strategies, skew and spill with `EXPLAIN` and the query profile | §5 query profile, §8 | 0.7 |
| `exercises/change-feed` | Automatic change data feed *(check: needs runtime 19)* | §5 Change Data Feed | 1 |
| [Study notes](../exercises/study-notes.md) | Pipeline unit tests (Beta); Kafka options; query or catalog federation; packaged clean rooms | §1 tests, §2 | 0 |

## §1 Developing code with Python and SQL (23%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Project structure for bundles | [databricks.yml](../databricks.yml), [pipelines.yml](../resources/pipelines.yml) → `libraries` | [test_common](../tests/test_common.py) → `test_every_layer_is_in_one_pipeline` *(unit)* | covered |
| Library conflicts and failed installs: PyPI, local wheels, source archives | To do: `exercises/dependencies` | – | exercise |
| UDFs: Python, pandas, SQL, Unity Catalog | To do: `exercises/udfs` | – | exercise |
| Streaming with Lakeflow Pipelines and Auto Loader | [raw_events.py](../src/bronze/transformations/raw_events.py) → `json_flow`, `create_csv_flow` | [test_bronze_counts](../tests/data/test_bronze_counts.py) → `test_bronze_has_every_row_of_every_landing_file` | covered |
| Lakeflow Jobs through UI, API and CLI | [monitoring.yml](../resources/monitoring.yml) → `load_and_check`; [jobs-ui.md](../exercises/jobs-ui.md) | Exercise done 2026-12-28 | covered |
| Streaming table or materialized view | [gate.py](../src/quality/transformations/gate.py) → `checked_events` (streaming), `snapshot_days` (materialized view) | [test_quality_gate](../tests/data/test_quality_gate.py) → `test_gate_checks_every_bronze_row_once` | covered |
| AUTO CDC, SCD type 1 and 2 | [entity_tables.py](../src/silver/transformations/entity_tables.py) → `create_cdc_tables`, `create_event_table` (duplicates); [snapshot_tables.sql](../src/silver/transformations/snapshot_tables.sql) → `life_*_flow` | [test_silver_tables](../tests/data/test_silver_tables.py) → `test_history_equals_the_clean_changes`, `test_events_equal_the_clean_events` | covered |
| Structured Streaming or declarative pipelines | To do: `exercises/streaming-state` | – | exercise |
| If/Else and For Each in jobs | [monitoring.yml](../resources/monitoring.yml) → `check_entities`, `all_days_loaded` | [test_jobs](../tests/test_jobs.py) → `test_the_pipelines_run_one_after_the_other`, `test_job_checks_every_entity`, `test_claims_ratio_waits_for_complete_data` *(unit)* | covered |
| Compute, environments, performance mode, retries | [monitoring.yml](../resources/monitoring.yml) → `performance_target`, `environments`, `max_retries`. Study: high memory, [only for notebook tasks](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs) | [test_jobs](../tests/test_jobs.py) → `test_only_the_loads_are_retried` *(unit)* | covered |
| Tests with `assertDataFrameEqual`, `assertSchemaEqual`, `transform` | Unit and data [tests](../tests/) in plain pytest. To do: these functions, on gold | – | partly |
| Watermarks, output modes, `foreachBatch`, checkpoints | To do: `exercises/streaming-state` | – | exercise |

## §2 Data ingestion and acquisition (12%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| File formats and message buses | [raw_events.py](../src/bronze/transformations/raw_events.py) → `json_flow`, `create_csv_flow`. Iceberg: [iceberg.md](../exercises/table-layout/iceberg.md). To do: `exercises/file-formats` (Parquet, binary). Study: message buses *(check)* | [test_bronze_faults](../tests/data/test_bronze_faults.py) → `test_bronze_has_exactly_the_injected_faults` | partly |
| Incremental CDC into Delta or Iceberg | [entity_tables.py](../src/silver/transformations/entity_tables.py) → `create_cdc_tables` | [test_silver_tables](../tests/data/test_silver_tables.py) → `test_current_rows_equal_the_clean_state` | covered |
| Database CDC with Lakeflow Connect | Needs classic compute: [study note](../exercises/study-notes.md) | – | not possible |
| OpenSharing (D2D and Databricks-to-Open) and Clean Rooms | To do: share gold totals with a reinsurer *(check: sharing outside the account is off)*. Clean Rooms: [study note](../exercises/study-notes.md) | – | planned |
| Lakehouse Federation, with its permissions and credentials | To do: a connection to the legacy Postgres database, in the migration phase *(check)* | – | planned |

## §3 Data manipulation (12%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Window functions, joins, aggregations | [rules.py](../src/quality/rules.py) → `snapshot_days_sql` (`lag`); [entity_tables.py](../src/silver/transformations/entity_tables.py) → `not_erased` (broadcast anti join); [dimensions.py](../src/gold/dimensions.py) → `history_dimension` (`QUALIFY`); [facts.py](../src/gold/facts.py) → `earned_fact` | [test_gold_dimensions](../tests/data/test_gold_dimensions.py) → `test_history_rules_on_prepared_rows`; [test_gold_facts](../tests/data/test_gold_facts.py) → `test_facts_equal_silver` | covered |
| VARIANT | [events.py](../src/bronze/events.py) → `from_csv_rows` (write); [tables.py](../src/silver/tables.py) → `SilverColumn.sql` (read). Study: `parse_json`, `variant_get` | [test_silver_tables](../tests/data/test_silver_tables.py) → `test_conversion_failures_are_recognised` | covered |
| AI functions, `ai_query` | To do: classify a claim description in silver ([tested by hand](backlog.md#agreed-for-the-exam-objectives)) | – | planned |
| Expectations: quarantine, drop, fail | [gate.py](../src/quality/transformations/gate.py) → `checked_events` (`expect_all`), `create_quarantine_table`. Why not drop or fail: [ADR 0004](adr/0004-quarantine-and-snapshots.md) | [test_quality_gate](../tests/data/test_quality_gate.py) → `test_quarantine_has_exactly_the_injected_faults` | covered |

## §4 Monitoring and alerting (10%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| System tables: billing, compute, access, lakeflow | [monitoring.sql](../src/explorations/monitoring.sql) → queries 1 to 3 and 5 to 10. Not on Free Edition: `billing.list_prices`, `access.table_lineage`; `compute.clusters` is empty | – | covered |
| REST API, CLI and SDK for monitoring | [report_runs.py](../scripts/report_runs.py) → `job_runs`, `pipeline_updates` | [test_jobs](../tests/test_jobs.py) → `test_report_names_failed_tasks` *(unit)* | covered |
| Pipeline event log | [monitoring.sql](../src/explorations/monitoring.sql) → query 4; [debug_pipeline.sql](../src/explorations/debug_pipeline.sql) → queries 1 and 2 | [test_quality_gate](../tests/data/test_quality_gate.py) → `test_event_log_has_no_personal_data` | covered |
| Alerts: data quality, business metrics, cost, queries, security, job branching | [monitoring.yml](../resources/monitoring.yml) → `waiting_snapshots`, `claims_ratio`, `daily_dbus`, `query_health`, `security_changes` (audit log). Study: quality of AI agents | [test_jobs](../tests/test_jobs.py) → `test_claims_ratio_waits_for_complete_data`, `test_query_alert_sends_counts_only`, `test_security_alert_misses_no_events` *(unit)* | covered |
| Jobs UI and Jobs API | [jobs-ui.md](../exercises/jobs-ui.md); [report_runs.py](../scripts/report_runs.py) → `job_runs` | Exercise done 2026-12-28 | covered |

## §5 Cost and performance optimization (15%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Managed tables, Predictive Optimization, Liquid Clustering | [raw_events.py](../src/bronze/transformations/raw_events.py), [gate.py](../src/quality/transformations/gate.py) → `cluster_by`; [run_exercise.py](../exercises/table-layout/run_exercise.py) → `compare_layouts`; [monitoring.sql](../src/explorations/monitoring.sql) → query 8 | [Results](../exercises/table-layout/README.md#results-2026-12-28) | covered |
| Deletion vectors, Liquid Clustering, `CLUSTER BY AUTO` | [run_exercise.py](../exercises/table-layout/run_exercise.py) → `LAYOUTS`, `compare_deletes` | [Results](../exercises/table-layout/README.md#results-2026-12-28) | covered |
| Caching | [run_exercise.py](../exercises/table-layout/run_exercise.py) → `compare_caches` | [Results](../exercises/table-layout/README.md#results-2026-12-28) | covered |
| Change Data Feed | [claim_status.py](../src/silver/transformations/claim_status.py) → `create_status_flow` (`readChangeFeed`); deleted rows in the feed: [ADR 0003](adr/0003-right-to-erasure.md), section 8 | [test_claim_status_gold](../tests/data/test_claim_status_gold.py) → `test_feed_equals_the_claims_history` | covered |
| Query profile | [run_exercise.py](../exercises/table-layout/run_exercise.py) → `metrics` (the same numbers through the API); [two profiles in the UI](../exercises/table-layout/README.md#do-it-yourself-the-query-profile) | Exercise done 2026-12-28 | covered |
| Liquid Clustering or partitioning and ZORDER | [Which layout to choose](../exercises/table-layout/README.md#which-layout-to-choose); [run_exercise.py](../exercises/table-layout/run_exercise.py) → `LAYOUTS` | [Results](../exercises/table-layout/README.md#results-2026-12-28) | covered |

## §6 Data security and compliance (8%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Least privilege, on data and workspace resources | [ADR 0007](adr/0007-ci-cd.md): rights of `ci-validate` and the warehouse, set by hand. Data: [unity_catalog.yml](../resources/unity_catalog.yml) → `grants`, to a group per role; per table in silver: [grants.py](../src/governance/grants.py) → `silver_readers_of`; [setup_access.py](../scripts/setup_access.py) → `create_groups` | [test_governance_tables](../tests/data/test_governance_tables.py) → `test_only_our_groups_have_rights` | covered |
| ABAC with governed tags | Tags: [setup_access.py](../scripts/setup_access.py) → `create_tags`. Masks and row filters: [policies.py](../src/governance/policies.py) → `policies`, `function_statements`. Daily check of gold: [check_gold_access.py](../src/governance/check_gold_access.py) → `tag_problems`, `filter_problems` ([ADR 0009](adr/0009-access-and-masking.md)) | [test_jobs](../tests/test_jobs.py) → `test_a_table_without_its_tags_is_a_problem` *(unit)*; [test_governance_tables](../tests/data/test_governance_tables.py) → `test_policies_equal_the_code`; with a second identity: [run_experiment.py](../experiments/governance/run_experiment.py) → `run_tests`; after a move and a full refresh: [run_experiment.py](../experiments/pipeline_split/run_experiment.py) → `check_access` | covered |
| Anonymization and pseudonymization: hashing, tokenization, suppression, generalization | [tables.py](../src/silver/tables.py) → `erasure_hash` (hashing); [gold.yml](../config/gold.yml) → no names or contact details (suppression), `birth_year` (generalization); [policies.py](../src/governance/policies.py) → `mask_text`, `mask_date`; class `indirect` for pseudonyms. To do: tokenization | [test_gold](../tests/test_gold.py) → `test_no_direct_personal_data` *(unit)* | partly |
| PII detection and masking, batch and streaming | [classification.py](../src/governance/classification.py) → `problems`: fails on a column without a class; masks on streaming tables: `mask_pii`. To do: Data Classification *(check)* | [test_governance_tables](../tests/data/test_governance_tables.py) → `test_every_real_column_is_classified` | partly |
| Purging, retention and right to erasure | [entity_tables.py](../src/silver/transformations/entity_tables.py) → `not_erased`; [dimensions.py](../src/gold/dimensions.py) → `erased_sql`; [setup_erasure.py](../scripts/setup_erasure.py) → `create_log`. To do: the erasure job ([ADR 0003](adr/0003-right-to-erasure.md)) | [test_gold_facts](../tests/data/test_gold_facts.py) → `test_no_erased_person_in_any_gold_table` | partly |

## §7 Data governance (5%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Tags and comments | [unity_catalog.yml](../resources/unity_catalog.yml) → `comment` per schema and volume. Tags: [governance.yml](../config/governance.yml), [classification.py](../src/governance/classification.py) → `tag_statements` | [test_governance_tables](../tests/data/test_governance_tables.py) → `test_tags_equal_the_classes` | covered |
| Permission inheritance | [unity_catalog.yml](../resources/unity_catalog.yml) → `grants` on a schema, inherited by its tables. Where that is too much: [grants.py](../src/governance/grants.py) → `grant_statements` | [test_governance_tables](../tests/data/test_governance_tables.py) → `test_only_our_groups_have_rights` | covered |

## §8 Debugging and deploying (10%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Spark UI, logs, system tables, query profile | To do: `exercises/diagnostics`. Spark UI and cluster logs need classic compute | – | exercise |
| Job repair and parameter overrides | [monitoring.yml](../resources/monitoring.yml) → `parameters`; [jobs-ui.md](../exercises/jobs-ui.md), step 2 | [ADR 0008](adr/0008-daily-job.md#proof), by hand | covered |
| Declarative Automation Bundles | [databricks.yml](../databricks.yml) → `targets`; [resources](../resources/) | [validate.yml](../.github/workflows/validate.yml), on each pull request | covered |
| CI/CD with Git folders | [checks.yml](../.github/workflows/checks.yml), [validate.yml](../.github/workflows/validate.yml) ([ADR 0007](adr/0007-ci-cd.md)). To do: deploy from GitHub Actions; try a Git folder | [test_workflows](../tests/test_workflows.py) → `test_forks_never_reach_secrets` *(unit)* | partly |

## §9 Data modeling (5%)

| Objective | Implemented in | Proven by | Status |
|---|---|---|---|
| Table layout, clustering, compaction, for Delta and Iceberg | [run_exercise.py](../exercises/table-layout/run_exercise.py) → `build`, `compare_layouts` (Delta); [run_iceberg.py](../exercises/table-layout/run_iceberg.py) → `TABLES`, `compare_deletes`, `enable_iceberg_reads`; [which format](../exercises/table-layout/iceberg.md#which-format-to-choose) | [Results](../exercises/table-layout/iceberg.md#results-2026-12-28) | covered |
| Dimensional model, materialized views, metric views | [dimensions.py](../src/gold/transformations/dimensions.py) → `create_dimension`; [facts.py](../src/gold/transformations/facts.py) → `create_fact`; [kpis.py](../src/gold/transformations/kpis.py) → `claims_ratio_sums`; [mv_claims_ratio.yml](../src/gold/metric_views/mv_claims_ratio.yml) | [test_gold_facts](../tests/data/test_gold_facts.py) → `test_foreign_keys_exist`; [test_gold_dimensions](../tests/data/test_gold_dimensions.py) → `test_periods_do_not_overlap`; [test_kpis_gold](../tests/data/test_kpis_gold.py) → `test_metric_view_equals_kpi_table` | covered |
