# ADR 0001: Naming convention for Unity Catalog objects

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

The lakehouse serves three legal entities (Life, Syariah, General) that must stay separate and auditable but roll up into one consolidated view. The same code is deployed to dev and prod.

Databricks Free Edition provides one workspace and one metastore, so dev and prod cannot be separated by workspace. Unity Catalog names have three levels (`catalog.schema.object`), which means environment, layer, entity and domain have to share those three levels.

## Options

| | Catalog | Schema | Table | Assessment |
|---|---|---|---|---|
| A | environment | layer | entity + domain | Same code in each environment; access granted per layer |
| B | environment + layer | entity | domain | Clear entity boundary, but many catalogs, and conformed gold tables have no natural entity |
| C | one catalog | environment + layer | entity + domain | Fewest objects, but one wrong grant or variable exposes prod |

## Decision

Option A.

| Object | Pattern | Example |
|---|---|---|
| Catalog | `insurance_<env>` | `insurance_dev`, `insurance_prod` |
| Schema | `<layer>` | `landing`, `bronze`, `silver`, `quarantine`, `gold` |
| Schema for restricted control tables | `governance` | `governance.erasure_log` (ADR 0003) |
| Landing volume | `landing.files` | `/Volumes/insurance_dev/landing/files` |
| Landing path | `<entity>/<domain>/ingest_date=<yyyy-mm-dd>/` | `life/customers/ingest_date=2026-01-15/` |
| Bronze table | `raw_events` (one multiplex table) | `bronze.raw_events` |
| Bronze after the quality gate | `checked_events`, `snapshot_days` | `bronze.checked_events` (ADR 0004) |
| Silver, current state (SCD1) | `<entity>_<domain>` | `silver.life_customers` |
| Silver, history (SCD2) | `<entity>_<domain>_history` | `silver.life_customers_history` |
| Silver reference data | `ref_<subject>` | `silver.ref_code_mappings` |
| Quarantine | `<entity>_<domain>` | `quarantine.life_customers` |
| Gold dimension or fact | `dim_<noun>`, `fact_<noun>` | `gold.dim_customer`, `gold.fact_claims` |
| Gold KPI materialized view | `kpi_<measure>` | `gold.kpi_claims_ratio` |
| Gold metric view | `mv_<subject>` | `gold.mv_claims` |

Gold tables are **consolidated across entities**, not split per entity. There is one `gold.dim_customer` and one `gold.fact_claims`, each with an `entity` column, and row filters on that column limit what each entity's users can see. Shared dimensions such as `dim_date` have no `entity` column.

Rules:

- Names are lowercase `snake_case`. Entity codes are `life`, `syariah` and `general`.
- Silver domains are plural (`customers`); dimensions are singular (`dim_customer`).
- Source business keys are only unique within an entity, so gold identifies a row by `entity` plus the business key.
- Source business keys end in `_id`, gold surrogate keys in `_key`.
- Technical columns added by the platform start with an underscore, for example `_ingested_at`.
- Table names never contain the environment. Code reads catalog, schemas and volume from bundle variables.

## Consequences

- Promoting to prod changes the catalog variable and nothing else.
- Privileges are inherited from catalog to schema to table, so access can be granted per layer. Quarantine has its own schema because rejected rows can contain unmasked personal data.
- **Entity separation is not enforced by the schema.** In silver it relies on per-table grants. In gold it relies on row filters, so a gold table without its filter exposes every entity's rows; tests must check that the filters are in place. Option B would have given a stronger boundary.
- **Dev and prod share a workspace**, so they are separated by catalog privileges only. With an account that allows it, prod would get its own workspace and a workspace-bound catalog.
- Bundle development mode normally prefixes schema names with the developer's name. That is switched off because dev already has its own catalog. With several developers, it should be switched back on.
- The two catalogs are created once, outside the bundle, so that `bundle destroy` cannot drop them. Schemas and the landing volume are managed by the bundle.

## The limit of 500 tables

Added on 2026-12-28. Dev and prod share one metastore, and Free Edition allows **500 tables in it**, and 100 per schema. The [docs](https://docs.databricks.com/aws/en/resources/limits) name much higher limits; ours come from the quota API, and cannot be raised.

**What counts.** The docs do not say. This model fits all four counts we have: 445, 449, 451 and 466. We predicted 451 beforehand, and 466 is 451 plus the 15 tables of a test that had just been dropped:

| Counts | On 2026-12-28 |
|---|---|
| Our own objects that exist: tables, views, metric views, and the internal tables of the pipelines | 138 |
| Everything in a schema that was dropped less than a day ago, mostly test schemas | 328 |
| **Total** | **466** |

- **Not counted:** `information_schema`, `system`, `samples`, and tables dropped one by one, even while `UNDROP` still works.
- **A dropped schema stops counting after a while.** Schemas dropped 2 hours earlier still counted, schemas dropped 19 hours earlier did not: on 2026-12-29 at 14:20 UTC the count was back at 138, exactly the objects that exist. We have not measured the exact moment.
- **Every streaming table and materialized view counts twice.** What you see has no files of its own: it points to a hidden Delta table `__materialization_mat_...` that holds the data. So the data is there once, but Unity Catalog has two objects. Silver has one `MANAGED` table more than streaming tables, because `conversion_failures` is a materialized view.

**What prod adds:** 122 objects, so 260 for dev and prod together. That fits, but not on a day with many tests: on 2026-12-28 it would have been 588.

**Rules:**

- **Check the count before a prod deploy** or a test with its own schema: `databricks resource-quotas get-quota metastore <metastore ID> table-quota`. It is refreshed at most every 30 minutes, and only after something was created.
- **Every test in a temporary schema prints the table count** before and after, and cleans up.
- **Stop before 480** (2026-12-29): do not start a test when the count plus its own tables would pass that.

## References

- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Default storage](https://docs.databricks.com/aws/en/storage/default-storage)
- [Bundle deployment modes](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes)
