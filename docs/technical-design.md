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
    days --> alert["Alert email"]
    gate -->|"good rows, AUTO CDC"| silver["Silver<br/>current + history,<br/>claim_events"]
    days -.->|"wait at a refused day"| silver
    silver --> dims["Gold<br/>dimensions"]
    gate -->|"erasure requests"| dims
    dims -.-> gold["Gold<br/>facts, KPIs"]
    silver -.-> gold
    gold -.-> dash["Dashboard"]

    subgraph governance ["Governance: erasure"]
        log["erasure_log<br/>(keyed hashes)"]
        job["Erasure job"]
    end
    bronze -.->|"erasure requests"| job
    job -.-> log
    log -->|"leave out erased people"| silver
    job -.->|"delete in every layer"| landing

    classDef planned stroke-dasharray: 5 5
    class gold,dash,job planned
```

## Catalogs, schemas and main tables

One catalog per environment, `insurance_dev` and `insurance_prod`, with the same schemas ([ADR 0001](adr/0001-naming-convention.md)).

| Schema | Main objects | Status |
|---|---|---|
| `landing` | Volume `files`: `<entity>/<domain>/ingest_date=<day>/` | Dev |
| `bronze` | `raw_events`: every row, payload as `VARIANT` ([ADR 0002](adr/0002-multiplex-bronze.md)) | Dev |
| `bronze` | `checked_events`: the same rows with the rules they broke; `snapshot_days`: accepted or refused days ([ADR 0004](adr/0004-quarantine-and-snapshots.md)) | Dev |
| `quarantine` | `<entity>_<domain>`, and `unknown_source` for unexpected folders | Dev |
| `governance` | `erasure_log`: who must stay erased, no access for users ([ADR 0003](adr/0003-right-to-erasure.md)) | Dev, empty |
| `silver` | `<entity>_<domain>`, `<entity>_<domain>_history`, `claim_events` ([ADR 0005](adr/0005-silver.md)) | Dev |
| `silver` | `conversion_failures`: checked and failed values per table, column and day | Dev |
| `gold` | `dim_date`, `dim_entity`, `dim_product`, `dim_customer`, `dim_policy` ([ADR 0006](adr/0006-gold.md)). No row filters yet: do not grant access | Dev |
| `gold` | `fact_*`, `kpi_*`, `mv_*`, and row filters per entity | Planned |

## Pipeline and job

| Object | What it does |
|---|---|
| Pipeline `insurance_lakehouse` | One serverless, triggered pipeline for all layers |
| Job `load_and_check` | 1. `load` runs the pipeline. 2. `check_waiting_snapshots` runs the alert, also when the load failed |
| Alert `waiting_snapshots` | Sends an email when a snapshot day was refused |

- **Start a load with the job, not the pipeline:** only the job runs the alert.
- **No schedule yet:** the job is started by hand.
- **Do not rename flows:** a renamed flow reads all files again.

### Code layout

| Place | Holds |
|---|---|
| `src/<layer>/pipeline/` | Tables and flows. The pipeline loads only these files, and nothing imports them |
| `src/<layer>/*.py` | Functions of that layer, with unit tests that need no Databricks |
| `src/common/domains.py` | The list of source tables, the only module that layers share |

### Driven by config

| File in `config/` | Decides |
|---|---|
| `domains.yml` | Source tables, feed types and keys. Creates the CSV flows and quarantine tables |
| `quality_rules.yml` | Quality rules, snapshot limits, days accepted by hand |
| `code_mappings.yml` | Source codes and their standard meaning |
| `silver.yml` | Silver columns, types and history, which tables are built (`enabled`), and the event feeds |
| `gold.yml` | Calendar, names of entities and products, columns of the dimensions. **`assumed_payment_frequency` is an assumption**, not source data |
| `generator.yml`, `sources.yml`, `faults.yml` | The synthetic data and its injected faults |

## Deployment

| | Dev | Prod |
|---|---|---|
| Catalog | `insurance_dev` | `insurance_prod` |
| Status | Deployed | Validated, never deployed |
| Protection | Can be removed and rebuilt | Schemas and volume cannot be destroyed by the bundle |
| Deployed by | Hand | GitHub Actions *(planned)* |

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run load_and_check -t dev
```

- **After a change in `silver.yml` or `gap_days`:** run `python scripts/generate_snapshot_sql.py` and commit the SQL. A unit test fails if you forget.
- **After a change in `quality_rules.yml`:** old rows keep their old result until `checked_events` is fully refreshed. Always do that **together with all quarantine tables**, in one update:

  ```bash
  python scripts/recheck_quality.py --target dev
  ```

  Quarantine reads `checked_events` as a stream with `skipChangeCommits`. Without its own full refresh it does not fail, but silently gets every rejected row twice. Silver reads the same rows again too, but AUTO CDC recognises them.
- **By hand, once per environment:** create the catalog, then run `python scripts/setup_erasure.py --target dev`.
- **Tests:** `pytest` runs without Databricks. `pytest -m data --target dev` checks the deployed tables and needs the generator's manifest.
- **CI/CD** *(planned)*: tests and validation on each pull request, deployment on merge.

## Free Edition constraints

| Constraint | What it means here |
|---|---|
| Serverless only, with a daily quota | Small data set, triggered runs |
| One active pipeline per type | All layers in one pipeline ([ADR 0002](adr/0002-multiplex-bronze.md)) |
| One workspace | Dev and prod are separated by catalog only ([ADR 0001](adr/0001-naming-convention.md)) |
| Default storage only | No external locations; old file versions in storage cannot be checked ([ADR 0003](adr/0003-right-to-erasure.md)) |
