# Insurance Lakehouse PoC — project context for Claude

## Purpose
A portfolio project: an insurance lakehouse on Databricks Free Edition, built to learn the platform and to show how the parts fit together.

Personal context is in `CLAUDE.local.md`, which is not in Git.

**How to work with me**
- I want to *learn*, not just receive code. Before writing a component, briefly explain the design and the Databricks concept behind it (see `CLAUDE.local.md` for the learning goal). Keep explanations short.
- Propose a plan first and wait for my OK before creating or changing many files.
- Work in small steps: one component at a time, each runnable and committed separately.
- **Whenever code is added, moved, renamed or removed, update `docs/technical-design.md` and `docs/exam-coverage.md` in the same change.** In the exam coverage: the status, the counts, the link to the file with its function, table or flow, and the test that proves it. Keep both short: one line per objective, and link to ADRs instead of repeating them.
- When there is a real design choice, write it up as a decision record in `docs/adr/` (context, options, choice, trade-off).
- If you're unsure about a current Databricks API or feature, say so and check the official Databricks docs instead of guessing. APIs change fast (e.g. DLT → Lakeflow Pipelines, `apply_changes` → AUTO CDC, Asset Bundles → Declarative Automation Bundles, Delta Sharing → OpenSharing). Use the current names.
- Before any Databricks work, load the matching databricks-* skill (pipelines, dabs, jobs, unity-catalog, etc.), and still check the current docs for exact behaviour.

## Platform constraints
- **Databricks Free Edition**: serverless only, no custom clusters, limited compute. Design everything to run on serverless. Flag any feature that Free Edition doesn't support.
- **At most 500 tables in the metastore** (ADR 0001). Every test in a temporary schema prints the table count before and after, and cleans up. Check the count before creating many tables.
- Develop locally in **VS Code** with the Databricks extension, Databricks CLI and Databricks Connect.
- Deploy **only** through Declarative Automation Bundles (`databricks bundle validate / deploy / run`).
- Code in a public GitHub repo; CI/CD with GitHub Actions.

## Scenario
A fictional Indonesian insurer with three legal entities, each with its own source systems:
- **Life**: life, health, unit-linked
- **Syariah**: own terms (contribution, not premium; participant, not policyholder), tabarru' fund flag
- **General**: motor, property, travel

Domains per entity: customers, policies, claims, payments. Leadership needs one consolidated view; each entity must stay separate and auditable.

## Architecture (8 layers)
1. **Sources**: a Python data generator simulating systems per entity
   - Full daily snapshot for one system (change detection is our job)
   - CDC feed with operation (I/U/D) and sequence timestamp for another
   - A small API-style JSON feed for claims events
   - Built-in messiness: updates over time, deletes, duplicates, nulls, invalid codes, invalid UTF-8, late/out-of-order records, schema drift (a new column, a type change), different code lists per entity, unknown event types
2. **Landing**: raw files in a Unity Catalog volume
3. **Bronze (multiplex)**: one raw event table with source, entity, event type, operation, ingest time, file name, and payload as **VARIANT**. Auto Loader with schema evolution and a rescued data column.
4. **Quality gate**: expectations that only count (never fail: that writes the row to the event log, ADR 0003), quarantine tables with the reason recorded
5. **Silver**: fan-out per domain and entity from the multiplex table, typed columns extracted from VARIANT, code mapping to one standard, dedup, **AUTO CDC** into SCD1 and SCD2 (handles out-of-order changes)
6. **Gold**: star schema with conformed dimensions (dim_customer SCD2, dim_policy, dim_product, dim_entity, dim_date) and facts (fact_claims, fact_premium, fact_premium_earned); surrogate keys, an unknown member (-1), informational PK/FK constraints; KPI **materialized views** and **metric views** (claims ratio, premium per entity, claim handling time)
7. **Consumption**: dashboard, a Delta sink for an external consumer, Iceberg-readable gold (UniForm; not possible on Free Edition, see `docs/backlog.md`)
8. **Across all layers**: Unity Catalog tags, column masks on PII, row filters per entity, lineage, right-to-erasure flow, monitoring, cost views from system tables

Streaming vs batch: bronze and silver CDC are streaming tables (triggered), the claims feed is loaded with every run, gold KPIs are materialized views, reference data is batch, and the dashboard refreshes daily via a scheduled job.

## Engineering principles
- **Metadata-driven**: adding a domain or entity is a config change, not new code. Tables are generated in a loop from config.
- **Nothing hard-coded**: catalog, schema and volume paths come from bundle variables per target (dev/prod = separate catalogs). No secrets in code; use a secret scope / GitHub secrets.
- Config files: `config/domains.yml`, `config/quality_rules.yml`, `config/code_mappings.yml`, `config/silver.yml`, `config/gold.yml`, `config/governance.yml`
- Python: virtual environment, `ruff`, `pytest`, pre-commit hooks, type hints, small pure functions in `src/<layer>/` and `src/common/`, so they can be unit-tested locally.
- Data tests: one current row per key in SCD2, no overlapping validity dates, no orphan facts, totals reconcile with source.
- Idempotent reruns and backfills.

## Code comments: written for learning
This code is meant to be learned from. Every code file you create or change must explain itself:
- Start each file with a docstring that explains what the file does, where it sits in the medallion flow (landing → bronze → silver → gold), and the steps it takes, in order. Refer to the relevant ADR.
- Before every block (table, flow, function, query), add a comment explaining what it does and why it is done this way.
- Explain every Spark, Auto Loader, pipeline, Delta and bundle option: what it does, why we set it, and what would happen without it.
- Point out gotchas and non-obvious behaviour, such as checkpoints being tied to flow names, or Python closures in loops.
- Where a concept is on the exam, add a short note with the section of the exam guide, for example "Exam §5: Change Data Feed". The sections are in `docs/exam-coverage.md`.
- Explain Databricks and Spark concepts, not basic Python syntax. Keep comments accurate: if you are unsure, check the docs or mark it as unverified.
- When you change code, update its comments in the same change.
- This applies to Python, SQL, YAML (bundle, pipeline and config files) and tests: for tests, explain what each test proves.

## Repo structure
```
insurance-lakehouse/
├── databricks.yml          # bundle: variables + dev/prod targets
├── resources/              # pipelines.yml, monitoring.yml, views.yml, unity_catalog.yml
├── src/
│   ├── common/             # domains.py: the only module that all layers share
│   ├── bronze/  quality/  silver/  gold/
│   │   ├── *.py            # helper modules of the layer: importable, unit-tested
│   │   └── transformations/  # tables and flows, the only files the pipeline loads
│   ├── governance/         # class, tags, masks and row filters (config/governance.yml)
│   └── explorations/       # queries to run by hand, never part of the pipeline
├── config/                 # domains, quality rules, code mappings, silver, gold, governance, generator
├── generator/              # synthetic source data
├── scripts/                # run by hand: access and erasure setup, recheck of the gate, generated SQL
├── experiments/            # separate bundles that test one question for an ADR
├── exercises/              # exam topics that do not fit the case
├── tests/                  # unit and data tests
├── docs/                   # functional and technical design, exam coverage, backlog, adr/
└── .github/workflows/      # CI/CD
```

## Roadmap
- **Phase 1, core pipeline (done):** naming conventions and catalog setup → data generator → multiplex bronze → expectations and quarantine → silver fan-out and AUTO CDC SCD2 → gold star schema and KPI materialized views
- **Phase 2, production readiness (busy: the prod deploy is open):** bundles with dev/prod, GitHub Actions (tests and validate on PR, prod deploy started by hand: ADR 0007), unit and data tests, Lakeflow Jobs
- **Phase 3, governance:** tags, masks, row filters, right to erasure, lineage
- **Phase 4, performance and interop:** liquid clustering with before/after profiles, cost views, Delta sink, UniForm/Iceberg
- **Phase 4b, migration scenario:** a legacy star schema (Postgres or exported files) with SCD2 history → initial load and key mapping → reconciliation → metric views → PK/FK and unknown members
- **Phase 5, showcase:** dashboard, README, architecture diagram, ADRs

Optional module (not yet decided): Data Vault in silver (hubs/links/satellites) with the star schema in gold.
