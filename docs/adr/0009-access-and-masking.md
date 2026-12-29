# ADR 0009: access, column masks and row filters

- **Status:** Accepted. Tested on 2026-12-28 with a small copy of our pipeline. In dev, the tags, grants, masks, row filters and the security alert are built. Decision 8 was added on 2026-12-29
- **Date:** 2026-12-28

## Context

Nobody but the owner has access to the data now, because every reader of gold would see all entities ([ADR 0006](0006-gold.md)). Before we give access, three things must hold:

- An employee of one entity sees only that entity.
- Personal data is masked in silver. So is the loss code of Life and Syariah, because it is a diagnosis.
- The pipeline keeps working, and never stores a masked value.

The [docs](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements) leave some of this open: the older change data feed that we use, and views. So we tested first.

## Options

| | Approach | Assessment |
|---|---|---|
| A | Views on top, without rights on the tables | Every table needs a second object, and a new column is easily forgotten |
| B | A mask or filter on each table, in the pipeline code | Repeated per table. The function itself must know who is exempt |
| **C** | **Policies on a schema that follow governed tags (ABAC)** | One rule for all tables, also new ones. Has a clause for who is exempt. Depends on correct tags |

## Decision

1. **Option C**, with the policies on the schemas `silver` and `gold`. Bronze, quarantine and governance get no policy, because no reader gets rights there.
2. **The identity that runs the pipeline is exempt** from every policy (`EXCEPT`): in dev that is the developer, in prod the service principal. It comes from a bundle variable.
3. **One row filter that asks for the group**, with `is_account_group_member()`, and not one policy per group. Someone in two groups would get two filters, and Databricks then refuses the query.
4. **The filter lets the entity `Unknown` through.** The unknown members (-1) have that value. Without them, a fact with an unknown customer would disappear from a join.
5. **The mask on the loss code looks at the entity of the row** in `silver.claim_events`. For General it is a cause of loss, and stays readable.
6. **Tags come from `config/governance.yml`, and a test compares them with the tables.** First the tags and the test, then the policies, and only then the members of the groups: a forgotten tag shows the data without any error.
7. **Rights per schema, to groups, and never on the whole catalog** (`USE CATALOG` alone gives no data). `SELECT` on a schema also counts for tables that are made later. Silver is the exception: decision 8.
8. **Silver tables per entity: rights per table, no row filter** (2026-12-29). Each entity group gets `SELECT` only on the tables of its own entity. The row filter is only for the shared tables.

### Why no row filter on the silver tables per entity

`life_customers` holds one entity, and has no column `entity`. With `SELECT` on the whole schema, an analyst of Life could read the masked rows of General.

| | Approach | Assessment |
|---|---|---|
| A | Add a column `entity` to all 24 tables, for the row filter | The same value in every row, only for the filter. A forgotten tag shows every row, without an error |
| **B** | **`SELECT` per table, to the group of the entity** | The boundary is the table itself. A forgotten grant gives an error and no data |

- **A filter is for rows of different owners in one table.** Here the whole table has one owner, so a grant says the same with less.
- **The trade-off:** the bundle can only give rights on a schema, so the job `deploy_views` gives these. A new table has no reader until that job has run.

## What is built

**Tags.** [governance.yml](../../config/governance.yml) gives every column of silver and gold a class, and the job `deploy_views` turns the classes into tags.

| Class | Meaning | A reader sees |
|---|---|---|
| `pii` | Identifies a person directly | `***` |
| `pii_date` | The same, as a date: `birth_date` | 1 January of that year |
| `sensitive` | Private: the loss code of Life and Syariah, a diagnosis | `***` |
| `sensitive_by_entity` | The same, in `claim_events` with all entities | `***`, except for General |
| `indirect` | Personal data that does not name the person | The value |
| `public` | Needs no attention by itself. No tag. Not "public to the world" | The value |

Every class except `public` is a value of the governed tag `data_class`. Every column `entity` has `row_scope = entity`, for the row filter.

- **Deny by default:** the check reads the columns from Databricks, not from our config. A column without a class stops the job before it tags anything, and fails the data test. So does a class for a column that is gone, and a gold table without `entity`.
- **A unit test does the same for `silver.yml`**, so most new columns already fail on the pull request.

**Why `indirect` exists.** These columns are still personal data under the GDPR, so calling them public was wrong:

- **Quasi-identifiers:** gender, city and birth year. Each fits many people, but together they can fit one.
- **Pseudonyms:** the IDs and keys of customers, policies, claims and payments. Whoever has the source system can find the person.

They are tagged but not masked: gold needs the first group for analysis, and without the second no table can be joined. The tag shows where they are, for a privacy review, an erasure or a later mask. A row with such an ID is personal data as a whole, also its `public` columns.

**Masks and row filters.** [policies.py](../../src/governance/policies.py) makes them, and the job `deploy_views` puts them in place after the tags.

| Schema | Policies |
|---|---|
| `silver` | One mask for each of the four masked classes, and the row filter |
| `gold` | The row filter. No column there needs a mask, and a unit test guards that |

- **One tag value per mask.** Two masks that match the same column are refused. That is why `claim_events.loss_code` has its own class.
- **The filter works on every table with the tag**, so in silver not only on `claim_events`, but also on `claim_status_versions` and `conversion_failures`.
- **The functions are in `governance`,** where readers have no rights. The policies work anyway (tested).
- **The silver tables per entity have masks, but no row filter:** decision 8.

**Grants.** Reading only, on two schemas. The groups still have no members.

| Group, after `insurance_<target>_` | `gold` | `silver`, with masks |
|---|---|---|
| `life`, `syariah`, `general` | All tables, only the rows of their entity | The 8 tables of their entity |
| `all_entities` | All tables, all rows | Nothing |
| `silver_readers` | Nothing | The 3 shared tables, only the rows of the entity of a second group |

- **[grants.py](../../src/governance/grants.py) derives the rights in silver** from `governance.yml`: a table with a column `entity` is shared, any other must start with the name of an entity. A table that fits neither stops the job.
- **The bundle holds the grants on schemas**, but not the groups, the governed tags and `USE CATALOG`: those belong to the account or to a catalog made by hand. [setup_access.py](../../scripts/setup_access.py) creates them, before the first deployment.

**Size check.** A lost exemption empties gold without an error in gold itself. So the daily job counts every gold table ([ADR 0008](0008-daily-job.md), decision 1).

**Security alert.** `security_changes` in [monitoring.yml](../../resources/monitoring.yml) sends an email when somebody changed the access rules yesterday: a grant or an owner, a policy or its function, a tag, or a member of a group.

- **It reads the audit log.** All these events arrive there, about an hour late (2026-12-29). They have `workspace_id` 0, so a filter on our own workspace would find nothing.
- **Nobody is left out**, also not the identity that deploys: it has the most rights. The price is an email on the day after every run of `deploy_views`, which makes the policies again.
- **Counts only.** The details hold email addresses: query 10 of [monitoring.sql](../../src/explorations/monitoring.sql) shows them.

## Proof

[experiments/governance](../../experiments/governance) has a history with AUTO CDC, a table that reads its change data feed, a table for all entities and a materialized view, in a schema of its own. The reader is the service principal `governance-test`: we are exempt ourselves, so we never see a mask.

| Question | Result |
|---|---|
| Does the pipeline still work, if it is exempt? | **Yes.** The change data feed works, and the materialized view stores real values |
| And if it is not exempt? | **No.** The update failed, and the materialized view was **empty** afterwards: the filter removed every row. With the final filter, only the row of `Unknown` was left, and `check_gold` counts one row as empty |
| Are new rows masked at once? | Yes |
| Do tags and policies survive a full refresh? | Yes |
| Does the filter work through a view or a metric view that we own? | **Yes.** The reader sees only their own entity |
| Can the reader get around it? | Not in the ways we tried. The feed gives `***` and only their own entity; time travel is refused; the internal `__materialization_...` tables are not readable, even with `SELECT` on the schema |
| Can we still delete and purge, for an erasure? | Yes. `VACUUM` is not tested |
| Someone in two groups, with one filter that asks for the group | Sees both entities |
| Someone in two groups, with a filter per group | Refused: `UC_ABAC_MULTIPLE_ROW_FILTERS` |

**What a forgotten tag does:**

| Missing tag | Reader sees |
|---|---|
| On the masked column | **The real value, no error** |
| On the column of the row filter | **All rows, no error** |
| On the second column of a mask (the entity) | An error, `UC_ABAC_UNMATCHED_USING_ALIAS`. The [docs](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/core-concepts) say the data comes back unmasked, so do not rely on the error |

- **A removed tag counts within seconds.** So whoever may change tags, can open the data. That needs `ASSIGN` on the tag and `APPLY TAG` on the table: do not give both to readers.
- **A new group can take minutes to count,** in our test up to about six. Until then the filter shows no rows, so it fails on the safe side.
- **All of this was repeated on 2026-12-28 with the final code** of `policies.py`, including the two-group, full-refresh and not-exempt tests: 33 of 33 checks as expected. The test had 15 tables, and the metastore count went from 451 to 466.

**On the real silver and gold**, with `governance-test` in the groups `life` and `silver_readers` for some minutes: 21 of 21 checks. The reader saw only Life in every fact, KPI and shared table, only masked values in silver, lost no facts in a join, and could not open bronze, quarantine or governance. The next load, with the policies in place, kept the same number of rows in every gold table.

**Rights per table and the security alert**, on 2026-12-29 on the real silver, without new tables: 9 of 9 checks.

| Case | Result |
|---|---|
| `governance-test` in `life` | Reads `life_customers`, masked. Refused: a table of General, one of Syariah, and two shared tables |
| Also in `silver_readers` | `claim_events` with only Life, after 5 minutes. Tables of General and Syariah are still refused |
| Security alert over 2026-12-28, the day we built the masks | `TRIGGERED`: 182 changes, of all four kinds. Changes in test schemas are not counted |

## Consequences

- **In dev, the developer never sees a mask.** Every test of a mask needs the second identity.
- **Readers cannot use time travel** on tables with a mask.
- **An exempt identity sees everything**, so in prod nobody should log in as the service principal of the pipeline.
- **Whoever changes the owner of the pipeline must first change the exemption.** Otherwise the next load empties gold. The task `check_gold` then fails, but only after the fact.

## To check while building

- Whether a new owner appears in the audit log as the security alert expects. The other changes are tested with real events, this one is not.
- ~~Whether a grant on a table survives a full refresh, as tags do.~~ Tested on 2026-12-29: yes, and a move to another pipeline too. After a drop and rebuild, tags and grants are gone until `deploy_views` runs again ([ADR 0010](0010-pipeline-split.md)).
- `VACUUM` on a table with a policy, before the erasure job.
- Data Classification on Free Edition, and what it costs.

## What the first test cost

Estimated: 1.5 DBUs, without waiting time. Calculated: **about 4 DBUs**.

| Part | DBUs, calculated |
|---|---|
| SQL warehouse, about 37 minutes with the idle time at the end | 2.5 |
| 9 small pipeline updates, at about 0.2 | 1.8 |

The script ran four times: once with a mistake in the tag, once completely, and twice for the steps 1 to 4. The estimate assumed one run.
