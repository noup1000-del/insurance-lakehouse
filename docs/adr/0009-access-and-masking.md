# ADR 0009: access, column masks and row filters

- **Status:** Accepted. Tested on 2026-12-28 with a small copy of our pipeline. In dev, the tags, grants, masks and row filters are built; the security alert is not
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
7. **Rights per schema, to groups, and never on the whole catalog** (`USE CATALOG` alone gives no data). `SELECT` on a schema also counts for tables that are made later.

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
- **Not covered: the silver tables per entity.** `silver_readers` can read `general_customers` with masks, whatever their entity is. The row filter needs a column `entity`, which these tables do not have.

**Grants.** Reading only, on two schemas. The groups still have no members.

| Group, after `insurance_<target>_` | Schema | Will see |
|---|---|---|
| `life`, `syariah`, `general` | `gold` | Their own entity |
| `all_entities` | `gold` | All entities |
| `silver_readers` | `silver` | Masked personal data. The shared tables only for the entity of a second group |

- **The bundle holds the grants**, but not the groups, the governed tags and `USE CATALOG`: those belong to the account or to a catalog made by hand. [setup_access.py](../../scripts/setup_access.py) creates them, before the first deployment.

**Size check.** A lost exemption empties gold without an error in gold itself. So the daily job counts every gold table ([ADR 0008](0008-daily-job.md), decision 1).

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

## Consequences

- **In dev, the developer never sees a mask.** Every test of a mask needs the second identity.
- **Readers cannot use time travel** on tables with a mask.
- **An exempt identity sees everything**, so in prod nobody should log in as the service principal of the pipeline.
- **Whoever changes the owner of the pipeline must first change the exemption.** Otherwise the next load empties gold. The task `check_gold` then fails, but only after the fact.

## To check while building

- Which events the audit log has for a changed grant, tag or policy, for the security alert. Less than half an hour after the test, only some of ours had arrived.
- `VACUUM` on a table with a policy, before the erasure job.
- Data Classification on Free Edition, and what it costs.

## What the first test cost

Estimated: 1.5 DBUs, without waiting time. Calculated: **about 4 DBUs**.

| Part | DBUs, calculated |
|---|---|
| SQL warehouse, about 37 minutes with the idle time at the end | 2.5 |
| 9 small pipeline updates, at about 0.2 | 1.8 |

The script ran four times: once with a mistake in the tag, once completely, and twice for the steps 1 to 4. The estimate assumed one run.
