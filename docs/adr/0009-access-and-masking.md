# ADR 0009: access, column masks and row filters

- **Status:** Accepted. Tested on 2026-12-28 with a small copy of our pipeline. In dev, the tags and grants are built; the masks, row filters and security alert are not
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

| Class | Meaning | Tag |
|---|---|---|
| `pii` | Identifies a person directly | `data_class = pii` |
| `sensitive` | Private, such as a diagnosis | `data_class = sensitive` |
| `public` | Needs no mask for someone with rights on the table. Not "public to the world" | None |
| Column `entity` in gold | For the row filter | `row_scope = entity` |

- **Deny by default:** the check reads the columns from Databricks, not from our config. A column without a class stops the job before it tags anything, and fails the data test. So does a class for a column that is gone, and a gold table without `entity`.
- **A unit test does the same for `silver.yml`**, so most new columns already fail on the pull request.
- **Our choice, to confirm with a privacy officer:** gender, city, birth year and IDs are `public`. They do not identify someone alone, but together they can.

**Grants.** Reading only, on two schemas. The groups have no members until the policies exist, and a data test checks that.

| Group, after `insurance_<target>_` | Schema | Will see |
|---|---|---|
| `life`, `syariah`, `general` | `gold` | Their own entity |
| `all_entities` | `gold` | All entities |
| `silver_readers` | `silver` | Masked personal data |

- **The bundle holds the grants**, but not the groups, the governed tags and `USE CATALOG`: those belong to the account or to a catalog made by hand. [setup_access.py](../../scripts/setup_access.py) creates them, before the first deployment.

**Size check.** A lost exemption empties gold without an error in gold itself. So the daily job counts every gold table ([ADR 0008](0008-daily-job.md), decision 1).

## Proof

[experiments/governance](../../experiments/governance) has a history with AUTO CDC, a table that reads its change data feed, a table for all entities and a materialized view, in a schema of its own. The reader is the service principal `governance-test`: we are exempt ourselves, so we never see a mask.

| Question | Result |
|---|---|
| Does the pipeline still work, if it is exempt? | **Yes.** The change data feed works, and the materialized view stores real values |
| And if it is not exempt? | **No.** The update failed, and the materialized view was **empty** afterwards: the filter removed every row |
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
- Steps 5 to 7 of the script (two groups, full refresh, no exemption) ran once, before the last changes to the script. Steps 1 to 4 passed with its final version.

## Consequences

- **In dev, the developer never sees a mask.** Every test of a mask needs the second identity.
- **Readers cannot use time travel** on tables with a mask.
- **An exempt identity sees everything**, so in prod nobody should log in as the service principal of the pipeline.
- **Whoever changes the owner of the pipeline must first change the exemption.** Otherwise the next load empties gold. The task `check_gold` then fails, but only after the fact.

## To check while building

- **Step 4, the policies:** run the two-group, full-refresh and not-exempt tests again with the final code. They ran only once, with an earlier version.
- **Step 4, `silver.claim_events`:** `loss_code` must match only the mask that looks at the entity, and not also the general one for `sensitive`. Two masks on one column are refused.
- Which events the audit log has for a changed grant, tag or policy, for the security alert. Less than half an hour after the test, only some of ours had arrived.
- `VACUUM` on a table with a policy, before the erasure job.
- Data Classification on Free Edition, and what it costs.

## What the test cost

Estimated: 1.5 DBUs, without waiting time. Calculated: **about 4 DBUs**.

| Part | DBUs, calculated |
|---|---|
| SQL warehouse, about 37 minutes with the idle time at the end | 2.5 |
| 9 small pipeline updates, at about 0.2 | 1.8 |

The script ran four times: once with a mistake in the tag, once completely, and twice for the steps 1 to 4. The estimate assumed one run.
