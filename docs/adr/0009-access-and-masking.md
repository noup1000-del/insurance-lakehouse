# ADR 0009: access, column masks and row filters

- **Status:** Proposed. Tested on 2026-12-28 with a small copy of our pipeline; nothing is built in the lakehouse yet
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

## Decision (proposed)

1. **Option C**, with the policies on the schemas `silver` and `gold`. Bronze, quarantine and governance get no policy, because no reader gets rights there.
2. **The identity that runs the pipeline is exempt** from every policy (`EXCEPT`): in dev that is the developer, in prod the service principal. It comes from a bundle variable.
3. **One row filter that asks for the group**, with `is_account_group_member()`, and not one policy per group. Someone in two groups would get two filters, and Databricks then refuses the query.
4. **The filter lets the entity `Unknown` through.** The unknown members (-1) have that value. Without them, a fact with an unknown customer would disappear from a join.
5. **The mask on the loss code looks at the entity of the row** in `silver.claim_events`. For General it is a cause of loss, and stays readable.
6. **Tags come from `config/governance.yml`, and a test compares them with the tables.** First the tags and the test, then the policies, and only then the grants: a forgotten tag shows the data without any error.
7. **Rights per schema, to groups, and never on the whole catalog** (`USE CATALOG` alone gives no data). `SELECT` on a schema also counts for tables that are made later.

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
- **Whoever changes the owner of the pipeline must first change the exemption.** Otherwise the next load empties gold.

## To check while building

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
