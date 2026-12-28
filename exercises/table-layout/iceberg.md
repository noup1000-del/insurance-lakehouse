# Exercise: Iceberg tables next to Delta

For exam §9 and §5. [run_iceberg.py](run_iceberg.py) copies the 20 million payments of the [layout exercise](README.md) into Iceberg and Delta tables in a temporary schema, measures, and drops the schema. It takes about a minute. Run it from the root of the project:

```bash
python exercises/table-layout/run_iceberg.py --warehouse-id <id>
```

## Which format to choose

| Choose | When | Remember |
|---|---|---|
| **Delta** | The default, when Databricks is the only one that reads the files. All of our tables | Other tools can still query it through a SQL warehouse |
| **Delta with Iceberg reads** (formerly UniForm) | Delta tables that other engines must *read* as Iceberg | Read-only for them. With `IcebergCompatV2`: no deletion vectors, and not on streaming tables or materialized views. `IcebergCompatV3` allows both |
| **Managed Iceberg**, `USING ICEBERG` | Other engines must also *write*, or the organisation has chosen Iceberg | No constraints or generated columns, no shallow clone. A change data feed needs v3 |

**v2 or v3?** v3 adds deletion vectors, row tracking and `VARIANT`. A table cannot go back to v2, and every reader must support v3.

## Results (2026-12-28)

The same three clustering keys everywhere: entity, day, policy. Files of about 8 MB, set on purpose.

| Table | Files | One entity, one month | One policy |
|---|---|---|---|
| Iceberg v2, `PARTITIONED BY` | 54 | **2 files, 3 MB** | **54 files, 109 MB** |
| Iceberg v2, `CLUSTER BY` | 54 | 3 files, 5 MB | 18 files, 45 MB |
| Iceberg v3, `CLUSTER BY` | 60 | 3 files, 5 MB | 18 files, 42 MB |
| Delta, `CLUSTER BY` | 60 | 3 files, 5 MB | 18 files, 43 MB |

- **The format makes no difference for the layout.** With `CLUSTER BY`, Iceberg and Delta skip the same files.
- **`PARTITIONED BY` on Iceberg makes no folders:** Databricks uses the columns as clustering keys. But they work in order (`iceberg.liquid.hierarchicalClusteringColumns`), so the third key did not help at all. Use it for a few columns that nearly every query filters on.
- **`CLUSTER BY` on v2** is refused until deletion vectors and row tracking are switched off. On v3 it just works.
- **`PARTITIONED BY (years(day))` is refused.** This works in other Iceberg engines, not in managed tables on Databricks.

**Deletes:** 500 of 5 million rows, spread over all 4 files.

| Table | Files rewritten | MB written |
|---|---|---|
| Iceberg v2 | 4 | 38 |
| Iceberg v3 | 0, plus 4 deletion vectors | 0 |
| Delta | 0, plus 4 deletion vectors | 0 |

**Delta with Iceberg reads:**

1. Switching it on with `IcebergCompatV2` failed, because the table had deletion vectors.
2. It worked after three steps: switch the vectors off, `REORG ... APPLY (PURGE)`, and then set the properties. The single statement `REORG ... APPLY (UPGRADE UNIFORM (ICEBERG_COMPAT_VERSION = 2))` failed here with `DELETION_VECTORS_NOT_PURGED`, although the [docs](https://docs.databricks.com/aws/en/delta/uniform) name it for this case.
3. The Iceberg metadata is made *after* the commit. Here it was there at our first look, 1.3 seconds after each insert; a large write can take longer. `DESCRIBE EXTENDED` shows it as `Converted delta version`. If it stays behind: `MSCK REPAIR TABLE ... SYNC METADATA`.

## Study only: another engine reads the table

Free Edition keeps tables in default storage, and [external Iceberg clients cannot read that](https://docs.databricks.com/aws/en/storage/default-storage). With your own storage, it goes like this:

1. A metastore admin switches on [external data access](https://docs.databricks.com/aws/en/external-access/admin). It is off by default.
2. The owner of the catalog grants `EXTERNAL USE SCHEMA` on the schema. `ALL PRIVILEGES` does **not** include it, and the owner of the schema does not have it by default.
3. The engine also needs `USE CATALOG`, `USE SCHEMA` and `SELECT`.
4. It connects to the Iceberg REST catalog of Unity Catalog, `/api/2.1/unity-catalog/iceberg-rest`, and gets temporary credentials for the files (credential vending).

| The question asks for | Choose |
|---|---|
| Snowflake or Trino must read a Delta table, without a copy | Delta with Iceberg reads |
| Another engine must write to the table | Managed Iceberg |
| A streaming table or materialized view must be readable as Iceberg | `IcebergCompatV3`, or Compatibility Mode, which writes a copy to an external location |
| A partner without Databricks must read it, with control over what they see | OpenSharing |

## What it cost

Estimated: 1.6 DBUs. Calculated: **about 1.1 DBUs**, from about 16 minutes of warehouse at 4 DBUs per hour.

| Part | Estimate | Calculated |
|---|---|---|
| A probe with tiny tables, the script twice, and the layout exercise again after a change | 0.6 | 0.4 |
| Waiting until the warehouse stops | 1 | 0.7 |
