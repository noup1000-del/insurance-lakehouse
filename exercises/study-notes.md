# Study notes: what Free Edition cannot run

Two topics of exam §2 that we can only study, because [Free Edition does not support them](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). See the [exam coverage](../docs/exam-coverage.md).

## Lakeflow Connect: CDC from a database

**What it is:** managed ingestion that copies inserts, updates and deletes from SQL Server, MySQL or PostgreSQL into streaming tables, without your own code.

| Part | What it does | Compute |
|---|---|---|
| Connection | Unity Catalog object with the host and the credentials | - |
| Ingestion gateway | Runs continuously, reads the change log of the source | Classic |
| Staging volume | Holds the changes until they are applied | - |
| Ingestion pipeline | Applies the changes to the target tables, on a schedule | Serverless |

- **Why not here:** the [gateway needs classic compute](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/faq).
- **Why the gateway runs continuously:** PostgreSQL keeps its log until the gateway has read it. If the gateway stops, the log grows.
- **PostgreSQL needs [logical replication](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/postgresql-source-setup):** first a publication, then a replication slot, and a replica identity per table.
- **Gotcha:** deleting the ingestion pipeline also drops its target tables.
- **Newer form:** [integrated CDC](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/mysql-integrated-pipeline) does the same in one pipeline without a gateway, for example for MySQL.

| The question asks for | Choose |
|---|---|
| Every change from a database, including deletes, with little code | Lakeflow Connect with CDC |
| Regular loads, but CDC cannot be switched on at the source | Lakeflow Connect, query-based: needs a cursor column that always increases |
| Querying the source without copying it | Lakehouse Federation |
| Files in cloud storage | Auto Loader |

**In our case:** General and Syariah already send change files, so Auto Loader with AUTO CDC does this work. With direct access to their databases, Lakeflow Connect would replace the change files.

## Clean Rooms

**What it is:** a place where [several parties combine sensitive data](https://docs.databricks.com/aws/en/clean-rooms/) without seeing each other's rows. It is built on OpenSharing and serverless compute.

1. One party creates the clean room and invites the others, ten collaborators at most.
2. Each party shares tables, views or volumes with the clean room, not with each other.
3. A notebook runs only after all parties have approved it.
4. The result can be written to temporary, read-only output tables.

- **No party is in charge:** the creator has the same rights as the others.
- **Visible to all:** names and types of columns, not the rows.
- **Gotcha:** an output table contains whatever the notebook writes. The approval of the notebook is the real protection.

| The question asks for | Choose |
|---|---|
| The other party may read the data and uses Databricks | OpenSharing, Databricks to Databricks |
| The other party may read the data and does not use Databricks | OpenSharing, Databricks to open |
| Nobody may see the other's rows, only an agreed result | Clean Rooms |

**In our case:** two insurers could look for the same claim filed twice, without showing each other their customers.
