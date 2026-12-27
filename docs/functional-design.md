# Functional design

What the system does and for whom. How it is built: [technical design](technical-design.md).

**Status:** landing, bronze, the quality gate, silver and gold work in dev. Everything marked *planned* does not exist yet.

## Purpose

A fictional Indonesian insurer has three legal entities with their own source systems. Leadership wants one consolidated view, while each entity stays separate and auditable. All data is synthetic.

| User | Needs |
|---|---|
| Leadership | KPIs across entities, such as claims ratio and premium. Dashboard *(planned)* |
| Entity teams | Only the data of their own entity *(planned)* |
| Data engineers | Rejected rows with the reason, and a message when a delivery is incomplete or missing |
| Privacy officer | Proof that an erased customer is gone everywhere *(planned)* |

## Sources

Every entity delivers customers, policies, claims and payments once a day.

| Entity | Business | Feed |
|---|---|---|
| Life | Life, health, unit-linked | Full snapshot, CSV |
| Syariah | Family and health takaful, with its own terms and codes | Changes only (CDC), JSON |
| General | Motor, property, travel | Changes only (CDC), JSON |
| All three | Claim events every few hours, and erasure requests | JSON |

## What each layer delivers

| Layer | Delivers |
|---|---|
| Landing | The source files, unchanged |
| Bronze | Every source row as received, in one table |
| Quality gate | Good rows for silver; rejected rows in quarantine with all reasons |
| Silver | Standard names, types and codes per entity, with current state and history, and the claim events of all entities in one table |
| Gold | One star schema for all entities. The claims ratio and paid ratio, for any grouping |

## Business rules

| Topic | Rule |
|---|---|
| Erasure *(planned)* | An erased customer disappears from every layer, with their policies, claims and payments, and never comes back ([ADR 0003](adr/0003-right-to-erasure.md)) |
| Quarantine | A row with a missing key, an unknown code or damaged text never reaches silver and is never thrown away ([ADR 0004](adr/0004-quarantine-and-snapshots.md)) |
| Late rows | The time of the change at the source counts, not the time of arrival ([ADR 0005](adr/0005-silver.md)) |
| Snapshot gaps | A Life record that is missing for up to three days keeps its last good version; after that it counts as deleted ([ADR 0004](adr/0004-quarantine-and-snapshots.md)) |
| Incomplete snapshot | A day with less than 95% of the previous day's keys is refused and raises an alert; silver waits for it ([ADR 0004](adr/0004-quarantine-and-snapshots.md)) |

## Out of scope

- Real customer data, and legal advice on retention periods
- Writing back to the source systems
- Real-time processing: loads are triggered, not continuous
