# ADR-001: Data Store Selection for the Logistics Platform

**Status:** Accepted

### Context

The logistics platform must serve three fundamentally different query and data-modeling patterns from a single event stream:

1. **Relationship / geospatial queries** — "which drivers are currently in zone X?", "what is a driver's current zone?" These are graph-shaped questions: entities (drivers, zones) connected by relationships (`LOCATED_IN`) that are cheap to traverse in a graph model but require expensive joins or recursive queries in a relational model as the relationship depth grows.
2. **Document / history queries** — "give me the full status history of package P, in order." Each package accumulates a variable-length, append-only list of status events. The shape of each event can evolve over time (extra fields added later), and the natural unit of retrieval is "the whole document for one package," not row-by-row joins.
3. **Transactional / financial queries** — "record this invoice exactly once, even under retries or concurrent writers" and "sum invoices by customer for accounting." Billing data is inherently tabular, needs strong integrity constraints (uniqueness, non-null amounts), and benefits from mature relational tooling (ACID transactions, `SUM`/`GROUP BY` reporting).

A single database technology optimized for one of these patterns is a poor fit for the other two. Forcing all three onto one engine (e.g., modeling relationships as foreign-key join tables in Postgres, or storing invoices as loosely-typed documents in Mongo) would work, but would sacrifice query simplicity, performance, or data-integrity guarantees for at least two of the three patterns. This motivates a **polyglot persistence** approach: pick the best-fit store per data shape and stitch a unified view back together at the API layer.

### Decision

We will use:

- **Neo4j (graph database)** for driver-zone relationship data (`DRIVER_LOCATION_UPDATE` events).
- **MongoDB (document database)** for package status histories (`PACKAGE_STATUS_CHANGE` events).
- **PostgreSQL (relational database)** for billing/invoice records (`BILLING_EVENT` events), gated by an eventual-consistency reconciliation process against the document store.

Each event type is routed by the `event-router` service to exactly one primary store based on `event.type`, and a unified query API (`GET /query/package/{package_id}`) fans out to all three stores at read time and merges the results by timestamp.

### Consequences

#### Graph database (Neo4j) — driver/zone data
- **Pros:** `MERGE`/Cypher traversals make "driver → current zone" and future relationship queries (e.g., "all drivers in a zone," "zones a driver has passed through") cheap and expressive, since relationships are first-class rather than computed via joins. Schema-flexible for adding new relationship types later (e.g., `ASSIGNED_TO`, `NEAR`).
- **Cons:** Not suited for high-volume transactional writes or aggregate financial reporting; weaker tooling for ad hoc tabular analytics; adds an additional query language (Cypher) for the team to learn and operate.

#### Document database (MongoDB) — package histories
- **Pros:** The natural "one document per package, array of status events" shape matches exactly how the data is produced and consumed — a single upsert appends to history, and a single read returns the full timeline with no joins. Flexible schema absorbs new fields on status events (e.g., adding `carrier_notes` later) without a migration.
- **Cons:** Weaker multi-document transactional guarantees than a relational database; no native foreign-key enforcement to the other stores (e.g., nothing stops a `driver_id` referencing a driver that doesn't exist in Neo4j); large unbounded arrays inside a single document can eventually hit document-size limits at very high event volumes, which would require a design change (e.g., a separate `status_events` collection) at larger scale.

#### Relational database (PostgreSQL) — billing/invoices
- **Pros:** `UNIQUE` constraint on `invoice_id` gives us atomic, race-free duplicate protection "for free" at the database layer rather than needing application-level locking. Strong ACID guarantees and mature SQL tooling make financial reporting (sums, joins with future customer/order tables) straightforward and auditable.
- **Cons:** Rigid schema means adding new billing fields requires a migration; not a natural fit for the graph or document-shaped data, which is exactly why it's scoped only to invoices here.

#### Overall consequence of adopting polyglot persistence
- **Operational complexity increases**: three database engines to provision, monitor, back up, and secure instead of one, and three client libraries/connection pools in the application. `docker-compose.yml` with healthchecks mitigates this for local development, but a production deployment would need equivalent rigor (managed services, monitoring, alerting) for each engine.
- **No cross-store atomic transactions**: because a single business event may touch multiple stores indirectly (a delivery affects the document store, and later a billing event affects the relational store), we lose one-shot ACID transactions across stores. This is the direct motivation for the **eventual consistency model** implemented in this project: the billing handler checks the document store's delivery status before writing to Postgres, and defers to `retry_queue.json` plus a background reconciliation loop when the precondition isn't yet met. This trades immediate consistency for availability and correctness-over-time, which is an acceptable and common trade-off for this class of system.
- **Read-side complexity moves to the query layer**: since no single store has the "whole picture" for a package, the unified query API must fan out to all three stores and merge/sort results at read time. This is more complex than a single `SELECT`, but it isolates that complexity behind one clean API contract for clients.
