# Polyglot Persistence Layer for a Real-Time Logistics Platform

A containerized event-processing pipeline that ingests logistics events and routes each one to the data store best suited to its query pattern — a **graph database** (Neo4j) for driver/zone relationships, a **document database** (MongoDB) for package status histories, and a **relational database** (PostgreSQL) for billing — then exposes a **single unified API** that merges all three back into one chronological view of a package.

It also implements an **eventual consistency / reconciliation model** to correctly handle billing events that arrive out of order (before their package has been marked `DELIVERED`).

## Table of Contents
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Running](#setup--running)
- [How It Works](#how-it-works)
- [API Usage](#api-usage)
- [Eventual Consistency & Reconciliation](#eventual-consistency--reconciliation)
- [Testing](#testing)
- [Environment Variables](#environment-variables)
- [Architecture Decision Record](#architecture-decision-record)

## Architecture

```mermaid
flowchart TD
    A[events.log] -->|read line by line| B[event-router]
    B -->|DRIVER_LOCATION_UPDATE| C[(Neo4j - Graph Store)]
    B -->|PACKAGE_STATUS_CHANGE| D[(MongoDB - Document Store)]
    B -->|BILLING_EVENT| E{Delivered?}
    E -->|yes, query Mongo first| F[(PostgreSQL - Relational Store)]
    E -->|no| G[retry_queue.json]
    H[Reconciliation Loop] -->|re-checks| G
    H -->|if now delivered| F
    I[Query API<br/>GET /query/package/:id] -->|reads| C
    I -->|reads| D
    I -->|reads| F
    I -->|merged + sorted response| J[Client]
```

**Data flow:**
1. **Ingestion** — the `event-router` service reads `events.log` line by line on startup (simulating a Kafka-style event stream).
2. **Routing** — each event is dispatched to a handler based on its `type`.
3. **Graph persistence** — `DRIVER_LOCATION_UPDATE` events `MERGE` a `Driver` node, a `Zone` node, and a `LOCATED_IN` relationship in Neo4j.
4. **Document persistence** — `PACKAGE_STATUS_CHANGE` events are appended to a `status_history` array in a per-package MongoDB document (upserted if the document doesn't exist yet).
5. **Relational persistence + consistency** — `BILLING_EVENT` events first check MongoDB for a `DELIVERED` status on the referenced package. If delivered, the invoice is inserted into PostgreSQL. If not, the event is parked in `retry_queue.json` and retried later by the reconciliation loop.
6. **Querying** — `GET /query/package/{id}` fans out to all three stores in parallel, normalizes each result, merges them, sorts by timestamp, and returns one unified JSON array.

## Project Structure

```
.
├── docker-compose.yml              # Orchestrates app + postgres + mongo + neo4j
├── Dockerfile                      # Builds the event-router / API app image
├── .env.example                    # All required environment variables (placeholders)
├── events.log                      # Sample event stream ingested on startup
├── retry_queue.json                # Dead-letter queue for deferred billing events
├── package.json
├── scripts/
│   └── init.sql                    # Postgres schema bootstrap (invoices table)
├── src/
│   ├── index.js                    # App entrypoint: connect DBs -> ingest -> reconcile -> serve API
│   ├── logger.js
│   ├── ingest.js                   # Reads events.log, dispatches to handlers, tolerates bad lines
│   ├── retryQueue.js               # File-backed dead-letter queue (append/read/replace)
│   ├── reconciliation.js           # Re-checks & flushes the retry queue
│   ├── db/
│   │   ├── postgres.js             # pg Pool, schema bootstrap, insertInvoice (handles duplicates)
│   │   ├── mongo.js                # MongoClient, appendPackageStatus, isPackageDelivered
│   │   └── neo4j.js                # neo4j-driver, upsertDriverLocation, getDriverZone
│   ├── handlers/
│   │   ├── driverLocationHandler.js
│   │   ├── packageStatusHandler.js
│   │   └── billingHandler.js
│   └── api/
│       ├── server.js               # Express app, routes
│       └── queryHandler.js         # Unified GET /query/package/:id logic
├── docs/
│   └── ADR-001-Data-Store-Selection.md
├── test/
│   ├── run-logic-tests.js          # Mocked-DB logic test suite (see Testing section)
│   └── events-reconciliation-followup.log
└── TESTING.md                      # Full requirement-by-requirement manual test guide
```

## Prerequisites

- Docker Engine + Docker Compose v2 (`docker compose` or `docker-compose`)
- Nothing else — Node.js, Postgres, MongoDB, and Neo4j all run inside containers.

## Setup & Running

```bash
# 1. Clone / unzip the project, then cd into it
cd logistics-polyglot-persistence

# 2. Copy the example environment file (placeholders are fine for local use)
cp .env.example .env

# 3. Build and start the full stack (app + 3 databases)
docker-compose up --build

# The app will wait for all three databases to report healthy, then:
#   - connect to Postgres/Mongo/Neo4j
#   - create the `invoices` table if it doesn't exist
#   - ingest events.log
#   - run an initial reconciliation pass
#   - start a background reconciliation loop (every 15s by default)
#   - start the HTTP API on http://localhost:3000
```

Watch the logs to see ingestion happen:
```bash
docker-compose logs -f event-router
```

Stop everything:
```bash
docker-compose down          # stop containers, keep data volumes
docker-compose down -v       # stop containers AND wipe database volumes (clean slate)
```

## How It Works

### Event types and their target stores

| Event Type | Target Store | Handler |
|---|---|---|
| `DRIVER_LOCATION_UPDATE` | Neo4j (graph) | `src/handlers/driverLocationHandler.js` |
| `PACKAGE_STATUS_CHANGE` | MongoDB (document) | `src/handlers/packageStatusHandler.js` |
| `BILLING_EVENT` | PostgreSQL (relational), gated by Mongo | `src/handlers/billingHandler.js` |

### Malformed input handling

`src/ingest.js` wraps each line's `JSON.parse` in a try/catch. A malformed line is logged as an error (with line number) and skipped — it never crashes the process. The shipped `events.log` includes one intentionally malformed line to demonstrate this.

## API Usage

### Health check
```bash
curl http://localhost:3000/health
```

### Unified package history
```bash
curl -s http://localhost:3000/query/package/pkg-abc-123 | jq
```

Example response:
```json
[
  {
    "source_system": "document_store",
    "timestamp": "2023-10-27T10:00:00.000Z",
    "event_details": {
      "status": "PICKED_UP",
      "location": { "lat": 34.0522, "lon": -118.2437 },
      "driver_id": "drv-xyz-789"
    }
  },
  {
    "source_system": "document_store",
    "timestamp": "2023-10-27T10:05:00.000Z",
    "event_details": { "status": "IN_TRANSIT", "location": { "lat": 34.055, "lon": -118.246 }, "driver_id": "drv-xyz-789" }
  },
  {
    "source_system": "document_store",
    "timestamp": "2023-10-27T10:14:30.000Z",
    "event_details": { "status": "DELIVERED", "location": { "lat": 34.0561, "lon": -118.247 }, "driver_id": "drv-xyz-789" }
  },
  {
    "source_system": "relational_store",
    "timestamp": "2023-10-27T10:15:00.000Z",
    "event_details": { "invoice_id": "inv-001", "customer_id": "cust-456", "amount": 15.99, "status": "BILLED" }
  },
  {
    "source_system": "graph_store",
    "timestamp": "2023-10-27T10:12:00.000Z",
    "event_details": { "driver_id": "drv-xyz-789", "zone_id": "zone-la-downtown", "latitude": 34.0561, "longitude": -118.247 }
  }
]
```
*(Note: the array returned by the API is sorted ascending by timestamp; it's shown grouped by source here purely for readability.)*

### Manually trigger reconciliation
```bash
curl -X POST http://localhost:3000/reconcile
```
Returns `{ "processed": <n>, "remaining": <n> }`.

## Eventual Consistency & Reconciliation

Billing events must not be recorded until the corresponding package is confirmed `DELIVERED`. Because the document store (Mongo) and relational store (Postgres) are independent, a billing event can legitimately arrive before the delivery confirmation.

- **On ingestion**, `billingHandler.js` checks Mongo for a `DELIVERED` entry in the package's `status_history`.
  - If found → the invoice is inserted into Postgres (protected by a `UNIQUE` constraint on `invoice_id`, so duplicates are rejected and logged rather than double-inserted).
  - If not found → the raw event is appended to `retry_queue.json`.
- **Reconciliation** (`src/reconciliation.js`) re-checks every queued event against Mongo. Anything now `DELIVERED` is inserted into Postgres and removed from the queue; anything still pending is written back. This runs once immediately after startup ingestion, and then on a timer (`RECONCILIATION_INTERVAL_MS`, default 15s) — see `TESTING.md` for how to also trigger it on demand.

## Testing

Two layers of testing are included:

1. **Automated logic tests** (no Docker needed):
   ```bash
   npm install
   node test/run-logic-tests.js
   ```
   This exercises the real ingestion/handler/reconciliation/query code against in-memory fakes of the three databases and checks every core requirement (routing correctness, duplicate protection, out-of-order deferral, reconciliation, unified query sorting/merging, malformed-line tolerance).

2. **Full-stack verification against the real Dockerized databases** — see [`TESTING.md`](./TESTING.md) for a requirement-by-requirement checklist with exact `psql` / `mongosh` / `cypher-shell` / `curl` commands.

## Environment Variables

See [`.env.example`](./.env.example) for the full, documented list. Summary:

| Variable | Purpose |
|---|---|
| `PORT` | HTTP port for the API |
| `EVENTS_LOG_PATH` | Path to the event log ingested on startup |
| `RETRY_QUEUE_PATH` | Path to the dead-letter/retry queue JSON file |
| `RECONCILIATION_INTERVAL_MS` | How often the background reconciliation loop runs |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` / `DATABASE_URL` | Relational store connection |
| `MONGO_INITDB_ROOT_USERNAME` / `MONGO_INITDB_ROOT_PASSWORD` / `MONGO_URI` | Document store connection |
| `NEO4J_AUTH` / `NEO4J_USER` / `NEO4J_PASSWORD` / `NEO4J_URI` | Graph store connection |

## Architecture Decision Record

See [`docs/ADR-001-Data-Store-Selection.md`](./docs/ADR-001-Data-Store-Selection.md) for the full rationale behind choosing Neo4j, MongoDB, and PostgreSQL for their respective roles, and the trade-offs of the polyglot persistence approach as a whole.
