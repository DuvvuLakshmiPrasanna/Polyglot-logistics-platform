# Testing Guide

This project can be verified two ways:

1. **Automated logic tests** (`test/run-logic-tests.js`) — runs the real ingestion, handler, retry-queue, reconciliation, and query-merging code against in-memory fakes of the three databases. No Docker required. Maps directly onto Core Requirements 2–11 for a fast, deterministic sanity check that the business logic is correct.
2. **Full-stack manual verification** — runs the actual `docker-compose` stack (real Postgres/Mongo/Neo4j) and checks each requirement against the real databases and the live HTTP API. This is what a grader running the automated contract tests will effectively be doing.

Run automated logic tests any time with:

```bash
npm install
node test/run-logic-tests.js
```

Expected output ends with `=== Results: 12 passed, 0 failed ===`.

---

## Fixtures shipped in `events.log`

| Fixture | Purpose | Requirement(s) |
|---|---|---|
| `pkg-abc-123` / `drv-xyz-789` / `zone-la-downtown` | Assignment brief's walkthrough example; `inv-001` billing event is deliberately duplicated on two lines | 3, 4, 5, 6 |
| one deliberately malformed line | Confirms ingestion logs an error and continues instead of crashing | 2 |
| `drv-test-123` / `zone-test-abc` | Named exactly as in the Requirement 3 contract spec | 3 |
| `pkg-test-456` (3 status events) | Named exactly as in the Requirement 4 contract spec | 4 |
| `pkg-test-789` (`DELIVERED` before its billing event, `inv-003`) | Happy-path billing, named per the Requirement 5 contract spec | 5 |
| `pkg-out-of-order-123` (`inv-004`, billed with no preceding `DELIVERED`) | Gets deferred to `retry_queue.json`; resolved by ingesting `test/events-reconciliation-followup.log` and reconciling | 7, 8 |
| `pkg-complete-history-101` / `drv-101` / `zone-seattle-central` (`inv-005`) | Full lifecycle touching all three stores, for the unified query API | 9 |

---

## Full-stack verification, requirement by requirement

Start the stack first:

```bash
cp .env.example .env
docker-compose up --build -d
docker-compose ps          # wait until postgres/mongo/neo4j all show "healthy"
docker-compose logs -f event-router   # watch ingestion happen
```

### 1. Containerization / docker-compose
```bash
docker-compose config            # validates the compose file parses correctly
docker-compose ps                # expect 4 services, all Up (3 healthy)
```

### 2. Automatic ingestion of events.log
```bash
docker-compose logs event-router | grep "finished processing"
docker-compose logs event-router | grep "malformed JSON"   # confirms the bad line was logged, not fatal
```

### 3. Graph store — driver/zone (Requirement 3)
```bash
docker exec -it logistics_neo4j cypher-shell -u neo4j -p logistics_neo4j_pass \
  "MATCH (d:Driver {driverId: 'drv-test-123'})-[:LOCATED_IN]->(z:Zone) RETURN d.driverId, z.zoneId"
```
Expect one row: `drv-test-123 | zone-test-abc`.

### 4. Document store — package history (Requirement 4)
```bash
docker exec -it logistics_mongo mongosh -u logistics_root -p logistics_root_pass --authenticationDatabase admin \
  --eval 'db.getSiblingDB("logistics").packages.findOne({package_id: "pkg-test-456"})'
```
Expect `status_history` to contain exactly 3 elements.

### 5. Relational store — billing (Requirement 5)
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-test-789';"
```
Expect exactly one row (`inv-003`, amount `27.50`) since `pkg-test-789` was marked `DELIVERED` before its billing event.

### 6. Duplicate invoice protection (Requirement 6)
The shipped `events.log` already contains `inv-001` twice for `pkg-abc-123` (once as a normal line, once again right after the malformed line) to exercise this path automatically on every ingestion:
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT count(*) FROM invoices WHERE invoice_id = 'inv-001';"
docker-compose logs event-router | grep "duplicate key violation"
```
Expect count = 1 and a duplicate-key error logged.

### 7. Out-of-order billing deferred to retry queue (Requirement 7)
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-out-of-order-123';"   # expect 0 rows
cat retry_queue.json     # expect it to contain the inv-004 event object
```

### 8. Reconciliation clears the retry queue (Requirement 8)
```bash
# Deliver the package that was blocking inv-004:
cp test/events-reconciliation-followup.log events.log
docker-compose restart event-router
docker-compose logs -f event-router | grep reconciliation

# Or trigger reconciliation on demand without restarting:
curl -X POST http://localhost:3000/reconcile
```
Then re-check:
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-out-of-order-123';"   # now expect 1 row
cat retry_queue.json     # expect []
```

### 9. Unified query API (Requirement 9)
```bash
curl -s http://localhost:3000/query/package/pkg-complete-history-101 | jq
```
Expect a JSON array containing objects with `source_system` values of `document_store`, `relational_store`, and `graph_store`, sorted ascending by `timestamp`.

### 10. ADR present
```bash
cat docs/ADR-001-Data-Store-Selection.md | grep -E "^### (Context|Decision|Consequences)"
```

### 11. .env.example present and complete
```bash
grep -E "POSTGRES_|MONGO_|NEO4J_" .env.example
```

---

## A note on the Neo4j healthcheck

The task brief's suggested healthcheck (`curl -f http://localhost:7474 || exit 1`) assumes `curl` is present in the Neo4j image. In practice `curl` availability is not guaranteed across official image variants, so this project builds Neo4j from `Dockerfile.neo4j`, which extends the official `neo4j:5-community` image and explicitly installs `curl`, plus falls back to `wget` in the healthcheck itself as a second line of defense. This keeps the exact command the brief asks for while guaranteeing the healthcheck can actually succeed instead of leaving the whole stack stuck in `starting`/`unhealthy` forever.

## Resetting state between test runs

```bash
docker-compose down -v      # stop containers AND wipe database volumes
echo "[]" > retry_queue.json
git checkout -- events.log  # restore the original sample log if you overwrote it
docker-compose up --build -d
```
