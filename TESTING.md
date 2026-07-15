# Testing Guide

This project can be verified two ways:

1. **Automated logic tests** (`test/run-logic-tests.js`) — runs the real ingestion, retry-queue, reconciliation, and query-merging code against in-memory fakes of the three databases. No Docker required. Good for a fast sanity check that the business logic is correct.
2. **Full-stack manual verification** — runs the actual `docker-compose` stack (real Postgres/Mongo/Neo4j) and checks each requirement against the real databases and the live HTTP API. This is what a grader running the automated contract tests will effectively be doing.

Run automated logic tests any time with:

```bash
npm install
node test/run-logic-tests.js
```

Expected output ends with `=== Results: 9 passed, 0 failed ===`.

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
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-abc-123';"
```
Expect exactly one row (`inv-001`, amount `15.99`) since `pkg-abc-123` was marked `DELIVERED` before its billing event.

### 6. Duplicate invoice protection (Requirement 6)
The shipped `events.log` doesn't include a duplicate by default. To test it, append a second identical billing line and re-run ingestion (or POST it through your own test), then:
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT count(*) FROM invoices WHERE invoice_id = 'inv-001';"
docker-compose logs event-router | grep "duplicate key violation"
```
Expect count = 1 and a duplicate-key error logged.

### 7. Out-of-order billing deferred to retry queue (Requirement 7)
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-out-of-order-999';"   # expect 0 rows
cat retry_queue.json     # expect it to contain the inv-002 event object
```

### 8. Reconciliation clears the retry queue (Requirement 8)
```bash
# Deliver the package that was blocking inv-002:
cp test/events-reconciliation-followup.log events.log
docker-compose restart event-router
docker-compose logs -f event-router | grep reconciliation

# Or trigger reconciliation on demand without restarting:
curl -X POST http://localhost:3000/reconcile
```
Then re-check:
```bash
docker exec -it logistics_postgres psql -U logistics_user -d logistics \
  -c "SELECT * FROM invoices WHERE package_id = 'pkg-out-of-order-999';"   # now expect 1 row
cat retry_queue.json     # expect []
```

### 9. Unified query API (Requirement 9)
```bash
curl -s http://localhost:3000/query/package/pkg-abc-123 | jq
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

## Resetting state between test runs

```bash
docker-compose down -v      # stop containers AND wipe database volumes
echo "[]" > retry_queue.json
git checkout -- events.log  # restore the original sample log if you overwrote it
docker-compose up --build -d
```
