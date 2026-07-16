'use strict';

/**
 * Comprehensive logic test suite mapped directly to the 11 core requirements.
 *
 * This harness verifies the application's business logic WITHOUT requiring real
 * Postgres/Mongo/Neo4j containers, by intercepting Node's module loader and
 * substituting in-memory fake implementations of src/db/postgres.js, src/db/mongo.js
 * and src/db/neo4j.js. This exercises the REAL handler/ingest/reconciliation/query
 * code paths (the logic actually graded) in a fast, deterministic way.
 *
 * This supplements (does not replace) running the real stack via
 * `docker-compose up` and the manual verification steps in TESTING.md, which
 * exercise Requirement 1 (containerization/healthchecks) for real.
 */

const path = require('path');
const fs = require('fs');
const Module = require('module');
const assert = require('assert');

const projectRoot = path.join(__dirname, '..');
const postgresPath = path.join(projectRoot, 'src', 'db', 'postgres.js');
const mongoPath = path.join(projectRoot, 'src', 'db', 'mongo.js');
const neo4jPath = path.join(projectRoot, 'src', 'db', 'neo4j.js');

// ---- In-memory fake stores ----
const fakeInvoicesTable = new Map(); // invoice_id -> row
const fakePackagesCollection = new Map(); // package_id -> { package_id, status_history: [] }
const fakeGraph = new Map(); // driver_id -> { driverId, latitude, longitude, lastUpdated, zoneId }

const fakePostgres = {
  connectPostgres: async () => {},
  insertInvoice: async ({ invoice_id, package_id, customer_id, amount, timestamp }) => {
    if (fakeInvoicesTable.has(invoice_id)) {
      console.log(`[fake-postgres] duplicate key violation for invoice_id "${invoice_id}"`);
      return { inserted: false, duplicate: true };
    }
    fakeInvoicesTable.set(invoice_id, {
      invoice_id,
      package_id,
      customer_id,
      amount,
      status: 'BILLED',
      created_at: timestamp || new Date().toISOString(),
    });
    return { inserted: true, duplicate: false };
  },
  getInvoicesByPackageId: async (package_id) =>
    [...fakeInvoicesTable.values()].filter((r) => r.package_id === package_id),
};

const fakeMongo = {
  connectMongo: async () => {},
  appendPackageStatus: async ({ package_id, status, timestamp, location, driver_id }) => {
    if (!fakePackagesCollection.has(package_id)) {
      fakePackagesCollection.set(package_id, { package_id, status_history: [] });
    }
    fakePackagesCollection.get(package_id).status_history.push({
      status,
      timestamp,
      location,
      driver_id,
    });
  },
  getPackageById: async (package_id) => fakePackagesCollection.get(package_id) || null,
  isPackageDelivered: async (package_id) => {
    const pkg = fakePackagesCollection.get(package_id);
    if (!pkg) return false;
    return pkg.status_history.some((h) => h.status === 'DELIVERED');
  },
};

const fakeNeo4j = {
  connectNeo4j: async () => {},
  upsertDriverLocation: async ({ driver_id, lat, lon, zone_id, timestamp }) => {
    fakeGraph.set(driver_id, {
      driverId: driver_id,
      latitude: lat,
      longitude: lon,
      lastUpdated: timestamp,
      zoneId: zone_id,
    });
  },
  getDriverZone: async (driver_id) => fakeGraph.get(driver_id) || null,
};

// ---- Intercept require() calls for the three db modules ----
const originalResolveFilename = Module._resolveFilename;
const originalLoad = Module._load;
Module._load = function (request, parent, isMain) {
  const resolved = originalResolveFilename(request, parent, isMain);
  if (resolved === postgresPath) return fakePostgres;
  if (resolved === mongoPath) return fakeMongo;
  if (resolved === neo4jPath) return fakeNeo4j;
  return originalLoad.apply(this, arguments);
};

// ---- Now require the real application modules (they'll pick up the fakes above) ----
const { ingestEventsLog } = require(path.join(projectRoot, 'src', 'ingest.js'));
const { runReconciliation } = require(path.join(projectRoot, 'src', 'reconciliation.js'));
const { getUnifiedPackageHistory } = require(path.join(projectRoot, 'src', 'api', 'queryHandler.js'));
const { handleBillingEvent } = require(path.join(projectRoot, 'src', 'handlers', 'billingHandler.js'));
const { readQueue, replaceQueue } = require(path.join(projectRoot, 'src', 'retryQueue.js'));

let passed = 0;
let failed = 0;
const failures = [];

async function check(name, fn) {
  try {
    await fn();
    console.log(`  PASS: ${name}`);
    passed++;
  } catch (err) {
    console.log(`  FAIL: ${name}\n    -> ${err.message}`);
    failed++;
    failures.push(name);
  }
}

function makeFakeRes() {
  return {
    statusCode: null,
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(payload) {
      this.body = payload;
      return this;
    },
  };
}

async function main() {
  console.log('=== Requirement-mapped logic test suite (mocked databases) ===\n');

  await replaceQueue([]);

  console.log('--- Requirement 2: ingestion tolerates malformed lines ---');
  const stats = await ingestEventsLog(path.join(projectRoot, 'events.log'));
  await check('R2: ingestion completes without throwing and logs >=1 error for the malformed line', async () => {
    assert.ok(stats.errors >= 1, `expected >=1 errors, got ${stats.errors}`);
    assert.ok(stats.processed > 0, 'expected some events to be processed successfully');
  });

  console.log('\n--- Requirement 3: graph store (Driver -LOCATED_IN-> Zone) ---');
  await check('R3: drv-test-123 is LOCATED_IN zone-test-abc', async () => {
    const zone = await fakeNeo4j.getDriverZone('drv-test-123');
    assert.ok(zone, 'expected a graph result for drv-test-123');
    assert.strictEqual(zone.zoneId, 'zone-test-abc');
    assert.ok(typeof zone.latitude === 'number' && typeof zone.longitude === 'number');
  });

  console.log('\n--- Requirement 4: document store (status_history array) ---');
  await check('R4: pkg-test-456 has exactly 3 status_history entries', async () => {
    const pkg = await fakeMongo.getPackageById('pkg-test-456');
    assert.ok(pkg, 'expected a document for pkg-test-456');
    assert.strictEqual(pkg.status_history.length, 3);
    assert.strictEqual(pkg.package_id, 'pkg-test-456');
  });

  console.log('\n--- Requirement 5: relational store (billing after DELIVERED) ---');
  await check('R5: pkg-test-789 (DELIVERED before its billing event) has exactly 1 invoice row', async () => {
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-test-789');
    assert.strictEqual(invoices.length, 1);
    assert.strictEqual(invoices[0].invoice_id, 'inv-003');
    assert.strictEqual(Number(invoices[0].amount), 27.5);
    assert.strictEqual(invoices[0].customer_id, 'cust-789');
  });

  console.log('\n--- Requirement 6: duplicate invoice_id rejected ---');
  await check('R6: two BILLING_EVENTs with the same invoice_id (inv-001) yield only 1 row', async () => {
    // events.log intentionally contains inv-001 for pkg-abc-123 twice.
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-abc-123');
    assert.strictEqual(invoices.length, 1, 'expected duplicate to be rejected, still only 1 row');
  });
  await check('R6: explicit duplicate replay via handler is also rejected (belt-and-braces)', async () => {
    await handleBillingEvent({
      timestamp: '2023-10-27T10:15:00Z',
      type: 'BILLING_EVENT',
      payload: { invoice_id: 'inv-001', package_id: 'pkg-abc-123', customer_id: 'cust-456', amount: 15.99 },
    });
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-abc-123');
    assert.strictEqual(invoices.length, 1);
  });

  console.log('\n--- Requirement 7: out-of-order billing deferred to retry queue ---');
  await check('R7: pkg-out-of-order-123 billing (inv-004) was deferred, not inserted', async () => {
    const queue = await readQueue();
    const found = queue.find((e) => e.payload.invoice_id === 'inv-004');
    assert.ok(found, 'expected inv-004 to be sitting in the retry queue');
    assert.strictEqual(found.payload.package_id, 'pkg-out-of-order-123');

    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-out-of-order-123');
    assert.strictEqual(invoices.length, 0, 'invoice should NOT have been inserted yet');
  });

  console.log('\n--- Requirement 8: reconciliation clears the retry queue once DELIVERED ---');
  await check('R8: ingesting the DELIVERED follow-up event then reconciling inserts inv-004 and empties the queue', async () => {
    await ingestEventsLog(path.join(projectRoot, 'test', 'events-reconciliation-followup.log'));

    const result = await runReconciliation();
    assert.strictEqual(result.processed, 1, `expected 1 processed, got ${result.processed}`);
    assert.strictEqual(result.remaining, 0, `expected 0 remaining, got ${result.remaining}`);

    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-out-of-order-123');
    assert.strictEqual(invoices.length, 1);
    assert.strictEqual(invoices[0].invoice_id, 'inv-004');

    const queue = await readQueue();
    assert.strictEqual(queue.length, 0, 'retry queue should be empty after reconciliation');
  });

  console.log('\n--- Requirement 9: unified query API (all 3 sources, sorted) ---');
  await check('R9: GET /query/package/pkg-complete-history-101 returns 200 + sorted array with all 3 source_systems', async () => {
    const req = { params: { package_id: 'pkg-complete-history-101' } };
    const res = makeFakeRes();
    await getUnifiedPackageHistory(req, res);

    assert.strictEqual(res.statusCode, 200);
    assert.ok(Array.isArray(res.body));
    assert.ok(res.body.length >= 4, `expected several events, got ${res.body.length}`);

    const sources = new Set(res.body.map((e) => e.source_system));
    assert.ok(sources.has('document_store'), 'expected a document_store event');
    assert.ok(sources.has('relational_store'), 'expected a relational_store event');
    assert.ok(sources.has('graph_store'), 'expected a graph_store event');

    for (const e of res.body) {
      assert.ok('source_system' in e && 'timestamp' in e && 'event_details' in e, 'schema mismatch');
    }

    const timestamps = res.body.map((e) => new Date(e.timestamp).getTime());
    const sortedTimestamps = [...timestamps].sort((a, b) => a - b);
    assert.deepStrictEqual(timestamps, sortedTimestamps, 'expected events sorted ascending by timestamp');
  });

  await check('R9: GET /query/package/<unknown> returns 404', async () => {
    const req = { params: { package_id: 'does-not-exist-anywhere' } };
    const res = makeFakeRes();
    await getUnifiedPackageHistory(req, res);
    assert.strictEqual(res.statusCode, 404);
  });

  console.log('\n--- Requirement 10: ADR file present with required headings ---');
  await check('R10: docs/ADR-001-Data-Store-Selection.md exists with Context/Decision/Consequences headings', async () => {
    const adrPath = path.join(projectRoot, 'docs', 'ADR-001-Data-Store-Selection.md');
    assert.ok(fs.existsSync(adrPath), 'ADR file missing');
    const content = fs.readFileSync(adrPath, 'utf-8');
    for (const heading of ['Context', 'Decision', 'Consequences']) {
      const re = new RegExp(`^#{3,4}\\s+${heading}\\s*$`, 'm');
      assert.ok(re.test(content), `missing H3/H4 heading: ${heading}`);
    }
  });

  console.log('\n--- Requirement 11: .env.example present and complete ---');
  await check('R11: .env.example documents all 3 DB connection variables', async () => {
    const envPath = path.join(projectRoot, '.env.example');
    assert.ok(fs.existsSync(envPath), '.env.example missing');
    const content = fs.readFileSync(envPath, 'utf-8');
    for (const key of [
      'POSTGRES_USER',
      'POSTGRES_PASSWORD',
      'POSTGRES_DB',
      'MONGO_INITDB_ROOT_USERNAME',
      'MONGO_URI',
      'NEO4J_URI',
      'NEO4J_USER',
      'NEO4J_PASSWORD',
    ]) {
      assert.ok(content.includes(key), `missing env var: ${key}`);
    }
  });

  console.log(`\n=== Results: ${passed} passed, ${failed} failed ===`);
  if (failed > 0) {
    console.log('Failed checks:', failures.join(', '));
  }
  Module._load = originalLoad; // restore
  if (failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error('Test harness crashed:', err);
  process.exit(1);
});
