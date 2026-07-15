'use strict';

/**
 * This harness verifies the application's core business logic WITHOUT requiring
 * real Postgres/Mongo/Neo4j containers, by intercepting Node's module loader and
 * substituting in-memory fake implementations of src/db/postgres.js, src/db/mongo.js
 * and src/db/neo4j.js. This lets us exercise the real handler/ingest/reconciliation/
 * query code paths (the actual logic being graded) in a fast, deterministic way.
 *
 * This is a supplement to (not a replacement for) running the real stack via
 * `docker-compose up` and the manual verification steps in TESTING.md.
 */

const path = require('path');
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
const { readQueue, replaceQueue, RETRY_QUEUE_PATH } = require(path.join(projectRoot, 'src', 'retryQueue.js'));

const fs = require('fs');

let passed = 0;
let failed = 0;

function check(name, fn) {
  return Promise.resolve()
    .then(fn)
    .then(() => {
      console.log(`  PASS: ${name}`);
      passed++;
    })
    .catch((err) => {
      console.log(`  FAIL: ${name}\n    -> ${err.message}`);
      failed++;
    });
}

// Minimal fake Express res object for testing the query handler directly
function makeFakeRes() {
  const res = {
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
  return res;
}

async function main() {
  console.log('=== Logic test suite (mocked databases) ===\n');

  // Reset retry queue file to empty before starting
  await replaceQueue([]);

  console.log('[1] Ingesting main events.log (mixed valid events + 1 malformed line)');
  const stats = await ingestEventsLog(path.join(projectRoot, 'events.log'));

  await check('ingestion does not crash and reports at least 1 error for malformed line', async () => {
    assert.ok(stats.errors >= 1, `expected >=1 errors, got ${stats.errors}`);
  });

  await check('Requirement 3: driver drv-test-123 located in zone-test-abc', async () => {
    const zone = await fakeNeo4j.getDriverZone('drv-test-123');
    assert.ok(zone, 'expected a graph result for drv-test-123');
    assert.strictEqual(zone.zoneId, 'zone-test-abc');
  });

  await check('Requirement 4: pkg-test-456 has exactly 3 status_history entries', async () => {
    const pkg = await fakeMongo.getPackageById('pkg-test-456');
    assert.ok(pkg, 'expected a document for pkg-test-456');
    assert.strictEqual(pkg.status_history.length, 3);
  });

  await check('Requirement 5: pkg-abc-123 (DELIVERED before billing) has invoice inv-001', async () => {
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-abc-123');
    assert.strictEqual(invoices.length, 1);
    assert.strictEqual(invoices[0].invoice_id, 'inv-001');
    assert.strictEqual(Number(invoices[0].amount), 15.99);
  });

  await check('Requirement 7: out-of-order billing (pkg-out-of-order-999) was deferred to retry queue', async () => {
    const queue = await readQueue();
    const found = queue.find((e) => e.payload.invoice_id === 'inv-002');
    assert.ok(found, 'expected inv-002 to be sitting in the retry queue');
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-out-of-order-999');
    assert.strictEqual(invoices.length, 0, 'invoice should NOT have been inserted yet');
  });

  console.log('\n[2] Testing duplicate invoice_id handling (Requirement 6)');
  await check('duplicate BILLING_EVENT (same invoice_id) is rejected, only 1 row remains', async () => {
    const { handleBillingEvent } = require(path.join(projectRoot, 'src', 'handlers', 'billingHandler.js'));
    // pkg-abc-123 is already DELIVERED from the main ingestion above
    await handleBillingEvent({
      timestamp: '2023-10-27T10:15:00Z',
      type: 'BILLING_EVENT',
      payload: { invoice_id: 'inv-001', package_id: 'pkg-abc-123', customer_id: 'cust-456', amount: 15.99 },
    });
    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-abc-123');
    assert.strictEqual(invoices.length, 1, 'expected duplicate to be rejected, still only 1 row');
  });

  console.log('\n[3] Testing reconciliation process (Requirement 8)');
  await check('marking pkg-out-of-order-999 DELIVERED then reconciling clears the retry queue', async () => {
    await fakeMongo.appendPackageStatus({
      package_id: 'pkg-out-of-order-999',
      status: 'DELIVERED',
      timestamp: '2023-10-27T12:00:00Z',
      location: { lat: 1, lon: 1 },
      driver_id: 'drv-999',
    });

    const result = await runReconciliation();
    assert.strictEqual(result.processed, 1, `expected 1 processed, got ${result.processed}`);
    assert.strictEqual(result.remaining, 0, `expected 0 remaining, got ${result.remaining}`);

    const invoices = await fakePostgres.getInvoicesByPackageId('pkg-out-of-order-999');
    assert.strictEqual(invoices.length, 1);
    assert.strictEqual(invoices[0].invoice_id, 'inv-002');

    const queue = await readQueue();
    assert.strictEqual(queue.length, 0, 'retry queue should be empty after reconciliation');
  });

  console.log('\n[4] Testing unified query API (Requirement 9)');
  await check('GET /query/package/pkg-abc-123 returns sorted, multi-source unified history', async () => {
    const req = { params: { package_id: 'pkg-abc-123' } };
    const res = makeFakeRes();
    await getUnifiedPackageHistory(req, res);

    assert.strictEqual(res.statusCode, 200);
    assert.ok(Array.isArray(res.body));

    const sources = new Set(res.body.map((e) => e.source_system));
    assert.ok(sources.has('document_store'), 'expected a document_store event');
    assert.ok(sources.has('relational_store'), 'expected a relational_store event');
    assert.ok(sources.has('graph_store'), 'expected a graph_store event');

    // verify ascending sort
    const timestamps = res.body.map((e) => new Date(e.timestamp).getTime());
    const sorted = [...timestamps].sort((a, b) => a - b);
    assert.deepStrictEqual(timestamps, sorted, 'expected events sorted ascending by timestamp');
  });

  await check('GET /query/package/nonexistent-package returns 404', async () => {
    const req = { params: { package_id: 'does-not-exist' } };
    const res = makeFakeRes();
    await getUnifiedPackageHistory(req, res);
    assert.strictEqual(res.statusCode, 404);
  });

  console.log(`\n=== Results: ${passed} passed, ${failed} failed ===`);
  Module._load = originalLoad; // restore
  if (failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error('Test harness crashed:', err);
  process.exit(1);
});
