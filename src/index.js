'use strict';

require('dotenv').config();

const path = require('path');
const logger = require('./logger');
const { connectPostgres } = require('./db/postgres');
const { connectMongo } = require('./db/mongo');
const { connectNeo4j } = require('./db/neo4j');
const { ingestEventsLog } = require('./ingest');
const { runReconciliation, startReconciliationLoop } = require('./reconciliation');
const { startServer } = require('./api/server');

const EVENTS_LOG_PATH = process.env.EVENTS_LOG_PATH || path.join(__dirname, '..', 'events.log');
const RECONCILIATION_INTERVAL_MS = Number(process.env.RECONCILIATION_INTERVAL_MS) || 15000;
const PORT = Number(process.env.PORT) || 3000;

async function main() {
  logger.info('=== Logistics Polyglot Persistence Event Router starting up ===');

  // 1. Connect to all three data stores (each with its own retry/backoff logic).
  await connectPostgres();
  await connectMongo();
  await connectNeo4j();
  logger.info('[startup] all three data stores connected and schemas verified');

  // 2. Ingest the event log from start to finish (sequential, single pass).
  await ingestEventsLog(EVENTS_LOG_PATH);

  // 3. Run reconciliation once immediately after ingestion, so any billing
  //    events resolved later in the same log (or already-delivered packages)
  //    get flushed out of the retry queue right away...
  await runReconciliation();

  // 4. ...then keep reconciling periodically in the background, so events
  //    that become valid later (e.g. a DELIVERED status arriving in a
  //    subsequent log/ingestion or via future events) still get flushed.
  startReconciliationLoop(RECONCILIATION_INTERVAL_MS);

  // 5. Start the unified query API.
  startServer(PORT);

  logger.info('=== Startup complete: ingestion done, reconciliation loop running, API live ===');
}

main().catch((err) => {
  logger.error(`[fatal] application failed to start: ${err.stack || err.message}`);
  process.exit(1);
});
