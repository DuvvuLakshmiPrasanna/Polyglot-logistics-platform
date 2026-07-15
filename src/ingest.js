'use strict';

const fs = require('fs');
const readline = require('readline');
const logger = require('./logger');

const { handleDriverLocationUpdate } = require('./handlers/driverLocationHandler');
const { handlePackageStatusChange } = require('./handlers/packageStatusHandler');
const { handleBillingEvent } = require('./handlers/billingHandler');

// Dispatch table mapping event.type -> handler function.
const HANDLERS = {
  DRIVER_LOCATION_UPDATE: handleDriverLocationUpdate,
  PACKAGE_STATUS_CHANGE: handlePackageStatusChange,
  BILLING_EVENT: handleBillingEvent,
};

/**
 * Reads the event log line by line (simulating consumption from a Kafka-like
 * stream) and routes each event to the correct handler based on its `type`.
 * Malformed JSON lines are logged as errors and skipped -- ingestion never
 * crashes the process because of bad input.
 *
 * Processing is intentionally sequential (see project FAQ): this keeps the
 * ordering/consistency semantics easy to reason about and is sufficient for
 * this project's scale.
 */
async function ingestEventsLog(filePath) {
  if (!fs.existsSync(filePath)) {
    logger.warn(`[ingest] events log not found at ${filePath}. Skipping ingestion.`);
    return { total: 0, processed: 0, errors: 0 };
  }

  const rl = readline.createInterface({
    input: fs.createReadStream(filePath, { encoding: 'utf-8' }),
    crlfDelay: Infinity,
  });

  let total = 0;
  let processed = 0;
  let errors = 0;

  for await (const rawLine of rl) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    total++;

    let event;
    try {
      event = JSON.parse(line);
    } catch (err) {
      errors++;
      logger.error(`[ingest] malformed JSON on line ${total}, skipping: ${err.message}`);
      continue;
    }

    const handler = HANDLERS[event.type];
    if (!handler) {
      errors++;
      logger.error(`[ingest] unknown event type "${event.type}" on line ${total}, skipping.`);
      continue;
    }

    try {
      await handler(event);
      processed++;
    } catch (err) {
      errors++;
      logger.error(`[ingest] handler for type=${event.type} threw on line ${total}: ${err.message}`);
      // Continue processing subsequent lines regardless of this failure.
    }
  }

  logger.info(
    `[ingest] finished processing ${filePath}: total=${total}, processed=${processed}, errors=${errors}`
  );
  return { total, processed, errors };
}

module.exports = { ingestEventsLog, HANDLERS };
