'use strict';

const logger = require('./logger');
const { isPackageDelivered } = require('./db/mongo');
const { insertInvoice } = require('./db/postgres');
const { readQueue, replaceQueue } = require('./retryQueue');

/**
 * Reads retry_queue.json, re-checks each event's precondition (package
 * DELIVERED in the document store), and if now satisfied, inserts the
 * invoice into Postgres and removes the event from the queue. Any events
 * whose precondition is still not met are written back to the queue file.
 *
 * Returns { processed: number, remaining: number }
 */
async function runReconciliation() {
  const queue = await readQueue();

  if (queue.length === 0) {
    logger.info('[reconciliation] retry queue empty, nothing to do');
    return { processed: 0, remaining: 0 };
  }

  logger.info(`[reconciliation] starting pass over ${queue.length} queued event(s)`);

  const stillPending = [];
  let processed = 0;

  for (const event of queue) {
    const { payload, timestamp } = event;
    const { invoice_id, package_id, customer_id, amount } = payload || {};

    try {
      const delivered = await isPackageDelivered(package_id);
      if (!delivered) {
        stillPending.push(event);
        continue;
      }

      const { inserted, duplicate } = await insertInvoice({
        invoice_id,
        package_id,
        customer_id,
        amount,
        timestamp,
      });

      if (inserted) {
        processed++;
        logger.info(
          `[reconciliation] package=${package_id} now DELIVERED. invoice=${invoice_id} inserted and removed from retry queue.`
        );
      } else if (duplicate) {
        // Already logged inside insertInvoice(). Treat as resolved (drop from queue)
        // since a record for this invoice_id already exists.
        processed++;
      }
    } catch (err) {
      logger.error(
        `[reconciliation] error reprocessing invoice=${invoice_id}: ${err.message}. Keeping in queue.`
      );
      stillPending.push(event);
    }
  }

  await replaceQueue(stillPending);
  logger.info(
    `[reconciliation] pass complete: processed=${processed}, remaining=${stillPending.length}`
  );

  return { processed, remaining: stillPending.length };
}

/**
 * Starts a background interval that periodically runs the reconciliation pass.
 * Returns the interval handle so callers can clearInterval() on shutdown.
 */
function startReconciliationLoop(intervalMs) {
  logger.info(`[reconciliation] background loop started (every ${intervalMs}ms)`);
  return setInterval(() => {
    runReconciliation().catch((err) =>
      logger.error(`[reconciliation] unexpected error in background loop: ${err.message}`)
    );
  }, intervalMs);
}

module.exports = { runReconciliation, startReconciliationLoop };
