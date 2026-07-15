'use strict';

const logger = require('../logger');
const { isPackageDelivered } = require('../db/mongo');
const { insertInvoice } = require('../db/postgres');
const { appendToRetryQueue } = require('../retryQueue');

/**
 * Handles BILLING_EVENT events.
 *
 * Eventual consistency rule: a billing event may only be committed to the
 * relational store once the referenced package has been marked DELIVERED
 * in the document store. If that precondition is not yet met (e.g. the
 * DELIVERED event has not arrived / been processed yet), the event is
 * parked in retry_queue.json for later reconciliation instead of being
 * dropped or written prematurely.
 */
async function handleBillingEvent(event) {
  const { payload, timestamp } = event;
  const { invoice_id, package_id, customer_id, amount } = payload || {};

  if (!invoice_id || !package_id || amount === undefined) {
    logger.error(
      `[billing-handler] malformed payload, missing invoice_id/package_id/amount: ${JSON.stringify(
        payload
      )}`
    );
    return;
  }

  try {
    const delivered = await isPackageDelivered(package_id);

    if (!delivered) {
      logger.warn(
        `[billing-handler] package=${package_id} not yet DELIVERED. Deferring invoice=${invoice_id} to retry queue.`
      );
      await appendToRetryQueue(event);
      return;
    }

    const { inserted, duplicate } = await insertInvoice({
      invoice_id,
      package_id,
      customer_id,
      amount,
      timestamp,
    });

    if (inserted) {
      logger.info(`[billing-handler] invoice=${invoice_id} persisted for package=${package_id}`);
    } else if (duplicate) {
      // Duplicate is already logged with details inside insertInvoice(); nothing further to do.
    }
  } catch (err) {
    logger.error(`[billing-handler] failed to process billing event: ${err.message}`);
  }
}

module.exports = { handleBillingEvent };
