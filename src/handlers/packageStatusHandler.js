'use strict';

const logger = require('../logger');
const { appendPackageStatus } = require('../db/mongo');

/**
 * Handles PACKAGE_STATUS_CHANGE events by appending them to the package's
 * status_history array in the document store (upserting the document if
 * it does not yet exist).
 */
async function handlePackageStatusChange(event) {
  const { payload, timestamp } = event;
  const { package_id, status, location, driver_id } = payload || {};

  if (!package_id || !status) {
    logger.error(
      `[package-status-handler] malformed payload, missing package_id/status: ${JSON.stringify(
        payload
      )}`
    );
    return;
  }

  try {
    await appendPackageStatus({ package_id, status, timestamp, location, driver_id });
    logger.info(
      `[package-status-handler] appended status=${status} for package=${package_id}`
    );
  } catch (err) {
    logger.error(`[package-status-handler] failed to persist to document store: ${err.message}`);
  }
}

module.exports = { handlePackageStatusChange };
