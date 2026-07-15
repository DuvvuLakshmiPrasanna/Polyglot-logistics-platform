'use strict';

const logger = require('../logger');
const { upsertDriverLocation } = require('../db/neo4j');

/**
 * Handles DRIVER_LOCATION_UPDATE events by persisting them to the graph store.
 * Creates/updates Driver and Zone nodes and a LOCATED_IN relationship.
 */
async function handleDriverLocationUpdate(event) {
  const { payload, timestamp } = event;
  const { driver_id, location, zone_id } = payload || {};

  if (!driver_id || !zone_id || !location) {
    logger.error(
      `[driver-location-handler] malformed payload, missing driver_id/zone_id/location: ${JSON.stringify(
        payload
      )}`
    );
    return;
  }

  try {
    await upsertDriverLocation({
      driver_id,
      lat: location.lat,
      lon: location.lon,
      zone_id,
      timestamp,
    });
    logger.info(
      `[driver-location-handler] persisted location for driver=${driver_id} zone=${zone_id}`
    );
  } catch (err) {
    logger.error(`[driver-location-handler] failed to persist to graph store: ${err.message}`);
  }
}

module.exports = { handleDriverLocationUpdate };
