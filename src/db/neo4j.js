'use strict';

const neo4j = require('neo4j-driver');
const logger = require('../logger');

let driver = null;

async function connectNeo4j({ retries = 20, delayMs = 3000 } = {}) {
  const uri = process.env.NEO4J_URI;
  const user = process.env.NEO4J_USER;
  const password = process.env.NEO4J_PASSWORD;

  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      driver = neo4j.driver(uri, neo4j.auth.basic(user, password));
      await driver.verifyConnectivity();
      logger.info(`[neo4j] connected (attempt ${attempt})`);
      return driver;
    } catch (err) {
      logger.warn(`[neo4j] connection attempt ${attempt}/${retries} failed: ${err.message}`);
      if (attempt === retries) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  return driver;
}

/**
 * Merge a Driver node, a Zone node, and a LOCATED_IN relationship between them.
 * Also stamps the driver with the latest location + the event timestamp so the
 * unified query API can report a "last known location" event in the timeline.
 */
async function upsertDriverLocation({ driver_id, lat, lon, zone_id, timestamp }) {
  const session = driver.session();
  try {
    await session.run(
      `MERGE (d:Driver {driverId: $driver_id})
       SET d.latitude = $lat, d.longitude = $lon, d.lastUpdated = $timestamp
       MERGE (z:Zone {zoneId: $zone_id})
       MERGE (d)-[:LOCATED_IN]->(z)`,
      { driver_id, lat, lon, zone_id, timestamp }
    );
  } finally {
    await session.close();
  }
}

/**
 * Fetch a driver's current zone + last known location/timestamp.
 */
async function getDriverZone(driver_id) {
  const session = driver.session();
  try {
    const result = await session.run(
      `MATCH (d:Driver {driverId: $driver_id})-[:LOCATED_IN]->(z:Zone)
       RETURN d.driverId AS driverId, d.latitude AS latitude, d.longitude AS longitude,
              d.lastUpdated AS lastUpdated, z.zoneId AS zoneId
       LIMIT 1`,
      { driver_id }
    );
    if (result.records.length === 0) return null;
    const record = result.records[0];
    return {
      driverId: record.get('driverId'),
      latitude: record.get('latitude'),
      longitude: record.get('longitude'),
      lastUpdated: record.get('lastUpdated'),
      zoneId: record.get('zoneId'),
    };
  } finally {
    await session.close();
  }
}

function getDriver() {
  if (!driver) throw new Error('Neo4j driver not initialized. Call connectNeo4j() first.');
  return driver;
}

module.exports = {
  connectNeo4j,
  upsertDriverLocation,
  getDriverZone,
  getDriver,
};
