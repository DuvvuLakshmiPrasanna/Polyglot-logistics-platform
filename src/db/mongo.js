'use strict';

const { MongoClient } = require('mongodb');
const logger = require('../logger');

let client = null;
let db = null;

async function connectMongo({ retries = 20, delayMs = 3000 } = {}) {
  const uri = process.env.MONGO_URI;

  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
      await client.connect();
      await client.db().command({ ping: 1 });
      db = client.db(); // uses the db from the connection string / MONGO_INITDB_DATABASE
      logger.info(`[mongo] connected (attempt ${attempt})`);
      await db.collection('packages').createIndex({ package_id: 1 }, { unique: true });
      return db;
    } catch (err) {
      logger.warn(`[mongo] connection attempt ${attempt}/${retries} failed: ${err.message}`);
      if (attempt === retries) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  return db;
}

/**
 * Upsert a package status event into the packages collection, appending it
 * to the status_history array (creating the document if it doesn't exist).
 */
async function appendPackageStatus({ package_id, status, timestamp, location, driver_id }) {
  const historyEntry = { status, timestamp, location, driver_id };
  const result = await db.collection('packages').updateOne(
    { package_id },
    {
      $push: { status_history: historyEntry },
      $setOnInsert: { package_id },
    },
    { upsert: true }
  );
  return result;
}

async function getPackageById(package_id) {
  return db.collection('packages').findOne({ package_id });
}

/**
 * Returns true if the package's status_history contains a DELIVERED entry.
 */
async function isPackageDelivered(package_id) {
  const pkg = await getPackageById(package_id);
  if (!pkg || !Array.isArray(pkg.status_history)) return false;
  return pkg.status_history.some((h) => h.status === 'DELIVERED');
}

function getDb() {
  if (!db) throw new Error('Mongo db not initialized. Call connectMongo() first.');
  return db;
}

module.exports = {
  connectMongo,
  appendPackageStatus,
  getPackageById,
  isPackageDelivered,
  getDb,
};
