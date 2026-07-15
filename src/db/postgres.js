'use strict';

const { Pool } = require('pg');
const logger = require('../logger');

let pool = null;

/**
 * Wait for Postgres to accept connections, then ensure the invoices table exists.
 * Retries with backoff so the app is resilient even if depends_on/healthcheck
 * ordering is bypassed (e.g. running the app outside docker-compose).
 */
async function connectPostgres({ retries = 20, delayMs = 3000 } = {}) {
  const connectionString = process.env.DATABASE_URL;
  pool = new Pool({ connectionString });

  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      await pool.query('SELECT 1');
      logger.info(`[postgres] connected (attempt ${attempt})`);
      await ensureSchema();
      return pool;
    } catch (err) {
      logger.warn(`[postgres] connection attempt ${attempt}/${retries} failed: ${err.message}`);
      if (attempt === retries) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  return pool;
}

async function ensureSchema() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS invoices (
      invoice_id   VARCHAR(255) PRIMARY KEY,
      package_id   VARCHAR(255) NOT NULL,
      customer_id  VARCHAR(255),
      amount       NUMERIC(12, 2) NOT NULL,
      status       VARCHAR(50) NOT NULL DEFAULT 'ISSUED',
      created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
      CONSTRAINT uq_invoices_invoice_id UNIQUE (invoice_id)
    );
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_invoices_package_id ON invoices (package_id);`);
  logger.info('[postgres] schema verified (invoices table ready)');
}

/**
 * Insert a billing record. Relies on the UNIQUE constraint on invoice_id to
 * guarantee atomicity/idempotency for duplicate events (Postgres error code 23505).
 * Returns { inserted: boolean, duplicate: boolean }
 */
async function insertInvoice({ invoice_id, package_id, customer_id, amount, timestamp }) {
  try {
    await pool.query(
      `INSERT INTO invoices (invoice_id, package_id, customer_id, amount, status, created_at)
       VALUES ($1, $2, $3, $4, 'BILLED', $5)`,
      [invoice_id, package_id, customer_id, amount, timestamp || new Date().toISOString()]
    );
    return { inserted: true, duplicate: false };
  } catch (err) {
    if (err.code === '23505') {
      logger.error(
        `[postgres] duplicate key violation: invoice_id "${invoice_id}" already exists. Insertion skipped.`
      );
      return { inserted: false, duplicate: true };
    }
    throw err;
  }
}

async function getInvoicesByPackageId(package_id) {
  const { rows } = await pool.query(
    `SELECT invoice_id, package_id, customer_id, amount, status, created_at
     FROM invoices WHERE package_id = $1 ORDER BY created_at ASC`,
    [package_id]
  );
  return rows;
}

function getPool() {
  if (!pool) throw new Error('Postgres pool not initialized. Call connectPostgres() first.');
  return pool;
}

module.exports = {
  connectPostgres,
  insertInvoice,
  getInvoicesByPackageId,
  getPool,
};
