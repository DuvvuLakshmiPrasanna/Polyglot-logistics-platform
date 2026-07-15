'use strict';

const logger = require('../logger');
const { getPackageById } = require('../db/mongo');
const { getInvoicesByPackageId } = require('../db/postgres');
const { getDriverZone } = require('../db/neo4j');

/**
 * GET /query/package/:package_id
 *
 * Fans out to all three data stores, normalizes each result into a common
 * shape, merges them into a single list, sorts by timestamp ascending, and
 * returns the unified history for the given package.
 */
async function getUnifiedPackageHistory(req, res) {
  const { package_id } = req.params;

  try {
    // --- Query 1: Document store (package status history) ---
    const pkg = await getPackageById(package_id);
    const documentEvents = (pkg?.status_history || []).map((h) => ({
      source_system: 'document_store',
      timestamp: h.timestamp,
      event_details: {
        status: h.status,
        location: h.location,
        driver_id: h.driver_id,
      },
    }));

    // --- Query 2: Relational store (billing / invoices) ---
    const invoices = await getInvoicesByPackageId(package_id);
    const relationalEvents = invoices.map((inv) => ({
      source_system: 'relational_store',
      timestamp: new Date(inv.created_at).toISOString(),
      event_details: {
        invoice_id: inv.invoice_id,
        customer_id: inv.customer_id,
        amount: Number(inv.amount),
        status: inv.status,
      },
    }));

    // --- Query 3: Graph store (driver's last known zone/location) ---
    // Two-step lookup: find the driver_id referenced anywhere in the package's
    // status history (preferring the DELIVERED entry), then look up that
    // driver's latest LOCATED_IN relationship in the graph store.
    let graphEvents = [];
    const driverId = findRelevantDriverId(pkg);
    if (driverId) {
      const driverZone = await getDriverZone(driverId);
      if (driverZone) {
        graphEvents = [
          {
            source_system: 'graph_store',
            timestamp: driverZone.lastUpdated,
            event_details: {
              driver_id: driverZone.driverId,
              zone_id: driverZone.zoneId,
              latitude: driverZone.latitude,
              longitude: driverZone.longitude,
            },
          },
        ];
      }
    }

    if (documentEvents.length === 0 && relationalEvents.length === 0 && graphEvents.length === 0) {
      return res.status(404).json({ error: `No data found for package_id "${package_id}"` });
    }

    const unified = [...documentEvents, ...relationalEvents, ...graphEvents].sort(
      (a, b) => new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime()
    );

    return res.status(200).json(unified);
  } catch (err) {
    logger.error(`[query-handler] failed to build unified history: ${err.message}`);
    return res.status(500).json({ error: 'Internal server error while building unified history' });
  }
}

/**
 * Prefer the driver_id attached to the DELIVERED status entry (the most
 * "final" state); fall back to the most recent entry that has a driver_id.
 */
function findRelevantDriverId(pkg) {
  if (!pkg || !Array.isArray(pkg.status_history)) return null;
  const delivered = [...pkg.status_history].reverse().find((h) => h.status === 'DELIVERED' && h.driver_id);
  if (delivered) return delivered.driver_id;
  const anyWithDriver = [...pkg.status_history].reverse().find((h) => h.driver_id);
  return anyWithDriver ? anyWithDriver.driver_id : null;
}

module.exports = { getUnifiedPackageHistory };
