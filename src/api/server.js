'use strict';

const express = require('express');
const logger = require('../logger');
const { getUnifiedPackageHistory } = require('./queryHandler');
const { runReconciliation } = require('../reconciliation');

function createServer() {
  const app = express();
  app.use(express.json());

  // Health check for the app itself (useful for manual verification / future healthcheck wiring)
  app.get('/health', (req, res) => res.status(200).json({ status: 'ok' }));

  // Core unified-query endpoint (Requirement 9)
  app.get('/query/package/:package_id', getUnifiedPackageHistory);

  // Convenience endpoint to manually trigger reconciliation on demand (in addition
  // to the automatic background loop) -- handy for testing/demoing Requirement 8.
  app.post('/reconcile', async (req, res) => {
    try {
      const result = await runReconciliation();
      res.status(200).json(result);
    } catch (err) {
      logger.error(`[server] manual reconciliation trigger failed: ${err.message}`);
      res.status(500).json({ error: 'Reconciliation failed' });
    }
  });

  app.use((req, res) => res.status(404).json({ error: 'Not found' }));

  return app;
}

function startServer(port) {
  const app = createServer();
  return app.listen(port, () => {
    logger.info(`[server] listening on port ${port}`);
  });
}

module.exports = { createServer, startServer };
