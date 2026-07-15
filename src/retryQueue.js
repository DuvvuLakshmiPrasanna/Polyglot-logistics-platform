'use strict';

const fs = require('fs/promises');
const logger = require('./logger');

const RETRY_QUEUE_PATH = process.env.RETRY_QUEUE_PATH || './retry_queue.json';

// Simple in-process mutex so concurrent read-modify-write calls to the retry
// queue file (append during ingestion vs. reconciliation loop) don't clobber
// each other. Ingestion in this project is sequential, but the reconciliation
// loop runs on a timer, so this guards against overlap.
let queueLock = Promise.resolve();

async function withLock(fn) {
  const run = queueLock.then(fn, fn);
  queueLock = run.catch(() => {});
  return run;
}

async function readQueue() {
  try {
    const raw = await fs.readFile(RETRY_QUEUE_PATH, 'utf-8');
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    logger.error(`[retry-queue] failed to read/parse ${RETRY_QUEUE_PATH}: ${err.message}`);
    return [];
  }
}

async function writeQueue(events) {
  await fs.writeFile(RETRY_QUEUE_PATH, JSON.stringify(events, null, 2), 'utf-8');
}

async function appendToRetryQueue(event) {
  return withLock(async () => {
    const queue = await readQueue();
    queue.push(event);
    await writeQueue(queue);
    logger.info(
      `[retry-queue] appended invoice=${event.payload?.invoice_id} to ${RETRY_QUEUE_PATH} (queue size=${queue.length})`
    );
  });
}

async function replaceQueue(events) {
  return withLock(async () => writeQueue(events));
}

module.exports = {
  RETRY_QUEUE_PATH,
  readQueue,
  writeQueue,
  appendToRetryQueue,
  replaceQueue,
};
