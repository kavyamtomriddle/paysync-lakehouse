/**
 * server.js
 *
 * Node/Express backend for the settlement dashboard.
 *
 * Data source is Postgres by default -- the tables your Spark Gold job
 * (or whatever writes `transactions` / `gold_metrics` / `gold_top_merchants`)
 * populates. See postgresDataSource.js for the exact column contract.
 *
 * Set USE_MOCK=true to fall back to the in-memory simulator for local UI
 * work when the real pipeline isn't running (e.g. Docker Compose stack down).
 *
 * Routes:
 *   GET  /api/health
 *   GET  /api/transactions?tier=GOLD&status=MATCHED&limit=50
 *   GET  /api/reconciliation/summary
 *   GET  /api/metrics/gold
 *
 * Real-time:
 *   WS   /ws   -> { type: 'created' | 'updated', txn } as rows change,
 *                 plus periodic { type: 'metrics', summary, gold } snapshots.
 *                 (Postgres mode: poll-and-diff on `updated_at`, since the
 *                  upstream pipeline is micro-batch, not an event stream.)
 */

const express = require('express');
const cors = require('cors');
const http = require('http');
const { WebSocketServer } = require('ws');

const USE_MOCK = String(process.env.USE_MOCK || '').toLowerCase() === 'true';
const PORT = process.env.PORT || 4000;
const METRICS_BROADCAST_INTERVAL_MS = 3000;

const app = express();
app.use(cors());
app.use(express.json());

let dataSource;
let getAll, getSummary, getGold;

async function setupDataSource() {
  if (USE_MOCK) {
    const { LedgerSimulator } = require('./ledgerSimulator');
    const sim = new LedgerSimulator({ maxHistory: 1000 });
    dataSource = sim;
    getAll = (opts) => sim.getAll(opts);
    getSummary = () => sim.getReconciliationSummary();
    getGold = () => sim.getGoldMetrics();
    sim.start();
    console.log('[server] USE_MOCK=true -- serving in-memory simulated data, not Postgres');
    return { realtimeMode: 'mock' };
  }

  const { PostgresDataSource } = require('./postgresDataSource');
  const pg = new PostgresDataSource();
  await pg.init();
  dataSource = pg;
  getAll = (opts) => pg.getTransactions(opts);
  getSummary = () => pg.getReconciliationSummary();
  getGold = () => pg.getGoldMetrics();
  console.log('[server] Connected to Postgres -- serving live Gold-layer data');
  return { realtimeMode: 'postgres' };
}

// ---------- REST routes ----------

app.get('/api/health', async (req, res) => {
  try {
    await getSummary();
    res.json({ status: 'ok', uptimeSeconds: Math.round(process.uptime()), mode: USE_MOCK ? 'mock' : 'postgres' });
  } catch (err) {
    res.status(503).json({ status: 'degraded', error: err.message });
  }
});

app.get('/api/transactions', async (req, res) => {
  const { tier, status, limit } = req.query;
  try {
    const data = await getAll({ tier, status, limit });
    res.json({ count: data.length, transactions: data });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/reconciliation/summary', async (req, res) => {
  try {
    res.json(await getSummary());
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/metrics/gold', async (req, res) => {
  try {
    res.json(await getGold());
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ---------- HTTP + WebSocket server ----------

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

function broadcast(payload) {
  const data = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === client.OPEN) client.send(data);
  });
}

wss.on('connection', async (ws) => {
  try {
    const [transactions, summary, gold] = await Promise.all([
      getAll({ limit: 100 }),
      getSummary(),
      getGold(),
    ]);
    ws.send(JSON.stringify({ type: 'snapshot', transactions, summary, gold }));
  } catch (err) {
    ws.send(JSON.stringify({ type: 'error', message: err.message }));
  }
});

async function main() {
  const { realtimeMode } = await setupDataSource();

  if (realtimeMode === 'mock') {
    dataSource.on('transaction', (event) => broadcast(event));
    setInterval(async () => {
      broadcast({ type: 'metrics', summary: await getSummary(), gold: await getGold() });
    }, METRICS_BROADCAST_INTERVAL_MS);
  } else {
    dataSource.startRealtime({
      onUpdate: (txn) => broadcast({ type: 'updated', txn }),
      onMetrics: (summary, gold) => broadcast({ type: 'metrics', summary, gold }),
    });
  }

  server.listen(PORT, () => {
    console.log(`Settlement engine backend listening on http://localhost:${PORT} (mode: ${realtimeMode})`);
    console.log(`WebSocket feed available at ws://localhost:${PORT}/ws`);
  });
}

main().catch((err) => {
  console.error('[server] Failed to start:', err.message);
  process.exit(1);
});
