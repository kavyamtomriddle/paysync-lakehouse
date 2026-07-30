# Real-Time Payment Settlement Engine

Two services:

- **backend/** — Node + Express REST API and a WebSocket feed. Reads from
  Postgres by default (a `transactions` / `gold_metrics` / `gold_top_merchants`
  contract — see below); can fall back to an in-memory mock generator with
  `USE_MOCK=true`.
- **frontend/** — React (Vite) dashboard: reconciliation status breakdown,
  Gold-tier settlement metrics, a filterable transaction table, and a live
  scrolling ledger feed.

## Run the backend

### Against Postgres (default)

```bash
cd backend
npm install
export DATABASE_URL="postgresql://user:pass@host:5432/dbname"
npm start
```

The backend expects these tables to already exist and be populated by
whatever upstream pipeline you're running (Spark job, cron script, manual
inserts — the backend doesn't care how the rows get there):

- **`transactions`** — `reference_id, merchant_id, merchant_name, tier, amount,
  currency, bank, status, created_at, settled_at, settlement_latency_ms,
  bank_amount, note, updated_at`
- **`gold_metrics`** — one row per snapshot; latest by `generated_at` is served —
  `transaction_count, total_volume, matched_volume, matched_count,
  disputed_count, failed_count, pending_count, success_rate_pct,
  avg_settlement_latency_ms, sla_compliance_pct, sla_window_ms, generated_at`
- **`gold_top_merchants`** — `merchant_id, merchant_name, volume, txn_count,
  generated_at`

If your actual pipeline uses different table or column names, edit the
constants at the top of `backend/postgresDataSource.js` — the rest of the file
doesn't need to change.

Real-time updates are **poll-and-diff on `updated_at`**, not push-on-write —
this assumes an upstream micro-batch pipeline (Spark/Airflow-style), not a
live event stream. If you have an actual event source the Node process can
subscribe to directly (a Kafka topic, a Postgres `LISTEN/NOTIFY` trigger),
that's a different integration than polling and would replace
`_pollOnce()` in `postgresDataSource.js`.

### Against the mock generator (no Postgres needed)

```bash
cd backend
npm install
USE_MOCK=true npm start
```

Runs the original in-memory ledger/bank-statement simulator
(`backend/ledgerSimulator.js`) — useful for frontend work when the real data
source isn't running.

Either mode starts on `http://localhost:4000`. Routes:

- `GET /api/health` — includes which mode (`mock` / `postgres`) is active
- `GET /api/transactions?tier=GOLD&status=MATCHED&limit=50`
- `GET /api/reconciliation/summary`
- `GET /api/metrics/gold`
- `WS  /ws` — real-time transaction + metrics events

## Run the frontend

```bash
cd frontend
npm install
npm run dev
```

Opens on `http://localhost:5173` and connects to the backend's WebSocket at
`ws://localhost:4000/ws` by default. To point at a different backend host,
set `VITE_WS_URL` and `VITE_API_BASE` env vars (e.g. in a `.env` file) before
running `npm run dev`.

## Notes on the reconciliation model

Every transaction starts `PENDING` on the ledger side. A bank-statement entry
is expected to arrive within an SLA window, resolving the transaction to:

- `MATCHED` — ledger and bank amounts agree
- `UNMATCHED` — bank entry arrived but amount differs from the ledger
- `DISPUTED` — flagged by bank/merchant for manual review
- `FAILED` — no bank-side entry arrived before the SLA window expired

Gold-tier metrics (`/api/metrics/gold`) cover merchants tagged `GOLD` and
include total/matched volume, match rate, average settlement latency, SLA
compliance %, and top merchants by volume — computed upstream and read from
`gold_metrics` / `gold_top_merchants` in Postgres mode, or computed in-process
in mock mode.

## What this repo does and doesn't contain

This repo is the **Node/Express API + React dashboard** layer, tested against
a real Postgres instance (see `backend/postgresDataSource.js` for the exact
queries). It does not include the upstream pipeline that populates those
tables — if your project also has Kafka, Spark, Hudi, and Airflow components,
those live in their own part of the monorepo and should be documented there
directly, since I only have visibility into what's shown to me in this
conversation.
