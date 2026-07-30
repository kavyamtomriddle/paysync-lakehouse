/**
 * postgresDataSource.js
 *
 * Reads settlement data from Postgres tables that an external pipeline
 * (Spark Structured Streaming -> Hudi -> Postgres sink, orchestrated by
 * Airflow, or whatever your Gold-layer job actually writes) populates.
 *
 * This file owns ZERO opinions about how that pipeline works internally —
 * it only depends on the table/column contract below. If your Spark job
 * writes different table or column names, change the constants in
 * TABLES / COLUMNS and nothing else in this file needs to change.
 *
 * Because upstream is a micro-batch pipeline (not an event stream), real-time
 * updates here are poll-and-diff against `updated_at`, not push-on-write.
 * If you DO have a true event source (e.g. Kafka topic the Node process can
 * also consume), that's a different integration than this file — ask and
 * I'll wire a Kafka consumer path alongside this one instead of polling.
 */

const { Pool } = require('pg');

const TABLES = {
  transactions: 'transactions',
  goldMetrics: 'gold_metrics',
  goldTopMerchants: 'gold_top_merchants',
};

const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 4000);

class PostgresDataSource {
  constructor() {
    this.pool = new Pool({
      connectionString: process.env.DATABASE_URL,
      // If you're not using DATABASE_URL, set PGHOST/PGUSER/PGPASSWORD/PGDATABASE/PGPORT
      // instead — the `pg` library picks those up automatically too.
    });
    this._pollTimer = null;
    this._lastSeenUpdatedAt = new Date(0);
    this._onUpdateCallback = null;
    this._onMetricsCallback = null;
  }

  async init() {
    // Fail fast with a clear error if the connection or table shape is wrong,
    // rather than surfacing a confusing error on the first API request.
    await this.pool.query(`SELECT 1`);
    try {
      await this.pool.query(`SELECT reference_id, status, updated_at FROM ${TABLES.transactions} LIMIT 1`);
    } catch (err) {
      throw new Error(
        `Could not query "${TABLES.transactions}" with expected columns ` +
          `(reference_id, status, updated_at, ...). Update TABLES/COLUMNS in ` +
          `postgresDataSource.js to match your actual schema. Original error: ${err.message}`
      );
    }
  }

  async getTransactions({ tier, status, limit = 100 } = {}) {
    const clauses = [];
    const params = [];

    if (tier) {
      params.push(tier.toUpperCase());
      clauses.push(`tier = $${params.length}`);
    }
    if (status) {
      params.push(status.toUpperCase());
      clauses.push(`status = $${params.length}`);
    }

    const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
    params.push(Number(limit));

    const { rows } = await this.pool.query(
      `SELECT
         reference_id   AS "referenceId",
         merchant_id    AS "merchantId",
         merchant_name  AS "merchantName",
         tier,
         amount::float8 AS amount,
         currency,
         bank,
         status,
         created_at     AS "createdAt",
         settled_at     AS "settledAt",
         settlement_latency_ms AS "settlementLatencyMs",
         bank_amount::float8 AS "bankAmount",
         note
       FROM ${TABLES.transactions}
       ${where}
       ORDER BY created_at DESC
       LIMIT $${params.length}`,
      params
    );
    return rows;
  }

  async getReconciliationSummary() {
    const { rows: statusRows } = await this.pool.query(
      `SELECT status, COUNT(*)::int AS count FROM ${TABLES.transactions} GROUP BY status`
    );
    const { rows: tierRows } = await this.pool.query(
      `SELECT tier,
              COUNT(*)::int AS total,
              COUNT(*) FILTER (WHERE status = 'MATCHED')::int AS matched
       FROM ${TABLES.transactions}
       GROUP BY tier`
    );

    const byStatus = { PENDING: 0, MATCHED: 0, UNMATCHED: 0, DISPUTED: 0, FAILED: 0 };
    let total = 0;
    for (const r of statusRows) {
      byStatus[r.status] = r.count;
      total += r.count;
    }

    const byTier = { GOLD: { total: 0, matched: 0 }, SILVER: { total: 0, matched: 0 }, BRONZE: { total: 0, matched: 0 } };
    for (const r of tierRows) {
      if (byTier[r.tier]) byTier[r.tier] = { total: r.total, matched: r.matched };
    }

    return { total, byStatus, byTier };
  }

  async getGoldMetrics() {
    const { rows } = await this.pool.query(
      `SELECT
         transaction_count      AS "transactionCount",
         total_volume::float8   AS "totalVolume",
         matched_volume::float8 AS "matchedVolume",
         matched_count          AS "matchedCount",
         disputed_count         AS "disputedCount",
         failed_count           AS "failedCount",
         pending_count          AS "pendingCount",
         success_rate_pct::float8 AS "successRatePct",
         avg_settlement_latency_ms AS "avgSettlementLatencyMs",
         sla_compliance_pct::float8 AS "slaCompliancePct",
         sla_window_ms          AS "slaWindowMs",
         generated_at           AS "generatedAt"
       FROM ${TABLES.goldMetrics}
       ORDER BY generated_at DESC
       LIMIT 1`
    );

    if (rows.length === 0) {
      return { tier: 'GOLD', transactionCount: 0, totalVolume: 0, topMerchants: [], generatedAt: Date.now() };
    }

    const latest = rows[0];

    const { rows: merchantRows } = await this.pool.query(
      `SELECT merchant_id AS "merchantId", merchant_name AS "merchantName", volume::float8 AS volume, txn_count AS "count"
       FROM ${TABLES.goldTopMerchants}
       ORDER BY generated_at DESC, volume DESC
       LIMIT 5`
    );

    return { tier: 'GOLD', ...latest, topMerchants: merchantRows };
  }

  /**
   * Registers callbacks and starts the poll loop.
   * onUpdate(txn) fires once per changed/new transaction row since last poll.
   * onMetrics(summary, gold) fires once per poll cycle with fresh aggregates.
   */
  startRealtime({ onUpdate, onMetrics }) {
    this._onUpdateCallback = onUpdate;
    this._onMetricsCallback = onMetrics;
    if (this._pollTimer) return;
    this._pollTimer = setInterval(() => this._pollOnce(), POLL_INTERVAL_MS);
  }

  async _pollOnce() {
    try {
      const { rows } = await this.pool.query(
        `SELECT
           reference_id   AS "referenceId",
           merchant_id    AS "merchantId",
           merchant_name  AS "merchantName",
           tier,
           amount::float8 AS amount,
           currency,
           bank,
           status,
           created_at     AS "createdAt",
           settled_at     AS "settledAt",
           settlement_latency_ms AS "settlementLatencyMs",
           bank_amount::float8 AS "bankAmount",
           note,
           updated_at     AS "updatedAt"
         FROM ${TABLES.transactions}
         WHERE updated_at > $1
         ORDER BY updated_at ASC
         LIMIT 500`,
        [this._lastSeenUpdatedAt]
      );

      if (rows.length > 0) {
        this._lastSeenUpdatedAt = rows[rows.length - 1].updatedAt;
        for (const txn of rows) {
          this._onUpdateCallback?.(txn);
        }
      }

      const [summary, gold] = await Promise.all([this.getReconciliationSummary(), this.getGoldMetrics()]);
      this._onMetricsCallback?.(summary, gold);
    } catch (err) {
      console.error('[postgresDataSource] poll error:', err.message);
    }
  }

  stopRealtime() {
    clearInterval(this._pollTimer);
    this._pollTimer = null;
  }
}

module.exports = { PostgresDataSource, TABLES };
