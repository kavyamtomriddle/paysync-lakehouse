/**
 * ledgerSimulator.js
 *
 * Simulates a financial ledger + bank-statement feed for a payment
 * settlement engine, and reconciles the two sides against each other.
 *
 * Model:
 *  - Every transaction originates as a LEDGER entry (our system of record).
 *  - A corresponding BANK entry should arrive within a settlement window.
 *  - Reconciliation compares the two sides on amount + reference.
 *
 * Statuses:
 *  - PENDING   ledger entry posted, bank entry not yet arrived (within SLA window)
 *  - MATCHED   ledger + bank entry agree on amount and reference
 *  - UNMATCHED bank entry arrived but amount/reference mismatch
 *  - DISPUTED  merchant or bank flagged the transaction (rare, random)
 *  - FAILED    bank entry never arrived, SLA window expired
 */

const { EventEmitter } = require('events');

const TIERS = ['GOLD', 'SILVER', 'BRONZE'];

const MERCHANTS = [
  { id: 'MER-1001', name: 'Aurora Retail Pvt Ltd', tier: 'GOLD' },
  { id: 'MER-1002', name: 'Nimbus Logistics', tier: 'GOLD' },
  { id: 'MER-1003', name: 'Varanasi Silk House', tier: 'GOLD' },
  { id: 'MER-1004', name: 'Ganga Foods Co.', tier: 'SILVER' },
  { id: 'MER-1005', name: 'Bharat EduTech', tier: 'SILVER' },
  { id: 'MER-1006', name: 'Kashi Electronics', tier: 'SILVER' },
  { id: 'MER-1007', name: 'Local Kirana Mart', tier: 'BRONZE' },
  { id: 'MER-1008', name: 'Riverside Cafe', tier: 'BRONZE' },
  { id: 'MER-1009', name: 'Sanskaar Books', tier: 'BRONZE' },
];

const BANKS = ['HDFC', 'ICICI', 'SBI', 'AXIS', 'KOTAK'];

const SLA_WINDOW_MS = 15000; // window within which a bank entry must arrive
const TICK_INTERVAL_MS = 1200; // how often new ledger entries are created
const RECONCILE_INTERVAL_MS = 2000; // how often reconciliation sweep runs

function randomAmount(tier) {
  const base = tier === 'GOLD' ? 50000 : tier === 'SILVER' ? 8000 : 500;
  const spread = tier === 'GOLD' ? 450000 : tier === 'SILVER' ? 40000 : 4000;
  return Math.round((base + Math.random() * spread) * 100) / 100;
}

function pick(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function makeId(prefix) {
  return `${prefix}-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
}

class LedgerSimulator extends EventEmitter {
  constructor({ maxHistory = 1000 } = {}) {
    super();
    this.maxHistory = maxHistory;
    this.transactions = new Map(); // referenceId -> transaction record
    this.order = []; // referenceId insertion order, for trimming/history
    this._tickTimer = null;
    this._reconcileTimer = null;
  }

  start() {
    if (this._tickTimer) return;
    this._tickTimer = setInterval(() => this._emitLedgerEntry(), TICK_INTERVAL_MS);
    this._reconcileTimer = setInterval(() => this._reconcileSweep(), RECONCILE_INTERVAL_MS);
    // seed a bit of history immediately so the dashboard isn't empty on load
    for (let i = 0; i < 25; i++) this._emitLedgerEntry(true);
  }

  stop() {
    clearInterval(this._tickTimer);
    clearInterval(this._reconcileTimer);
    this._tickTimer = null;
    this._reconcileTimer = null;
  }

  _emitLedgerEntry(backdated = false) {
    const merchant = pick(MERCHANTS);
    const referenceId = makeId('TXN');
    const amount = randomAmount(merchant.tier);
    const createdAt = Date.now() - (backdated ? Math.floor(Math.random() * 60000) : 0);

    const txn = {
      referenceId,
      merchantId: merchant.id,
      merchantName: merchant.name,
      tier: merchant.tier,
      amount,
      currency: 'INR',
      bank: pick(BANKS),
      status: 'PENDING',
      createdAt,
      settledAt: null,
      settlementLatencyMs: null,
      bankAmount: null,
      note: null,
    };

    this.transactions.set(referenceId, txn);
    this.order.push(referenceId);
    this._trimHistory();

    // Schedule the "bank statement side" arriving asynchronously, simulating
    // real-world settlement delay, drift, or occasional non-arrival.
    this._scheduleBankArrival(referenceId);

    this.emit('transaction', { type: 'created', txn });
  }

  _scheduleBankArrival(referenceId) {
    const roll = Math.random();

    // ~8% of transactions never get a bank-side entry -> will FAIL at SLA expiry
    if (roll < 0.08) return;

    const delay = 1500 + Math.random() * (SLA_WINDOW_MS - 1000);

    setTimeout(() => {
      const txn = this.transactions.get(referenceId);
      if (!txn || txn.status !== 'PENDING') return;

      const arrivalRoll = Math.random();
      let bankAmount = txn.amount;
      let disputed = false;

      if (arrivalRoll < 0.1) {
        // amount drift -> unmatched
        bankAmount = Math.round((txn.amount + (Math.random() > 0.5 ? 1 : -1) * (5 + Math.random() * 50)) * 100) / 100;
      } else if (arrivalRoll < 0.14) {
        // flagged as disputed by bank/merchant
        disputed = true;
      }

      const now = Date.now();
      txn.bankAmount = bankAmount;
      txn.settledAt = now;
      txn.settlementLatencyMs = now - txn.createdAt;

      if (disputed) {
        txn.status = 'DISPUTED';
        txn.note = 'Flagged by counterparty bank for manual review';
      } else if (bankAmount !== txn.amount) {
        txn.status = 'UNMATCHED';
        txn.note = `Ledger ₹${txn.amount} vs bank ₹${bankAmount}`;
      } else {
        txn.status = 'MATCHED';
      }

      this.emit('transaction', { type: 'updated', txn });
    }, delay);
  }

  _reconcileSweep() {
    const now = Date.now();
    for (const referenceId of this.order) {
      const txn = this.transactions.get(referenceId);
      if (!txn) continue;
      if (txn.status === 'PENDING' && now - txn.createdAt > SLA_WINDOW_MS) {
        txn.status = 'FAILED';
        txn.note = 'No bank-side entry within SLA window';
        txn.settledAt = now;
        txn.settlementLatencyMs = now - txn.createdAt;
        this.emit('transaction', { type: 'updated', txn });
      }
    }
  }

  _trimHistory() {
    while (this.order.length > this.maxHistory) {
      const oldest = this.order.shift();
      this.transactions.delete(oldest);
    }
  }

  getAll({ tier, status, limit } = {}) {
    let list = this.order
      .slice()
      .reverse()
      .map((id) => this.transactions.get(id))
      .filter(Boolean);

    if (tier) list = list.filter((t) => t.tier === tier.toUpperCase());
    if (status) list = list.filter((t) => t.status === status.toUpperCase());
    if (limit) list = list.slice(0, Number(limit));

    return list;
  }

  getReconciliationSummary() {
    const summary = {
      total: 0,
      byStatus: { PENDING: 0, MATCHED: 0, UNMATCHED: 0, DISPUTED: 0, FAILED: 0 },
      byTier: {
        GOLD: { total: 0, matched: 0 },
        SILVER: { total: 0, matched: 0 },
        BRONZE: { total: 0, matched: 0 },
      },
    };

    for (const referenceId of this.order) {
      const txn = this.transactions.get(referenceId);
      if (!txn) continue;
      summary.total += 1;
      summary.byStatus[txn.status] += 1;
      summary.byTier[txn.tier].total += 1;
      if (txn.status === 'MATCHED') summary.byTier[txn.tier].matched += 1;
    }

    return summary;
  }

  getGoldMetrics() {
    const goldTxns = this.getAll({ tier: 'GOLD' });
    const settled = goldTxns.filter((t) => t.settledAt !== null);
    const matched = goldTxns.filter((t) => t.status === 'MATCHED');
    const disputed = goldTxns.filter((t) => t.status === 'DISPUTED');
    const failed = goldTxns.filter((t) => t.status === 'FAILED');
    const pending = goldTxns.filter((t) => t.status === 'PENDING');

    const totalVolume = goldTxns.reduce((sum, t) => sum + t.amount, 0);
    const matchedVolume = matched.reduce((sum, t) => sum + t.amount, 0);

    const avgLatencyMs = settled.length
      ? Math.round(settled.reduce((sum, t) => sum + t.settlementLatencyMs, 0) / settled.length)
      : null;

    const withinSlaCount = settled.filter((t) => t.settlementLatencyMs <= SLA_WINDOW_MS).length;
    const slaCompliancePct = settled.length ? Math.round((withinSlaCount / settled.length) * 1000) / 10 : null;

    const byMerchant = {};
    for (const t of goldTxns) {
      if (!byMerchant[t.merchantId]) {
        byMerchant[t.merchantId] = { merchantId: t.merchantId, merchantName: t.merchantName, volume: 0, count: 0 };
      }
      byMerchant[t.merchantId].volume += t.amount;
      byMerchant[t.merchantId].count += 1;
    }

    return {
      tier: 'GOLD',
      transactionCount: goldTxns.length,
      totalVolume: Math.round(totalVolume * 100) / 100,
      matchedVolume: Math.round(matchedVolume * 100) / 100,
      matchedCount: matched.length,
      disputedCount: disputed.length,
      failedCount: failed.length,
      pendingCount: pending.length,
      successRatePct: goldTxns.length ? Math.round((matched.length / goldTxns.length) * 1000) / 10 : null,
      avgSettlementLatencyMs: avgLatencyMs,
      slaCompliancePct,
      slaWindowMs: SLA_WINDOW_MS,
      topMerchants: Object.values(byMerchant).sort((a, b) => b.volume - a.volume).slice(0, 5),
      generatedAt: Date.now(),
    };
  }
}

module.exports = { LedgerSimulator, MERCHANTS, BANKS, TIERS, SLA_WINDOW_MS };
