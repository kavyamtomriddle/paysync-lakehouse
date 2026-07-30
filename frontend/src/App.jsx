import React, { useEffect, useRef, useState, useCallback } from 'react';

const WS_URL = import.meta.env.VITE_WS_URL || 'ws://localhost:4000/ws';
const API_BASE = import.meta.env.VITE_API_BASE || 'http://localhost:4000';

const STATUS_COLORS = {
  MATCHED: '#3ddc97',
  PENDING: '#e8a33d',
  UNMATCHED: '#e8825d',
  DISPUTED: '#b98bf0',
  FAILED: '#e14b4b',
};

const STATUS_ORDER = ['MATCHED', 'PENDING', 'UNMATCHED', 'DISPUTED', 'FAILED'];

function formatINR(amount) {
  if (amount === null || amount === undefined) return '—';
  return `₹${amount.toLocaleString('en-IN', { maximumFractionDigits: 0 })}`;
}

function formatMs(ms) {
  if (ms === null || ms === undefined) return '—';
  return ms >= 1000 ? `${(ms / 1000).toFixed(1)}s` : `${ms}ms`;
}

function timeAgo(ts) {
  const diff = Math.max(0, Date.now() - ts);
  if (diff < 1000) return 'just now';
  if (diff < 60000) return `${Math.floor(diff / 1000)}s ago`;
  return `${Math.floor(diff / 60000)}m ago`;
}

export default function App() {
  const [connected, setConnected] = useState(false);
  const [transactions, setTransactions] = useState([]);
  const [summary, setSummary] = useState(null);
  const [gold, setGold] = useState(null);
  const [liveFeed, setLiveFeed] = useState([]);
  const [statusFilter, setStatusFilter] = useState(null);
  const wsRef = useRef(null);
  const reconnectTimer = useRef(null);

  const upsertTransaction = useCallback((txn) => {
    setTransactions((prev) => {
      const idx = prev.findIndex((t) => t.referenceId === txn.referenceId);
      if (idx === -1) return [txn, ...prev].slice(0, 200);
      const next = prev.slice();
      next[idx] = txn;
      return next;
    });
  }, []);

  const pushLiveFeed = useCallback((txn, eventType) => {
    setLiveFeed((prev) => [{ ...txn, eventType, feedKey: `${txn.referenceId}-${eventType}-${Date.now()}` }, ...prev].slice(0, 40));
  }, []);

  useEffect(() => {
    let cancelled = false;

    async function fetchFallback() {
      try {
        const [txRes, summaryRes, goldRes] = await Promise.all([
          fetch(`${API_BASE}/api/transactions?limit=100`).then((r) => r.json()),
          fetch(`${API_BASE}/api/reconciliation/summary`).then((r) => r.json()),
          fetch(`${API_BASE}/api/metrics/gold`).then((r) => r.json()),
        ]);
        if (cancelled) return;
        setTransactions(txRes.transactions || []);
        setSummary(summaryRes);
        setGold(goldRes);
      } catch (err) {
        // backend not reachable; leave UI in its current state
      }
    }

    function connect() {
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;

      ws.onopen = () => setConnected(true);

      ws.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        if (msg.type === 'snapshot') {
          setTransactions(msg.transactions || []);
          setSummary(msg.summary);
          setGold(msg.gold);
        } else if (msg.type === 'created' || msg.type === 'updated') {
          upsertTransaction(msg.txn);
          pushLiveFeed(msg.txn, msg.type);
        } else if (msg.type === 'metrics') {
          setSummary(msg.summary);
          setGold(msg.gold);
        }
      };

      ws.onclose = () => {
        setConnected(false);
        reconnectTimer.current = setTimeout(connect, 2500);
      };

      ws.onerror = () => {
        ws.close();
      };
    }

    fetchFallback();
    connect();

    return () => {
      cancelled = true;
      clearTimeout(reconnectTimer.current);
      wsRef.current?.close();
    };
  }, [upsertTransaction, pushLiveFeed]);

  const visibleTransactions = statusFilter
    ? transactions.filter((t) => t.status === statusFilter)
    : transactions;

  const totalForBar = summary?.total || 1;

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand">
          <span className="brand-mark" />
          <div>
            <h1>Settlement Ledger</h1>
            <div className="sub">Reconciliation Console</div>
          </div>
        </div>
        <div className="conn-status">
          <span className={`dot ${connected ? 'live' : ''}`} />
          {connected ? 'Live feed connected' : 'Reconnecting…'}
        </div>
      </header>

      <main className="main">
        {/* Gold-tier metrics */}
        <section className="gold-strip">
          <div className="gold-strip-header">
            <span className="gold-seal">GOLD TIER</span>
            <h2>Settlement Metrics</h2>
          </div>

          {gold ? (
            <>
              <div className="metric-grid">
                <div className="metric">
                  <div className="value mono">{formatINR(gold.totalVolume)}</div>
                  <div className="label">Total volume</div>
                </div>
                <div className="metric">
                  <div className="value mono">{gold.transactionCount}</div>
                  <div className="label">Transactions</div>
                </div>
                <div className="metric">
                  <div className="value mono">{gold.successRatePct ?? '—'}%</div>
                  <div className="label">Match rate</div>
                </div>
                <div className="metric">
                  <div className="value mono">{formatMs(gold.avgSettlementLatencyMs)}</div>
                  <div className="label">Avg settlement time</div>
                </div>
                <div className="metric">
                  <div className="value mono">{gold.slaCompliancePct ?? '—'}%</div>
                  <div className="label">SLA compliance</div>
                </div>
                <div className="metric">
                  <div className="value mono" style={{ color: STATUS_COLORS.DISPUTED }}>
                    {gold.disputedCount}
                  </div>
                  <div className="label">Disputed</div>
                </div>
              </div>

              {gold.topMerchants?.length > 0 && (
                <div style={{ marginTop: 18 }}>
                  <div className="section-label" style={{ marginBottom: 8 }}>Top Gold merchants by volume</div>
                  {gold.topMerchants.map((m) => (
                    <div className="merchant-row" key={m.merchantId}>
                      <span>{m.merchantName}</span>
                      <span className="mono">{formatINR(m.volume)} · {m.count} txns</span>
                    </div>
                  ))}
                </div>
              )}
            </>
          ) : (
            <div className="empty-hint">Waiting for Gold-tier metrics…</div>
          )}
        </section>

        {/* Reconciliation summary bar */}
        {summary && (
          <section style={{ marginBottom: 28 }}>
            <div className="section-label">Reconciliation Status — All Tiers</div>
            <div className="status-bar">
              {STATUS_ORDER.map((s) => {
                const count = summary.byStatus[s] || 0;
                const pct = (count / totalForBar) * 100;
                return pct > 0 ? (
                  <div key={s} style={{ width: `${pct}%`, background: STATUS_COLORS[s] }} title={`${s}: ${count}`} />
                ) : null;
              })}
            </div>
            <div className="status-legend">
              {STATUS_ORDER.map((s) => (
                <span key={s}>
                  <span className="legend-swatch" style={{ background: STATUS_COLORS[s] }} />
                  {s} ({summary.byStatus[s] || 0})
                </span>
              ))}
            </div>
          </section>
        )}

        {/* Transaction table */}
        <section>
          <div className="section-label">Transactions</div>
          <div className="filters">
            <button className={!statusFilter ? 'active' : ''} onClick={() => setStatusFilter(null)}>
              All
            </button>
            {STATUS_ORDER.map((s) => (
              <button key={s} className={statusFilter === s ? 'active' : ''} onClick={() => setStatusFilter(s)}>
                {s}
              </button>
            ))}
          </div>

          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Reference</th>
                  <th>Merchant</th>
                  <th>Tier</th>
                  <th>Amount</th>
                  <th>Bank</th>
                  <th>Status</th>
                  <th>Latency</th>
                  <th>Note</th>
                </tr>
              </thead>
              <tbody>
                {visibleTransactions.length === 0 && (
                  <tr>
                    <td colSpan={8} className="empty-hint">No transactions match this filter yet.</td>
                  </tr>
                )}
                {visibleTransactions.slice(0, 60).map((t) => (
                  <tr key={t.referenceId} className={t.tier === 'GOLD' ? 'gold-row' : ''}>
                    <td>{t.referenceId.split('-').slice(0, 2).join('-')}</td>
                    <td style={{ fontFamily: 'Inter, sans-serif' }}>{t.merchantName}</td>
                    <td><span className={`tier-pill ${t.tier}`}>{t.tier}</span></td>
                    <td>{formatINR(t.amount)}</td>
                    <td>{t.bank}</td>
                    <td><span className={`badge ${t.status}`}>{t.status}</span></td>
                    <td>{formatMs(t.settlementLatencyMs)}</td>
                    <td style={{ fontFamily: 'Inter, sans-serif', color: 'var(--muted)', fontSize: 11 }}>{t.note || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </main>

      {/* Live ledger stub */}
      <aside className="stub">
        <div className="stub-title">Live ledger feed</div>
        {liveFeed.length === 0 && <div className="empty-hint">Listening for ledger events…</div>}
        {liveFeed.map((entry) => (
          <div className="stub-entry" key={entry.feedKey}>
            <div className="top-line">
              <span className={`badge ${entry.status}`}>{entry.status}</span>
              <span>{formatINR(entry.amount)}</span>
            </div>
            <div className="ref">
              {entry.merchantName} · {timeAgo(entry.createdAt)}
            </div>
          </div>
        ))}
      </aside>
    </div>
  );
}
