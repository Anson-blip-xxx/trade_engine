"""Sleek single-page FastAPI monitoring & control dashboard for Trade Engine V3.

Supports safe read-only mode when served behind a public passwordless reverse proxy
(via X-Read-Only: 1 header + nginx GET/HEAD restriction), while retaining full
Pause / Resume / Rebalance / Flatten controls over local SSH (127.0.0.1:18090).
"""

from __future__ import annotations

from datetime import datetime, timezone
import time
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from trade_v3.execution import PortfolioExecutor

HTML_PAGE = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Trade Engine V3 — 量化监控面板</title>
<style>
  :root { --bg:#0b0f17; --card:#131a26; --border:#1f2a3c; --text:#e6edf7; --muted:#8b9bb4; --green:#22c55e; --red:#ef4444; --accent:#38bdf8; --amber:#f59e0b; }
  * { box-sizing:border-box; font-family: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
  body { margin:0; background:var(--bg); color:var(--text); padding:20px; }
  .wrap { max-width:1320px; margin:0 auto; }
  header { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px; margin-bottom:20px; }
  h1 { margin:0; font-size:20px; letter-spacing:0.3px; }
  .badge { padding:4px 10px; border-radius:999px; font-size:12px; font-weight:600; background:#1e293b; color:var(--accent); }
  .badge.live { background:#3b1116; color:#fca5a5; }
  .badge.paused { background:#3b2c0d; color:var(--amber); }
  .badge.ro { background:#172554; color:#93c5fd; }
  .controls button { background:#1e293b; color:var(--text); border:1px solid var(--border); padding:7px 13px; border-radius:8px; cursor:pointer; font-size:12px; margin-left:6px; }
  .controls button:hover { border-color:var(--accent); }
  .controls button.danger { border-color:#7f1d1d; color:#fca5a5; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(195px, 1fr)); gap:12px; margin-bottom:18px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:14px 16px; }
  .label { font-size:11px; text-transform:uppercase; color:var(--muted); letter-spacing:0.6px; }
  .val { font-size:21px; font-weight:700; margin-top:6px; }
  .sub { font-size:11px; color:var(--muted); margin-top:4px; }
  .pos { color:var(--green); } .neg { color:var(--red); }
  .section { margin-bottom:18px; }
  .section h2 { font-size:13px; color:var(--muted); margin:0 0 10px 0; text-transform:uppercase; letter-spacing:0.6px; display:flex; justify-content:space-between; align-items:center; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { padding:8px 10px; text-align:left; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; font-size:11px; text-transform:uppercase; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  .pill-long { color:var(--green); font-weight:600; }
  .pill-short { color:var(--red); font-weight:600; }
  .two-col { display:grid; grid-template-columns:1.25fr 1fr; gap:14px; }
  .chart-wrap { width:100%; height:170px; position:relative; }
  svg.chart { width:100%; height:100%; display:block; }
  .gate-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(260px, 1fr)); gap:10px; }
  .gate-item { background:#0f1623; border:1px solid var(--border); border-radius:10px; padding:10px 12px; }
  .gate-top { display:flex; justify-content:space-between; align-items:center; gap:8px; font-size:12px; font-weight:600; }
  .tag-pass { color:#22c55e; } .tag-prog { color:#38bdf8; } .tag-fail { color:#ef4444; }
  .bar-bg { width:100%; height:5px; background:#1e293b; border-radius:999px; margin:7px 0 5px 0; overflow:hidden; }
  .bar-fill { height:100%; border-radius:999px; }
  @media (max-width:960px) { .two-col { grid-template-columns:1fr; } }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;">
      <h1>Trade Engine V3</h1>
      <span id="envBadge" class="badge">...</span>
      <span id="statusBadge" class="badge">...</span>
      <span id="roBadge" class="badge ro" style="display:none;">READ-ONLY PUBLIC</span>
    </div>
    <div class="controls" id="ctrlBar">
      <button onclick="postAction('/api/rebalance')">立即调仓</button>
      <button id="pauseBtn" onclick="togglePause()">暂停</button>
      <button class="danger" onclick="if(confirm('确认一键平掉所有持仓并暂停引擎？')) postAction('/api/flatten')">一键全平</button>
    </div>
  </header>

  <div class="grid" id="kpis"></div>

  <div class="card section">
    <h2><span>实盘准入验收进度 (Go-Live Readiness Gate)</span><span id="gateStage" class="mono" style="font-size:12px;color:var(--accent)"></span></h2>
    <div class="gate-grid" id="gateGrid"></div>
  </div>

  <div class="card section">
    <h2><span>净值曲线 (Margin Equity Curve)</span><span id="chartRange" class="mono" style="font-size:11px;color:var(--muted)"></span></h2>
    <div class="chart-wrap" id="chartWrap"></div>
  </div>

  <div class="two-col section">
    <div class="card">
      <h2><span>当前持仓 (Exchange Truth)</span><span id="posSummary" class="mono" style="font-size:11px;color:var(--muted)"></span></h2>
      <div style="overflow-x:auto;">
      <table>
        <thead><tr><th>合约</th><th>方向</th><th>数量</th><th>均价</th><th>标记价</th><th>名义价值</th><th>浮盈</th></tr></thead>
        <tbody id="posBody"></tbody>
      </table>
      </div>
    </div>
    <div class="card">
      <h2><span>双策略目标权重 (Carry 48h + TSMOM 12h)</span></h2>
      <div id="sleeveMeta" style="font-size:12px;color:var(--muted);margin-bottom:10px;"></div>
      <div style="overflow-x:auto;">
      <table>
        <thead><tr><th>合约</th><th>Carry 权重</th><th>TSMOM 权重</th><th>目标总权重</th></tr></thead>
        <tbody id="tgtBody"></tbody>
      </table>
      </div>
    </div>
  </div>

  <div class="card section">
    <h2><span>已实现收益拆分 (Realized PnL / Funding / Fees)</span><span id="pnlNetHint" class="mono" style="font-size:12px;"></span></h2>
    <div class="grid" id="pnlCards" style="margin-bottom:14px;"></div>
    <div class="two-col">
      <div>
        <h2 style="margin-top:4px;"><span>分币种已实现 PnL 与资金费率明细</span></h2>
        <div style="overflow-x:auto;max-height:280px;overflow-y:auto;">
        <table>
          <thead><tr><th>合约</th><th>已实现平仓 PnL</th><th>累计资金费</th><th>手续费</th><th>已实现净收益</th><th>结算次数</th></tr></thead>
          <tbody id="symPnlBody"></tbody>
        </table>
        </div>
      </div>
      <div>
        <h2 style="margin-top:4px;"><span>近期调仓记录 (Rebalance Runs)</span></h2>
        <div style="overflow-x:auto;max-height:280px;overflow-y:auto;">
        <table>
          <thead><tr><th>时间 (UTC+8)</th><th>Carry</th><th>TSMOM</th><th>净值</th><th>回撤</th><th>成交/计划</th></tr></thead>
          <tbody id="rebBody"></tbody>
        </table>
        </div>
      </div>
    </div>
  </div>

  <div class="card section">
    <h2><span>交易记录 (Trade History &amp; Realized PnL)</span><span id="ordCount" class="mono" style="font-size:11px;color:var(--muted)"></span></h2>
    <div style="overflow-x:auto;">
    <table>
      <thead><tr><th>时间 (UTC+8)</th><th>合约</th><th>方向</th><th>数量</th><th>成交均价</th><th>名义价值</th><th>类型</th><th>已实现 PnL</th><th>手续费</th><th>状态</th></tr></thead>
      <tbody id="ordBody"></tbody>
    </table>
    </div>
  </div>
</div>
<script>
let isPaused = false;
function fmtTime(ms) {
  const d = new Date(ms + 8 * 3600 * 1000);
  return d.toISOString().slice(0, 19).replace('T', ' ');
}
function renderChart(hist) {
  const el = document.getElementById('chartWrap');
  if (!hist || hist.length < 2) {
    el.innerHTML = '<div style="color:var(--muted);padding:60px 0;text-align:center;font-size:13px;">净值数据采集中（每 60 秒记录一次）...</div>';
    return;
  }
  const vals = hist.map(p => Number(p.margin_balance));
  const minV = Math.min(...vals), maxV = Math.max(...vals);
  const pad = Math.max((maxV - minV) * 0.15, maxV * 0.0005, 0.5);
  const lo = minV - pad, hi = maxV + pad;
  const W = 1000, H = 160;
  const pts = vals.map((v, i) => {
    const x = (i / (vals.length - 1)) * W;
    const y = H - ((v - lo) / (hi - lo)) * (H - 16) - 8;
    return [x.toFixed(1), y.toFixed(1)];
  });
  const line = pts.map(p => p.join(',')).join(' ');
  const area = `0,${H} ${line} ${W},${H}`;
  const up = vals[vals.length - 1] >= vals[0];
  const color = up ? '#22c55e' : '#ef4444';
  document.getElementById('chartRange').textContent = `Min $${minV.toFixed(2)} | Max $${maxV.toFixed(2)} | Latest $${vals[vals.length-1].toFixed(2)} (${vals.length} pts)`;
  el.innerHTML = `<svg class="chart" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
    <defs><linearGradient id="g" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${color}" stop-opacity="0.28"/><stop offset="100%" stop-color="${color}" stop-opacity="0.01"/></linearGradient></defs>
    <polygon points="${area}" fill="url(#g)" />
    <polyline points="${line}" fill="none" stroke="${color}" stroke-width="2.2" />
  </svg>`;
}
async function load() {
  const r = await fetch('/api/status');
  const d = await r.json();
  isPaused = d.paused;
  if (d.read_only) {
    document.getElementById('ctrlBar').style.display = 'none';
    document.getElementById('roBadge').style.display = 'inline-block';
  }
  const eb = document.getElementById('envBadge');
  eb.textContent = d.environment + (d.dry_run ? ' (DRY RUN)' : '');
  eb.className = 'badge' + (d.environment === 'LIVE' ? ' live' : '');
  const sb = document.getElementById('statusBadge');
  sb.textContent = d.paused ? 'PAUSED' : 'RUNNING';
  sb.className = 'badge' + (d.paused ? ' paused' : '');
  document.getElementById('pauseBtn').textContent = d.paused ? '恢复运行' : '暂停';

  const eq = d.account ? d.account.margin_balance : 0;
  const wallet = d.account ? d.account.wallet_balance : 0;
  const upnl = d.account ? d.account.unrealized_pnl : 0;
  const dd = d.drawdown_pct || 0;
  const kpis = [
    ['保证金净值', eq.toFixed(2) + ' USDT', '', '钱包余额: ' + wallet.toFixed(2) + ' USDT'],
    ['未实现盈亏', (upnl >= 0 ? '+' : '') + upnl.toFixed(2) + ' USDT', upnl >= 0 ? 'pos' : 'neg', '历史峰值: ' + (d.peak_equity||0).toFixed(2) + ' USDT'],
    ['当前回撤 / 风控系数', '-' + dd.toFixed(2) + '% / ' + (d.risk_scale*100).toFixed(0) + '%', dd > 15 ? 'neg' : '', '熔断阈值: -70%'],
    ['总敞口 / 净敞口', d.gross_exposure.toFixed(2) + 'x / ' + (d.net_exposure>=0?'+':'') + d.net_exposure.toFixed(2) + 'x', '', '上限: 2.90x Gross'],
    ['持仓数量', d.positions.length + ' 个', '', '18% 原生灾难止损保护'],
    ['最近心跳 (UTC+8)', d.last_health_ms ? fmtTime(d.last_health_ms).slice(11) : 'n/a', '', '每 60s 自动巡检'],
  ];
  document.getElementById('kpis').innerHTML = kpis.map(([l,v,c,s]) => `<div class="card"><div class="label">${l}</div><div class="val mono ${c}">${v}</div><div class="sub">${s}</div></div>`).join('');

  const rd = d.readiness;
  if (rd) {
    document.getElementById('gateStage').textContent = `${rd.stage} (${rd.passed_count}/${rd.total_checks} 达标)`;
    document.getElementById('gateGrid').innerHTML = rd.checks.map(c => {
      const cls = c.status === 'PASS' ? 'tag-pass' : (c.status === 'FAIL' ? 'tag-fail' : 'tag-prog');
      const col = c.status === 'PASS' ? '#22c55e' : (c.status === 'FAIL' ? '#ef4444' : '#38bdf8');
      const txt = c.status === 'PASS' ? 'PASS' : (c.status === 'FAIL' ? 'FAIL' : '进行中');
      return `<div class="gate-item">
        <div class="gate-top"><span>${c.title}</span><span class="mono ${cls}">${txt}</span></div>
        <div class="bar-bg"><div class="bar-fill" style="width:${Math.min(100, Math.max(2, c.progress_pct)).toFixed(0)}%;background:${col};"></div></div>
        <div style="display:flex;justify-content:space-between;font-size:11px;color:var(--muted);" class="mono">
          <span>当前: ${c.current}</span><span>目标: ${c.target}</span>
        </div>
      </div>`;
    }).join('');
  }

  renderChart(d.equity_history);

  const longCnt = d.positions.filter(p => p.qty > 0).length;
  const shortCnt = d.positions.filter(p => p.qty < 0).length;
  document.getElementById('posSummary').textContent = `Long ${longCnt} / Short ${shortCnt}`;
  document.getElementById('posBody').innerHTML = d.positions.length ? d.positions.map(p => `
    <tr>
      <td class="mono"><b>${p.symbol}</b></td>
      <td class="${p.qty>0?'pill-long':'pill-short'}">${p.qty>0?'LONG':'SHORT'}</td>
      <td class="mono">${Math.abs(p.qty)}</td>
      <td class="mono">${p.entry_price.toPrecision(5)}</td>
      <td class="mono">${p.mark_price.toPrecision(5)}</td>
      <td class="mono">$${p.notional.toFixed(1)}</td>
      <td class="mono ${p.unrealized_pnl>=0?'pos':'neg'}">${p.unrealized_pnl>=0?'+':''}${p.unrealized_pnl.toFixed(2)}</td>
    </tr>`).join('') : '<tr><td colspan="7" style="color:var(--muted)">当前空仓</td></tr>';

  const diag = d.strategy_diagnostics || {};
  document.getElementById('sleeveMeta').textContent = `Carry 敞口: ${diag.carry_gross||0}x | TSMOM 敞口: ${diag.tsmom_gross||0}x | 有效流动池: ${diag.liquid_symbols||0} 币种`;
  const syms = Array.from(new Set([...Object.keys(d.carry_weights||{}), ...Object.keys(d.tsmom_weights||{}), ...Object.keys(d.target_weights||{})])).sort((a,b)=>Math.abs((d.target_weights||{})[b]||0)-Math.abs((d.target_weights||{})[a]||0));
  document.getElementById('tgtBody').innerHTML = syms.map(s => {
    const cw = (d.carry_weights||{})[s] || 0, tw = (d.tsmom_weights||{})[s] || 0, tot = (d.target_weights||{})[s] || 0;
    return `<tr><td class="mono">${s}</td><td class="mono">${(cw*100).toFixed(1)}%</td><td class="mono">${(tw*100).toFixed(1)}%</td><td class="mono ${tot>0?'pos':tot<0?'neg':''}"><b>${(tot*100).toFixed(1)}%</b></td></tr>`;
  }).join('') || '<tr><td colspan="4" style="color:var(--muted)">等待首次调仓</td></tr>';

  const pnl = d.pnl_summary || {realized_pnl:0, funding_fee:0, commission:0, net_realized_pnl:0, by_symbol:[]};
  const totalComb = pnl.net_realized_pnl + upnl;
  const fmtSigned = (v) => (v >= 0 ? '+' : '') + Number(v).toFixed(2) + ' USDT';
  const clsSigned = (v) => v > 0 ? 'pos' : (v < 0 ? 'neg' : '');
  document.getElementById('pnlNetHint').innerHTML = `综合总盈亏 (已实现+浮盈): <span class="${clsSigned(totalComb)}"><b>${fmtSigned(totalComb)}</b></span>`;
  const pnlKpis = [
    ['已实现平仓 PnL', fmtSigned(pnl.realized_pnl), clsSigned(pnl.realized_pnl), `平仓/减仓结算 ${pnl.realized_count||0} 笔`],
    ['累计资金费率收入', fmtSigned(pnl.funding_fee), clsSigned(pnl.funding_fee), `8h 资金费结算 ${pnl.funding_count||0} 次`],
    ['累计手续费', fmtSigned(pnl.commission), clsSigned(pnl.commission), `成交扣费 ${pnl.commission_count||0} 笔`],
    ['已实现净收益', fmtSigned(pnl.net_realized_pnl), clsSigned(pnl.net_realized_pnl), '平仓 PnL + 资金费 + 手续费'],
  ];
  document.getElementById('pnlCards').innerHTML = pnlKpis.map(([l,v,c,s]) => `<div class="gate-item"><div class="label">${l}</div><div class="val mono ${c}" style="font-size:18px;">${v}</div><div class="sub">${s}</div></div>`).join('');

  document.getElementById('symPnlBody').innerHTML = (pnl.by_symbol||[]).map(x => `
    <tr>
      <td class="mono"><b>${x.symbol}</b></td>
      <td class="mono ${clsSigned(x.realized_pnl)}">${x.realized_pnl>=0?'+':''}${x.realized_pnl.toFixed(2)}</td>
      <td class="mono ${clsSigned(x.funding_fee)}">${x.funding_fee>=0?'+':''}${x.funding_fee.toFixed(2)}</td>
      <td class="mono neg">${x.commission.toFixed(2)}</td>
      <td class="mono ${clsSigned(x.net_realized)}"><b>${x.net_realized>=0?'+':''}${x.net_realized.toFixed(2)}</b></td>
      <td class="mono">${x.funding_prints}</td>
    </tr>`).join('') || '<tr><td colspan="6" style="color:var(--muted)">同步中...</td></tr>';

  document.getElementById('rebBody').innerHTML = (d.recent_rebalances||[]).slice(0,15).map(rb => `
    <tr>
      <td class="mono">${fmtTime(rb.ts_ms)}</td>
      <td>${rb.carry_updated ? '更新' : '保持'}</td>
      <td>${rb.tsmom_updated ? '更新' : '保持'}</td>
      <td class="mono">$${Number(rb.equity).toFixed(2)}</td>
      <td class="mono">-${(Number(rb.drawdown_pct)*100).toFixed(2)}%</td>
      <td class="mono">${rb.orders_filled}/${rb.orders_planned}${rb.orders_failed?` (fail ${rb.orders_failed})`:''}</td>
    </tr>`).join('') || '<tr><td colspan="6" style="color:var(--muted)">暂无记录</td></tr>';

  document.getElementById('ordCount').textContent = `最近 ${d.recent_orders.length} 笔`;
  document.getElementById('ordBody').innerHTML = d.recent_orders.slice(0,60).map(o => {
    const rp = o.realized_pnl;
    const fee = o.commission;
    const rpHtml = (rp !== null && rp !== undefined) ? `<span class="${clsSigned(rp)}"><b>${rp>=0?'+':''}${Number(rp).toFixed(2)}</b></span>` : '<span style="color:var(--muted)">-</span>';
    const feeHtml = (fee !== null && fee !== undefined) ? `<span class="neg">${Number(fee).toFixed(3)}</span>` : '<span style="color:var(--muted)">-</span>';
    return `<tr>
      <td class="mono">${fmtTime(o.ts_ms)}</td>
      <td class="mono"><b>${o.symbol}</b></td>
      <td class="${o.side==='BUY'?'pill-long':'pill-short'}">${o.side}</td>
      <td class="mono">${o.quantity}</td>
      <td class="mono">${o.avg_fill_price ? Number(o.avg_fill_price).toPrecision(5) : '-'}</td>
      <td class="mono">$${Number(o.notional_usdt).toFixed(1)}</td>
      <td>${o.reason}</td>
      <td class="mono">${rpHtml}</td>
      <td class="mono">${feeHtml}</td>
      <td class="mono">${o.status}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="10" style="color:var(--muted)">暂无订单</td></tr>';
}
async function postAction(path) {
  await fetch(path, {method:'POST'});
  await load();
}
async function togglePause() {
  await postAction(isPaused ? '/api/resume' : '/api/pause');
}
load();
setInterval(load, 15000);
</script>
</body>
</html>
"""


def _is_read_only(request: Request) -> bool:
    return request.headers.get("x-read-only", "") == "1"


def create_app(executor: PortfolioExecutor) -> FastAPI:
    app = FastAPI(title="Trade Engine V3")

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return HTML_PAGE

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        return {
            "ok": True,
            "environment": executor.cfg.environment,
            "paused": executor.ledger.is_paused(),
            "last_health_ms": executor.last_health_ms,
            "now_ms": int(time.time() * 1000),
        }

    @app.get("/api/status")
    async def status(request: Request) -> dict[str, Any]:
        snap = executor.last_account
        equity = snap.margin_balance if snap else 0.0
        peak = float(executor.ledger.get_kv("peak_equity", equity) or equity)
        dd = max(0.0, (peak - equity) / peak) * 100.0 if peak > 0 else 0.0
        positions = sorted(
            snap.positions.values(), key=lambda x: x["notional"], reverse=True
        ) if snap else []
        gross = sum(p["notional"] for p in positions) / equity if equity > 0 else 0.0
        net = sum(p["qty"] * p["mark_price"] for p in positions) / equity if equity > 0 else 0.0
        from trade_v3.readiness import evaluate_readiness
        from trade_v3.risk import compute_drawdown_scale
        _, scale, _ = compute_drawdown_scale(equity, peak, executor.cfg.risk) if equity > 0 else (0.0, 1.0, False)
        r_stats = executor.ledger.readiness_stats()
        readiness = evaluate_readiness(
            environment=executor.cfg.environment,
            stats=r_stats,
            open_positions=len(positions),
            native_stops_count=executor.last_native_stops_count,
            current_drawdown_pct=dd,
            max_drawdown_pct=max(dd, float(r_stats.get("max_drawdown_pct", 0.0))),
        )
        return {
            "read_only": _is_read_only(request),
            "environment": executor.cfg.environment,
            "dry_run": executor.cfg.dry_run,
            "paused": executor.ledger.is_paused(),
            "last_health_ms": executor.last_health_ms,
            "last_health_iso": (
                datetime.fromtimestamp(executor.last_health_ms / 1000, tz=timezone.utc).strftime("%H:%M:%S UTC")
                if executor.last_health_ms
                else None
            ),
            "account": {
                "wallet_balance": snap.wallet_balance,
                "margin_balance": snap.margin_balance,
                "unrealized_pnl": snap.unrealized_pnl,
            } if snap else None,
            "peak_equity": peak,
            "drawdown_pct": dd,
            "risk_scale": scale,
            "gross_exposure": gross,
            "net_exposure": net,
            "positions": positions,
            "carry_weights": executor.ledger.get_kv("carry_weights", {}),
            "tsmom_weights": executor.ledger.get_kv("tsmom_weights", {}),
            "target_weights": executor.ledger.get_kv("target_weights", {}),
            "strategy_diagnostics": executor.ledger.get_kv("strategy_diagnostics", {}),
            "readiness": readiness,
            "pnl_summary": executor.ledger.pnl_summary(),
            "recent_orders": executor.ledger.recent_orders(60),
            "recent_rebalances": executor.ledger.recent_rebalances(15),
            "equity_history": executor.ledger.full_equity_downsampled(360),
        }

    @app.post("/api/pause")
    async def pause(request: Request):
        if _is_read_only(request):
            return JSONResponse({"error": "read-only public endpoint"}, status_code=403)
        executor.ledger.set_paused(True, reason="MANUAL_DASHBOARD")
        return {"paused": True}

    @app.post("/api/resume")
    async def resume(request: Request):
        if _is_read_only(request):
            return JSONResponse({"error": "read-only public endpoint"}, status_code=403)
        executor.ledger.set_paused(False, reason="MANUAL_RESUME")
        return {"paused": False}

    @app.post("/api/rebalance")
    async def trigger_rebalance(request: Request):
        if _is_read_only(request):
            return JSONResponse({"error": "read-only public endpoint"}, status_code=403)
        return await executor.run_rebalance_cycle(force_rebalance=True)

    @app.post("/api/flatten")
    async def trigger_flatten(request: Request):
        if _is_read_only(request):
            return JSONResponse({"error": "read-only public endpoint"}, status_code=403)
        executor.ledger.set_paused(True, reason="MANUAL_FLATTEN")
        return await executor.flatten_all(reason="MANUAL_DASHBOARD_FLATTEN")

    return app
