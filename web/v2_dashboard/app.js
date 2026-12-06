const state = { data: null, filter: "all", search: "", detailGeneration: 0, executionGeneration: 0, page: 1 };
const $ = (id) => document.getElementById(id);
const workspace = window.Atlas;
const showTab = workspace?.tabs(["overview", "trades", "signals", "health"], "overview") || (() => {});
const esc = (value) => String(value ?? "—").replace(/[&<>"']/g, (x) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[x]));
const num = (value, digits=2) => value == null ? "—" : new Intl.NumberFormat("zh-CN", {maximumFractionDigits:digits}).format(Number(value));
const money = (value) => value == null ? "—" : `${Number(value) >= 0 ? "+" : ""}${num(value,2)}`;
const at = (value) => value ? new Intl.DateTimeFormat("zh-CN",{timeZone:"Asia/Shanghai",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",hour12:false}).format(new Date(value)) : "—";
const atMs = (value) => value ? at(Number(value)) : "—";
const held = (trade) => Number(trade.open_qty) > Number(trade.close_qty);
const sourceName = (source) => ({tv_bridge:"TradingView",s3:"S3",quant:"QUANT · 量化候选"}[source] || source || "未知来源");
const status = (trade) => trade.settled_at ? "已结算" : held(trade) ? "持仓中" : trade.status === "CANCELLED" ? "已取消" : trade.status === "REJECTED" ? "已拒绝" : "处理中";
const executionStatuses = new Set(['OBSERVED', 'WAITING', 'BLOCKED', 'UNKNOWN']);
const executionReasons = {
  LOADING:'正在独立读取执行证据', OBSERVATION_TIMEOUT:'执行证据读取超时', OBSERVATION_UNAVAILABLE:'执行证据暂不可用', OBSERVATION_INVALID:'执行证据无法核验',
  EVIDENCE_STALE:'执行证据缺失、过期或时钟异常', CONTEXT_MISMATCH:'执行账户或代际已变化，等待新证据', INVALID_RESPONSE:'执行证据格式未确认',
  SAMPLE_OBSERVED:'最近样本已观察到消费记录', NO_SETUP:'策略条件未满足', MARKET_WAIT:'等待行情数据', SAMPLE_MISSED:'样本存在未处理或过期记录',
  NO_RECENT_SIGNALS:'采样窗口内无新信号', WAITING_ATTEMPT:'已有信号，等待消费尝试', SAMPLE_INVALID:'样本证据无法确认', STRATEGY_WAIT:'策略或消费条件等待', TERMINAL_OR_NON_ENTRY:'已有结束记录或非开仓事件，处理时效待核验', CONTROL_WAIT:'执行控制状态等待，尚不要求开仓消费', STRATEGY_INACTIVE:'策略尚未启用开仓消费', ROUTE_INACTIVE:'执行路由尚未开放新开仓消费',
  RISK_REJECTED:'风控拒绝', BACKLOG_RETRY:'样本处理异常，等待重试', ORDER_PENDING:'订单正在提交，等待结果', ORDER_RECONCILIATION_REQUIRED:'订单结果尚待核对', ORDER_REJECTED:'样本订单已被拒绝',
  STRATEGY_DEPLOYMENT_MISSING:'策略部署证据缺失', STRATEGY_DEPLOYMENT_INVALID:'策略部署证据无效', STRATEGY_SCOPE_UNCONFIRMED:'当前策略消费范围尚未确认',
  STRATEGY_ACTIVE:'当前策略部署已确认', STRATEGY_DRAINING:'策略正在退出旧仓位', STRATEGY_OFF:'策略已关闭，等待启用', STRATEGY_SHADOW:'策略仅观察，尚未参与执行',
  MANAGEMENT_COMPLETED:'最近管理周期已完成', MANAGEMENT_IN_PROGRESS:'管理周期正在执行', MANAGEMENT_BLOCKED:'保护或退出环节阻塞',
  MANAGEMENT_STALE:'保护管理证据过期', MANAGEMENT_BINDING_MISMATCH:'保护管理与当前执行绑定不符', MANAGEMENT_HISTORY_MISMATCH:'保护管理记录无法核对',
  MANAGEMENT_INVALID:'保护管理证据无效', MANAGEMENT_MISSING:'保护管理证据缺失',
  ROUTE_ACTIVE:'当前路由处于执行状态', ROUTE_STARTING:'执行路由正在启动', ROUTE_DRAINING:'执行路由正在退出旧仓位',
  ROUTE_BLOCKED:'执行路由阻塞', ROUTE_STOPPED:'执行路由已停止', ROUTE_CONTEXT_MISMATCH:'执行路由上下文已变化', ROUTE_MISSING:'执行路由证据缺失', ROUTE_INVALID:'执行路由证据无效', ROUTE_BINDING_MISMATCH:'执行路由与当前账户绑定版本不符', ROUTE_BINDING_INVALID:'执行路由的账户绑定版本或启用状态无效',
  HEALTH_EVIDENCE_MISSING:'业务检查证据缺失（HEALTH_EVIDENCE_MISSING）', HEALTH_EVIDENCE_STALE:'业务检查证据过期',
  HEALTH_SCOPE_INVALID:'业务检查账户范围无法确认', HEALTH_MODE_INVALID:'业务检查模式无法确认', RUNTIME_MODE_UNCONFIRMED:'运行模式尚未确认', EXECUTION_ACCOUNT_UNCONFIRMED:'当前执行账户尚未确认'
};
const executionStatusNames = {OBSERVED:'已观测', WAITING:'等待中', BLOCKED:'需处理', UNKNOWN:'未知'};
const executionTone = (value) => ({OBSERVED:'health-observed',WAITING:'health-waiting',BLOCKED:'negative',UNKNOWN:'health-unknown'}[value] || 'health-unknown');
const executionReason = (value) => typeof value === 'string' && Object.prototype.hasOwnProperty.call(executionReasons,value) ? executionReasons[value] : '具体原因尚未确认';
const freshEvidence = (value, now=Date.now(), maxAge=60000) => Number.isFinite(value) && value > 0 && value <= now+5000 && now-value <= maxAge;
const sameExecutionAccount = (expected, actual) => Boolean(expected && actual && typeof expected.registry_id === 'string' && expected.registry_id && Number.isSafeInteger(expected.epoch) && expected.registry_id === actual.registry_id && expected.epoch === actual.epoch);
function clearExecutionHealth() {
  ++state.executionGeneration;
  state.executionController?.abort();
  state.executionController = null;
  state.executionEvidence = null;
}
function currentExecutionHealth(snapshot, now=Date.now()) {
  const evidence = state.executionEvidence;
  const unknown = reason => ({status:'UNKNOWN',reason,checks:{},sources:[]});
  if (!evidence || evidence.snapshot !== snapshot) return unknown('LOADING');
  if (!evidence.result) return unknown(evidence.reason);
  const result = evidence.result;
  if (!sameExecutionAccount(snapshot.execution_account,result.execution_account)) return unknown('CONTEXT_MISMATCH');
  const maxAge = Number.isFinite(result.max_age_ms) && result.max_age_ms > 0 ? Math.min(result.max_age_ms,60000) : 60000;
  if (!freshEvidence(result.observed_at_ms,now,maxAge)) return unknown('EVIDENCE_STALE');
  if (result.schema !== 'execution-health-v1' || !executionStatuses.has(result.status) || !result.checks || !Array.isArray(result.sources)) return unknown('INVALID_RESPONSE');
  const checks = {};
  for (const key of ['route','strategy','management']) {
    const value = result.checks[key];
    checks[key] = value && executionStatuses.has(value.status) && freshEvidence(value.observed_at_ms,now,maxAge)
      ? value : {status:'UNKNOWN',reason:'EVIDENCE_STALE'};
  }
  const sources = ['tv_bridge','s3','quant'].map(source => {
    const matches = result.sources.filter(value => value?.source === source);
    const value = matches[0];
    return matches.length === 1 && executionStatuses.has(value.status) && freshEvidence(value.observed_at_ms,now,maxAge)
      ? value : {source,status:'UNKNOWN',reason:'EVIDENCE_STALE',counts:null};
  });
  const statuses = [...Object.values(checks),...sources].map(value=>value.status);
  const effective = result.status === 'BLOCKED' || statuses.includes('BLOCKED') ? 'BLOCKED'
    : result.status === 'UNKNOWN' || statuses.includes('UNKNOWN') ? 'UNKNOWN'
    : result.status === 'WAITING' || statuses.includes('WAITING') ? 'WAITING' : 'OBSERVED';
  return {...result,status:effective,checks,sources};
}
async function refreshExecutionHealth(snapshot) {
  clearExecutionHealth();
  const generation = state.executionGeneration;
  const controller = new AbortController();
  state.executionController = controller;
  state.executionEvidence = {snapshot,result:null,reason:'LOADING'};
  const current = () => state.data === snapshot && state.executionGeneration === generation && state.executionController === controller;
  if (state.data === snapshot) renderHealth(snapshot);
  const timeout = setTimeout(() => {
    if (!current()) return;
    state.executionEvidence = {snapshot,result:null,reason:'OBSERVATION_TIMEOUT'};
    controller.abort();
    renderHealth(snapshot);
  },7000);
  try {
    const response = await fetch('/api/execution-health',{cache:'no-store',signal:controller.signal});
    if (!response.ok) throw new Error('execution evidence unavailable');
    const result = await response.json();
    if (!current() || controller.signal.aborted) return;
    state.executionEvidence = {snapshot,result,reason:null};
    renderHealth(snapshot);
  } catch {
    if (current() && !controller.signal.aborted) {
      state.executionEvidence = {snapshot,result:null,reason:'OBSERVATION_UNAVAILABLE'};
      renderHealth(snapshot);
    }
  } finally {
    clearTimeout(timeout);
    if (state.executionController === controller) state.executionController = null;
  }
}
function renderMetrics(data) {
  const account=data.execution_account;
  $("account-alias").textContent=account?.alias || '未确认当前账户';
  workspace?.describe(account?.alias, "SANDBOX", "执行");
  if(workspace && !workspace.requested.account && workspace.requested.environment === "SANDBOX") workspace.setContext({account:account?.registry_id || "",environment:"SANDBOX"});
  $("view-context-note").hidden = !workspace || (!workspace.requested.account && workspace.requested.environment === "SANDBOX") || (workspace.requested.account === account?.registry_id && workspace.requested.environment === "SANDBOX");
  const phaseLabel = {ACTIVE:'执行已确认',DRAINING:'正在退出旧仓位',BLOCKED:'执行阻塞，未确认交易运行',STARTING:'正在启动，尚未就绪',STOPPED:'执行已停止'};
  $("execution-account").textContent=account ? `当前路由账户：${account.alias} · Testnet · ${phaseLabel[account.phase] || '执行状态未知'}${account.blockers?.length ? ' · 阻塞/限制：' + account.blockers.join('、') : ''}` : '执行账户未知';
  if(data.strategy_observation?.status === "REGISTERED_DEPLOYMENT") $("execution-account").textContent += " · 当前策略统计："+data.strategy_observation.producers.join("、");
  const s = data.summary;
  $("pnl").textContent = money(s.realized_pnl);
  $("pnl").className = "metric-main " + (Number(s.realized_pnl) >= 0 ? "positive" : "negative");
  $("open").textContent = s.open_positions ?? "—";
  $("intents").textContent = s.trade_intents ?? "—";
  $("winrate").textContent = s.win_rate == null ? "—" : s.win_rate + "%";
  $("settled").textContent = s.settled_trades == null ? "策略统计范围未确认" : s.settled_trades + " 笔已结算交易";
  $("asof").textContent = "更新于 " + at(data.as_of) + " · UTC+8";
}
function renderChart(data) {
  const values = data.settlements.map((x) => Number(x.net_pnl || 0));
  let cumulative = 0;
  const points = [0,...values.map((x) => cumulative += x)];
  const lo = Math.min(...points), hi = Math.max(...points);
  const span = Math.max(hi-lo, Math.abs(hi)*.15, 1);
  const pts = points.map((v,i) => [i/(points.length-1 || 1)*600, 155-(v-lo)/span*130]);
  const path = pts.map(([x,y],i) => (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1)).join(" ");
  $("chart-line").setAttribute("d",values.length ? path : "");
  $("chart-area").setAttribute("d",values.length ? path + " L 600 180 L 0 180 Z" : "");
  $("chart-empty").hidden = values.length > 0;
  $("chart-value").textContent = money(data.summary.realized_pnl) + " USDT";
  $("chart-value").className = "chart-value " + (Number(data.summary.realized_pnl) >= 0 ? "positive" : "negative");
}
function renderAccounting(data) {
  const daily = data.daily || {};
  $("daily-report").innerHTML = `<div class="detail-row">${esc(daily.note)}</div>` +
    (daily.cash || []).slice(0,14).map(row => `<div class="detail-row"><strong>${esc(row.day)} · ${esc(row.account_id)}</strong><br>当日实际收支：${money(row.net_pnl)} USDT${row.unvalued_events ? " · 存在未计价事件，数值未知" : ""}</div>`).join("") +
    (daily.closed_trades || []).slice(0,14).map(row => `<div class="detail-row">${esc(row.day)} 完整交易业绩：${money(row.net_pnl)} USDT · ${num(row.trades,0)} 笔</div>`).join("") +
    '<div class="detail-row">每日净值口径：历史快照不足时不推算，不用收支代替浮盈亏。</div>';
  renderFunnel(data);
}
function renderFunnel(data) {
  const status = data.signal_funnel_status;
  const sample = status === "BOUNDED_SAMPLE";
  const note = sample ? `<div class="placeholder">当日最近有界样本（每来源最多 ${num(data.signal_funnel_limit_per_source,0)} 条），不是全天总量。尝试、回执、意图与成交分别统计。</div>` : "";
  $("signal-funnel").innerHTML = status === "DEFERRED" ? '<div class="placeholder">信号统计独立加载中…</div>' : status === "TIMEOUT" || status === "UNAVAILABLE" || status === "UNKNOWN_SCOPE" ? '<div class="placeholder">信号统计暂不可用，等待下次刷新；不影响已展示的交易与持仓数据。</div>' : note + ((data.signal_funnel || []).map(row => `<div class="detail-row"><strong>${esc(sourceName(row.source))}</strong><br>收到 ${num(row.received,0)}${sample ? " → 已尝试 "+num(row.attempted,0):""} → ${sample ? "终态回执":"已处理"} ${num(row.processed,0)} → 形成意图 ${num(row.intents,0)} → 开仓成交 ${num(row.filled,0)}${sample ? `<br>${at(row.from)} ～ ${at(row.to)}${row.truncated ? " · 更早信号未纳入":""}`:""}</div>`).join("") || '<div class="placeholder">今日尚未收到信号</div>');
}
async function refreshFunnel(snapshot) {
  state.funnelController?.abort();
  const controller = new AbortController();
  state.funnelController = controller;
  const timeout = setTimeout(() => controller.abort(), 7000);
  try {
    const response = await fetch('/api/signal-funnel', {cache:'no-store', signal:controller.signal});
    if (!response.ok) throw new Error('funnel unavailable');
    const result = await response.json();
    if (state.data !== snapshot) return;
    const expected = snapshot.execution_account, actual = result.execution_account;
    if (!expected || !actual || expected.registry_id !== actual.registry_id || expected.epoch !== actual.epoch) {
      renderFunnel({signal_funnel_status:'UNAVAILABLE'});
      return;
    }
    renderFunnel(result);
  } catch {
    if (state.data === snapshot) renderFunnel({signal_funnel_status:'UNAVAILABLE'});
  } finally {
    clearTimeout(timeout);
    if (state.funnelController === controller) state.funnelController = null;
  }
}
function renderPositions(data) {
  const open = data.trades.filter(held);
  $("position-count").textContent = open.length + " 个仓位";
  $("position-list").innerHTML = open.length ? open.map((t) => `<div class="position"><div class="position-left"><strong>${esc(t.symbol)} <span class="side ${t.side === "BUY" ? "long":"short"}">${t.side === "BUY" ? "LONG":"SHORT"}</span></strong><small>${esc(t.producer?.toUpperCase())} · ${esc(t.event_type || t.rationale || "方向策略")}</small></div><div class="position-right"><strong>${num(Number(t.open_qty)-Number(t.close_qty),8)}</strong><small>开仓均价 ${num(t.entry_price,8)}</small></div></div>`).join("") : '<div class="placeholder">当前没有账本未平仓位</div>';
}
function renderTrades(data) {
  let rows = data.trades;
  if (state.filter === "open") rows = rows.filter(held);
  if (state.filter === "settled") rows = rows.filter((x) => x.settled_at);
  if (state.search) rows = rows.filter((x) => (x.symbol || "").toLowerCase().includes(state.search));
  const pages=Math.max(1,Math.ceil(rows.length/20));state.page=Math.min(pages,Math.max(1,state.page));
  $("trade-count").textContent = `${rows.length} 笔匹配 · 第 ${state.page} / ${pages} 页`;
  $("trade-prev").disabled=state.page<=1;$("trade-next").disabled=state.page>=pages;
  $("trade-rows").innerHTML = rows.length ? rows.slice((state.page-1)*20,state.page*20).map((t) => {
    const label = status(t), pnl = t.settled_net_pnl;
    return `<tr data-id="${esc(t.id)}"><td class="symbol-cell"><strong>${esc(t.symbol)}</strong><small>${esc(t.producer?.toUpperCase())} · ${esc(t.event_type || t.signal_source || "方向策略")}</small></td><td><span class="side ${t.side === "BUY" ? "long":"short"}">${t.side === "BUY" ? "做多":"做空"}</span></td><td><span class="badge ${t.settled_at ? "done":held(t) ? "wait":""}">${label}</span></td><td>${num(t.entry_price,8)}</td><td>${num(t.open_qty,8)}</td><td class="${Number(pnl) >= 0 ? "positive":"negative"}">${pnl == null ? "—" : money(pnl)}</td><td>${at(t.created_at)}</td><td><button class="text-button" aria-label="查看 ${esc(t.symbol)} 交易详情">详情 →</button></td></tr>`;
  }).join("") : '<tr><td colspan="8" class="empty-cell">没有符合条件的交易</td></tr>';
}
function signalObservation(o) {
  const names = {UNKNOWN:"状态未知",UNCLAIMED:"尚未领取",PROCESSING:"正在处理",CANDIDATE:"已形成候选，尚非订单",EVALUATED_WAIT:"已评估，条件未满足",RETRY_ERROR:"数据或评估异常，等待重试",ATTEMPTED:"已尝试，结果尚未记录",RECEIPT:"已有回执",EXPIRED:"信号已过期",ORDER:"订单状态"};
  if(o.status === "ORDER") return esc(names.ORDER)+" · "+(o.orders || []).map(x=>esc(x.status)+" · 实际成交数量 "+esc(x.filled_quantity)).join(" / ");
  const reason = o.status === "EXPIRED" ? (o.reason === "ATTEMPTED" ? "已记录尝试（时点未核验，不代表成交）":"未观察到尝试") : o.reason;
  return esc(names[o.status] || names.UNKNOWN)+" · "+esc(o.outcome ? o.outcome+" · "+reason:reason)+(Number.isInteger(o.attempts) ? " · 尝试 "+o.attempts+" 次":"");
}
function renderSignals(data) {
  $("signal-list").innerHTML = data.signals.length ? data.signals.map((s) => `<div class="signal"><div class="signal-top"><strong>${esc(s.symbol)}</strong><span class="signal-source">${esc(sourceName(s.source))}</span></div><div class="signal-event">${esc(s.signal)}</div><div class="signal-time">触发 ${atMs(s.observed_at_ms)} · 收到 ${at(s.received_at)}${s.strength ? " · 强度 "+esc(s.strength):""}</div><div class="signal-time">${s.observations ? s.observations.map(signalObservation).join("<br>") : (s.decisions || []).map(d=>esc(d.outcome)+" · "+esc(d.reason)).join("<br>") || "等待处理"}</div></div>`).join("") : '<div class="placeholder">暂无近期信号</div>';
}
function executionCheckCard(title, check={status:'UNKNOWN',reason:'EVIDENCE_STALE'}) {
  const observed = freshEvidence(check.observed_at_ms) ? ` · 检查于 ${atMs(check.observed_at_ms)}` : '';
  const evidence = Number.isSafeInteger(check.evidence_at_ms) && check.evidence_at_ms >= 0 && check.evidence_at_ms <= Date.now()+5000 ? `<div class="health-note">管理证据时间 ${atMs(check.evidence_at_ms)} · UTC+8</div>` : '';
  return `<article class="health-check"><div class="health-check-heading"><h4>${esc(title)}</h4><span class="${executionTone(check.status)}">${esc(executionStatusNames[check.status] || '未知')}</span></div><p>${esc(executionReason(check.reason))}</p><div class="health-note">当前账户与执行代际${observed}</div>${evidence}</article>`;
}
function executionSourceCard(source) {
  const name = ['tv_bridge','s3','quant'].includes(source.source) ? sourceName(source.source) : '未知来源';
  const countLabels = {sampled:'采样',attempted:'尝试',receipts:'回执',orders:'订单',filled:'有成交订单',market_wait:'行情等待',no_setup:'条件未满足',risk_rejected:'风控拒绝',retry_error:'等待重试',order_pending:'订单提交中',order_unknown:'订单结果待核对',order_rejected:'订单拒绝',pending_live:'等待领取',processing:'处理中',expected_wait:'策略等待',non_entry:'非开仓信号',ignored:'已忽略回执',expired:'已过期回执',missed:'未处理 / 过期',unknown:'未知'};
  const counts = source.counts && typeof source.counts === 'object' ? Object.entries(countLabels)
    .filter(([key])=>Number.isSafeInteger(source.counts[key]) && source.counts[key] >= 0 && (['sampled','attempted','receipts','orders','filled'].includes(key) || source.counts[key] > 0))
    .map(([key,label])=>`<span>${label} <strong>${num(source.counts[key],0)}</strong></span>`).join('') : '';
  const coverage = source.coverage;
  const scope = coverage?.scope === 'CURRENT_CONSUMER_SAMPLE' ? '当前账户与策略消费方的最近样本' : '样本覆盖范围未知';
  const range = freshEvidence(coverage?.to_ms) && Number.isSafeInteger(coverage?.from_ms) && coverage.from_ms >= 0 && coverage.from_ms <= coverage.to_ms ? `${atMs(coverage.from_ms)} ～ ${atMs(coverage.to_ms)} · ` : '';
  const limit = Number.isSafeInteger(source.limit) && source.limit > 0 ? `每来源最多 ${num(source.limit,0)} 条` : '采样上限未知';
  const truncated = source.truncated === true ? ' · 更早记录未纳入' : source.truncated === false ? ' · 本次样本未截断' : '';
  return `<article class="health-source"><div class="health-check-heading"><h4>${esc(name)}</h4><span class="${executionTone(source.status)}">${esc(executionStatusNames[source.status] || '未知')}</span></div><p>${esc(executionReason(source.reason))}</p><div class="health-counts">${counts || '<span>样本计数未知</span>'}</div><div class="health-note">${scope}<br>${range}${limit}${truncated}</div></article>`;
}
function renderHealth(data) {
  const health=data.health || [], now=Date.now(), stale=health.some(x=>!freshEvidence(x.payload?.observed_at_ms,now));
  const observation=data.health_observation, unknown=observation?.status === 'UNKNOWN';
  const typed=observation?.status === 'PARTIAL' || observation?.runtime_mode === 'TYPED_STRATEGY' || health.some(x=>x.payload?.runtime_mode === 'TYPED_STRATEGY');
  const affected=health.some(x=>(x.payload?.active || []).length || Object.keys(x.payload?.findings || {}).length);
  const execution=currentExecutionHealth(data,now);
  const businessUnknown=!health.length || stale || unknown;
  const routeBlocked=['BLOCKED','STOPPED'].includes(data.execution_account?.phase) || (data.execution_account?.blockers || []).length > 0;
  let summary, tone;
  if (affected && (typed || !businessUnknown)) {
    summary='业务链路有待处理事项'+(stale || unknown ? ' · 当前检查证据未知' : '');
    tone='negative';
  } else if (typed && routeBlocked) {
    summary='执行路由有阻塞 · '+(execution.status === 'UNKNOWN' ? '独立执行证据未知' : '查看诊断');
    tone='negative';
  } else if (typed) {
    summary={OBSERVED:'已获取当前执行证据 · 查看保护与各来源状态',WAITING:'执行观测：等待条件满足 · 查看各来源原因',BLOCKED:'发现执行或消费异常 · 查看具体原因',UNKNOWN:'执行证据未知 · 开仓链路仍待核验'}[execution.status];
    tone=executionTone(execution.status);
    if (businessUnknown && execution.status !== 'UNKNOWN') summary+=' · 业务检查证据未知';
  } else {
    summary=businessUnknown ? '链路检查未知 / 数据缺失或过期' : '本次链路检查未发现超时异常';
    tone=businessUnknown ? 'negative' : '';
  }
  $('health-status').textContent=summary;
  $('health-status').className=tone;
  let executionHtml='';
  if (typed) {
    const checks=execution.checks || {};
    const checkStatuses=['route','strategy','management'].map(key=>checks[key]?.status || 'UNKNOWN');
    const checksStatus=['BLOCKED','UNKNOWN','WAITING','OBSERVED'].find(status=>checkStatuses.includes(status)) || 'UNKNOWN';
    const cards=execution.sources.length ? execution.sources : ['tv_bridge','s3','quant'].map(source=>({source,status:'UNKNOWN',reason:execution.reason,counts:null}));
    executionHtml=`<section class="health-section" aria-labelledby="execution-health-heading"><div class="health-section-heading"><h3 id="execution-health-heading">执行与保护</h3><span class="${executionTone(checksStatus)}">${esc(executionStatusNames[checksStatus])}</span></div>${execution.reason ? `<p class="health-note">${esc(executionReason(execution.reason))}</p>` : ''}<div class="health-checks">${executionCheckCard('执行路由',checks.route)}${executionCheckCard('策略部署',checks.strategy)}${executionCheckCard('保护与退出',checks.management)}</div></section><section class="health-section" aria-labelledby="source-health-heading"><h3 id="source-health-heading">各来源消费观测</h3><div class="health-sources">${cards.map(executionSourceCard).join('')}</div><p class="health-note">最近有界样本不代表全队列；个别样本异常不等于全局停机。样本无法证明处理及时性或当时的执行代际，也不保证成交。此处展示诊断证据，不改变交易许可。</p></section>`;
  }
  const labels = {ORDER_PROGRESS_STALLED:'订单推进超时',SETTLEMENT_OVERDUE:'平仓后结算超时',SIGNAL_CONSUMPTION_LAG:'信号消费延迟',PIPELINE_ENTRY_BLOCKED:'开仓链路持续阻塞',POSITION_SAFETY_BLOCKED:'保护 / 退出环节阻塞',CAPITAL_DRAWDOWN_HALT:'累计风控硬停，禁止自动解锁'};
  const business = health.length ? health.map(({account_id,payload:h}) => {
    const itemStale = !freshEvidence(h.observed_at_ms,now);
    const active = h.active || [], findings = h.findings || {}, hasFindings=Object.keys(findings).length > 0;
    const title = active.length ? '需要处理：'+active.map(x=>labels[x] || '未识别业务异常').join('、') : hasFindings ? '发现异常，正在持续性确认' : itemStale || unknown ? '检查数据过期 / 状态未知' : typed ? '已观测业务项未发现异常；执行与消费证据见上方分项' : '本次检查未发现超时异常';
    const rows = Object.entries(findings).map(([code,detail]) => `<details class="detail-row"><summary>${esc(labels[code] || '未识别业务异常')}</summary><pre>${esc(JSON.stringify(detail,null,2))}</pre></details>`).join('') +
      (Object.keys(h.expected_waits || {}).length ? `<details class="detail-row"><summary>正常风控等待：冷却、容量或已有仓位</summary><pre>${esc(JSON.stringify(h.expected_waits,null,2))}</pre></details>` : '') +
      (h.capital ? `<div class="detail-row">资金风险状态：${esc(h.capital.recovery?.mode || 'ACTIVE')} · 试运行次数 ${num(h.capital.recovery?.attempts || 0,0)} · 风险系数 ${esc(h.capital.factor)}</div>` : '');
    const scope=typed ? '<p class="health-note">业务检查覆盖订单、残留平仓、结算和资金；不使用旧策略健康记录补齐。执行路由与消费样本使用上方独立证据。</p>' : '';
    return `<div class="detail-row"><strong class="${active.length || hasFindings ? 'negative' : itemStale || unknown ? 'health-unknown' : ''}">${esc(title)}</strong><div>${esc(account_id)} · 检查于 ${Number.isFinite(h.observed_at_ms) ? atMs(h.observed_at_ms) : '未知'} · UTC+8${itemStale || unknown ? ' · 当前状态未知' : ''}</div>${scope}${rows}</div>`;
  }).join('') : `<div class="placeholder">当前执行账户没有已核验的新鲜业务检查证据。${observation?.reason ? ' · '+esc(executionReason(observation.reason)) : ''}</div>`;
  $('health-list').innerHTML=executionHtml+(typed ? '<section class="health-section"><h3>业务检查</h3>'+business+'</section>' : business);
}
function detailItem(label,value) { return `<div class="detail-item"><label>${esc(label)}</label><span>${esc(value)}</span></div>`; }
function detailSection(title,body) { return `<section class="detail-section"><h3>${esc(title)}</h3>${body}</section>`; }
async function openTrade(id) {
  const generation=++state.detailGeneration;
  if(!$("drawer").open) $("drawer").showModal();
  $("drawer").setAttribute("aria-hidden","false");
  $("drawer-body").innerHTML = '<div class="placeholder">读取决策与成交证据...</div>';
  try {
    const response = await fetch("/api/trades/" + encodeURIComponent(id),{cache:"no-store"});
    if (!response.ok) throw new Error("detail unavailable");
    const t = await response.json(), d = t.decision || {}, p = d.market_plan || {}, z = d.sizing || {};
    if(generation!==state.detailGeneration)return;
    $("drawer-title").textContent = (d.symbol || "交易") + " · " + t.producer.toUpperCase();
    let html = detailSection("01 / 决策与开仓",'<div class="detail-grid">' +
      detailItem("方向",d.side === "BUY" ? "LONG / 买入" : "SHORT / 卖出") +
      detailItem("计划数量",d.planned_quantity) +
      detailItem("策略事件",p.event_type) +
      detailItem("策略分数",p.score) +
      detailItem("决策理由",d.rationale || p.reason) +
      detailItem("计划名义本金",z.notional) +
      detailItem("信号来源",t.signal_source || "S3 / 内部信号") +
      detailItem("信号时间",atMs(d.observed_at_ms)) + '</div>');
    html += detailSection("02 / 订单轨迹",t.orders.length ? t.orders.map((o) => `<div class="detail-row"><strong>${esc(o.leg)} · ${esc(o.status)}</strong><br>数量 ${num(o.quantity,8)} · 交易所订单 ${esc(o.exchange_order_id || "待确认")}<br>${at(o.updated_at)}</div>`).join("") : '<div class="detail-none">尚无订单记录</div>');
    html += detailSection("03 / 成交明细",t.fills.length ? t.fills.map((f) => `<div class="detail-row"><strong>${esc(f.leg)} · ${num(f.quantity,8)} @ ${num(f.price,8)}</strong><br>手续费 ${num(f.fee,8)} ${esc(f.fee_currency)} · ${atMs(f.occurred_at_ms)}</div>`).join("") : '<div class="detail-none">尚无成交记录</div>');
    html += detailSection("04 / 平仓与结算",t.settlement ? '<div class="detail-grid">' + detailItem("净盈亏",money(t.settlement.net_pnl) + " " + t.settlement.currency) + detailItem("结算时间",at(t.settlement.settled_at)) + detailItem("收益率",t.outcome ? num(t.outcome.return_pct,2)+"%" : "未生成复盘") + detailItem("平仓价格",t.outcome ? num(t.outcome.closing_price,8) : "—") + '</div>' : '<div class="detail-none">尚未结算，不能把浮动盈亏当作已实现收益。</div>');
    html += detailSection("05 / 追溯",'<div class="detail-grid">' + detailItem("交易 ID",t.id) + detailItem("原始信号 ID",t.signal_event_id || "内部信号") + '</div>');
    $("drawer-body").innerHTML = html;
  } catch {
    if(generation!==state.detailGeneration)return;
    $("drawer-body").innerHTML = '<div class="placeholder">交易详情暂不可用，请稍后重试。</div>';
  }
}
function closeTrade() { ++state.detailGeneration; $("drawer-body").replaceChildren(); if($("drawer").open) $("drawer").close(); $("drawer").setAttribute("aria-hidden","true"); $("drawer-shade").hidden=true; }
async function refresh() {
  if(state.refreshing)return;
  state.refreshing=true;
  $("refresh").disabled=true;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 7000);
  try {
    const response = await fetch("/api/overview",{cache:"no-store",signal:controller.signal});
    if (!response.ok) throw new Error("unavailable");
    const next=await response.json();
    if(!sameExecutionAccount(state.data?.execution_account,next.execution_account)) closeTrade();
    clearExecutionHealth();
    state.data = next;
    $("error").hidden=true;
    renderMetrics(state.data); renderAccounting(state.data); renderChart(state.data); renderPositions(state.data); renderTrades(state.data); renderSignals(state.data); renderHealth(state.data);
    void refreshFunnel(next);
    void refreshExecutionHealth(next);
  } catch {
    state.funnelController?.abort();
    clearExecutionHealth();
    state.data=null; closeTrade();
    for(const id of ['pnl','open','intents','winrate','settled','asof','chart-value']) $(id).textContent='—';
    for(const id of ['daily-report','signal-funnel','position-list','trade-rows','signal-list','health-list']) $(id).replaceChildren();
    $("chart-line").setAttribute('d',''); $("chart-area").setAttribute('d','');
    $("position-count").textContent='未知'; $("trade-count").textContent='未知';
    $("execution-account").textContent='执行账户状态不可用，已隐藏旧统计';
    $("account-alias").textContent='当前账户未知';
    $("health-status").textContent='链路检查未知'; $("health-status").className='health-unknown'; workspace?.describe(null,"SANDBOX","执行状态未知");
    $("trade-prev").disabled=true;$("trade-next").disabled=true;
    $("error").hidden=false;
  }
  finally { clearTimeout(timeout); state.refreshing=false; $("refresh").disabled=false; }
}
window.addEventListener('pageshow',refresh);
$("trade-rows").addEventListener("click",(event) => { const row=event.target.closest("tr[data-id]"); if(row) openTrade(row.dataset.id); });
document.querySelectorAll(".filter-tabs button").forEach((button) => button.addEventListener("click",() => { state.filter=button.dataset.filter;state.page=1; document.querySelectorAll(".filter-tabs button").forEach((x)=>x.classList.toggle("selected",x===button)); if(state.data) renderTrades(state.data); }));
$("search").addEventListener("input",(event)=>{state.page=1;state.search=event.target.value.trim().toLowerCase(); if(state.data) renderTrades(state.data);});
$("trade-prev").addEventListener("click",()=>{state.page--;if(state.data)renderTrades(state.data);});$("trade-next").addEventListener("click",()=>{state.page++;if(state.data)renderTrades(state.data);});
$("health-shortcut").addEventListener("click",()=>showTab("health",true));
$("drawer").addEventListener("cancel",closeTrade);
$("drawer-close").addEventListener("click",closeTrade); $("drawer-shade").addEventListener("click",closeTrade);
document.addEventListener("keydown",(event)=>{if(event.key==="Escape") closeTrade();});
$("refresh").addEventListener("click",refresh); $("retry").addEventListener("click",refresh);
function tick(){ $("clock").textContent=new Intl.DateTimeFormat("zh-CN",{timeZone:"Asia/Shanghai",hour:"2-digit",minute:"2-digit",second:"2-digit",hour12:false}).format(new Date())+" CST"; if(state.data) renderHealth(state.data); }
tick(); setInterval(tick,1000); refresh(); setInterval(refresh,30000);
