// No browser, database, credentials or network: exercise the dashboard against controlled responses.
const fs = require('node:fs'), vm = require('node:vm'), assert = require('node:assert/strict');
let now = 1800000000000, timerId = 0;
const timers = new Map(), nodes = {}, requests = [];
class Clock extends Date { constructor(...args) { super(...(args.length ? args : [now])); } static now() { return now; } }
const get = id => nodes[id] ||= {
  textContent:'', innerHTML:'', className:'', open:false, hidden:false,
  addEventListener(){}, setAttribute(){}, replaceChildren(){this.innerHTML='';}, close(){this.open=false;},
  classList:{remove(){},toggle(){}},
};
const context = {
  document:{getElementById:get,querySelectorAll:()=>[],addEventListener(){}},
  window:{addEventListener(){}}, Date:Clock, AbortController,
  setTimeout(fn){timers.set(++timerId,fn);return timerId;}, clearTimeout(id){timers.delete(id);}, setInterval(){},
  fetch:(path,options)=>new Promise((resolve,reject)=>requests.push({path,options,resolve,reject})),
};
vm.createContext(context);
vm.runInContext(fs.readFileSync(process.argv[2],'utf8'),context);
const run = code => vm.runInContext(code,context);
const account = (registry_id='A',epoch=1) => ({registry_id,epoch,account_id:`account-${registry_id}`,alias:registry_id,phase:'ACTIVE',blockers:[]});
const snapshot = (registry='A',epoch=1) => ({execution_account:account(registry,epoch),summary:{realized_pnl:'42'},
  health_observation:{status:'PARTIAL',runtime_mode:'TYPED_STRATEGY'},
  health:[{account_id:`account-${registry}`,payload:{runtime_mode:'TYPED_STRATEGY',observed_at_ms:now,active:[],findings:{}}}]});
function report(registry='A',epoch=1,status='WAITING',reason='NO_RECENT_SIGNALS') {
  const check = reason => ({status:'OBSERVED',reason,observed_at_ms:now});
  return {schema:'execution-health-v1',observed_at_ms:now,max_age_ms:60000,execution_account:account(registry,epoch),
    status,execution_authorized:false,
    checks:{route:check('ROUTE_ACTIVE'),strategy:check('STRATEGY_ACTIVE'),management:check('MANAGEMENT_COMPLETED')},
    sources:['tv_bridge','s3','quant'].map(source=>({source,status,reason,observed_at_ms:now,
      counts:{sampled:0,attempted:0,receipts:0,orders:0,filled:0,market_wait:0,no_setup:0,missed:0,unknown:0,risk_rejected:0,retry_error:0},
      limit:24,truncated:false,coverage:{scope:'CURRENT_CONSUMER_SAMPLE',window_ms:600000,from_ms:now-600000,to_ms:now,
        account_id:`account-${registry}`,route_epoch:epoch,timeliness:'UNPROVEN',route_epoch_attribution:'UNPROVEN'}}))};
}
const select = value => {context.snapshot=value;run('state.data=snapshot;state.refreshing=false');};
const draw = value => {context.snapshot=value;run('renderHealth(snapshot)');};
const start = () => {const pending=run('refreshExecutionHealth(state.data)');return {pending,request:requests.at(-1),timer:timerId};};
const finish = async (job,value,ok=true) => {job.request.resolve({ok,json:async()=>value});await job.pending;};
const view = () => ({text:get('health-status').textContent,tone:get('health-status').className,html:get('health-list').innerHTML});
const checkSummary = html => html.match(/id="execution-health-heading">执行与保护<\/h3><span class="([^"]+)">([^<]+)<\/span>/)?.slice(1);
const observe = async (value) => {const job=start();await finish(job,value);return view();};
(async()=>{
  const first=snapshot();select(first);draw(first);
  assert.match(view().text,/未知/);assert.equal(view().tone,'health-unknown');
  assert.match(view().html,/不使用旧策略健康记录补齐/);
  assert.doesNotMatch(view().html,/本次检查未发现超时异常/);
  const explanations={NO_RECENT_SIGNALS:'无新信号',NO_SETUP:'策略条件未满足',MARKET_WAIT:'等待行情数据',RISK_REJECTED:'风控拒绝',ORDER_PENDING:'订单正在提交',STRATEGY_WAIT:'策略或消费条件等待',TERMINAL_OR_NON_ENTRY:'处理时效待核验',STRATEGY_INACTIVE:'策略尚未启用',ROUTE_INACTIVE:'执行路由尚未开放'};
  for (const [reason,expected] of Object.entries(explanations)) {
    const result=await observe(report('A',1,'WAITING',reason));
    assert.equal(result.tone,'health-waiting');assert(result.html.includes(expected));
    assert.deepEqual(checkSummary(result.html),['health-observed','已观测']);
    assert.doesNotMatch(result.text,/阻塞|正常/);
  }
  let result=await observe(report('A',1,'OBSERVED','SAMPLE_OBSERVED'));
  assert.equal(result.tone,'health-observed');assert.match(result.text,/已获取当前执行证据/);
  assert.doesNotMatch(result.text,/全链路正常|禁止开仓|已禁用/);
  assert.match(result.html,/不代表全队列/);assert.match(result.html,/不保证成交/);
  assert.match(result.html,/个别样本异常不等于全局停机/);
  assert.match(result.html,/无法证明处理及时性/);

  // A real source/management fault wins even when every other source has no recent signals.
  const blocked=report();blocked.sources[1].status='BLOCKED';blocked.sources[1].reason='SAMPLE_MISSED';
  result=await observe(blocked);assert.equal(result.tone,'negative');assert.match(result.text,/发现执行或消费异常/);
  assert.doesNotMatch(result.text,/执行或保护环节有阻塞|全局停机/);
  assert.deepEqual(checkSummary(result.html),['health-observed','已观测']);
  // The execution/protection heading aggregates only its three checks, in priority order.
  const checkPriority=report();checkPriority.checks.management.status='WAITING';
  result=await observe(checkPriority);assert.deepEqual(checkSummary(result.html),['health-waiting','等待中']);
  checkPriority.checks.strategy.status='UNKNOWN';
  result=await observe(checkPriority);assert.deepEqual(checkSummary(result.html),['health-unknown','未知']);
  checkPriority.checks.route.status='BLOCKED';
  result=await observe(checkPriority);assert.deepEqual(checkSummary(result.html),['negative','需处理']);
  const protection=report();protection.checks.management.status='BLOCKED';protection.checks.management.reason='MANAGEMENT_BLOCKED';
  result=await observe(protection);assert.equal(result.tone,'negative');assert.match(result.html,/保护或退出环节阻塞/);
  first.health[0].payload.active=['SETTLEMENT_OVERDUE'];first.health[0].payload.findings={POSITION_SAFETY_BLOCKED:{count:1}};
  result=await observe(report());assert.equal(result.tone,'negative');assert.match(result.text,/待处理/);
  assert.match(result.html,/平仓后结算超时/);assert.match(result.html,/保护 \/ 退出环节阻塞/);
  first.health[0].payload.active=[];first.health[0].payload.findings={};
  first.execution_account.phase='BLOCKED';run('clearExecutionHealth()');draw(first);
  assert.equal(view().tone,'negative');assert.match(view().text,/执行路由有阻塞/);
  first.execution_account.phase='ACTIVE';

  // Aborting does not suffice: a transport can resolve an older request after its replacement.
  const old=start(), newer=start();assert.equal(old.request.options.signal.aborted,true);
  await finish(newer,report());await finish(old,report('A',1,'BLOCKED','SAMPLE_MISSED'));
  assert.equal(view().tone,'health-waiting');
  const abandoned=start();const second=snapshot('B',1);select(second);
  const current=start();await finish(current,report('B',1));
  await finish(abandoned,report('A',1,'BLOCKED','SAMPLE_MISSED'));assert.equal(view().tone,'health-waiting');
  assert.equal(run('state.executionEvidence.result.execution_account.registry_id'),'B');
  result=await observe(report('A',1));assert.equal(result.tone,'health-unknown');assert.match(result.html,/账户或代际已变化/);
  result=await observe(report('B',2));assert.equal(result.tone,'health-unknown');
  const oldEpoch=start();select(snapshot('B',2));draw(context.snapshot);
  assert.equal(view().tone,'health-unknown');await finish(oldEpoch,report('B',1));assert.equal(view().tone,'health-unknown');

  // Old success disappears immediately on refresh, timeout, API error, or invalid evidence.
  select(snapshot());await observe(report('A',1,'OBSERVED','SAMPLE_OBSERVED'));
  const timed=start();assert.equal(view().tone,'health-unknown');timers.get(timed.timer)();
  assert.equal(timed.request.options.signal.aborted,true);assert.match(view().html,/超时/);
  await finish(timed,report('A',1,'OBSERVED','SAMPLE_OBSERVED'));assert.equal(view().tone,'health-unknown');
  const failed=start();failed.request.reject(new Error('PRIVATE_PASSWORD=do-not-display'));await failed.pending;
  assert.equal(view().tone,'health-unknown');assert.doesNotMatch(view().html,/PRIVATE_PASSWORD/);
  const unknown=report();unknown.sources[0]={...unknown.sources[0],status:'UNKNOWN',reason:'SECRET_RAW_ERROR',counts:null};
  unknown.reason='SECRET_TOP_LEVEL_ERROR';result=await observe(unknown);
  assert.equal(result.tone,'health-unknown');assert.match(result.html,/样本计数未知/);assert.doesNotMatch(result.html,/SECRET_/);
  result=await observe({...report(),schema:'old-schema'});assert.equal(result.tone,'health-unknown');
  const missingSource=report();missingSource.sources.pop();result=await observe(missingSource);assert.equal(result.tone,'health-unknown');
  const duplicate=report();duplicate.sources.push(duplicate.sources[0]);result=await observe(duplicate);assert.equal(result.tone,'health-unknown');
  for (const offset of [-60001,5001]) {
    result=await observe({...report(),observed_at_ms:now+offset});assert.equal(result.tone,'health-unknown');
    const staleSource=report();staleSource.sources[0].observed_at_ms=now+offset;
    result=await observe(staleSource);assert.equal(result.tone,'health-unknown');
    const staleCheck=report();staleCheck.checks.management.observed_at_ms=now+offset;
    result=await observe(staleCheck);assert.equal(result.tone,'health-unknown');
  }
  await observe(report('A',1,'OBSERVED','SAMPLE_OBSERVED'));now+=60001;run('tick()');
  assert.equal(view().tone,'health-unknown');assert.doesNotMatch(view().text,/已获取/);
  now-=60001;await observe(report('A',1,'OBSERVED','SAMPLE_OBSERVED'));now-=6000;run('tick()');
  assert.equal(view().tone,'health-unknown');now+=6000;

  // Async diagnostics never hold up the overview or overwrite its statistics on failure.
  const complete={...snapshot(),daily:{},settlements:[],trades:[],signals:[],signal_funnel_status:'DEFERRED'};
  run('state.refreshing=false');const overview=run('refresh()');const request=requests.at(-1);
  assert.equal(request.path,'/api/overview');request.resolve({ok:true,json:async()=>complete});await overview;
  assert.equal(run('state.refreshing'),false);assert.equal(get('refresh').disabled,false);
  assert.equal(get('pnl').textContent,'+42');assert.equal(requests.at(-1).path,'/api/execution-health');
  requests.at(-1).reject(new Error('PRIVATE_NETWORK_ERROR'));await new Promise(resolve=>setImmediate(resolve));
  assert.equal(get('pnl').textContent,'+42');assert.equal(view().tone,'health-unknown');
  assert.doesNotMatch(view().html,/PRIVATE_NETWORK_ERROR/);

  // Legacy business health keeps its original scope and wording.
  const legacy={health_observation:{status:'CURRENT',runtime_mode:'LEGACY'},health:[{account_id:'legacy',payload:{observed_at_ms:now,active:[],findings:{}}}]};
  draw(legacy);assert.match(view().text,/未发现超时异常/);assert.doesNotMatch(view().html,/各来源消费观测/);
  legacy.health[0].payload.active=['SETTLEMENT_OVERDUE'];draw(legacy);
  assert.equal(view().tone,'negative');assert.match(view().text,/待处理/);
  console.log('dashboard execution health frontend: passed');
})().catch(error=>{console.error(error);process.exitCode=1;});
