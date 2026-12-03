# 2026-12-03：消费容量与候选派单时效修复

## 现场证据（UTC+8）

本次不是整个交易进程停机。08:05 控制器仍运行在
`capacity-supply-c323d10-20261201`，采集器为
`market-frame-b5d4c4a-20261201`；上一轮留下的消费优化尚未发布。
route epoch 40 ACTIVE，strategy generation 11 ACTIVE。最近三轮管理记录
CLEAR、约每 13–14 秒完成一轮。磁盘约 74 GiB 可用，非磁盘耗尽。

- 08:07 的固定 15 分钟有界查询：S3 2,783 条输入，约 185.5 条/分钟；
  日志处理约 52.7 条/分钟。已过期 2,631 条，其中 2,040 条未尝试。
  当前有效的另一个快照有 178 条，尚无尝试，139 条未建任务。
  这是吞吐不足，不是某一个异常任务锁住全部后续任务。
- quant 08:00 窗口 528 条均建任务，约 7 分钟后仅 312 条曾尝试；
  较早的 266 个尝试里 135 个为 CANDLE_ARCHIVE_STALE。采集 status=CURRENT
  不等于归档满足严格 90 秒新鲜度，也不把单个候选失败等同全局停止。
- 最近 48 小时 typed intents：93 CANCELLED、60 REJECTED、1 EXPIRED、7 FILLED。
  92 个取消明确为 decision expired before dispatch。准入后剩余期限中位
  约 7.66 秒，取消单从创建到终态中位 12.337 秒。
- 名义 entry_ttl_ms=90000，但 deadline 还受到报价/盘口 10 秒新鲜度约束。
  正确做法是缩短派单等待，不是扩报价有效期或复用过期授权。
- 60 个拒绝均 submission_sent=false。6 个明确在 readiness 过期，2 个
  readiness 完成仅剩 253/289ms，终态已越界；其余 52 个缺 readiness proof，
  具体前置原因未知，不能一律归为过期。
- 08:09 左右签名只读 API 核验：两个 SANDBOX 空头仓位，各有币安原生
  STOP_MARKET BUY、closePosition/reduceOnly、NEW；无普通挂单。
  库内原 TradePlan 与 stop journal 匹配。不删除保护、不清账、不强制平仓。

## 修复边界

1. 当前未冻结信号省去空维护事务及重复重读。只能由同 scope/source 的精确
   TypedEntryWorker 和 SignalMaintenance 启用；生产者前后重读、最终冻结、
   OPEN 授权、停止围栏不变。过期/未来/EVENT_END/注入适配器走原路径。
2. 合约目录仅复用此前已验证的不可变 canonical bytes + digest。每次仍读取
   当前完整数据库行和时钟；新行/损坏行/非原生 JSON 类型不可借旧验证通过。
3. 来源独立消费条数和软时间预算；不改信号 TTL、仓位、风险规则、策略阈值。
   父进程硬超时保持。增加有界阶段耗时，日志失败不能影响业务结果。
4. typed 路径使用既有调度器 PREPARED yield：首次准备成功并完成原 ACK 后
   立即离开信号批次。派单优先提示只能是本批信号，必须重新通过当前 scope
   的 receipt/intent/typed PREPARED OPEN 订单关联；不是任意 order ID 或许可。
   原有派单前时效、代际、停止、CAS、幂等与模糊结果恢复全部保留。

## 验收要求

隔离 PostgreSQL 回归须覆盖真实配置/准入、并发状态变化、过期、停止、
同账户重启、旧计划保护、优先派单越界与不确定提交。不得通过制造信号或
手工下单代替自然链路验收。发布后观察真实来源吞吐、有效期内首次消费、
候选创建至提交耗时与管理心跳；进程 active 或测试通过不等于全链路已恢复。

修复和验收结果在执行后追加；本节不是已发布/已成交的声明。

## 回执查询的数据库根因

逐 SQL 只读计时发现：普通未准备信号一次状态读取约 83.5ms，其中查回执
占 67.9ms。`consumer + signal_id` 的精确查找误走
`v2_receipts_analysis_recent(consumer,completed_at DESC,signal_id)`，没有
completed_at 条件，因而沿该账户历史回执扫描。不存在 UUID 的有界
EXPLAIN ANALYZE 为 36.51ms / 7,561 buffer hits；不应据此说整个表无索引。

表估计约 1,737 万行，last_autoanalyze=11/23 01:38；consumer 统计只认两个旧
consumer，各约 50%，本次 typed consumer 尚未进入统计。默认 analyze 阈值
为 50 + 0.1×估计行数（此处约 159 万变化），实际变化约 144 万，故尚未触发。
该表没有自定义 analyze 参数。主键约 2.9GiB，历史分析索引约 4.2GiB。

12/03 08:14:54 对 consumer/signal_id 做一次限时 ANALYZE，耗时 6.244 秒，
没有改交易行。相同不存在 UUID 的查询改走主键，执行 0.074ms / 5 blocks。
这证实统计导致的坏计划，但只手工 ANALYZE 不能作为永久修复：新 consumer
仍可能再次遇到统计滞后。代码还需使用有序、有界的主键邻接查找并严格核对
返回 signal_id，绝不把后继回执当成当前信号；表级统计维护另行验证与发布。

首轮合并隔离 QA：672 passed / 9 failed（200.33秒）；9 项均为 market-demand
测试通过 __new__ 绕过构造函数，遗漏新增的 producer.catalog。修正测试 fixture
以镜像实际构造后的端口，保留原异常/调用顺序断言；该文件纯测 37 passed。
不得把这次首轮报告写成全通过；最终修复合并后须整组重跑。

固定基线 cohort（08:19:30–08:20:35，已 ANALYZE、旧控制器）：冻结当时有效的
100 条非 EVENT_END S3，每 5 秒按任务主键检查。确认过期前曾尝试 23 条；
73 条始终未尝试；4 条只在过期后首次观察到尝试，及时性未知。该口径不把
processed、完成任务或事后 attempts>0 冒充及时处理。

根隔离 PG 的同账户重启/旧计划保护/退出/管理回归：264 passed / 136.54秒，
`/tmp/v2-data-qa.yAzJlY`，临时数据库回收。随后完整消费/准入组 831 passed /
2 failed / 267.65秒（`/tmp/v2-data-qa.A3h9VK`）；两项为新增跨账户/跨策略测试
在同一 fixture 重复执行非幂等建表迁移，不是放宽范围检查，修 fixture 后再验。

统计迁移的真实 PG 测试已通过后，在在线库限时应用表级
autovacuum_analyze_scale_factor=0、threshold=10000，consumer 统计目标 1000。
只改元数据；未新增索引或更改交易行。代码的有界主键探测不依赖此维护及时性。

最终来源配额：quant 20条/4秒、TV 16条/4秒、S3 100条/25秒，来源间空等
100ms。这是循环边界的软限额；准备出一单即 ACK 后让出，绝不等满 25 秒才
派单，父进程 90 秒硬隔离保留。环境文件必须最后加载，避免已有
typed-strategy.env 的 idle=1000 覆盖新值；部署使用 zz-prefixed drop-in，
重启后核验真实 /proc 数值，不只检查 unit 文本。

专项修正后 PG 回归 190 passed / 13.31秒（`/tmp/v2-data-qa.DtfPiz`），包括
真实外部账户/consumer、SUBMITTING/UNKNOWN、选中后停止、坏统计竞争索引。
08:25:09 pg_stat_user_tables 已记录新自动 ANALYZE，表级维护实际触发。
随后有界全表 ANALYZE 完成（39.778秒），08:26:11 统计修改计数重置；
查询仍走主键。没有删除回执、重建历史或扩容机器来替代查询修复。

最终冻结代码重新跑完整消费/准入/容量/目录/市场/派单/回执/重复信号回归：
**833 passed / 265.88秒**（`/tmp/v2-data-qa.pdDNdo`），临时 PG 已回收。
另有上述 264 项管理/保护/重启回归通过。Ruff、diff 检查通过，数据库根因修复
和优先派单均经独立代理审查。测试不含真实下单，不能据此宣称自然成交验收。

## 发布与运行验收（UTC+8）

代码 `f072e73` 已推送 `feature/v2-architecture`，运行包为
`/opt/trade-engine-v2/releases/entry-capacity-f072e73-20261203`。
通过原 StrategyDeployments CAS 将 generation 11 ACTIVE → 12 DRAINING；
确认无 PREPARED/SUBMITTING/UNKNOWN/ACKNOWLEDGED OPEN 单，签名只读核验
两笔原仓位及币安原生止损仍在，然后停止旧控制器。MainPID=0、cgroup 为空
后原子切换 release；数据库、采集、Web 未重启，交易记录未清理。

新控制器 PID 2609974，真实 cwd 和 /proc 环境验证与上述容量配置一致。
新 token 完成管理 CURRENT 后，以相同策略配置发布 generation 13 ACTIVE，
使用账户管理身份提交相同账户、相同凭据绑定的 epoch 41 请求；没有直接
修改实际 route，也没有跨账户接管。操作脚本先尝试了不存在/无权 SET 的角色，
均在申请 route 前失败且事务回滚；随后使用已有 OS/数据库身份 tradev2accounts。

恢复过程短暂出现 RESUME_COVERAGE_UNAVAILABLE：AccountCoverageAudit 的
账户锁 BUSY，不是缺止损。控制器重试及旧 worker 退出确认后自然恢复；
未跳过覆盖检查或重建请求。08:35:02 后 route epoch 41 ACTIVE、blockers=[]，
coverage ACCOUNT_COVERAGE_CLEAR。原两笔订单/TradePlan/原生止损继续接管。

第一轮运行样本：quant 17条/4.148秒，TV 当前无信号，S3 100条/20.523秒；
其中候选结构、量能不足仍正常拒绝。部分 CANDLE_ARCHIVE_STALE 会请求行情
刷新，不能把拒绝取消或扩展新鲜度伪装成成功。两组固定有效期 cohort 与自然
成交验收仍在观察，不能由单批吞吐推断全部信号及时处理。

两组不重叠、采样时有效且非 EVENT_END 的 S3 cohort，每 5 秒只读检查任务：

- 08:35:38–08:36:35：47条，34条可确认过期前尝试（72.34%），13条未尝试。
- 08:36:35–08:37:35：37条，36条可确认过期前尝试（97.30%），1条未尝试。
- 合计70/84（83.33%），不是长期服务水平或全部输入覆盖率；相较发布前
  23/100明显改善，但不能称持续100%。两组均无“仅过期后才观察到尝试”。

第一组成功及遗漏在抽样时均剩余51.61秒；遗漏者并不是临近过期才进入。
其中8条已有任务但0尝试、5条未建任务。第二组唯一遗漏剩余54.97秒、入库
2.50秒，仍未建任务。剩余发现/排队间隙必须记录，不能用延长TTL解释掉。
08:36再次签名只读检查原两仓及保护单均不变；管理 CURRENT 已确认。
08:38:21 尚无新准入/成交，因此派单优化的自然成交收益尚未实证。

另发现线上 `v2_business_health_dashboard` 仍只选择旧 `latest`，而 typed
运行写入 `typed-latest`。旧看板的 SIGNAL_CONSUMPTION_LAG 不构成当前 typed
队列阻塞证据；修复需明确当前部署模式，不按记录较新者猜测或回退旧绿灯。

## 继续定位：晚提交与两个游标之间的发现空隙

08:42只读窗口：126条当前有效原始信号；下一发现页100条中70条已有任务、
29条 EVENT_END，实际只能补30条任务。领取游标尾部只剩9条，其中5条尚未
建任务；历史页100条全已过期，77条为S3、23条为quant。不是将消费配额无限
放大就能解决：发现游标与领取游标各自轮转，晚入库 UUID 可能落在游标后面。
08:38非 EVENT_END 输入64条中62条曾尝试，但08:40的88条只61条曾尝试，
再次说明两组短期cohort的97.3%不能代表持续覆盖。

补充修复：每次读取原轮转页时，有界重访最早有效前缀，各100条、去重最多
200条；发现任务 INSERT 覆盖实际去重页，不再在推进游标后截断到100。
领取窗口也纳入该前缀，但只有原轮转页身份可推进原游标；保留原始任务锁、
租约、CAS、receipt及stop条件，保留首次尝试优先和历史恢复配额。这个机制
减少短TTL晚提交等整圈的风险，不保证超出前缀的所有晚提交立即处理，也不
承诺无限新first-attempt流量下重试任务永远无等待。

## 行情新鲜度与状态显示的剩余边界

市场采集近5分钟95批、1520次CURRENT、0 RETRY：约305币/分钟、528币全覆盖，
同币刷新间隔中位106.43秒，超过90秒新鲜度；整分钟收盘锚点另有30–60秒年龄。
CPU cgroup未节流，不是扩大CPUQuota就能解决。40.2秒只读观察中，14个stale
刷新请求均在2–4秒内重新观测fresh、早于demand到期：异步刷新链路本身工作。
本次不放宽90秒、不借用管理/平仓预算、不扩大行情批次；候选重试窗口继续
使用异步刷新结果。不能把 collector CURRENT 当作每个币都fresh。

部分候选数据过期会使批次标为 BLOCKED，随后映射 ENTRY_BATCH_UNAVAILABLE，
但不会停止独立管理/平仓worker。此语义尚未拆成逐候选问题与批次故障，本次
不简单把所有BLOCKED改成COMPLETED。看板修复也不将typed局部观测宣称全链路
健康；缺少代际/队列证据仍显示PARTIAL/UNKNOWN。

08:45看板修复 `942f4fb` 已发布，执行控制器仍为 `f072e73`，不受看板重启影响。
线上有界view变更只新增两列及typed健康键；只读服务实际配置与控制器同为
TYPED_STRATEGY。本机 /api/overview HTTP200、0.386秒，准确读typed-latest一条，
active=[]、执行账户ACTIVE，health_observation为PARTIAL而非整链绿灯。

有界前缀重访合并后的消费/准入/队列/市场/派单/回执整组隔离 PG 回归：
**896 passed / 319.71秒**（`/tmp/v2-data-qa.uDezrl`）。补跑真实冷统计查询计划
专项（轮转后最多200条任务探测及独立head查询）：**1 passed / 3.04秒**
（`/tmp/v2-data-qa.xHlfPo`）。两次临时数据库均自动回收。

08:46:47.972 的自然 INX 候选于 08:46:48.839 进入执行检查，08:46:48.878
在发单前拒绝（VENUE_READINESS_BLOCKED、submission_sent=false）。总计约
0.90秒，已不再等待完整消费批次；但不是实际成交验收。提交检查时距计划
期限仍有7.05秒。同账户coverage审计的前后快照覆盖该单 PREPARED→REJECTED，
该审计在整段持有同一账户协议锁，强烈支持锁争用；没有历史pg_locks证据，
不把推断写成确定事实，也不重试已拒绝订单或绕过账户锁。

为避免下次仍只看到笼统的 VENUE_READINESS_BLOCKED，补充白名单诊断：
原REJECTED事件可附加pre_submit.stage/code，协议锁未取得明确记录
ACCOUNT_PROTOCOL_BUSY；其他阶段仅记录固定阶段与PRE_SUBMIT_FAILED，
不记录异常原文、SQL、响应或密钥。FINAL_DEADLINE是最终proof/期限总检查，
不能把该阶段失败全部解释为超时。提交/解锁异常仍保留UNKNOWN，
原未发送原因、CAS和拒绝终态不变，不增加重试或交易权限。

诊断合并后的真实PG回归（readiness/settings/协议锁释放/reduce-only/
managed portfolio/策略代际/流动性/account draining，含18项新纯测）：
**196 passed / 78.29秒**（`/tmp/v2-data-qa.CV6lsO`），临时PG已回收。
嵌套的已验证诊断保留原stage/code，防止外层阶段替换导致安全拒绝误变UNKNOWN。
