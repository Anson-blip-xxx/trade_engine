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

## 最终执行包发布

窗口修复 `222f45d`、安全诊断 `418e3da` 均已推送V2分支。最终执行包：
`/opt/trade-engine-v2/releases/entry-queue-418e3da-20261203`。
相同策略配置 generation13 ACTIVE→14 DRAINING，核验未决OPEN为空，
签名只读检查QNT/RESOLV原仓及原生止损仍在；旧控制器停止后MainPID=0，
cgroup为空，再原子切换发布目录。新PID2768511，NRestarts=0；真实cwd及
进程环境与发布包、来源配额一致。未重启行情和数据库、未清除任何交易数据。

新worker完成ManagementHeartbeat CURRENT后，策略generation15 ACTIVE；
通过账户管理身份请求同账户同binding的epoch42，保留双重coverage校验及
旧worker退出确认。08:59:39实际route已为epoch42 ACTIVE、blockers=[]，
管理心跳有效；配置digest仍为9641e331…34（未改变策略/风险配置）。
重启期间/api/overview再次HTTP200、0.341秒。后续运行cohort另行追加。

最终包第一轮现场验收未全部通过，继续修复而非结案：

- 09:01:07–09:02:37：98条有效非END，66条确认过期前尝试（31条初始已尝试、
  35条本轮新增），32条未尝试；漏项均初始剩余22.59秒，其中16条第一次
  观察到任务建立已在25.14秒后。不能用事后attempt数抹平这段延迟。
- 09:02:37–09:03:37：53条，51条确认过期前尝试，2条始终未建任务；全组
  初始剩余52.2秒，漏项入库年龄仅0.38/3.47秒，不能全归因即将过期。
- 合计117/151（77.5%），不是完全恢复。初始未尝试111条中新增77条；
  采样原始输入/初始task与逐次主键观测保留于诊断会话内存。

对应S3每批中位24.67秒，quant约4.75秒、TV约0.86秒，轮询周期约31秒。
单批仅开头发现任务、领取窗口也长时间复用，晚输入仍可能等整批。09:04
当前有效S3共227条（73条END），超过单页100，不能单靠前缀重访解决。
下一修复限定typed热路径，在批内有界重新发现并刷新领取窗口；不扩TTL。

状态显示另有明确边界：entry_job的BLOCKED还可来自NO_BUDGET、history_error、
maintenance或dispatch；日志failure_counts未覆盖所有这些阶段。不能仅据
failure_counts=[]推断无故障，也不能把所有SIZING_REFUSED显示健康。后续应
单独投影运行健康与准入结果，未知/保护失败/持久化失败仍明确告警。本轮未
通过清掉告警或把BLOCKED一律改绿来掩盖消费不足。

长TTL漏项的进一步证据：09:02:37的两条分别为TREND_DOWN/LOW_VOL，
晚于09:02:33批头发现；下一批09:03:02有效原始输入141–142条，cursor为NULL，
两条按expiry+UUID排第113/122，首轮100条与head完全重叠，未覆盖；下批发现
已超过09:03:30期限。批头时刻来自日志耗时逆推，received_at不等于commit时刻，
但两条在09:02:37探针中已经可见，足以证明不是后来才提交。

补丁将原发现SQL提取为共用函数，仅typed bounded hot路径每≥5秒尝试批内
刷新。初始加刷新最多4轮、每轮最多200个原始身份，领取窗口也保留每批总
4窗上限。刷新在savepoint内完成游标+INSERT及新领取窗口；失败回滚并继续
原可用窗口，同时记录HOT_DISCOVERY失败，不把无错误日志当成成功。失败
尝试也占轮次，已处理身份仍排除；刷新前后检查stop/deadline，PREPARED原
ACK后立即让出的边界不变。历史份额、租约、当前canonical状态与所有准入
校验不变，legacy路径不启用批内刷新。

运行日志新增有界hot_discovery_rounds（≤4）和hot_discovery_scanned（≤800）；
scanned是成功发现页的身份数之和，不是全部SQL实际扫描行数。未知错误只
输出固定ENTRY_UNAVAILABLE，不输出驱动原文。独立审查未发现阻断问题。

批内刷新/冷统计/公平性/旧调度器/日志/容量专项隔离PG：
**149 passed / 119.57秒**（`/tmp/v2-data-qa.FVQWtk`），临时PG回收。
包含真实141条输入的晚到第113条同批消费、插入后失败的游标与任务原子回滚、
历史恢复份额；纯测试另覆盖4轮上界、5秒频率、停止/期限/PREPARED让出。

批内刷新合并后的市场读取、发现、领取、准入、去重、派单、回执、公平性及
日志整组隔离PG回归：**948 passed / 350.26秒**
（`/tmp/v2-data-qa.gd1Vzl`），临时数据库自动回收。这是所列相关模块回归，
不是整个仓库全部测试，也不替代部署后真实信号时效和成交验证。

## 批内刷新发布与现场验收

代码 `b9ef664` 已推送V2，发布包为
`/opt/trade-engine-v2/releases/hot-refresh-b9ef664-20261203`。
策略同配置generation15→16 DRAINING；核验未决OPEN为空及两笔原仓原生止损。
旧PID退出MainPID=0、cgroup消失后原子切换并启动新PID2907479，NRestarts=0。
启动时route短暂STOPPED，首次激活脚本安全断言退出、无写入；待控制器正常
恢复DRAINING且捕获management CURRENT后发布generation17 ACTIVE，再通过
账户管理接口请求同账户同binding的epoch43。约09:22实际route43 ACTIVE、
blockers=[]；未修改配置digest，未绕过双重coverage或进程退出校验。

交接期间管理心跳曾一次438ms BLOCKED（protection/exits未CLEAR），并有
相邻已完成周期CLEAR；保留该事实，不把瞬态错误隐藏成全程无异常。后续
验证采用新epoch的心跳及固定cohort，而不是旧代际的成功记录。

恢复后签名只读核验QNTUSDT -0.8、RESOLVUSDT -3367，普通挂单为空，原生
BUY STOP_MARKET止损分别144.3/0.01434，NEW、closePosition和reduceOnly均true。
精确账户未决OPEN仍为空。看板HTTP200、0.408秒；行情/数据库未重启。

09:24:12.454、25.710、39.564三次新epoch43已完成管理心跳均CLEAR，
recovery/protection/exits全CLEAR；没有用进程存活替代管理验收。
此时还没有新自然INTENT/成交：最新有界回执页完整覆盖09:22后143条，
105 EXPIRED、38 IGNORED；等待态NO_SETUP不会产生终态回执，因此不能据
这些回执把全部过期都算成未尝试。须结合固定UUID的过期前任务观测。

## 现场未通过后的吞吐与重试修复

epoch43批内刷新已工作，但09:26:09–09:28:09新到、首次观测入库年龄≤5秒的
425条S3非END信号，仅217条确认在有效期内尝试，184条到期仍attempts=0，
24条第一次看到attempt发生在到期后、具体时点未知，不能算及时。剩余TTL
大于60秒的188条也只有101条及时、74条未尝试、13条未知。最终仅5条无task，
说明不能继续把“发现了任务”等同于完成消费。同期原始输入493条/120秒，
非END427条；S3有效处理约173条/分钟，低于原始输入246.5条/分钟。

新证据将瓶颈定位到逐条重复开连接/状态读取及1440根K线转换校验。另有
quant行情需求已在2.19–2.67秒补齐，但多条原任务40秒以上一直attempts=1；
首次尝试优先挤占数据错误重试，不能把market worker完成当作原任务恢复。

本轮只改处理成本与调度，不改策略、风控、信号TTL或保护单规则：

- EntryStore状态读取6条数据查询合为3条，保留独立SHARE锁及数据库时钟。
  状态证据四路各LIMIT 1主键后继探针，仍逐项核对完整UUID及证据，不缓存
  缺失、账户授权、候选或持仓。并发等待锁后再读状态，不能提前取旧快照。
- 市场读取保留原始行/hash/重复键/冲突/大小/数值/OHLCV校验；单次验证内
  有界数值解析缓存≤4096项，内部构造避免重复整包JSON往返。三个真实冻结
  frame新旧输出字节相同，CPU中位64→33、87→44、57→28ms。不是行情缓存。
- 有限typed job显式持有最多4条PG连接。每次借用仍是新事务，独立嵌套
  session锁连接；成功commit后DISCARD ALL，异常连接丢弃、不盲重试。
  禁止跨fork/永久prepared状态，退出无论成功失败关闭全部连接。普通数据库
  factory及其他服务不启用；池不缓存查询结果、租约或权限。
- quant专用market_retry_every默认5（可配置0或3–20），在有界live窗口为
  已到期可重试的CANDLE_ARCHIVE_STALE/HISTORY_INCOMPLETE分配约1/5机会；
  已过信号有效期不得进入此live份额。原1/5历史恢复份额优先保留，所有
  canonical due/lease/stop/deadline/去重/派单CAS保持。其他来源默认0。

这是进一步修复候选，必须经过隔离PG与新epoch现场cohort，不据微基准宣告恢复。

新增功能专项隔离PG **381 passed / 19.02秒**（`/tmp/v2-data-qa.hw7tl6`）。
首轮有一个测试fixture只写lease_until、未写lease_token，违反数据库完整性
约束；补全真实租约fixture后二次全组通过，没有修改生产约束或放宽断言。
涵盖60k旧receipt/坏统计计划、锁等待后的新鲜读取、连接异常丢弃、PG会话
复位、市场重试份额、有效期/历史份额和runtime资源关闭。临时PG已回收。
运行venv psycopg3.3.6、QA为3.1.17；两版prepared均固定禁用。运行venv对
实际数据库的纯只读30次SELECT 1事务，中位普通连接4.64ms、job复用0.85ms；
这仅测事务固定开销，不是端到端吞吐结论。

合并后的30个相关测试文件隔离PG回归 **1227 passed / 406.10秒**
（`/tmp/v2-data-qa.knSZMA`），覆盖发现/领取/重试/回执/准入/派单/市场读取/
资源关闭/session锁释放/仓位管理。临时PG已回收，仍不称为全仓库全量测试。

另5个真实PG连接复用集成场景全部通过 / 5.29秒
（`/tmp/v2-data-qa.hPrC1B`）：真实OPEN/IGNORED及重放、nested BUSY不得解锁
外层owner、未冻结producer→market/account→store→INTENT→PREPARED，以及
连接复用后DRAINING仍拒绝。观测并发lease峰值≤4，业务事务不跨外部读。
没有向币安发送测试交易；临时PG已回收。

## 367900e 发布与连续验收

代码已推送V2远端，发布包
`/opt/trade-engine-v2/releases/job-capacity-367900e-20261203`。
同配置generation17→18 DRAINING，核验未决OPEN为空、原两仓止损不变；
控制器确认MainPID=0/cgroup消失后原子切换。新PID3090595，NRestarts=0。
管理CURRENT后generation19 ACTIVE；账户管理角色第一次在源码目录运行因
不可导入v2_core而退出、没有写入，改在只读release目录运行同一命令成功。
正常coverage核验曾临时BUSY（RESUME_COVERAGE_UNAVAILABLE），没有绕过它；
随后旧worker退出、二次coverage完成，约09:52实际route44 ACTIVE/blockers=[]。
配置digest仍9641e331…34；market/dashboard PID均未改变。

09:52后的签名只读核验原QNTUSDT -0.8、RESOLVUSDT -3367及其原生止损均不变，
普通挂单为空。管理完成记录09:52:12/25/38/51、09:53:04/17均为CLEAR，
recovery/protection/exits全部CLEAR。看板HTTP200/337ms。

前几个S3批100条耗时12.51–13.84秒（此前约24秒）；quant20条约2.64–3.18秒。
09:55尚无新的自然INTENT/成交，不能把这些指标当成已成交验收。
固定新到cohort由09:52:36开始独立跟踪，未完成前不宣布吞吐完全恢复。

该轮现场验收仍未通过：3分钟新到S3非END333条中274条确认expiry前尝试，
59条始终attempts=0（82.3%及时）。漏项全部在expiry前已建task；初见TTL
14条>60秒、27条30–60秒、18条≤30秒，不能解释成输入即将过期。
漏项task建立时剩余11.65–58.19秒，中位32.85秒。

已经证实一个独立的游标跳洞缺陷：领取按事件/历史/lane优先级而非单纯
expiry+UUID顺序，但checkpoint却写所选最大位置。5秒刷新替换窗口后，
head100之外的较小UUID未尝试身份会落在游标后方。两条新信号初见TTL
66.61/61.53秒，09:55:33已建task仍余56.44秒；09:56:08其当前有效rank
124/128、cursor132，至09:56:29cursor155→165→178→188→194→200，二者
一直attempts=0到09:56:30过期；同期头部重复尝试17→58。不是纯容量不足。

quant单独跟踪的32个既有CANDLE_ARCHIVE_STALE任务全部在有效期内attempt
递增，证明重试调度有实际改善；该3分钟没有新到quant（15分钟目录窗口），
不能把既有重试数据混成新到按时率，也不以attempt递增推定行情已恢复。

下一补丁将持久cursor限定为真实已尝试/完成的连续前缀；临时不可领取
窗口仍允许本批有界向后探测，但不能将这种物理扫描当作已完成进度。

补充有界expiry桶核验：59漏项全在各桶rank>100；09:54:30桶167条中42个
漏项rank105–165、但成功可到167，09:55:30桶13漏项rank102–137、成功可到139。
同333新到样本在expiry前137条仅attempt1、96条attempt2、41条attempt3、
59条attempt0，证明至少178次重复尝试与未尝试中段并存。
quant32条独立追踪结束时全部已清除CANDLE_ARCHIVE_STALE：14条变为量能
未确认、18条变为结构未确认。它们仍是正常DEFERRED，不代表下单或盈利。

另发现健康分类误报：在事实与配置验证完整后，NO_BUDGET/
REFERENCE_PRICE_DRIFT是拒绝追价，却被合并为全局BLOCKED。增补仅将
DEFERRED+NO_BUDGET+REFERENCE_PRICE_DRIFT+execution_authorized=False精确
组合视作评估完成；保留DEFERRED、原因、原重试与零许可。其他NO_BUDGET、
未知数据、维护、history、持久化、保护及dispatch故障仍阻塞健康判断。

连续前缀专项首轮隔离PG：156 passed / 1 failed，156.69秒
（`/tmp/v2-data-qa.asCmiL`，临时数据库已回收）。失败的是持续有头部重试
及尾部追加时，较晚提交到head100之外的信号不能及时轮转回来。没有放宽
断言或部署该候选：短尾页虽已全部尝试，但旧逻辑只在row=None时回绕，
头部一直可领取就不会出现这个条件；需将有证据的尾部回绕与“没有任务”
解耦，且不能越过任何已知attempt=0缺口。

归因精度：typed入口没有配置事件priority_events，现场不能具体归因于
TREND/PUMP等事件优先级；history/live/head/rotation等排序与expiry+UUID
游标顺序不同，最大已选UUID不等于连续处理前缀这一缺陷仍有直接证据。

10:10–10:12对quant新15分钟窗口补查：最新200条中51条仍保留行情陈旧
错误；固定抽取10个身份两次检查均attempts=1，部分已等待3–6分钟，说明
前述32条恢复不是全quant恢复证明。10个符号的ClickHouse分钟归档与head
一致，10:12:03其中6个距最近收盘63秒、4个123秒（90秒新鲜度要求）。
XAN/XRP/币安人生的需求兑现曾分别为3.978/4.992/4.568秒，但原信号仍未
重试，错过可用行情窗口；既有真实局部数据等待，也有领取覆盖缺口。
本次不放宽行情新鲜度或把未知数据改成健康，发布后继续同身份核验。

第二轮33文件隔离PG：1303 passed / 1 failed，445.28秒
（`/tmp/v2-data-qa.ckbx6g`，临时数据库已回收）。原latecommit失败用例和新
空尾忙head用例均通过。唯一失败是missing/foreign任务测试的末断言仍期望
完整短尾停在最后UUID；新契约要求最后缺口真实领取后回绕(None,None)。
此前缺失/异consumer/未提交/attempt0不得越过的全部断言均通过。只修正
末端契约断言并补明确短尾条件，生产实现不变，另跑专项复核后才发布。

最终两个专项文件隔离PG **72 passed / 44.60秒**
（`/tmp/v2-data-qa.SMapGd`，临时数据库已回收），包括已修正末断言、真实
latecommit/忙head回绕、原中段缺口、事务回滚、精确PK查询及预期拒绝分类。
生产源码与上述33文件回归相同，仅测试预期修正；72项与1303项有重叠，
不相加为独立测试数量，也不把相关回归称为全仓库全量或实盘成交验收。

## adb2b19 发布验收

代码已推送feature/v2-architecture；发布包
`/opt/trade-engine-v2/releases/claim-prefix-adb2b19-20261203`。
同配置generation19→20 DRAINING；未决OPEN为空，两个既有仓位及原生
止损经签名只读核验未变。旧控制器MainPID=0且cgroup消失后原子切换，
新PID3222086/NRestarts=0；管理CURRENT后generation21 ACTIVE，正常请求
route45，经过源worker退出/coverage校验后约10:21实际45 ACTIVE/blockers=[]。
期间旧epoch的管理保护被新epoch fence拒绝，没有绕过fence或删除保护。
新epoch完成的管理周期连续CLEAR，recovery/protection/exits均CLEAR；
再次签名只读确认QNT/RESOLV原仓位及原STOP_MARKET未变，普通挂单为空。
market PID365182、dashboard PID2685709未变，overview HTTP200/338ms。
10:22尚无新自然INTENT，不能称为新的成交验收。

独立fresh-cohort自10:21:02.497开始，固定捕获3分钟并追踪至expiry；
所有漏项保留分母，启动阶段不能作为删除样本的理由。quant新15分钟窗口
另外固定20条（10个行情陈旧、10个未尝试）追踪至10:30，不混合成新到S3
覆盖率。现场结果结束后补记，未以进程存活或测试通过代替消费验收。

该轮验收未通过：新到S3非END 398条中379条在expiry前观察到尝试（95.23%），
18条始终attempt0，1条首次观察到尝试已过期、准确时点未知。18条有效剩余
21.49–41.80秒，11条超过30秒，不能删去这些分母。17条属于后提交到旧游标
后方：如10:21:48初见rank81/82/87且cursor89，5秒内任务已建且尚余36.7秒，
随后新小UUID将它们推到rank103/104/109、游标继续150→207，直至过期未尝试。
UUID来自uuid5而非提交序列；连续前缀修复了已知缺口，却不能证明未来不会
提交到此前越过的位置。当前窗口固定20个quant机会也未通过：20条首次
尝试、3条NO_SETUP_VOLUME、17条CANDLE_ARCHIVE_STALE且attempt1到期；后者
全部在expiry前至少出现一次真实CH分钟归档新鲜窗口，仍未得到及时重试。

下一候选增加非权威task hint（source/environment/expiry），由触发器从
immutable inbox恢复，建立attempt0与行情陈旧重试两个partial index。每页
各最多100个有效身份、不依赖高水位游标；最终仍走原canonical租约、due、
source、expiry、fence与风控校验。旧NULL任务走原fallback，不全表回填。
补充物理LIMIT100后再过滤TTL的recent-arrival原始信号发现，received_at
不是commit order，不把此head视为完整性证明。单批最多4轮、发现并集最多
1200个（每轮3×100），领取并集最多500个（旧live200+hint200+history100）。
索引/触发器能力缺失或读取异常必须在日志显示明确fallback，不报健康空队列。
在线仅短锁additive DDL与分开CONCURRENTLY建索引；不在线运行普通建索引。

该候选隔离QA过程保留失败证据：初版catalog能力SQL使用保留字collation作
别名导致降级，真实PG测试识别后改为collation_oid；冷统计测试又发现等值
scope过滤可选旧索引+Sort，未采用临时ANALYZE掩盖。两个hint查询改为完整
索引键tuple successor seek，物理LIMIT100后再精确scope过滤；recent-arrival
同样采用完整(environment,source,received_at DESC)索引顺序及后置scope检查。
即使没有目标scope，后继scope也不能被当作其任务。首次recent原子回滚测试
发现独立调用_discover_hot缺少diagnostics初始化，已在scheduler构造时初始化。
随后六文件目标隔离PG **144 passed / 55.76秒**
（`/tmp/v2-data-qa.mIZgeR`，临时数据库已回收），含两个2万历史coldstats、
arrival coldstats、latecommit、重试/历史份额、due/lease/future/expiry/stop/
prepared/budget、触发器与索引异常降级、queue维护与脱敏诊断。
下一轮补明确retry结果的外层排序（最多100行）后再做相关集成回归，未发布。

10:49在线additive DDL在1秒lock_timeout/10秒statement_timeout内提交，旧
运行代码兼容，未回填历史。首个CONCURRENTLY索引扫描完成后因等待旧事务
超过5秒lock_timeout取消，遗留的是本次新建invalid index（72kB），不是成功。
核验名称/owner/目标表/定义/invalid后只DROP该新索引，交易数据未删除；保留
定义并重建。并发建索引的等待预算改60秒（与表DDL的1秒短锁分开），两个
新索引随后均valid+ready，约80kB/16kB。没有停PG或杀业务事务。
线上只读能力检查三source均READY；S3 first63条query实测0.219ms/67blocks，
S3 retry空页0.035ms/2blocks，内层Limit直接IndexOnlyScan新partialindex；
quant当时可见48条行情重试hint。此时旧执行代码仍adb2b19，不将索引可用
或hint可见等同新调度路径已经部署或已消费。

索引/调度37文件回归 **1394 passed / 523.09秒**
（`/tmp/v2-data-qa.ZnzaTw`，QA数据库已回收）。其进程已收集的是账户lease
改动之前的runner/runtime模块，不把此结果算作后续派单改动的验证。

额外真实派单证据：10:30:17.633 LQTY自然INTENT，18.306 SUBMITTING，
18.319 REJECTED；固定evidence为ACCOUNT_LOCK/ACCOUNT_PROTOCOL_BUSY、
submission_sent=false。原实现先提交SUBMITTING再尝试账户protocol锁，
短暂锁忙被折叠成终态REJECTED/ABORTED，原身份不再重试。此为确定未发送
的资源竞争丢单，不是策略NO_SETUP；没有历史证据证明当时具体锁持有者，
也不能凭单笔概括全部拒单。

修复：具体GuardedOpeningSubmit提供真实PG账户锁context，runner在提交CAS
之前取得。忙时DEFERRED_ACCOUNT_PROTOCOL_BUSY，保持原PREPARED/version/
receipt/TTL，下一次仍复核risk/reference/fence及原始期限。获锁后只能使用
绑定该order/scope的单次callable，退出失效，不使用skip_lock/contextvar。
锁连接使用raw/job-local factory，业务写入仍使用fenced write；不持业务
事务跨网络。POST或解锁不确定保持UNKNOWN并只对账；精确SubmissionNotSent
即使伴随解锁失败也保留确定未发送语义，不能声称全部解锁失败均UNKNOWN。
不复活LQTY或任何历史REJECTED，CLOSE及legacy直接call语义保留。

账户lease首轮PG 20 passed/1 failed，失败是TTL测试先被陈旧reference挡住，
并未证明原decision expiry；修正fixture同时提供新鲜reference/inventory，
要求确实persist ENTRY_DECISION_EXPIRED，未延长期限或放宽断言。
旧busy测试的预期从终态拒绝改为零CAS/event且原snapshot不变；获取锁异常
也必须在CAS前脱敏抛出且不发单。后续七文件PG **173 passed / 38.91秒**
（`/tmp/v2-data-qa.0QMiHS`，QA数据库已回收），包含真实锁忙后同身份成功、
四连接pool、精确到期、绑定callable、commit/fence失败、发送/解锁不确定性、
双故障确定未发送、CLOSE、typed优先派单与脱敏日志。
当前40文件执行相关最终回归尚在运行，未发布该候选；这些测试数量有重叠，
不相加作为独立用例数量，不宣称全仓库或真实成交验收。

11:06最终40文件回归结束：**1463 passed / 526.82秒**
（`/tmp/v2-data-qa.4bnx5k`，QA数据库已回收）。此轮包含最终hint、arrival、
lease及runtime集成源码；ruff和git diff --check通过。该结果是相关回归，
不是全仓库或自然成交证明。独立生产只读EXPLAIN检查原raw路径：S3 head
86行/0.290ms/80blocks、TV空页0.047ms/4blocks、quant有效cursor rotating
100行/1.147ms/106blocks，均Limit→typed_history_seek IndexScan，无Sort/
SeqScan；未证明该路径当前退化，不扩大本次修复。开始受控发布并随后另做
完整固定新到样本验收；所有短TTL及启动阶段漏项保留在分母。

## fe248b0 发布与容量复验

fe248b0已推送，执行发布包`/opt/trade-engine-v2/releases/live-work-fe248b0-20261203`。
gen22 DRAINING后确认未决OPEN为空，停止旧PID/cgroup，再原子切换；新PID3428635、
NRestarts=0。管理CURRENT后同配置gen23 ACTIVE，申请epoch46；途经恢复覆盖检查及
SOURCE_PROCESS_NOT_STOPPED，未绕过检查，约11:08:3x实际46 ACTIVE/blockers=[]。
管理已完成周期连续CLEAR，原QNT/RESOLV持仓和止损未变。市场/看板PID未变，
overview200/436ms。11:16:25自然KMNOUSDT由s3 TREND_DOWN生成causal-trend-v1
INTENT，11:16:36 OPEN FILLED，库内1fill数量7005；签名只读确认short7005、
BUY STOP_MARKET0.02247，closePosition/reduceOnly=true且NEW。不是手工下单。

S3探针11:08:57.933–11:11:57.933，追踪至11:12:39.372；预先定义首次收到年龄
不超5秒的固定403条，全部expiry前attempt。剩余TTL<=30秒44条、30–60秒188条、
>60秒171条；首次无task188条、曾在旧cursor后/head100外57条均按时。首次尝试
观测延迟p50=5.083s/p95=15.156s/max20.189s。**这不是整个到达窗口全量100%**：
口径审计113个年龄>5秒的已观察排除ID，111条为启动前旧输入，2条窗口内新增
首次年龄5.025/5.027秒，无expiry前逐点证据，尽管事后有attempt仍计时点未知。
403内另有5条启动前输入。严格已观察窗口内新增400条=398按时+2时点未知。
下一探针改按固定received_at窗口纳入，不再用5秒年龄排除。

量化旧11:00窗口固定20（10旧stale+10初次未尝试）在11:15终点全部已首次尝试，
但仅9条NO_SETUP、1条UNKNOWN_ZERO_ATR、10条仍stale（2条attempt2、8条attempt1）。
10条在原期限内至少两次实际CH最新完整分钟age<90秒且无lease，canonical尝试
未推进：不能宣称量化验收通过。新11:15窗口一次物理LIMIT600核验528个唯一身份，
11:18:42全部有task但仅108已尝试、420未尝试；独立20子集继续验证真实行情。

容量候选仅quant20/4000ms→40/6000ms、retry_every5→3。原三源串行周期约20秒，
20尝试通常仅12首次/4重试/4历史，首次吞吐几乎等于528/15min新增，无重试余量。
新完整40尝试实测槽位21首次/11重试/8历史（首位历史时20/11/9）；历史优先，
长期重试约26.7%而非1/3。预算可能截断，必须用实际处理数和三源完整轮回验收；
S3短TTL更紧，不以量化改善掩盖S3退化。未改任何策略/风险/freshness/TTL/杠杆。
候选首轮QA20passed/1failed，旧部署契约测试还期待原配置键和值；更新精确配置
契约及份额断言后重新跑，不删除权限、份额、到期或PREPARED立即让出等断言。
随后五文件隔离PG **258 passed / 115.19秒**（`/tmp/v2-data-qa.OuWmcq`，
QA数据库已回收），ruff及diff检查通过。准备同样受控重启并复测两类队列。

容量提交580c313已推送，发布包`/opt/trade-engine-v2/releases/quant-capacity-580c313-20261203`。
gen24 DRAINING、未决OPEN为空、旧cgroup消失后切换；PID3488809/NRestarts0。
管理CURRENT后gen25 ACTIVE，申请epoch47；约11:23恢复47 ACTIVE/blockers=[]，
实际进程白名单确认40/6000ms/retry3，原3仓及原生止损完整。量化实际批次
40条约5.0–5.75秒，未以配置上限代替实测。策略config_digest未变。

11:15全量528身份固定集合保留整个epoch46→47、容量20→40及受控发布等待，
不冒充纯新配置的完整窗口。11:29:58.508（原11:30 expiry前1.492秒）528全部
attempt>0、0lease、160已有重试；20个固定行情子集也在11:29:57全部已首次。
**首次消费恢复不等于所有行情评估成功**：期末359 NO_SETUP（221量能/136结构/
2主动流）、137仍CANDLE_ARCHIVE_STALE、14指标未知（12ATR/2taker）、15受控
发布等待、1已有持仓、1报价漂移、1已attempt但当时无error记录。不能抹去后几类。
新容量前固定77个stale任务全部获得重试；其中44已NO_SETUP、1ATR未知、32仍
stale。20子集最终16 NO_SETUP、1发布等待、3stale；USELESS/SUI曾有同归档分区
fresh观测但尚未再次领取，WLD当时归档仍陈旧。保留残余容量/行情时机边界，
不宣称全部量化恢复、不把expiry后处理计入有效期内评估。

行情证据口径复核：MarketPolicy.context_max_age_ms=90000，与执行min(90000,
policy)一致；观察与ClosedMarketReader同用v2_market_candles_incremental的
SANDBOX/symbol/open_ms分区，closed=max(open_ms)+60000且open_ms<当前分钟。
该表无exchange/source_host列，不能伪称逐行独立host溯源；写端环境校验不等于
历史每条来源证明。最新分钟fresh也不证明1440根完整或全策略通过。

独立S3新容量第一轮探针未保留工具会话，输出不可恢复，明确废弃验收，不推断
结果。结束该自有只读探针后重新固定11:27:21.727–11:30:21.727到达窗口，
不按5秒年龄筛选、启动前输入另列，追踪全部原expiry；结果另补。

另定位批次ENTRY_UNAVAILABLE误报：5条KMNO信号（S3/quant）实际固定错误
STRATEGY_FACTS_EXISTING_POSITION，因11:16已有持仓正常拒绝重复开仓；均无
lease/冻结candidate/decision/receipt。日志白名单遗漏及候选等待分类遗漏使
整批BLOCKED，不是新锁或SQL异常。拟只在账户事实调用边界精确捕获原生
ValueError固定码，转无授权候选等待；其他stage/异常类型/网络权限仍失败。

## 新容量固定观测窗口与已有持仓等待修正

独立S3固定窗口11:27:21.727–11:30:21.727，追踪至11:31:38.787：按窗口
received_at和首次观测纳入393条非END信号，不再以5秒年龄删样本；393条均
在原expiry前观察到canonical attempt，未尝试及准确时点未知均0。初见未
attempt338条、尚无task273条全部及时；初见剩余TTL<=30秒47条、30–60秒198条、
>60秒148条全部及时；50条曾在cursor后/head100外也及时。首次观察→尝试
p50=5.076s/p95=20.174s/max30.301s；received_at→尝试p50=9.969s/p95=21.26s/
max34.237s，最小确认到期余量11.646s。启动前166条另列，不混入393分母。
最后一次到达轮询11:30:18.334，离窗口截止仍有3.393秒：这是固定**已观测**
样本，不是全量到达普查、成交或盈利证明。同期S3共7批700次（非唯一），
4批因ENTRY_UNAVAILABLE标BLOCKED，不能用393结果掩盖诊断缺陷。

11:30:41.059又有自然s3 TREND_DOWN→causal-trend-v1 VVVUSDT意图，
11:30:52.162 OPEN FILLED，2fills合计4.66。11:36签名只读确认VVV short4.66，
BUY STOP_MARKET23.526、closePosition/reduceOnly=true且NEW；原KMNO/QNT/RESOLV
3仓及保护仍在，普通挂单为空。未手工注入信号或强制下单。管理仍47 ACTIVE，
未决OPEN为空；账户flatness读数因既有仓位显示BLOCKED不等于执行route被阻断。

已有持仓修正限于CandidateProducer.prepare的self.account调用：仅
type(exc) is ValueError且固定码STRATEGY_FACTS_EXISTING_POSITION转POSITION_WAIT，
保留DEFERRED和execution_authorized=false，不冻结candidate/decision/receipt/
intent，不改变重试、持仓约束或订单权限；entry_job只认精确无授权wait组合。
typed诊断添加固定脱敏原因，不改全局异常白名单。其它stage、异常子类、网络、
权限以及其它账户错误仍BLOCKED。纯组合268passed/4skipped/7deselected；
随后根进程六文件隔离PG回归 **346 passed / 106.91秒**，包括7个新增真实PG
场景及原candidate/entry/wait/prepared/runtime测试（`/tmp/v2-data-qa.ipTwxn`，
QA数据库已回收）。精确账户拒绝不落候选/许可/订单、同批其它标的新PREPARED
及已有PREPARED仍被派单器选取；假venue ACK仅是选择器验收，不称真实成交。
权限/网络/子类及错误阶段均保留BLOCKED。Ruff、diff检查及独立审查通过。

quant残余两条的独立归因：USELESS due11:26:06，同expiry stale队列排位
106→38→16；SUI第一次排63→27后确获retry，第二次陈旧后排96→74。二者均
无lease/completed且在原期限内eligible，排位前进而非新UUID跨越，未发现新
排序饥饿bug。11:24–11:30的13批间距约24.7s，40满批保留retry11个，约
26.7 retry/min；跨配置样本新增527次attempt=339首次+188重复。USELESS尾部
需约35–40秒额外队列时间但已到原expiry，不能延长TTL补作验收。此窗口含
旧容量和发布等待，不据此断言纯新容量稳态足够或不足；数据供给与重试时机
仍需分别观察，不再为这两条做未经证据支持的排序改动。

当前11:30量化窗口独立一次快照11:37:25.667：物理LIMIT600覆盖528个身份，
全部建task，377首次/151未尝试、130至少retry，共563次attempt；108stale，
其中101已due无lease、最老等待194.1秒；4ZERO_ATR/2taker缺失另计，原expiry
尚余454.3秒。较上一跨发布窗口约+7m35时189首次进展更快，但不是同条件
吞吐翻倍证明，也不是完整周期验收。随后本次诊断发布会再次跨越该窗口。

## 2071208 最终诊断修正发布

代码2071208已推送feature/v2-architecture；发布包
`/opt/trade-engine-v2/releases/position-wait-2071208-20261203`。
同config_digest的generation25→26 DRAINING，确认无未决OPEN后停止旧控制器，
核验MainPID=0且原cgroup消失，再原子切换。新PID3559091/NRestarts0；管理
CURRENT后generation27 ACTIVE，走正常ExecutionRoutes申请epoch48。
经过RECOVERING_SOURCE/RESUME_COVERAGE_UNAVAILABLE/SOURCE_PROCESS_NOT_STOPPED
交接状态后，约11:39实际48 ACTIVE/blockers=[]。未绕过这些检查；新epoch
已完成的连续两轮管理CLEAR，recovery/protection/exits均CLEAR。

签名只读复核4仓及4个原生止损未变、普通挂单为空。没有强制平仓、补交易、
清历史、复活过期任务或切换LIVE。市场PID365182/看板PID2685709未变，PG/
Redis/CH/nginx保持运行。看板本机上游overview HTTP200/362ms且无error；
公网未认证请求HTTP401，属于保留认证边界，不能声称外部未登录也200。
实际进程白名单仍quant40/6000ms/retry3、S3 100/25000ms、TV16/4000ms、idle100。

重启后实际批次S3 COMPLETED/100条/14.865s，quant40条/5.519–5.809s；三源
hint路径READY、arrival路径BOUNDED_ARRIVAL_HEAD。量化仍有CANDLE_ARCHIVE_STALE/
ZERO_ATR，保持显式诊断而非涂成全绿；未让一个标的陈旧导致停止整个消费。
本机有界EXPLAIN：S3 first63条0.250ms/90blocks、retry空页0.032ms/2blocks，
内层Limit→目标partial IndexOnlyScan，外层Sort仅物理小页，不是历史全表排序。
随后自然S3批次100条/14.811s出现1次POSITION_WAIT/
STRATEGY_FACTS_EXISTING_POSITION，failure_counts=[]且整批COMPLETED，线上
已观察到精确的新分类及其它信号继续处理。同期量化仍有真实陈旧异常，未一并
隐藏。自然成交证据为本次修复迭代内的KMNO/VVV两单，不是最终诊断重启后
强制制造的新成交，也不代表策略盈利已验证。

## 下午负载反证与第二轮修复（2026-12-03）

用户再次报告信号异常，重新固定观察窗口而非沿用上午验收结论：

- 16:16:06–16:19:06 收到568条非END信号，473条证实在原有效期内首次领取，
  90条到16:20:47已过期且仍attempts=0，另5条首次观察太晚、及时性未知。
  漏项已有task且无lease，包含39条TREND_DOWN、6条TREND_UP、1条VIOLENT_BEARISH。
  同窗含END实际645条，约215/min；每批100、平均间隔25.88s、历史份额20%，
  净首试容量不足。同expiry的UUID尾部偏置加重饥饿，不能把漏项算作策略拒绝。
- 市场595.6秒窗口2992个CURRENT结果，约301合约/min；528目录即便理想90秒
  周转也需要352/min，且分钟边界更严格。16:22:58仅256/528 heads小于90秒。
  无请求配额拒绝；瓶颈是有限公共GET并发、批次和间隔，不是磁盘已满。
- 12:49–14:02的8个typed意图，6个原decision在派单前过期，1个pre-submit拒绝、
  1个真实成交。日志证实ACCOUNT_PROTOCOL_BUSY后先执行完整quant批次才重试，
  新鲜quote在等待中失效。保留PREPARED本身并未解决重试时机。
- 看板仍硬编码s6/s8，漏掉当前causal-trend-v1真实成交，且把已评估但没有终态
  receipt的NO_SETUP显示“等待处理”。旧全天漏斗3s超时。
- nginx保留14份日志中，TradingView入口最后POST为11/28 19:45:05 UTC+8/200；
  11/29–12/03未见POST，也无该入口4xx/5xx。只能证明未到此入口，不能断言外部
  警报未触发。已请求用户检查警报有效期/投递状态，未伪造webhook验收。

修复范围：S3显式200条上限/原25秒预算、历史恢复间隔10（默认仍5，其他来源不变）；
PREPARED只有明确pre-CAS账户锁忙才在单次共享4000ms软预算内每100ms重试，
同一order_id、原TTL、原fence/risk/CAS全部重验，UNKNOWN/异常绝不重发；
market公共GET并发4→8、batch16→32、background4→8、interval500→100ms，
不改90秒freshness、30秒retry及host/management配额；加入分阶段耗时诊断。
CPU特征计算微优化因有限交替基准未证明稳定收益已撤回，不改变frame计算。
看板注册策略精确投影、窄SELECT权限，尝试/回执/候选/订单/成交分开显示；
漏斗限每来源当日最近200条并明确非全天总量。线上只读新漏斗59ms，三源计划
无SeqScan。当前注册策略统计与旧策略账的切换不表示账户突然产生盈亏。

独立审查覆盖busy重试安全边界、market并发/配额及历史恢复语义。首轮相关QA
359 passed/44.34s；后续联合回归与发布后固定cohort另记，不能把这轮单测或
吞吐估算当作线上完整恢复证明。大批9/10只是名义份额，持久化prefer_history
可能增加首槽历史处理；实际恢复进度必须观测。全程仅SANDBOX，不改策略门槛、
不续期信号、不清历史、不强制订单、不手动调用持锁coverage审计。

联合回归：537 passed/167.62s（隔离PG，包含typed task、真实协议锁、原TTL、
UNKNOWN不重发、8线程quota、看板限制角色与注册策略/跨账户测试），诊断目录
`/tmp/v2-data-qa.tHq31w`，临时数据库已正常回收。新增200attempt大批测试首次
误断言混合历史页必有20个旧任务，实际192fresh/8old；5秒刷新会切换物理页，
这是有界窗口而非全局配额。改为500个eligible old覆盖物理页、确定性0.1s
消费时钟验证200条/25秒契约，不修改生产调度来满足错误测试预期。
Ruff、JS语法检查及diff check通过。上线前签名只读4仓/4个条件保护单、普通
挂单空；精确当前策略未决OPEN为空。root签名检查首次因sudo进程peer身份不符
安全失败，随后用ubuntu进程及受保护systemd凭据正常读取，无任何交易请求。
补充大批/有界刷新回归57 passed/105.85s，`/tmp/v2-data-qa.nOf11w`，数据库已回收。

### c9fc147 首次下午发布与线上观测

提交已推feature/v2-architecture，发布包signal-capacity-c9fc147-20261203。
新增看板只读视图/窄列权限事务成功；market policy3→4 CAS只合并32/8/100，
shared2400/market900与admission120/marketreserve450均未改。市场PID481302、
看板PID481303均NRestarts0。控制器同配置gen27→28 DRAINING，确认未决OPEN空、
旧PID/cgroup消失后切换，新PID484792；CURRENT后gen29 ACTIVE，正常路由请求
epoch49，经过恢复检查后实际ACTIVE/blockers=[]。四个原仓/保护订单身份数量
与发布前一致。PG/cache/CH/nginx未重启。只读inventory的EXISTING_POSITION/
CONDITIONAL_ORDERS是恢复检查提示，不表示控制器实际路由处于BLOCKED。

新版overview本机HTTP200/131–145ms，REGISTERED_DEPLOYMENT/causal-trend-v1；
signal-funnel HTTP200/76ms且BOUNDED_SAMPLE。误访问/api/funnel返回HTTP错误，
改为实际/api/signal-funnel后正常，非服务503。
市场固定16:47:07–16:50:07跨控制器交接窗：36批1152 CURRENT结果，383.96/min，
比旧窗口约301/min提升27%，无RETRY/配额blocked/重启。19个528目录快照新鲜数
192–528、中位352；不能声称全目录持续90秒新鲜。collection中位2907ms、
publication1568.5ms，8并发未带来线性翻倍，串行阶段仍占时间。

新增观测漏项：实际S3批量已可超过100，旧日志processed仍截100且丢弃>100
metric；已补source=s3上限200、其它仍100，详细wait/failure仍保留有界截断标记。
此补丁只改诊断计数，不改执行。首次纯测旧断言s3/101无效不再适用，改为
s3/201无效并保留quant、TV/101无效，251 passed/4 PG skipped/3 PG deselected。
PG安全路径已在前述537项覆盖，此纯测不重复冒充PG验收。

### 第二个峰值窗口推翻了“容量已足够”的判断

诊断提交3f60275已发布，controller PID527875、epoch50、generation31；配置摘要
与c9fc147一致，market/dashboard仍c9fc147。16:49:43.686–16:52:43.686固定到达
cohort 669条（223/min）全部在原期限内首次尝试，P95 24.77秒、最大36.72秒。
这只是一个窗口通过，并非持续吞吐承诺。

17:02–17:05峰值全量979条（326.33/min）：589及时、91确定迟到、271到期后仍
attempts=0、28及时性未知。方向性593条中361及时/51迟到/167未尝试/14未知。
同窗六批949次处理、约149.75秒，consume占82.1%、claim占10.8%；整轮还含
quant/TV/子进程初始化，推算约269/min，小于真实到达率。ETH样本入库后还有80秒
仍未获首次尝试，不能全部归因于晚入库。加大batch上限不能消除已耗满25秒的瓶颈。

17:00–17:15完整quant窗口528身份：492在期限内尝试、36从未尝试；442正常
NO_SETUP、12未知行情事实、1参考价偏离、37仍STALE。455/528有通过归档读取的
证据，73未证明；固定20个早期STALE虽最终恢复，其中JUP仍错过一次40–80秒
新鲜窗口。该完整窗口验收不通过。已有运行记录不含每次attempt历史，不能倒推
全体重试占比；新增白名单计数用于后续实测，不重写历史诊断。

### 认证行情缓存：优化重复读取，不放宽事实/交易边界

真实1440分钟读取约73–88ms，其中CH查询约42–44ms、完整解析校验约35ms；
单次候选构造另约36ms。小粒度独立CH QA仅证明短范围读取裁剪，对1440全窗口
没有稳定改善，已删除精确核验的临时QA库，不对线上表OPTIMIZE或建热镜像。

复用已有Redis原始K线窗口，但缓存自带digest不作为归档证明：新增PG辅助证书
表，以完整CH1440根逐字段bootstrap认证；后续仅由已认证旧窗口和本批已确认
归档的新分钟延续。未认证的旧Redis不能自行成为证明。证书与CURRENT head
精确时间/frame绑定并单调CAS；消费者双PG读取、原子HMGET、全窗口顺序/OHLCV/
时效验证后才使用，任何缺失/不匹配/故障退原CH一次。exact风险读取始终CH。

默认关闭、仅SANDBOX显式组合。Redis零自动重试，读超时200ms；PG辅助读写
statement200ms/lock100ms，辅助写在savepoint内失败不能撤销主head；每job/cycle
故障熔断，防止每条信号反复等待失效端口。原TTL/策略门槛/账户风控/提交幂等/
现有仓位保护不变。核验中已发现并修正Redis生产bytes与字符串测试不一致问题。

初轮证书相关纯测500 passed/8 PG skipped。首轮PG150 passed/6 failed为新增
测试错误调用put_many(list)，随后11 passed/2 failed为测试epoch起点导致历史
窗口下界负数；修测试使用真实dict端口和两日后时间，不修改生产校验迎合测试。
最终联合PG、实际bootstrap命中率与新的固定负载窗口结果待下节追加。

用户随后确认TradingView警报已过期，解释了11/28后入口无新POST；这不再是
未定位的后端丢信号问题。内部扫描必须能独立运行，不能等待TV续期才验收。

认证读写/collector/typed队列/部署保护联合隔离PG最终 **615 passed / 133.43秒**
（`/tmp/v2-data-qa.r28GFc`，数据库已回收）。前轮699 passed/1 failed仅测试
假定QA连接默认GUC为30s/5s，实际默认0/0且已正确恢复；现参数化两种原值。
真实pg_sleep超过200ms后证书savepoint回滚、主head继续提交已验证。

补证任务独立于交易循环：每次最多16标的/3秒软预算、整个服务12秒硬上限，
每次结束15秒后再次运行，CPU50%/Nice10/内存256MiB，不加载交易配置或凭据，
只访问本机PG/Redis/只读CH。PG仅一行辅助进度，以revision+previous双CAS
记录最后已尝试symbol；失败标的也推进、未尝试不跳过、真空页才环绕，避免
永久坏标的占住首批。原CH长读后仅允许200/100ms有界游标清理，不补写超时
证书、不续期信号。全目录证书补齐与故障后重新补齐都须实际观察。

补证/游标/部署专项隔离PG **127 passed / 10.15秒**
（`/tmp/v2-data-qa.n4sC6C`，数据库已回收）；bootstrap专属socket上限最后收紧为
5秒、零自动重试，给12秒硬期限内的游标清理留余量，原严格读取server5秒不变。
独立审查通过；全局PG不可达/进程初始化失败仍只保证不伪造证据，不保证推进。

### c5f9d8a 发布、补证与恢复交接

提交已推送 feature/v2-architecture；发布目录
`/opt/trade-engine-v2/releases/certified-market-c5f9d8a-20261203`。
新增两个辅助表迁移以单事务成功应用。market PID789969、controller PID800637，
均核验实际 cwd 和进程内显式开关；dashboard/PG/Redis/CH/nginx 未重启。
同策略 config_digest 不变，generation31→32 DRAINING，精确未决 OPEN 查询为空，
旧 controller PID/cgroup 确认退出后切换。管理检查 CURRENT 后发布 generation33
ACTIVE，经 account-admin 原生请求流程提交 epoch51，实际路由 ACTIVE/blockers=[]。
没有直接改写路由，没有绕过恢复检查或强制开仓。

重启期间 DRAINING 的 OPEN fence 被现有外层统一记成 typed-entry-job FAILED，
其 metrics 仅维护阶段（quant另有scan）；异常发生在凭据/CH/cache构造之前。
这是恢复交接状态的诊断表达缺口，不是已证明的认证缓存故障。管理日志在交接
附近短暂 protection/exits BLOCKED，随后连续 CLEAR；不能只看进程 active 判断
交易恢复。QNT/VVV 后续由原有管理逻辑 PLAN_R_TRAIL 自然退出，OPEN/CLOSE 均
FILLED且数量相抵、episode SETTLED；RESOLV/USUAL仍 ACTIVE，STOP_MARKET NEW，
保护 WAITING_TRIGGER，未人工平仓或改保护参数。

初次独立补证完成时 uncertified CURRENT heads=0。手工 bootstrap 与第一次
oneshot 重叠期间出现一次预期进度 CAS 冲突，随后重读继续，不回写旧游标。
定时器启用后真实每约16–17秒运行；空选集轮次0归档读取、进度继续环绕，当前
528个 CURRENT head 均匹配 observed/frame 证书。客户端构造可能仍查询CH元数据，
因此这里不把“零归档读取”误称为“零CH请求”。

部署后只读逐字段比较3个真实缓存窗口，与严格归档 bars_json 全等；认证读取
56.14/57.00/62.72ms，对照124.72/94.66/102.99ms。这是有限基准，不是全链路
吞吐证明。首批S3已有118命中/0回退，但整体仍需观察固定完整到达cohort，
quant需观察完整15分钟528标的窗口，不能用若干成功样本替代验收。

### 认证命中之后的高峰反例与第二轮修复

c5f9d8a 在18:11–18:14固定完整S3到达窗口收到1030条（343.33/min），
观察到全体原期限之后：613及时首试、85确定迟到、290过期未试、42时点未知。
其中方向性688条为398/59/204/27。未及时或未知417条中356条UUID位于a–f，
ARKM/ETH有入库后尚余83秒、最终仍attempts=0的反例，不能全部归因于晚入库。
该窗批诊断869次处理、664 first_live/205 first_expired/0 retry，认证569命中/
0回退；批结束时刻口径不等于逐claim精确切窗，不能拿869代替cohort分母1030。

18:17–18:20独立窗口470/470及时首试，P95延迟观测上界18.01秒。但输入仅
156.67/min，比前窗少54%；低负载通过不推翻高峰失败。最终748次attempt含278
重试，不能声称没有重试。两轮均完整有界分页、原TTL、不丢弃未知样本。

发现确定的排序错误：claim page内的live/head成员会随时间过期，但首试优先
CASE未复核当前原始期限，且排在最终freshness排序之前；因此过期低UUID可
压住仅由indexed-first提供的有效高UUID。修复只在正常live turn先核验原TTL，
显式history/decision与行情重试保留原份额，不扩大扫描页、不跳过lease或幂等。

重复目录读取也有可量化开销：每候选传输/解析约360KB的完整528合约目录。
新增短job显式启用的行内容验证复用：每次PG新statement计算实际JSONB的SHA256，
与已完整canonical/摘要验证的不可变字符串同时匹配才省掉重复传输；不是仅信任
存储的digest或更新时间。当前行缺失/变化/过期/DB失败不能复用，调用方得到
独立副本，最多保留8MiB，未改变目录和下单安全检查。12次真实只读对照完全一致，
本轮中位旧33.51ms/新18.31ms，不把此有限基准当作最终吞吐。

数值校验仅提升固定Decimal上界常量、复用同一次as_tuple结果，原精度/范围/
异常顺序不变。81组固定边界测试及独立1120组precision/rounding/Emin/Emax/trap
对照的数值、异常、Context flags均等价。补充7项白名单job阶段统计定位状态读/
目录/行情/候选/账户读取，失败也计耗时，不记账号或敏感payload，不控制交易。
补证脚本改为第一次实际archive.read才构造CHclient，空页不再连CH查询元数据。

新排序/目录/producer/claim diagnostics隔离PG：140 passed/59.26秒
（`/tmp/v2-data-qa.146zVN`）；热页刷新、历史恢复、策略runtime/reader/builder、
数值与补证联合隔离PG：810 passed/164.36秒（`/tmp/v2-data-qa.112s12`），
两库均已回收。初次只读SQL探针发现current_catalog是PG关键字，已改CTE别名并
由真实PG回归覆盖；不能用先前纯stub通过代替SQL验收。下一次发布后仍须真实
峰值cohort和完整quant窗口复核，不宣称本轮已彻底消除容量不足。

### 完整 quant 窗口及 a92da6c 第二次发布

c5f9d8a 的18:15–18:30完整窗口固定528个目录标的和528条信号，48次只读采样，
无分页溢出/读失败/运行版本变化。528条均在原TTL内首试，但最后首试到18:27:40，
延迟观测上界中位372.862秒、P95 713.130秒、最大753.331秒。仅421/528条在TTL
内观察到数据层通过；107条未证明通过，其中49条只尝试1次、38条2次。最后
129条任务仍为stale（其中22条此前通过过）；没有receipt/冻结候选，不能把
“首试覆盖100%”写成“全流程通过”。同时所有528证书始终匹配，但90秒内新鲜
头仅137–380个，且部分已刷新的标的重试仍等数分钟，剩余供给和调度问题明确存在。

a92da6c 已提交、推送 feature/v2-architecture，发布目录
`/opt/trade-engine-v2/releases/current-first-a92da6c-20261203`。
原策略generation33→34 DRAINING，未决OPEN为空、旧controller进程及cgroup退出
确认后切换market/controller软链接。新market PID934664/controller PID934669，
实际cwd一致、NRestarts=0。管理CURRENT后generation35 ACTIVE，通过原生
account-admin请求epoch52；实际路由已ACTIVE、blockers=[]。原策略config_digest、
风险参数、原TTL、market policy、批次预算均未调整，没有新schema迁移。

签名只读库存证据：RESOLV -3367、USUAL -6356、SHELL -2381，均有交易所
条件止损单，普通挂单为空。SHELL是上一版18:30:15生成、18:30:31完成的自然
OPEN FILLED，不是新版强制开仓；18:30:42 CATI在发送前SETTINGS检查失败、
REJECTED/ABORTED、submission_sent=false，不能将其记为实际成交。管理交接
期间短暂SOURCE_PROCESS_NOT_STOPPED按原流程等待完成，未直接修改实际路由。
恢复后同绑定管理连续CLEAR，持仓退出/保护未被信号吞吐验收替代。

接下来独立固定新版S3到达窗口和18:45–19:00完整quant窗口；不混用上一版、
低负载或仅进程存活来宣称高峰消化能力已达标。

新版S3 18:39–18:42完整到达854条（284.67/min），跟踪原TTL至18:44：852条
有及时处理证据（694数据阶段通过、158 EVENT_END按规则IGNORED且receipt早于
TTL），另2条10秒采样无法确认首试在TTL哪一侧，保留UNKNOWN；确定迟到0、
最终未尝试0。全程无stale、无分页截断/读失败/进程或路由变更。延迟观测上界
P50 13.562秒、P95 23.806秒、最大34.090秒。观察脚本最初时钟在任务查询前，
因此对边界样本使用持久receipt复核，不能确认的2条不算通过；后续quant时钟
改为任务SQL之后。此前失败窗口343.33/min，高于本窗，不能称同负载峰值100%。

只读实测30次PG SELECT1独立事务：原物理连接每次重建中位5.149ms、总345.877ms；
现有job-local factory每次新事务但复用socket中位0.943ms、总33.228ms。此为有限
微基准，不是端到端吞吐承诺。行情50批报告quant.mode均OFF且elapsed=0，publication
中位2107.5ms，因此本次publication耗时确非研究任务占用。计划仅为独立行情周期
复用既有连接机制，仍保留每事务配置/commit/DISCARD及原daemon锁独立连接，
完成测试和当前完整窗口后再单独发布，不能污染本轮quant验收。

连接复用实现采用显式 `V2_MARKET_PG_CYCLE_REUSE=true`，默认关闭；每个行情
cycle新建最多8连接的既有JobConnectionFactory，cycle结束全部关闭，下一cycle
重新建立。不合并原事务，不缓存查询结果/风险许可；daemon独占锁仍使用原始
独立连接。延迟进入旧cycle的lease、cycle外worker、fork、嵌套cycle均拒绝；
worker未成功join或socket清理失败禁止下一cycle并交由systemd回收进程。
218项隔离QA通过（25.71秒，`/tmp/v2-data-qa.BxjWTi`），覆盖8个真实PG并发后端、
独立事务/会话重置、cycle结束后后端消失、下一cycle新PID、原独占锁不释放、
HostBudget原子限额及管理额度保留。临时数据库已清理。QA在18:48:41–18:49:08
默认优先级运行，与只读quant观察重叠，必须保留这一负载混杂因素。

18:45–19:00固定528条quant完整窗口及20秒尾部结束：528/528原TTL内首试，
仅418/528（79.17%）证明数据阶段及时通过，110条未证明通过；与上一窗口421/528
相比没有可见改善，不宣称已根治。最终stale124条包含14条曾通过后又stale，
ever-stale266、stale→通过152；首试观测延迟上界中位411.057秒、P95 791.289秒、
最大811.720秒。110条未通过中72条仅试1次，窗口结束时最早待重试已拖295.79秒。
48次采样无截断/读失败/进程路由变化，证书始终528；新鲜头覆盖160–408个。
观察原始证据临时保留于`/tmp/v2-market-acceptance.p0Lp5c/quant_1845_final.json`、
`quant_1845_observations.jsonl`、`quant_1845_all_ids.json`；19:01:28补取终态单独
标记为窗后读数，不能当作TTL内证据。后续观察器直接保存逐ID证据，避免仅汇总
无法定位个别UNKNOWN的缺陷。

用户已确认TradingView订阅到期；11月28日后无新webhook与此一致。不伪造TV
输入，也不要求TV恢复才允许内部s3/quant运行。该外部输入缺失不是内部延迟的
免责理由。

0835928已19:00:42左右仅发布行情进程：
`/opt/trade-engine-v2/releases/cycle-pg-0835928-20261203`，market PID1041760，
实际cwd和进程环境`V2_MARKET_PG_CYCLE_REUSE=true`已核验。controller仍934669，
strategy generation35、route epoch52 ACTIVE、config_digest和40条quant配额均
不变。未重启数据库、执行或持仓管理。部署前自然s3 TREND_DOWN SPK信号
20b33471-426a-5d4a-be7e-636859bb649a在18:46:03收到，18:46:07创建intent，
18:46:20 OPEN FILLED；因此这是a92版本的真实新开仓，不是083的验收证据。
19:00:56签名GET确认RESOLV/SHELL/SPK/USUAL四持仓和各自原生条件止损，
普通挂单为空；只读库存报告的EXISTING_POSITION_REQUIRES_RECOVERY词汇不能
被误当作当前执行路由堵塞。

19:03:57三分钟行情吞吐373.33更新/min、publication中位1464ms，部署前对应
320/min和2082ms；这是早期观察，并非受控负载或最终容量验收。正在固定19:04
S3和19:15完整quant新窗口。19:01另发现后台派生结算查询接近30秒、重复执行，
其资源争抢与信号调度需独立验证；不能只增加消费者配额掩盖共享数据库负担。

19:04–19:07固定S3到达997条（332.3/min），跟踪原TTL至19:09：997条均证明及时
首试，无确定迟到/未试/首试UNKNOWN；621条数据阶段通过、375条EVENT_END及时
IGNORED，另1条STRATEGY_FACTS_COLLECTION_STALE（账户事实，非行情归档）。
无CANDLE_ARCHIVE_STALE、分页截断、读失败、进程或路由变化。首试观测上界
P50 14.403秒、P95 30.074秒、最大44.651秒。END占37.6%，仍不能把其与旧窗口
343.33/min直接视为相同有效计算负载。观察器stdout全量JSON遭工具截断，缺失
字段不得补造；后续观察器增加独立QA工件输出，仅摘要进入工具输出。

待下一次controller灰度的重试排序功能显式默认关闭：
`V2_TYPED_QUANT_MARKET_RETRY_RANK=true`只作用于quant SANDBOX。原物理LIMIT100
最早到期重试页保持不变，对该页各UUID查原信号PK和对应行情头PK，仅将有效
非未来CURRENT头按新旧排序，同头保持原次序；不删除成员，不赋予行情新鲜或
交易许可。原TTL、due/lease/completion/账户范围及最终严格行情校验不变，原
40条批次21首试/11重试/8历史份额不变。新排序查询失败、缺表/列、锁超时或
100ms语句超时均回滚独立savepoint、保留完整旧顺序和外层事务，不阻断主流程。
新32项隔离PG测试通过（12.32秒，`/tmp/v2-data-qa.BEmeMG`，临时DB已删除）；
10000行基准实际EXPLAIN ANALYZE证明两表均PK Index Scan，每次≤100 probes、
每probe≤1行。真实scheduler保留份额且按重试提示领取高UUID新行情任务。
此前广覆盖349项通过，10项新fixture因企图UPDATE不可变信号失败；已改为直接
INSERT最终信号，未禁用trigger，修正后上述32项全过，不把首次失败算通过。
ruff/format/compileall/diff检查通过。此时尚未部署，不污染19:15 pool-only窗口。

额外运行观察（未扩大本次清理权限）：19:16各核心进程运行、certifier最近退出
success；diagnostic-retention每小时仍有5秒左右QueryCanceled失败，已完成批次
保留。根盘当时约67GiB可用。本次没有删库/清交易历史，也没有将旧一次性维护
服务failed状态当作当前开仓堵塞。该定时清理失败需要独立按保留规则排查。

派生复盘慢查询根因与修复（代码已测，待controller发布）：
`DirectionalSettlementStage._pending_outcomes`原本在最外层LIMIT之前，对各候选
按JSON scope查`v2_business_state`，线上只读EXPLAIN显示约71.6万行Seq Scan
（估计cost124283）；19:01/19:02不同backend重复同SQL，已运行28秒/14秒。
不能将这些时长直接归因于数据库锁；一次wait为IO，另一次正在CPU执行。

修复仅派生OUTCOME：原intent UUID PK真实seek每页100条，最多一次空尾回绕，
页内再查scope/episode/lifecycle；StateKey精确生成state_id，按state/history/
settlement等主键验证原全部证据。不改FINANCIAL选择及原账户全局结算核验。
未完成页不表示全库CLEAR，空/已完成/其他账户前缀也能推进；查询失败和事务
退出失败不推进；重启从头重放。typed worker保留一个未尝试候选，只有子进程
stop_confirmed后的显式on_attempt才确认，工厂创建失败不会越过该候选。
派生读取2秒statement/100ms lock timeout；失败保留精确诊断但继续财务阶段。
诊断字段在原消费validator中显式只允许DERIVED_OUTCOME_UNAVAILABLE，其他
额外字段/错误值仍拒绝，不因接口形状不兼容而重新耦合开仓阻塞。

独立审查在发布前抓出并修复三项：text输出别名ORDER BY导致PK排序失效、
dispatch前推进游标、以及新增diagnostic不符合严格四字段消费契约。
239项隔离联合QA全部通过（117.83秒，nice19/ionice idle，
`/tmp/v2-data-qa.3uh9UK`，临时DB已关闭清理），包含2万历史行实际EXPLAIN
ANALYZE检查物理PK页无Sort/SeqScan、205条foreign前缀跨页、坏证据原回归、
工厂失败held候选、真实pipeline `_stage_clear`/`entry_clearance`消费验证。
生产只跑只读EXPLAIN，没有对原慢SQL执行ANALYZE。19:21新代码3页只读实测
36.702/45.276/43.438ms、各页0待补候选且检查游标推进；这不是全库复盘完成
或新策略盈利证明。没有调用record/settle、交易API或数据库写入。

补齐派生降级的可观测性：通过原结果validator后，精确diagnostic映射既有
SETTLEMENT_ANALYSIS_DEGRADED，允许无episode（查询失败时不能伪造交易ID），
财务CLEAR保持独立；真正干净恢复才能清除该发现。33项health/projection隔离
回归通过（14.69秒，`/tmp/v2-data-qa.A1jy3Y`，DB已清理），覆盖去重/重启保留、
恢复、未结算财务不可被错误标成CLEAR。此补丁未放宽原结算授权。

19:15–19:30行情连接复用单独验收（原controller未变）：固定528条quant，48次
采样及20秒尾部，无读失败、截断或版本/路由变化。528条全部在原TTL内首试，
493条（93.37%）数据阶段及时通过，35条未证明通过；相比前窗418条增加75条，
仍不能宣称全部问题解决。最终stale47条含12条曾通过，ever-stale207、恢复167；
首试观测上界中位392.485秒/P95 752.967秒/最大812.796秒。未通过35条中9条
仅试1次、10条2次、16条3次，最老到期重试拖177.694秒。新鲜头覆盖192–473，
中位352；证书始终528。19:18附近隔离QA负载与本窗重叠，保留这一混杂因素。
全528逐ID工件直接写入0600文件（不再依赖可能截断的工具stdout）：
`/tmp/v2-market-acceptance.p0Lp5c/quant_1796296500000_1796297400000_1796297420206633584.json`，
SHA256 `559fd7e72dde8bc46f44eb01216c0020c5ef93f703694a97b92bf5094e5e1769`。

3252a20已提交并推送v2，19:31:08仅发布controller：
`/opt/trade-engine-v2/releases/bounded-outcomes-3252a20-20261203`，PID1121656。
35→36 DRAINING后未决OPEN为空，旧进程/cgroup退出确认，再切软链启动；同绑定
管理CURRENT后发布37 ACTIVE，原生路由请求52→53。19:32:50实际53 ACTIVE、
blockers=[]、未决OPEN为空。交接期间曾有RECOVERING_SOURCE、
RESUME_COVERAGE_UNAVAILABLE、SOURCE_PROCESS_NOT_STOPPED及旧epoch entry
失败，恢复后需继续核验，不能删去这些瞬态证据。market PID1041760未重启，
数据库/Redis/ClickHouse/看板均未重启；策略config_digest、原TTL与风险参数不变。
新进程cwd与`V2_TYPED_QUANT_MARKET_RETRY_RANK=true`已核验；quant仍40条/6000ms。
发布前签名只读确认RESOLV/SHELL/SPK/USUAL四仓均有交易所条件止损、普通挂单
为空，没有手工下单、平仓或合成信号。本版本尚待独立完整quant与S3固定窗验收。

定时清理另查到确定的部署缺项（此处仅记录诊断，尚未执行DDL/删除）：线上
`v2_s3_frames`约1308万行，缺少仓库20261126迁移要求的(state_id,state_version)
索引。PG日志19:20:55确认5秒QueryCanceled发生在首个候选SELECT、尚未删除；
只读EXPLAIN出现frames全表扫描，最后成功run706停在11月20日。既有线上
CONCURRENTLY脚本与当前schema兼容；应在完整信号验收窗之后单独实施，不能
在窗中建大索引混淆性能结果。新索引估计0.6–1.2GB，构建需多轮扫描和额外
临时/WAL余量；其成功也不等于清理恢复，仍需验证计划和定时job。原保护引用、
最低保留期、批次与超时不得放宽。

发布后独立只读检查：19:32:50 ACTIVE之后5个quant batch均HEAD_ORDERED，40条
耗时3.93–4.44秒，无rank fallback；TV/S3未启用该排序。19:34:19–19:34:49
60次有界pg_stat_activity采样捕获新OUTCOME查询1次11ms，未捕获旧无界SQL，
这不是其绝对不存在的证明。ACTIVE后未见FAILED/STOPPED job或新batch failure；
19:35:46 PID不变/NRestarts0、route53 ACTIVE、健康检查点新鲜且findings空。
看板GET200仍正确显示PARTIAL/TYPED_ROUTE_AND_QUEUE_NOT_VERIFIED，不把未核验
队列标成健康。重启后的签名库存再次确认四仓原生条件止损均在。

3252a20首轮S3 19:34–19:37到达872条（290.7/min），至19:39按原TTL跟踪：
872全部及时首试，543数据阶段通过、329 EVENT_END及时IGNORED，迟到/未试/
首试UNKNOWN均0，CANDLE_ARCHIVE_STALE为0，无cap/readfail/PID或epoch变化。
首试观测上界P50 10.245秒/P95 21.256秒/最大33.704秒；46条后续EXPIRED不能
抹去此前及时处理证据。本窗低于前332.3/min，不宣称更高峰值承载证明。
全872工件：`/tmp/v2-market-acceptance.p0Lp5c/s3_1796297640000_1796297820000_1796297940169920338.json`，
SHA256 `1fec8fcdd39e57c0ffdddd6aa3f627f444e25251475231ce3917941087f7ebef`。

并行负载S3 19:47–19:50（quant突发同时运行），至19:52：953条（317.7/min），
原轮询口径936条原TTL内首试，806数据通过+130 END及时IGNORED，17条首试时点
UNKNOWN；0未试、0CANDLE_ARCHIVE_STALE、0读错/截断/版本变化。首试观测上界
P50 13.290秒/P95 26.264秒/最大32.382秒，133条到达时剩余TTL不足30秒。
原完整工件保留不改：
`/tmp/v2-market-acceptance.p0Lp5c/s3_1796298420000_1796298600000_1796298720196453608.json`，
SHA256 `3a6fc2b1fa901171a248442bd25155675c51c10385e15607874c0bc0b7712348`。

边界17条单独补证，不能默改原轮询口径：第一次轮询为19:47:30.040，比原TTL
晚40ms；但17条均attempts=1、持久TYPED_WAIT_NO_SETUP_*、无receipt，持久
next_attempt_at已比各自expiry早896–4807ms。实际部署和repo scheduling.py
SHA256同为`22f9fc9dbee0c72c3504ef44f8f8af6cc249c9cfe6874b308a99afc1a50bba91`，
代码在同一原子ACK UPDATE写入该结果及`next_attempt_at=clock_timestamp()+delay`，
interval严格校验1..3600，typed入口不覆盖默认5秒，NO_SETUP路径delay非负。
因此按数据库时间戳，这17条数据判断/ACK发生在due之前，也早于原TTL，无须
倒减假定延迟或利用窗后重算。补证后953/953及时处理，823数据阶段通过+130
END忽略；数据通过仍不是候选或成交证明。原artifact与原UNKNOWN分类均保留。

完整quant联合验收19:45–20:00及20秒尾部：固定528条全部在原TTL内首试，且
全部至少一次越过归档/行情阶段，未证明及时通过数从前窗35降到0；这是本窗
逐ID证据，不是未来所有负载保证。48次观察无读失败/截断/进程路由变化，证书
始终528。首试全部完成于19:55:40观察点，数据阶段全部通过于19:56:40观察点；
首试观测延迟上界中位346.158秒、P95 606.184秒、最大626.688秒。因此仍有约
10分钟首试长尾，不能宣称已经达到低延迟目标，更不能依靠延长TTL掩盖它。

首次越过行情阶段后的判断为512 NO_SETUP（量能323、结构168、主动流12、
延伸9）、2 NO_BUDGET、14明确UNKNOWN输入（ZERO_ATR 11、
TAKER_FLOW_UNAVAILABLE 3）。这些明确判断不等于528个有效候选/成交；未知
输入不得当作通过风控。曾stale195条，其中191随后在TTL内通过、其余存在先
通过后stale等时序；最后仍stale26条均有此前及时通过证据，不声称行情永不
过期。新鲜头覆盖224–504、中位384。尾部receipt 16 EXPIRED/512 NONE也不是
成交证明。完整工件：
`/tmp/v2-market-acceptance.p0Lp5c/quant_1796298300000_1796299200000_1796299220125911177.json`，
SHA256 `eb858f9ef0433d7bd61bfaa1c6a828804d8d050954a0285d49c182844a009d44`。

20:00完整验收结束后，单独执行既有`retention-reference-index.sql`线上并发
建索引脚本，精确目标为trade_v2_testnet.trade_v2.v2_s3_frames，预先核验无同名
索引、无运行超过3秒的查询、磁盘约71GiB可用。保留lock_timeout 5秒、
statement_timeout 15分钟、maintenance_work_mem 64MB、并行维护为0；仅对该
构建backend尝试降低CPU/IO优先级，不改变交易进程配置。脚本20:05前退出0，
CREATE INDEX和最终精确定义校验成功；没有手工执行清理或删除。

独立复核新索引valid/ready/live均true，非唯一btree(state_id,state_version)、
默认uuid/int8 opclass，无predicate/expression/include，大小530710528 bytes
（约506MiB）。原清理候选只读EXPLAIN耗时30.81ms：1308万frames全表扫描
已替换为双键Index Scan，但business_state SeqScan→history BitmapScan→Sort
仍在LIMIT 200之前，估计cost274426。规划耗时不是执行耗时，索引成功不能
被写成清理恢复成功。

20:05–20:06以原tradev2maintenance身份单次执行现有CLI，不带`--apply`，保留
原5秒statement/500ms lock预算。已先核验线上函数false分支不执行DELETE或
INSERT；它会取维护锁和候选行锁，不能称纯只读。结果QueryCanceled、退出1，
事务回滚，没有删除和新增清理审计。未延长预算、未手工触发apply，原每小时
timer配置不变。结论：引用索引缺项已修复，诊断历史候选枚举仍需物理有界化；
定时清理问题尚未解决，不能列为通过项。约70GiB磁盘余量不是无限积累的许可。

20:06后末次核验：market PID1041760、controller PID1121656均active/running、
NRestarts=0，strategy generation37/route epoch53 ACTIVE、blockers=[]、风险配置
digest不变。最近3分钟13次管理CLEAR，exits/protection/recovery均CLEAR，行情
约405更新/min。签名只读库存仍为RESOLV/SHELL/SPK/USUAL四仓，原生条件止损
逐一存在、普通挂单为空；没有手工交易。新controller ACTIVE以来查询未见新
OPEN intent，因此本轮验收证明输入消费/判断与持仓管理，不声称新版本已验证
新的自然开仓成交或盈利；此前SPK实际成交属于a92版本，不能移花接木。

## 2026-12-04 首次领取到期优先级倒置（修复验收另记）

用户15:24后要求检查再次阻塞，并随后授权修复后直接重启。现场先只读检查，
不以进程active证明消费健康。route53 ACTIVE/blockers=[]，management同绑定
exits/protection/recovery连续CLEAR；行情约395–405更新/min，528标的近3分钟
均有更新尝试，但严格90秒新鲜覆盖仅320–440。数据库快照无Lock等待或>3秒
活动查询。历史清理仍独立5秒QueryCanceled，磁盘约67GiB可用，不当作此次
已证明的交易队列根因。

15:27:23最近3分钟S3固定1015个到达ID，930已尝试，另有10个已经过期且
attempts=0。15:27:48滚动窗口里剩6个只是旧4个离开取样范围，不是恢复；
15:28:22按原10个固定ID查询仍全部attempts=0、leaseNULL、无receipt/candidate。
其中7条TREND_DOWN（VET/BAN/RVN/HYPER/EUL/VANA/HOT），3条LOW_VOL
（THE/ZRO/GALA）。原expiry为15:25:30，received_at为15:24:43–15:25:02，
到达时剩27.3–46.3秒，并非入口已过期。quant两窗口1056条均已尝试，当前
15:15窗528条的6个stale在25秒后变NO_SETUP，证明不是全部消费者停摆。

10条任务已于15:24:57.579–15:25:08.111可领取；队列source/environment/expiry
与原始信号完全一致，hint能力READY。固定同expiry组347条中337条attempts=1、
10条为0；通过持久化ACK上界/receipt保守证明15:25:12前至少248条已经处理，
剩余最多99条可容纳于first-hint100条页。与此同时25条更晚expiry15:26:30的
新任务在15:25:30前被领取。KSM 1e333271-a315-543a-b8dd-9432694976a7到达
15:25:13.029，持久NO_SETUP_VOLUME及next_attempt_at15:25:23.734证明ACK不晚
于该时间；HOT cd66c4be-ec73-5955-8af2-8dc021e1fb79到达15:24:43.746、due为
15:24:57.579，仍未尝试。此处不通过倒减假定5秒重试间隔推断精确首次时间。

根因：bounded claim先比较live/history、当前首次，再比较head/rotating页偏好，
最后才比较expiry。因此hint中旧高UUID任务会输给新低UUID页内任务。现场批次
15:24:57.546–15:25:22.070处理200条（180当前首次/20历史），4次刷新、hint
一直READY，既非未发现，也非期间程序停止；单纯提高配置不能纠正此排序。

本次最小修复范围：当前首次尝试先按原expiry排序，再作同expiry页轮换；保留
原有显式history与market retry配额、物理候选页上限、due/lease/账户/TTL校验。
不改变交易判断或持仓风控，不追补已过期10条，不同时调整源批量或重启行情。
长批次轮转与滚动行情新鲜度仍需后续持续负载观察，不能因修复一个反例而宣称
未来所有负载均无延迟。发布前后固定窗口验收结果待追加。

发布前QA：先在旧代码复现红灯，8次领取中4次错误选择更晚截止任务
（`/tmp/v2-data-qa.9NozQx`，2.03秒）。修复仅在非history轮、当前首次类别内
增加原始expiry排序，放在head/rotation偏好前；市场重试保留优先级仍在其前。
第一轮10文件联合QA为187通过/1失败（253.69秒，`/tmp/v2-data-qa.yCbSjM`）：
新持续到达fixture只有400条历史，却要求第五个物理页也有恢复份额；修正为600
条提供充足历史页，不放宽生产页上限、不修改生产行为迎合测试。最终332项
全部通过（85.67秒，`/tmp/v2-data-qa.9GGPhT`），含10项新EDF回归、三个来源、
持续5个可重建job/新到达、同截止轮转、显式行情重试与历史份额、租约/未来due/
future observed/恰好到期，以及真实typed entry job/runtime/worker和部署隔离。
加前轮181项既有调度回归，共513项不同测试通过；不把首次fixture失败计为通过。
全部隔离QA数据库确认停机后已回收，未连接运行库进行测试写入。独立审查、
ruff/format/py_compile/git diff检查通过。

发布代码 `e531f27` 已推送 `feature/v2-architecture`。新运行包为
`/opt/trade-engine-v2/releases/deadline-first-e531f27-20261204`，仅更换执行
控制器，market PID1041760、dashboard PID481303不变。运行包和源码
`scheduling.py` SHA256均为
`caa6294bed17cc22936133c721c78e12737b490b2f42cdab47127e0b0e964e43`。

发布前使用原部署接口将generation37 ACTIVE→38 DRAINING，确认本账户无
未解决OPEN订单后停旧PID1121656；MainPID0、cgroup空、旧进程不存在后再换包。
15:53:47.904退出流程记录epoch53 DRAINING/CONTROLLER_RESTART_RECOVERY。
15:54:00新PID3899096启动，15:54:01.525进入同账户管理恢复。恢复期间检查到
新进程启动之后多次同绑定管理CLEAR，再由原CAS发布generation39 ACTIVE，
配置digest始终为
`9641e3319661d3d7343076e248af25a9082b36ee5616dd62941f1af4e1f11d34`。
用现有tradev2accounts身份、原ExecutionRoutes.request提交相同账户和凭据
绑定的epoch54请求，不直接修改实际route、不改风险设置。恢复时原账户覆盖
审计短暂BUSY，15:57:24.384记录RESUME_COVERAGE_UNAVAILABLE；未绕过核验。
15:58:25.481旧worker退出，15:58:29.456实际epoch54 ACTIVE/blockers=[]。
15:58:43.454已有新绑定CLEAR，退出/保护/恢复三阶段均CLEAR。

15:58只读签名库存仍为IDOLUSDT +1669、MUSDT -62、RESOLVUSDT -2357、
USUALUSDT -6356，
四笔原生条件止损逐一存在、普通挂单为空，没有手工下单或平仓。恢复期间的
旧epoch entry job FAILED，以及一次管理BLOCKED，均保留为过渡证据；不据此
删除历史诊断，也不把新epoch ACTIVE后的异常混入旧恢复阶段掩盖。

新版本真实验收在各窗口开始前冻结528标的目录、PID3899096/1041760和
epoch54：S3 15:59–16:02（尾部至16:04）、S3 16:05–16:08（至16:10），
quant完整16:00–16:15（至16:15:20）。观察只读、保留原始TTL与全ID证据；
不把轮询UNKNOWN算作及时，不把数据阶段判断算成成交。最终结果在下文追加。

### e531f27 真实验收未通过：排序修复不是整体容量修复

15:59–16:02固定到达1039条，16:04尾部全部到期：原始轮询证明586条及时，
270条仍attempts=0，183条虽已尝试但首次时点未知。保留原始artifact：
`/tmp/v2-market-acceptance.p0Lp5c/s3_1796371140000_1796371320000_1796371440118178893.json`，
SHA256 `c6eaaeddc0d7ac5ec9808e64c821dbd190199a766c372c0fdb99dde72cd5caad`。
单独补证有48条next_attempt_at早于expiry，另83条依据实际本版本固定5秒
ACK间隔可证及时；合计717及时、270真实未领取、52首次时点UNKNOWN。
不覆写原观察文件，也不把未知计作成功。补证工件：
`/tmp/v2-market-acceptance.p0Lp5c/s3_supplement_1796371140000_1796371320000_1796371493660866146.json`，
SHA256 `9af8200fa48614c18a1693928f819bf3c0d203cb0f700afa40f98498311c1bad`。
270遗漏按15:59:30、16:00:30、16:01:30、16:02:30到期组分别5/43/108/114；
都已经发现并有任务due，部分到达时尚余83.659秒。不能全归咎于重启或入口晚到。

额外固定15:58–15:59:30到达页649条（物理上限900未触顶）检查，15:59:30
到期完整组447条中358已试、89未试；358恰是两批各179当前首试，加各21历史
处理。此页未查到更晚expiry却在15:59:30前ACK的任务，因此未再次证明排序
倒置，现场指向处理容量不足。S3 15:59:05.723–29.055先撞200条数量上限，
尚余约1.7秒墙钟预算；后续quant/TV串行轮转占据剩余TTL。16:00:42–16:01:07
一批25秒只处理93条，16:01:51–16:02:16另一批只处理148条，其中7次账户
事实收集耗9.338秒。8CPU/load约4.3、可用内存约11GiB，无数据库锁/慢查证据，
不是简单提高硬件就能修好的全机资源耗尽。

后续待验修复只回收工作容量：typed S3可配置计数上限200→400，回调间25秒检查、
每轮最多4个物理页、原历史份额和成功准备立即yield保持不变；候选账户事实
采用最多2路独立GET，持仓前后包络、每请求配额、超时/stop与最终账户/路由
锁复核不变。不缓存旧余额、不开并发下单通道、不延长信号TTL。须经隔离QA
和新版本固定真实窗口重新验收，不将本轮失败样本丢掉或改写为通过。

第二固定S3窗口16:05–16:08、尾至16:10共1163条，原始证实626及时，361
从未尝试、176首次时点未知；独立补证65条due早于expiry、66条固定5秒ACK
后，合计757及时、361未尝试、45 UNKNOWN。未尝试中360条已经发现，1条
RPLUSDT（5022ea0b-86de-53bd-90b5-7d7ad399d8cf）未建任务；没有读取失败、
截断、运行身份变化，不以31%的漏处理率宣称发布验收通过。原件及补证位于
`/tmp/v2-market-acceptance.p0Lp5c/`：
`s3_1796371500000_1796371680000_1796371800141592817.json` SHA256
`7c2a5902070cb60546350651863eb73dd544e52b6f655c3caddf3835a3b1a631`；
`s3_supplement_1796371500000_1796371680000_1796371979301300704.json` SHA256
`0b2fa8f072f57aad70ec8241886aa891c51d055b4fd93215fece185b38cb70d8`。

quant完整16:00–16:15及20秒尾部证实528/528在原TTL内尝试且至少一次通过
数据阶段，没有未尝试/未知/读取错误；不代表528个候选或成交。首试延迟观测
上界中位456.987秒、P95 797.384秒、最大837.577秒，仍接近15分钟边界。
曾stale189条、186观察到恢复，尾部12条再次或仍stale；不能称行情长期稳定。
工件`quant_1796371200000_1796372100000_1796372120097125387.json` SHA256
`eb1ebfadb33084fee2ac3c1052eeef66b573e65e58820cbe18f79ad91e7ebd49`。
所有观察进程自然退出后才启动下一轮QA，避免用测试期间采样作容量基线。

第二补丁的25秒是回调之间的检查预算，不能抢占已经进行中的账户GET；真正
硬截止仍由外层进程监督执行。两路GET异常退出会等待已启动线程完成，DNS
等不可协作阻塞仍由外层进程终止/回收。默认并发1、此SANDBOX部署显式2，
没有扩成通用不受控线程池，也不增加下单并发。额外QA验证400计数仍在首个
PREPARED后停止，以及真实隔离PG中批次会话锁与两路请求的三个独立连接。

第二补丁QA：14文件联合测试613通过、2失败（145.25秒，
`/tmp/v2-data-qa.jLQN3i/pytest.log`）。失败是新增容量fixture将600个live
UUID排在历史任务之前，却断言有限历史页必含expired任务，违反该物理有界
页的既有语义；修正fixture为历史低UUID、live offset10000，不放宽断言、
不改变生产扫描边界。最终容量、历史份额、刷新边界35项通过（88.65秒，
`/tmp/v2-data-qa.idG9eu/pytest.log`），含400上限、1/25秒预算、PREPARED立即
yield。加此前未改动的613项，648项不同测试通过；其中18项新增账户并发
测试覆盖两边异常/stop/时钟/配额/政策/前后仓位及真实PG连接隔离。
两轮隔离数据库确认停止后均回收；ruff、format、diff检查通过。独立代码审查
未发现发布阻断项，但明确要求真实信号再验收，不将QA等同线上容量证明。

### 30a25b4 发布及第二轮容量验收（仍未通过）

代码已推送 `feature/v2-architecture`。运行包为
`/opt/trade-engine-v2/releases/bounded-reads-30a25b4-20261204`；16:24:24
启动控制器 PID3983468，market PID1041760、dashboard PID481303 未改变。
沿原接口 generation39 ACTIVE→40 DRAINING，确认无未解决 OPEN 后停止旧
控制器并核实 cgroup 为空，再换包。新绑定管理 CLEAR 后发布 generation41
ACTIVE，同账户同凭据通过原路由接口请求 epoch55；16:26:42.809833 实际
ACTIVE。配置 digest 仍为 `9641e3319661d3d7343076e248af25a9082b36ee5616dd62941f1af4e1f11d34`。
恢复中的覆盖审计 BUSY 未被绕过；该锁与持仓保护/退出共享，随后原流程成功。
16:28:42 的覆盖审计 CLEAR：4 个已有仓位、4 个条件止损、0 普通挂单。
没有手工开仓、平仓、扩展 TTL、改变风控或合成生产信号。

S3 固定 16:28–16:31 到达窗口、尾至16:33，共1218条。原始轮询证明661
及时、400未尝试、157首次时点未知；补证后789及时、400真实遗漏、29 UNKNOWN，
至少703条在原 TTL 内通过数据阶段。没有读取/运行身份/截断异常。
原始工件 `s3_1796372880000_1796373060000_1796373180132031910.json`；补证
`s3_supplement_1796372880000_1796373060000_1796373291774832105.json`，SHA256
`114c535774609fa52c87c421c2cbd47a93dbc3cdf757b51089f3f3032e42096f`，均位于
`/tmp/v2-market-acceptance.p0Lp5c/`。不覆写失败样本。

按真实 systemd InvocationID 纳入子进程日志后，8批 S3 全部触及25秒时间预算，
无一触及400数量上限；5分钟处理1402条（包含恢复/重试），批次间隔中位9.94秒。
代表批次198条中：市场读取4618ms、候选构建5074ms、目录2245ms、账户事实
4071ms/3次。400上限和两路GET不足以解决重复解析/验证/计算的串行成本。
非 EVENT_END 的1085条中，同 symbol/observed 唯一帧855个；收到时剩余TTL
最少25.281秒、中位55.220秒、最多84.603秒。不能把延迟全归于入口或网络。

quant 固定16:30–16:45、尾至16:45:20：528条中501条在原TTL内尝试，27条
仍attempts=0；459条曾通过数据阶段，25条预算不可用、17条当前stale。
没有首次时点UNKNOWN、读错、身份变化或截断；首试延迟观测上界中位432.276秒、
P95 872.263秒、最大891.628秒。工件
`quant_1796373000000_1796373900000_1796373920090397689.json`，SHA256
`d6d012debf9c707ec2d7c756cf9e3cd7f4d593b223cbee8c280e622df4384fe7`。
观察全部自然结束后才开展下一轮纯函数性能对照与隔离QA。

下一步仅优化完全相同输入下的重复工作：目录保留每次真实全行JSONB哈希、
声明digest及新鲜时间校验，只在证明全行未变后投影目标合约；行情/结构优化
不得省略任意原始bar校验、改变数值精度或canonical摘要。采用冻结旧实现完整
输出/异常差分和隔离PG回归，再以固定真实窗口评估，不以代码QA宣称容量达标。

quant 补充证据：27条遗漏均已建task、尚无lease/receipt/candidate，收到时TTL
还余891.8–892.5秒，发现耗时0.378–79.094秒，不能归因于迟到。26批quant中
15批提前撞40数量上限，合计剩余18.004秒回调间预算未使用；总926次claim仅
501当前首试，195历史首试、230行情重试。原40配额在历史/重试份额后约20–21
次当前首试，每约35秒一轮，几乎没有覆盖528/15分钟所需容量的余量。仅把该
来源数量上限40→100，保留6000ms检查预算、history/retry份额与外围硬截止。
这并不保证每批恰好6秒完成：原运行已出现7.346秒，单个回调仍不可中断。
真实S3同期26批全撞时间预算，无live重试；重复NO_SETUP只占152/4231个claim，
且均属于过期恢复，不能将它当作主要吞吐瓶颈或藉此删除历史恢复。

纯函数差分阶段：趋势构建154项通过（含91项冻结旧实现差分），行情逐行
校验341项通过。固定1440行、交替5×10次的低优先级CPU时间对照中，趋势
普通随机/尾零/混合Decimal/重复值分别约减少18%/10%/20%/38%；逐行校验
重复/独特/混合价格量字符串约减少40%/18%/16%。初轮墙钟结果存在噪声，
未被当作改进证据；以上只是局部CPU工作量，不是整体吞吐或及时率预测。
生产路径仍每次验证全部原始行，准确保持输入表示、canonical摘要、原始
异常、UTC闭合分钟、15分钟分组和Decimal计算顺序。优化不复用旧交易许可。

第三补丁统一隔离QA：18个相关文件1317项通过，78.05秒，工件
`/tmp/v2-data-qa.mrhLYK/pytest.log`。覆盖目标目录/并发变化/撤销/损坏、
生产候选桥接及诊断、行情需求、完整行情读取/证书/发布隔离、原策略构建、
配置及运行时；全程独立PG、无交易网关请求，QA数据库停机后已回收。
ruff、format、diff检查及两名独立审查通过。不是全仓库测试，也不等于已通过
实际信号吞吐验收；第三次发布及真实观察结果另记。

### 338e93e 第三次发布及真实观察

代码已推送 `feature/v2-architecture`，运行目录为
`/opt/trade-engine-v2/releases/entry-cpu-338e93e-20261204`。发布前再次只读核对
原四个仓位、对应四笔交易所原生条件止损、零普通挂单及无未解决 OPEN。
沿原 CAS generation41 ACTIVE→42 DRAINING，确认旧进程及 cgroup 均退出后
切换运行链接及受版本管理的容量配置；没有手工交易或改动风险参数。
16:54:10 控制器 PID4060704 启动，管理完成 CLEAR 后 generation43 ACTIVE。
同账户、同凭据的原路由请求产生 epoch56，16:55:36.040446 STARTING，
16:55:36.599764 ACTIVE、blockers=[]。策略配置 digest 始终不变。

独立只读审计确认新控制器及子进程来自该目录、关键代码 SHA 与338e93e一致；
实际 quant100/6000ms、S3 400/25000ms、account read workers2 生效。
market PID1041760、dashboard PID481303 未重启。到17:05，控制器NRestarts=0；
近10个已完成管理周期均为同一当前绑定 CLEAR，恢复/保护/退出均 CLEAR；
查询时的新 STARTED 周期不冒充已完成许可。ACTIVE 前过渡期69次 entry FAILED
及一次管理降级保留在日志，ACTIVE 后至17:05未见同类失败。但是 quant 仍有
CANDLE_ARCHIVE_STALE 和刷新 CAPACITY 降级，不能把进程正常当作数据全部正常。

第三版窗口在16:58:44提前冻结目录528、代码配置、实际epoch56、控制器和
行情PID。原提议16:57窗口因准备延误未执行，不补造事前冻结。实际 S3 固定
16:59–17:02到达、尾至17:04：684/684在原TTL内首处理，非EVENT_END的558/558
及时通过数据阶段，126个EVENT_END及时IGNORED。零未处理、UNKNOWN、stale、
读取失败或身份变化。首次处理延迟观测上界p50 12.090秒、p95 30.585秒、
最大43.610秒；这不是精确执行时刻，也不是成交率。原工件：
`/tmp/v2-market-acceptance.p0Lp5c/s3_1796374740000_1796374920000_1796375040097329761.json`。
SHA256 `b8cbf38556858b25fcee0e630f99810653b5c3ad2ae729f985b328e1ac2c24e2`。
独立补证保留为
`s3_supplement_1796374740000_1796374920000_1796375064923260073.json`；因无UNKNOWN，
没有采用固定5秒ACK推算。该窗口228条/分钟明显低于上版406条/分钟：只能说
本窗口及时率通过，不能据此证明峰值容量或将前三次失败样本改写为成功。

第二独立S3窗口在17:05前后提前冻结，固定17:07–17:10到达、尾至17:12：
702/702及时首处理，非EVENT_END的498/498在原TTL内至少一次通过数据阶段，
204个EVENT_END及时IGNORED。零遗漏、UNKNOWN、stale、读取失败或身份变化。
首试延迟观测上界p50 13.023秒、p95 27.232秒、最大34.921秒；234条/分钟仍
低于此前峰值，不以两窗合计1386条及时证明406条/分钟的持续峰值容量。
原工件`/tmp/v2-market-acceptance.p0Lp5c/s3_1796375220000_1796375400000_1796375520130239412.json`，
SHA256 `b065c7ffb8231ce5049f0079ee26680bb39b5403e033f59de2b28d77ea7e51db`。

17:00–17:15完整quant窗口、尾至17:15:20最终结果：528/528标的和信号ID均
在原TTL内首处理并至少一次通过数据阶段。零未尝试、缺符号、重复、UNKNOWN、
读取失败或运行身份变化，共48次成功采样。17:08:40已经全部通过；首次延迟
观测上界中位279.125秒、P95 479.510秒、最大519.665秒。
原工件`/tmp/v2-market-acceptance.p0Lp5c/quant_1796374800000_1796375700000_1796375720071685287.json`，
SHA256 `1035ac95a7e12d112c493c39093de519943e563fb4fdd3bfbeb34d4b1d84af4d`。

行情新鲜度风险没有消失：221个标的曾stale，218个观察到后续恢复；最后TTL
内采样仍有31个stale，尾部33个。这些标的此前已经及时通过后再次重读变旧；
“及时首处理/至少一次数据通过”成立，不等于“全程行情新鲜”。数据阶段通过
还包含NO_SETUP等合法等待，不是成交或盈利证明。三个观察进程均自然退出0，
观察期间没有执行QA、性能基准、重启或改动交易配置。

17:16发布后只读签名库存再次核对，仍为原四仓位、对应四个条件止损、零普通
挂单。AccountInventory的空仓准入分类仍返回EXISTING_POSITION_REQUIRES_RECOVERY
和EXISTING_CONDITIONAL_ORDERS，不能将其冒充空仓CLEAR；现有持仓由当前绑定的
管理恢复/保护/退出流程持续接管，实际epoch56 ACTIVE且blockers=[]。
控制器仍PID4060704、NRestarts=0。没有为了验收强制开仓、平仓或删除挂单。

### 同轮发现的独立维护风险（仅诊断，未改动）

诊断清理服务最近两次小时定时运行均失败，并非本轮交易入口的直接调用依赖。PostgreSQL日志
15:43:15.901、16:43:45.306定位到`v2_run_retention()`第一段候选SELECT的5秒
超时，尚未删除。只读EXPLAIN（未ANALYZE）显示先扫描business_state、关联
history并检查保护引用，最后排序及LIMIT200；输出有界不代表扫描工作有界。
年龄/引用索引均已部署且有效。统计估计business_state约70.9万行、history
约2103.8万行，最近成功清理审计仍为11/20 11:56:17。错误输出
`committed_batches_preserved=true`不证明当前小时完成过任何批次。

当时磁盘296G、已用217G、可用67G，未达到满盘紧急情况；没有清理数据或
放宽删除保护，也没有证据将当前首次消费延迟归因于这项小时任务。另有每分钟
pending/ready健康查询超时，属于不同来源。后续维护应采用年龄索引驱动的
真正有界MATERIALIZED页、PG持久keyset进度与原scope/版本/引用保护，并验证
保护前缀不会饿死后续可清理数据；不能只加长超时或扩大删除范围。

## 2026-12-06：执行诊断与行情滚动采集

### 问题与边界

看板原来将所有 TYPED_STRATEGY 固定标成“局部业务观测，开仓链路仍待核验”。
`typed-latest` 的订单、残留平仓、结算、资金检查不能证明消费与路由健康，
但固定的提示也不能告诉操作者当前到底是在等待、阻塞，还是缺少证据。
本次独立增加 `/api/execution-health`，不把额外查询放入 overview，不修改
开仓规则、信号期限、保护或交易许可，不以进程存活代替业务验收。

诊断在只读 REPEATABLE READ 快照中核对当前 route、strategy generation、
management binding 与对应版本的历史记录。安全视图不暴露 worker token、
凭据、完整配置或任意业务 payload；看板只新增这些视图的 SELECT 权限。
来源观测仅取最近十分钟、当前策略发布后每来源至多24条物理输入，另取1条
判断截断，再按当前账户/策略 consumer 精确查询，不扫描全量历史队列。
任务表没有首次尝试时间和 route epoch，因此明确不证明首次处理及时性或
当时的路由代际；“已观测消费”也不等于下单、成交或盈利。

诊断独立限制两个并发请求，账户上下文与后续观测 SQL 共用1.5秒预算。
视图缺失、权限不足、超时、未知或过期证据都降为 UNKNOWN；不读取旧账户、
旧策略、旧管理绑定来补绿灯。前端异步读取，账号/epoch变化或响应乱序时
丢弃旧结果；超时和过期及时显示未知，不阻塞交易列表或仓位显示。

### 行情采集

09:57:48 UTC+8 有528个 CURRENT head，证书均匹配，但仅278个满足原90秒
闭合K线新鲜度。09:53:28–09:59:22 的76批共2432次更新、约406.9次/分钟，
同标的刷新间隔中位82秒。CURRENT/证书匹配不能替代年龄判断。
闭合分钟本身会产生时间差；全市场一轮82秒会周期性越过90秒，不应通过
提高TTL或忽略归档年龄来隐藏。528次/分钟也只是容量必要条件，不能保证
每分钟闭合后30秒内完成全部标的。

采集改为固定 worker 数的滚动 GET：主线程逐项规划，空闲槽位立即领取
下一项，不再等待每组8个全部完成。最多 workers 个在途计划，原最多100
标的/批（当前32）、配额与并发上限不变；唯一尾部机会仍最多3秒，已过期
请求不因尾部机会重新有效。结果按输入顺序在主线程验证；归档、证书、
缓存、head和发布仍走原事务边界。全部及时GET结束后的验证尾部最多一批，
不宣称原软cycle预算是总时长硬上限。无法终止的 GET 仍触发进程级失败，
不留下可继续发布的后台线程。

本节先记录设计；测试、发布与被动观察结果在执行后追加。改进请求调度不
等于已经证明全市场持续新鲜，更不等于自然成交全链路或策略盈利验证。

### 隔离验收与发布前基线

冻结代码后分两组串行运行隔离 PostgreSQL/Redis QA，网络边界禁止连接
交易所与线上数据库，临时数据库均正常停止并回收：

- 行情采集、滚动并发、截止时间、连接复用、归档/证书/发布、行情读取与
  按需刷新：673 passed / 68.02秒，`/tmp/v2-data-qa.ZGgwdX`。
- 看板、账户/策略范围、真实最小权限、新诊断、前端模拟与持仓管理流程：
  214 passed / 90.92秒，`/tmp/v2-data-qa.RVMHL9`。

合计887项通过；Ruff、JavaScript语法和diff检查通过。覆盖账号/epoch切换、
策略停用不误报、正常等待、EVENT_END、未知订单、超时/迟到响应、路由凭据
绑定变更与账户退役、拒读token/原始history以及拒写。独立审查发现并修正
正常等待被误报、无订单INTENT漏验证绑定、停用策略漏消费误报，以及上下文
查询重复起算预算；没有通过改宽交易条件来满足测试。

10:06:28–10:11:28 UTC+8 每5秒只读采样一次，共61个快照、每次528个head
及匹配证书。原90秒标准下 fresh 最少185、最多528、均值370.75；每分钟
约+33秒的五次采样为185/192/192/192/192。期间有一次约7秒纯单元测试，
不将后续均值差异表述为严格控制实验或精确性能收益。采样后才运行上述
数据库QA；不以某次全fresh截图冒充持续全市场新鲜。

### 发布与页面验证

代码 `e8d04f1` 已推送 `feature/v2-architecture`。使用相同提交生成不可变
release `/opt/trade-engine-v2/releases/execution-health-e8d04f1-20261206`，
在单事务、1秒锁等待/5秒语句上限下安装四个新增只读视图和SELECT授权。
以实际 `tradev2dash` 系统/数据库身份调用新诊断，77毫秒返回WAITING；
route epoch56 ACTIVE、strategy generation43 ACTIVE、管理绑定核验成功，
来源分别显示无信号、条件不满足、行情等待，没有使用高权限替代看板权限。

仅重启看板和行情采集器：PID分别863904、863903，实际cwd均核对为新release。
交易控制器仍为原PID4060704、NRestarts=0；没有改变账户路由、策略generation、
持仓、止损或交易参数。旧release保留，可分别回切看板/采集软链接并重启对应
服务；新增只读视图可保留，不需要回滚交易数据或删除历史。

实际HTTP核验：overview 200/149毫秒、execution-health 200/65毫秒；JS/CSS
返回字节与release一致，公网未认证请求仍401，没有放宽Nginx认证边界。
浏览器使用全新临时context、固定模拟数据和本地拦截，不接触已有登录会话、
凭据或公网。1440px桌面、390px手机，在等待/异常/503未知状态下，均无横向
溢出、脚本异常、未拦截请求。截图保留于`/tmp/v2-dashboard-layout.X3wkjw`。
目视检查后进一步分开“执行与保护”三项汇总和来源汇总；个别来源样本异常
不描述成全局停机，真实路由/管理故障仍明确标出。该文案补丁补跑前端、
独立端点、模式区分和请求竞态纯测试：11 passed / 0.98秒；JS语法及diff
检查通过。该补丁仅需更新看板release，不再次重启行情采集器或交易控制器。

### 发布后固定15分钟观察

10:17:26–10:32:26 UTC+8，行情每5秒采样（181次）、诊断API每30秒一次
（31次），期间未运行数据库QA、修改采集参数或重启服务。31次API全部成功，
最长141毫秒，均为WAITING；没有UNKNOWN/BLOCKED。epoch始终56，管理记录
分别观察到IN_PROGRESS和COMPLETED，未借用旧绑定。TV采样窗口无新信号；
S3与quant的条件不满足、正常等待、行情等待分别展示。10:24:26时quant最近
24条均有尝试记录（20条NO_SETUP、4条正常等待），不是全队列或成交验收。

三个连续5分钟区间（相邻端点共享一个采样）的fresh均值为382.82、391.25、
386.79，最小值分别161、180、160，最大值均528。基线370.75；采样相位为
每分钟+31秒而非基线+33秒，市场负载也不同，不把均值差异视作因果证明。
尤其最小值仍很低：这证明滚动GET没有消除周期性过期，不能声称全市场
持续满足90秒标准。

同口径5分钟日志对照：发布前64批/2048次CURRENT，发布后末段70批/2240次
CURRENT，均无失败；整批耗时中位4553.5→4153毫秒，collection中位
2750→2417.5毫秒，publication中位1329.5→1322.5毫秒。短窗吞吐改善，
但发布部分的成本几乎未降。后续容量工作应测量主线程特征验证与逐标的
发布/归档成本，验证闭合后30秒内的覆盖和完整固定cohort时效；不单纯
增worker、不延长90秒阈值，也不把本次看板修复等同于全部消费延迟解决。

## 2026-12-08 最近交易复盘后的执行可靠性修复

固定复盘窗口为 12/01 08:35–12/08 08:35 UTC+8。同一 SANDBOX 账户
33 笔实际开仓，28 笔完整结算、5 笔仍持仓。核验结算修订、成交数量和现金
成本后，28 笔净收益 +69.64477420 USDT，11 盈/17 亏，盈利因子 3.1934，
持仓中位 6.264 小时。不能据此认定策略已经稳定：12/05 的 +62.4375 贡献了
约九成净收益，12/06–08 已结算 10 笔仅 +0.15380778，2 盈/8 亏。
多单 9 笔 +0.01065618，空单 19 笔 +69.63411802；这只是样本分解，不是
禁做多或增大杠杆的样本外证据。6 笔零手续费来自真实 Testnet userTrades
字段，不是填零，因此该收益不能当成实盘成本表现。

先修执行，不修改策略入场条件、止盈参数、账户风险额度或信号 TTL：

1. HOME 空单剩余 19668，原生止损 0.003282；12/08 04:18–08:40 的最近
   1000 次保留观测均为 WAIT_NATIVE_STOP，最后标记价 0.0033468。父保护单
   仍是 NEW，但 NEW 不代表已经执行。新逻辑将连续的新鲜越界采样计时存入
   PostgreSQL，默认 30 秒、最大采样间隔 60 秒；至少两个不同源时间样本才
   能超时。父单身份或计时政策改变、采样断档重新计时；已知新鲜回穿清零。
   超时进入现有只减仓派发：持仓归属、剩余数量、台账、父单、账户路由和
   风控重新核验；即使 symbol isolation 关闭，最后提交核验也不能省略。
   不撤销原生保护单，不把 UNKNOWN 当未发送，不补造平仓或放宽精度。
   最后行情读取仅用单次 premiumIndex，随后再核验父单/台账/配置；不让
   额外 K 线请求拉长最后提交窗口。自动兜底仍受原 emergency_exit_enabled
   及减仓写入开关控制。
2. 原生止损持续未触发时，按账户写入去重 PROTECTION_RECOVERY outbox，
   每 5 分钟一个告警窗口，经原 Telegram DM 路由通知。通知明确不是平仓
   回执；告警写入失败不替代/阻止必要持仓核验和减仓，但仍记录固定诊断。
3. 两条完整现行版本日志分别证明：12/07 09:00、12/08 01:07，准备后的
   OPEN 因账户锁忙先耗尽约 4 秒重试预算，再先跑下一来源约 6 秒，随后
   回到旧单时已过期。改为每个来源批次前有界恢复 1 笔既有 PREPARED，
   新准备的单仍批尾优先派发；不延长 TTL、不跳过 CAS/风控/锁。旧单即使
   过期或锁忙也不能阻止本来源处理。119 笔历史过期不全部归因于这两个
   已证明实例，历史账户锁持有者未记录，不能臆测。
4. 明确的预派发拒绝原因新增固定白名单 pre_submit.cause。原 reason、stage、
   code 及拒绝行为不变；未知异常、URL、密钥或附加文本不进入诊断证据。

首轮 20 文件隔离 QA 为 753 通过/1 失败。失败属于故障注入范围过宽：
模拟告警 INSERT 失败也误伤了同表 ACCOUNT_INVENTORY 必要证据记录。
收窄为只注入 PROTECTION_RECOVERY，再完整重跑；不能删除必要证据校验
让测试通过。发布及最终验证结果追加于下，不用纯测试冒充真实成交验收。

滚动兼容检查：旧 RuntimePolicy 198 键、新版 201 键，旧值完全未变，但
读取补默认会改变 policy digest；新版 patch 会写全值，旧 parser 将拒绝。
因此最小发布集合是 controller 新代码及 account-admin 原部署树的 schema
兼容副本（仅三项默认值，其他业务文件不变），不能只发 controller 后留下
旧策略配置读者。market 使用独立 MarketPolicy；dashboard 主读路径、旧
reentry/ingress 的实际调用链不读当前 RuntimePolicy，不为此重启。
历史研究对冻结 legacy policy 有独立口径，不盲目替换其 schema。当前 typed
开仓 proof 只冻结四个相关 entry 字段，新增 protection 项不改变策略配置
身份；旧未提交的整份 policy proof 仍需正常重采，不回填或重写历史证据。

统一重跑：20 文件 754 项通过，212.27 秒，工件
`/tmp/v2-data-qa.rp7Bw7/pytest.log`。外部网络受测试边界禁止，临时 PG 已停止
并回收。独立审查另外补上重置计时后拒绝早于重置时间的旧行情，避免迟到
行情重新继承越界时长；该最后补丁及对应第 14 项集成测试单独重跑退出核心。

最终时间水印检查同时覆盖常规扫描回穿与最后提交回穿（第 15 项）。修改后
退出核心 3 文件 57 项全部通过，89.21 秒，工件
`/tmp/v2-data-qa.ExjSDQ/pytest.log`；另有 333 项派发/诊断/行情纯测试通过。
ruff 与 diff 检查通过。上述数字有交集，不相加宣称独立测试总数。

### 首次发布与真实退出验收

`d05106a` 已推送 `feature/v2-architecture`。12/08 09:08–09:10 UTC+8
发布 controller，不更新行情、看板或数据库服务。account-admin 仅更新 schema
兼容副本：181 个部署文件逐一对比，仅 `runtime_policy.py` 改变。原策略配置
摘要保持不变，策略 generation 43→44（DRAINING）→45（ACTIVE），账户路由
epoch 56→57，同账户/凭据版本，blockers 为空。旧 worker 已证明正常停止，
不是强杀；启动先完成持仓核对，再恢复开仓。

HOME 的原生保护单保持 NEW，但 3 个新鲜采样持续越界 55 秒，09:09:48
进入 `NATIVE_STOP_TIMEOUT`。唯一的 `exit:full:native-stop-timeout` CLOSE
订单数量为 19668，09:10:06.772 成交；09:11:01.181 完成 revision 19
结算，整笔已归属钱包变动 -1.39432219 USDT（包含先前部分平仓及已记成本，
不是本次尾仓单独收益）。09:13 独立 GET 核对 HOME 仓位和残留保护单均已
消失；其余 4 个原持仓、4 个保护单仍在，普通挂单 0，前后台账事实一致，
coverage blockers 为空。没有手工造单、伪造成交或清空台账。

发布验收同时发现一个实际装配缺口：原生止损告警已落 outbox，但 typed
模式未构造保护告警发送器，收据和尝试均为 0；此前测试直接调用 projector，
没有覆盖运行时装配。因此退出已验收不等于告警已验收。不能直接接入所有旧
PROTECTION_RECOVERY：当前账户还有 362 条自 10/21 起的旧状态消息，按时间
顺序重放会先发送过期告警。补丁限定接入 NATIVE_STOP_STALLED，同账户及
环境、原 consumer 去重身份、每轮 1 条，交给独立健康监测的通知维护；旧
状态消息不发送、不伪造 receipt。通知异常独立捕获，不进入持仓管理和下单
worker。补丁测试及真实发送回执另附。

09:14 看板 `/api/overview` 与 `/api/execution-health` 分别 HTTP 200，
约 86/114 毫秒，路由 ACTIVE、策略 ACTIVE。健康状态 WAITING 表示当时
管理轮次正在执行以及候选等待，不把这些端点作为新开仓成交证明。新日志
已出现批前 `recovery_dispatch_ms`，但发布后短窗尚无新 OPEN 成交，不能
宣称实际开仓端到端验收。部分 quant 仍记录 CANDLE_ARCHIVE_STALE；本次
没有放宽数据新鲜度或将其描述为全市场消费延迟彻底消失。

通知补丁完整装配回归：6 文件 147 项通过，49.56 秒，工件
`/tmp/v2-data-qa.1nP29R/pytest.log`，隔离 PG 已停止回收。新增用例使用真实
managed-health factory、HealthWatchdog、NativeStopAlertProjector 和 Telegram
sink，仅替换 HTTPS 与外部依赖评估；验证旧事件/其他账户/LIVE/其他事件
类型被排除，单轮限 1 条，HTTP 500 留重试且不饿死下一条，重建 monitor
后重试与 receipt 去重，目的地为 DM、传输 timeout 为 10 秒。纯装配覆盖
告警/成交通知/置顶各自失败的组合，均不让异常中断其他维护。此回归与前述
退出回归存在交集，不累加宣称独立测试总数。

### 通知补丁发布后的最终核验

`d7cb8b6` 已推送同一 V2 分支并发布为
`/opt/trade-engine-v2/releases/native-stop-alert-d7cb8b6-20261208`。仅控制器
重启，PID 2131740，NRestarts=0；account-admin、market-hub、dashboard
保持此前 PID。策略 45→46（暂停新开）→47（恢复），路由 epoch 57→58，
配置摘要不变。旧 worker 正常退出，先管理恢复/账户覆盖 CLEAR，再恢复
同账户路由和策略，未切 LIVE，也未额外手工开平仓。

09:18:47.468 UTC+8，HOME 原生止损异常 outbox 首次投递成功并落持久
receipt，attempts=1、error_code 为空；不是仅写待发送队列。发送器使用
既有明确 DM 目的地。重新核验旧保护告警重放数为 0；不会以补通知之名
向群组重放过期状态。

新 epoch 最近完成的管理轮次 09:19:19、09:19:35、09:19:51、09:20:07
均为 CLEAR，recovery/protection/exits 三阶段均 CLEAR；每条 binding 摘要
与当前路由重新计算一致。独立账户 GET 仍为 4 持仓/4 保护单/0 普通挂单，
HOME 不在持仓或保护单中，读取前后台账一致、coverage blockers 为空。

09:19:15 之后已观察 S3 批次完成，以及 quant/TV 持续轮转，批前恢复派发
耗时约 15–24 毫秒；同期未新增管理异常日志。重启切换窗口里的旧绑定失败
不删除或伪装成功。09:20 两个看板 API 仍 200，健康返回 WAITING；TV
没有新信号，S3 最近样本 NO_SETUP。短窗没有新 OPEN，且 quant 仍有部分
行情过期，因此只确认运行恢复、退出与通知实际闭环，不宣称新入场成交或
全市场时效通过。策略盈利性也不由这次可靠性发布证明。
