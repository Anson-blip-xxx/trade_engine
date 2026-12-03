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
