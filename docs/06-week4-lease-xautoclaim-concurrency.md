# TaskHub 设计记录 06：租约回收 + XAUTOCLAIM + 批量拉取 + 多 Worker 并发（第 4 周）

> 日期：2026-12-31（第 4 周）
> 状态：代码实现完成（4-M1–M5）；**测试 44/44 通过**（真实 MySQL 8.0 + 虚拟机 Redis 6.2.14）；租约回收、租约耗尽、XAUTOCLAIM、过期 SENDING 接管、多 Worker 并发、relay 多实例均有实测证据（见第 8 节）；顺带补跑第 3 周 fail-demo 重试→死信端到端。

## 1. 问题背景

第 3 周结束时，三个靶子（不丢 / 可重试 / 有死信）的实现已经闭环，但留下三处与"崩溃"和"并发"直接相关的空洞：

1. **崩溃型失败无人回收**：路 B 只覆盖"处理器抛异常"。Worker claim 成功后进程死亡（OOM / kill / 断电），
   任务永远停在 `PROCESSING`——没有提交，也没有释放。
2. **PEL 僵尸消息无人清理**：消息已投递未 ack（典型："提交 SUCCEEDED 后、ack 前崩溃"），
   消息永远挂在死消费者名下；第 3 周的重试靠 scanner 而非 PEL 重投递，正是因为没有可控的重投递触发器。
3. **relay 单实例假设**：启动时把**全部** SENDING 重置为 PENDING——多实例部署下这会抢走其他存活实例正在转发的事件。
   另有 `dispatch_count` 无上限增长、Worker 单线程单条拉取、无并发验证。

第 4 周靶子：**持有者失联可回收（任务行层 + 消息层）、relay 可多实例、消费可批量并发**。

## 2. 最小知识地图（本周补充）

| 概念 | 要点 | 在本项目中的对应 |
|---|---|---|
| 租约（lease） | 所有权有时间上限；持有者失联后凭证自动过期，无需它主动归还 | `task.owner + lease_deadline`，`claim` 写入 `NOW()+30s` |
| 租约回收（reclaim） | 监管者扫过期租约 → 守卫 UPDATE 收回所有权；守卫必须防"回收与合法提交的竞争" | `LeaseReclaimer` + `markReclaimedRetry/markReclaimedDead` |
| PEL 与 XAUTOCLAIM | XAUTOCLAIM 扫描消费者组 PEL，把 idle 超过阈值的消息转交给指定消费者（一步完成扫描+过滤+转移） | `PendingMessageReclaimer`，min-idle 60s |
| SENDING 租约 | Outbox 的 SENDING 也是"结局未知"的持有状态；多实例下用 owner + claimed_at 划定租约，过期才可接管 | `outbox_event.owner/claimed_at`、`resetStaleSending` |
| 批量拉取 | `XREADGROUP COUNT n` 一次拿多条；吞吐提升的代价是单批处理时间变长 | `taskhub.worker.batch-size=10` |
| 消费者并发 | 同组多消费者竞争；每个消费者身份必须唯一 | `taskhub.worker.threads` 个线程，各自 workerId |

## 3. 第 3 周遗留边界的处置结论

| 遗留问题（docs/05 第 4 节） | 第 4 周结论 |
|---|---|
| PROCESSING 崩溃型失败无人回收 | `LeaseReclaimer` 每 5 秒扫描 `status='PROCESSING' AND lease_deadline < NOW()` |
| 消费者反复崩溃 → WAITING↔PROCESSING 循环、retry_count 不涨 | **回收也消耗重试预算**：回收时 `retry_count+1`；达到 `max_retries` 直接转 DEAD（现场：`last_error="租约超时回收（原持有者: xxx），第 N 次尝试耗尽重试"`） |
| relay 单实例假设（启动全量重置 SENDING） | 去掉启动重置；改为 `owner + claimed_at` 租约：只有 `claimed_at` 超时（或为空的历史行）的 SENDING 才被重置；所有状态迁移带 owner 守卫 |
| `dispatch_count` 无上限 | 封顶 `taskhub.scanner.max-dispatch-count=20`：`selectDueWaiting` 过滤 `dispatch_count < 20`，达到封顶的任务停止自动补投（留在 WAITING 供排查），防止无消费者时事件表与流被无限灌入 |
| 流裁剪 XTRIM | **本周仍不做**（部署期课题），继续记录为未解决 |

## 4. 最终方案

### 4.1 租约回收（任务行层）

```sql
-- 扫描
SELECT * FROM task
WHERE status='PROCESSING' AND lease_deadline IS NOT NULL AND lease_deadline < NOW()
ORDER BY lease_deadline LIMIT 100;           -- idx_lease (status, lease_deadline)

-- 可重试回收（守卫：id + owner + PROCESSING + 租约已过期）
UPDATE task SET status='WAITING', retry_count=retry_count+1,
       next_execute_time=?, last_error=?, owner=NULL, lease_deadline=NULL, updated_at=NOW()
WHERE id=? AND owner=? AND status='PROCESSING'
  AND lease_deadline IS NOT NULL AND lease_deadline < NOW();

-- 重试耗尽回收（守卫同上）→ DEAD，owner/lease_deadline 保留作现场
UPDATE task SET status='DEAD', last_error=?, updated_at=NOW()
WHERE id=? AND owner=? AND status='PROCESSING'
  AND lease_deadline IS NOT NULL AND lease_deadline < NOW();
```

关键决策：

- **租约截止时间改由数据库时钟计算**：`claim` 的 `lease_deadline = DATE_ADD(NOW(), INTERVAL #{leaseSeconds} SECOND)`。
  回收条件也用 `NOW()`，二者同源，不依赖应用与数据库的时钟一致（第 3 周 DATETIME 舍入缺陷的同类教训）。
- **回收只改任务行、不写流**：回收回 WAITING 的任务走第 3 周既有路径——退避到期 → scanner 补投事件 → relay 转发。
  全系统 XADD 的作者仍然只有 relay。
- **回收消耗重试预算**：崩溃同样是"一次失败尝试"。否则一个必崩任务会无限循环（docs/01 第 5 节预留的边界）。
  代价：执行时长超过租约（30s）的正常任务会被误回收并计一次失败——见第 6 节边界。
- **守卫防"回收 vs 提交"竞争**：扫描与回收之间，原持有者可能刚好提交了 SUCCEEDED（`markSucceeded` 不检查租约）——
  此时 `status` 已不是 PROCESSING，回收 UPDATE 影响 0 行，**结果优先**，回收方跳过。
  反向竞争（回收先成功）：原持有者的 `markSucceeded` 守卫（owner + PROCESSING）失败 → 不 ack → 消息留 PEL → XAUTOCLAIM 重投；任务由新持有者重执行（at-least-once）。

### 4.2 XAUTOCLAIM（消息层）

- **与租约回收的分工**：
  - 任务行层（LeaseReclaimer）治"任务卡在 PROCESSING"；
  - 消息层（XAUTOCLAIM）治"消息挂在死消费者 PEL 里"——典型是**已提交 SUCCEEDED 但未 ack**（任务行没问题，消息是僵尸）。
- **阈值**：`taskhub.worker.pending-min-idle-seconds=60`，大于租约 30s：
  保证被认领时任务行的租约早已过期，配合同一轮的租约回收不会与活持有者抢执行；
  同时满足"大于 P99 执行耗时"的原则（当前演示处理器毫秒级）。
- **实现方式**：Spring Data Redis 3.2.5 的 `StreamOperations` **没有暴露 XAUTOCLAIM**（只有 XCLAIM 与 XPENDING，已用 javap 核实 jar 方法表）。
  因此通过 `RedisCallback` 取 Lettuce 原生异步命令 `RedisClusterAsyncCommands.xautoclaim` 调用，返回的 `ClaimedMessages`
  转换成与 `XREADGROUP` 相同形态的 `MapRecord`，**交给同一张分支表** `StreamMessageProcessor.process`。
  不 ack 的分支照旧留 PEL，由下一轮 XAUTOCLAIM 再认领。
- **触发节奏**：每个 Worker 线程每 5 秒执行一次 XAUTOCLAIM（`start=0-0`、`COUNT=batchSize`），然后进入 2s 阻塞的 XREADGROUP；
  认领到的消息先处理，再读新消息。
- **分支表不变**：PROCESSING 仍是 ack+跳过（重复投递的消息不抢活持有者的任务；真崩溃由租约回收接管）；终态 ack+跳过；
  WAITING claim 互斥。所以 XAUTOCLAIM 重投是安全的。

### 4.3 relay 多实例化

`outbox_event` 新增两列：`owner VARCHAR(64)`、`claimed_at DATETIME`（`sql/V4__week4_lease_and_relay_owner.sql`）。

- 每个 relay 实例有唯一 `relayId = 主机名-UUID前8位`；
- 抢占：`UPDATE ... SET status='SENDING', owner=#{owner}, claimed_at=NOW() WHERE status='PENDING' ORDER BY created_at LIMIT n`；
- 取回：`SELECT ... WHERE status='SENDING' AND owner=#{owner}`——只处理自己的批次；
- 确认/回退：`markSent(id, owner)`、`revertToPending(id, owner, err)` 都带 owner 守卫；影响 0 行 = 租约被接管，记日志跳过；
- 回收：每轮先执行 `resetStaleSending(leaseSeconds=60)`：
  `WHERE status='SENDING' AND (claimed_at IS NULL OR claimed_at < DATE_SUB(NOW(), INTERVAL 60 SECOND))` → 重置 PENDING、清 owner/claimed_at；
- **去掉启动时的全量重置**（`resetOrphanSending` 已删除）：多实例下那会抢走存活实例的在途事件。
  V4 迁移后的历史 SENDING 行 `claimed_at IS NULL`，由 `IS NULL` 分支兜底回收。
- 反复转发 → 重复消息 → Worker 分支表消化（第 3 周既有机制，不需要新机制）。

### 4.4 批量拉取 + 多 Worker 并发

- `StreamWorker` 从"单线程、`COUNT 1`"升级为：
  - `taskhub.worker.threads`（默认 1，可用 `WORKER_THREADS` 覆盖）个消费线程，**每个线程独立 workerId**（同组不同消费者名，竞争语义）；
  - `XREADGROUP ... COUNT taskhub.worker.batch-size(默认 10) BLOCK 2s`；
  - 线程名 `taskhub-worker-1..N`；部署上也可起多个应用实例（消费者组语义相同）。
- 同组多消费者的并发正确性由既有守卫保证：claim 的 `WHERE status='WAITING'` 只有一个赢家；
  守卫提交（owner + status）由各自所有者校验；终态重复消息跳过。
- 消费线程仍是 daemon；崩溃后未 ack 消息留 PEL 交给租约回收 + XAUTOCLAIM。

### 4.5 参数一览（application.yml）

```yaml
taskhub:
  worker:
    threads: ${WORKER_THREADS:1}   # 消费线程数
    batch-size: 10                 # XREADGROUP 批量
    pending-min-idle-seconds: 60   # XAUTOCLAIM 闲置阈值（> 租约 30s）
  relay:
    lease-seconds: 60              # SENDING 租约
  scanner:
    max-dispatch-count: 20         # 单任务补投封顶
```

## 5. 关键异常场景（第 4 周新增）

| 场景 | 处理 | 结果 |
|---|---|---|
| Worker claim 后进程崩溃 | 租约 30s 过期 → LeaseReclaimer 回收（retry_count+1 + 退避，回 WAITING）→ scanner 补投 → relay → 新 Worker 执行 | 最多重试 max_retries 次后 DEAD |
| Worker 提交 SUCCEEDED 后、ack 前崩溃 | 任务已是终态；消息留在死消费者 PEL → XAUTOCLAIM（60s）转给活 Worker → 读库见 SUCCEEDED → **ack+跳过** | 不重复执行，PEL 被清理 |
| 回收与持有者提交竞争 | 两方向都由守卫决定：状态先变则回收失败（结果优先）；回收先成功则旧提交失败 → 不 ack → 重投 | 不会双写 |
| 回收与 XAUTOCLAIM 同时发生 | 任务回 WAITING 后 XAUTOCLAIM 重投的旧消息可能先到：claim 守卫决定只有一个赢家；若退避未到则 claim 失败 ack，等 scanner | 重复消息安全 |
| relay 实例崩溃（XADD 后、标 SENT 前） | SENDING 租约 60s 过期 → 其他 relay `resetStaleSending` → 重新抢占转发 | 重复消息由 Worker 消化 |
| 两个 relay 并发抢同一事件 | CAS `WHERE status='PENDING'` 只有一个赢家；`selectSending(owner)` 隔离批次 | 不会双抢 |
| relay 处理慢超租约被接管 | 旧实例 `markSent/revertToPending` owner 守卫影响 0 行；新实例重发 | 重复转发，下游幂等 |
| 无消费者导致 scanner 循环补投 | `dispatch_count` 达 20 封顶，停止自动补投（留 WAITING 排查） | 事件表/流不再被灌入 |
| 处理器执行超过租约（30s） | 被误回收、计一次失败；原持有者提交失败不 ack | **已知边界**，见第 6 节 |

## 6. 权衡取舍与已知边界

- **不做心跳续租（heartbeat）**：租约是固定 30s 上限，处理器契约要求"单任务执行显著小于租约"。
  超过租约的长任务会被回收并计一次失败（at-least-once 下重复执行）。心跳续租列入后续，不在本周范围。
- **回收消耗 `retry_count` 而不是新增"回收次数"列**：复用既有阈值与退避公式，不增字段；代价是"慢任务误回收"与"真崩溃"共享同一预算。
- **XAUTOCLAIM 用原生 Lettuce 而非 Spring 高级 API**：Spring Data Redis 3.2.5 未暴露；用 `RedisCallback` 封装在一个组件里，边界清晰。
  XAUTOCLAIM 每次从 `0-0` 取一笔 batch（未用 next-start 分页游标），由 5 秒周期自然续扫；PEL 规模大时可再改游标分页。
- **min-idle（60s）> 租约（30s）**：宁可晚一点清理僵尸消息，也不抢活持有者的消息。
- **relay SENDING 租约 60s**：批处理耗时必须远小于 60s；被接管产生的重复转发由下游幂等消化。
- **dispatch_count 封顶 = 停止补投，不是转 DEAD**：无消费者不是任务本身的失败，不能杀任务；达到封顶的任务留在 WAITING，可用
  `SELECT * FROM task WHERE status='WAITING' AND dispatch_count >= 20` 排查。
- **仍不做**：XTRIM 流裁剪（部署期课题）；DEAD 任务重驱动（管理操作）；SENDING 事件超时后的延迟/重试次数上限。

## 7. 实现排期（模式 C：一次一个模块）

| 模块 | 职责 | 验收标准 |
|---|---|---|
| 4-M1 租约回收 | schema/V4 迁移（outbox owner/claimed_at、task idx_lease）；claim 改 DB 时钟；TaskMapper 回收 SQL；LeaseReclaimer | Mapper 集成测试（过期扫描/守卫/回 WAITING/DEAD）；单测回收三条路径 |
| 4-M2 XAUTOCLAIM | PendingMessageReclaimer（原生 xautoclaim）+ StreamWorker 接入 | 真实 Redis：死消费者 PEL 消息被认领并处理/清理 |
| 4-M3 relay 多实例 | OutboxEvent owner/claimed_at；Mapper owner 守卫 + resetStaleSending；Relay 去启动重置 | Mapper 集成测试（隔离/守卫/过期回收/迁移遗留）；双实例端到端 |
| 4-M4 批量 + 多线程 | StreamWorker 配置化 threads/batch-size | 多线程压测：全部 SUCCEEDED 且不重复执行 |
| 4-M5 封顶 | scanner max-dispatch 过滤 | Mapper 集成测试过滤断言 |
| 4-M6 测试 + 验证 | 单测/集成测试；故障注入；docs/06、docs/07 | 见第 8 节 |
| 4-M7 收尾 | README 更新；GitHub 提交推送 | 提交记录 |

## 8. 验证证据（2026-12-31 实测）

### 8.1 测试：`mvn test` 44/44 通过

真实 MySQL 8.0 + 虚拟机 Redis 6.2.14（迁移 `sql/V4__week4_lease_and_relay_owner.sql` 已执行）：

| 测试类 | 例数 | 第 4 周新增覆盖 |
|---|---|---|
| `LeaseReclaimerTest`（Mockito） | 4 | 可重试回收 / 耗尽转 DEAD / 守卫失败忽略 / 空 owner 跳过 |
| `OutboxEventMapperTest` | 10 | owner 隔离、owner 守卫、过期 SENDING 回收、迁移遗留 `claimed_at IS NULL` 回收 |
| `TaskMapperTest` | 17 | claim 用 DB 时钟写租约、过期扫描、回收守卫（未过期/非持有者/已 SUCCEEDED 均拒绝）、耗尽 DEAD、投流封顶过滤 |
| `StreamMessageProcessorTest` | 8 | 既有分支表（claim 签名改为 leaseSeconds） |
| `TaskServiceTest` | 4 | 既有 submit 幂等 |
| `StreamDispatcherTest` | 1 | 既有 dispatchPayload |

### 8.2 端到端与故障注入（应用双实例：8080 relayId=`LAPTOP-MRGD8U6G-13feacd5` + 4 Worker 线程；8081 relayId=`LAPTOP-MRGD8U6G-76b60545` + 2 Worker 线程）

| 场景 | 做法 | 结果 |
|---|---|---|
| **租约回收（可重试）** | SQL 注入任务 223（`PROCESSING`、owner=`ghost-worker`、`lease_deadline=NOW()-10s`、retry_count=0） | 启动后首轮回收：`retry 1/3` + 退避至 12:27:48.87 回 WAITING → scanner 补投 → relay 转发 → 12:27:59 Worker 提交 **SUCCEEDED**；库中 retry_count=1、dispatch_count=1、last_error 保留"租约超时回收（原持有者: ghost-worker），第 1 次尝试，退避后重试" |
| **租约回收（耗尽转 DEAD）** | SQL 注入任务 224（同上但 retry_count=2、max_retries=3） | 首轮回收直接判 **DEAD**：last_error="租约超时回收（原持有者: ghost-worker2），第 3 次尝试耗尽重试"；owner/lease 保留作现场 |
| **过期 SENDING 接管** | 注入任务 226（WAITING）+ 事件 128（`SENDING`、owner=`dead-relay`、`claimed_at=NOW()-120s`） | relay 启动首轮 `resetStaleSending` 回收 1 条 → 重新抢占并转发 → 12:27:48.96 Worker 提交 **SUCCEEDED** |
| **投流封顶** | SQL 注入任务 225（WAITING、dispatch_count=20）静置观察 | 保持 WAITING；`outbox_event WHERE task_id=225` 计数 **0**，未被 scanner 补投 |
| **XAUTOCLAIM 清理僵尸 PEL** | XADD `{taskId:222}`（222 已是 SUCCEEDED）+ 以 `ghost-consumer` 身份 XREADGROUP 不 ack → PEL 1 条 | 闲置满 60s 后 12:28:36 Worker-1 日志 `XAUTOCLAIM 认领 1 条闲置 pending 消息` → 读库见 SUCCEEDED → 12:28:36.294 `已 ack: msgId=1798691251428-0`；XPENDING 归零 `[0, None, None, None]` |
| **单实例 4 线程并发** | POST 100 个任务（227–326，2.12s 提交完） | 约 6s 内 100/100 **SUCCEEDED**；每个任务恰有 1 条"执行成功并提交 SUCCEEDED"日志；4 线程成功数 24/26/25/25；守卫提交失败 0、claim 未胜出 0 |
| **relay 多实例 + 跨实例消费** | 启动 8081 第二实例后 POST 60 个任务（327–386，1.17s） | 约 5s 内 60/60 **SUCCEEDED**；两个 relay 实例同时抢占：12:31:10 实例 8080 抢 30 条、8081 抢 25 条（12:31:15 再各 1 条 / 6 条）；成功执行分布 8080=41、8081=19；每任务恰 1 次成功、0 守卫失败；事件 62 条全部 SENT |
| **顺带补第 3 周欠账：fail-demo 重试→死信** | POST `uk-w4-fail-001`（task_type=fail-demo，id=387） | retry_count 0→1→2、dispatch_count=3（scanner 补投）→ 约 12s 进入 **DEAD**；last_error 保留 `java.lang.RuntimeException: 演示：下游邮件接口不可用` |
| **（观察记录）scanner 补投竞态** | 100+60 任务压力下 | 出现少量重复事件（60 任务 62 条事件；任务 226 重复补投 1 次）：scanner `selectDueWaiting` 读到 WAITING 后、写事件前任务已被执行成 SUCCEEDED。多出的消息被 Worker 终态跳过（成功日志仍每任务 1 次），**无重复执行**——at-least-once 的预期代价 |

### 8.3 仍未验证 / 未做（诚实清单）

1. **Redis 运行中掉线时提交不丢**（第 3 周遗留）：仍需停 VM 内 Redis 容器后按"应用已启动 → 停 Redis → 提交 → 恢复 Redis → relay 重试转发"验证，本次未做。
2. **第 3 周反向讲解 6 题**（docs/05 第 7 节）：未做。
3. **XTRIM 流裁剪**：未做（部署期课题）。
4. **心跳续租**：未做（租约固定 30s，处理器须在租约内完成）。
5. 迁移脚本 `sql/V4__week4_lease_and_relay_owner.sql` 只在本机库执行过；重复执行会因列/索引已存在报错（与 V3 相同，属预期）。

