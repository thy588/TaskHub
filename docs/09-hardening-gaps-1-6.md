# 第 5 周加固：自检前六项缺口补齐记录

> 日期：2027-01-01
> 范围：对应自检摘要（docs/08 §2 A 表）中优先处理的六项实现缺口——
> 1) 心跳/租约续期（A1）；2) 运行期消费组丢失自愈（A2）；3) 优雅停机（A4）；
> 4) 多实例 scanner 补投竞态（A6）；5) 配置硬编码（A11）；6) XAUTOCLAIM 游标 + XTRIM + XGROUP DELCONSUMER（A7/A8 的流维护部分）。
> 结果：**全量测试 66/66 通过**（原 44 例 + 新增 22 例）；六项均有运行时证据；期间实测发现并修正了"流维护误删存活消费者"的真实缺陷。

---

## 1. 逐项方案与代码

### 1.1 心跳/租约续期（A1）

- **问题**：租约固定 30s，处理器执行超过 30s 会被 `LeaseReclaimer` 误判失联 → 回收计一次 retry，可能重复执行。
- **方案**：
  - `lease/LeaseRenewer`：在途登记表 `taskId → owner`；每 `taskhub.lease.renew-interval-ms`（默认 10s）调用 `TaskMapper.renewLease(id, owner, leaseSeconds)`：
    `UPDATE task SET lease_deadline = DATE_ADD(NOW(), INTERVAL #{leaseSeconds} SECOND) WHERE id=? AND owner=? AND status='PROCESSING'`
    守卫返回 0 行 = 所有权已丢失（被回收/已提交）→ 移除登记并告警；数据库瞬时异常保留登记下一轮重试。
  - `StreamMessageProcessor`：claim 成功后 `register`，**任何结束路径都在 finally 中 `unregister`**（成功/失败退避/耗尽 DEAD/未注册降级/守卫失败）。
  - `application.yml`：`taskhub.worker.lease-seconds`（30）；`taskhub.lease.renew-interval-ms`（10000）。
  - 演示处理器 `SlowDemoHandler`（`task_type=slow-demo`，payload 为毫秒整数）：仅为跨租约心跳取证；第 5 周拆 demo-app 时随其它演示处理器移出 Starter。
- **证据**：
  - 任务 416（`slow-demo` 40000ms，租约 30s，续租间隔 5s 覆盖）：执行 12:00:20.9 → 12:01:00.9，跨租约 30s；`LeaseRenewer` 续租 8 次成功；**0 次被 Reclaimer 回收**；最终 SUCCEEDED、retry_count=0、result=`slept 40000ms`。
  - 最终构建复验：任务 519（36000ms）续租 7 次、0 次回收、SUCCEEDED/retry=0。

### 1.2 运行期消费组丢失自愈（A2）

- **问题**：`TaskStreamConfig` 只在 `@PostConstruct` 建组；Redis 运行期重启丢数据/组被删后，Worker 永远 NOGROUP，只能重启应用。
- **方案**：
  - `TaskStreamConfig.ensureConsumerGroup()`：可运行期调用的幂等建组，带 5s 节流（`synchronized` + `lastEnsureAttemptAt`），BUSYGROUP 视为成功，其他异常抛出让调用方处理。
  - `TaskStreamConfig.isNoGroup(Throwable)`：沿 cause 链识别 NOGROUP（Lettuce/Spring 会包多层）。
  - `StreamWorker.consumeLoop` catch：先判 NOGROUP → WARN 日志（含 stream/group）→ `ensureConsumerGroup()` 重建（失败下轮重试）→ 1s 退避继续消费。
  - 重建从 offset 0 开始：历史消息重放，由 Worker 分支表幂等消化（终态 ack+跳过）；滞留 WAITING 的任务由 scanner 补投。
- **证据**：运行中 `XGROUP DESTROY taskhub:stream:w5c w5c-workers` 后提交任务 518（`uk-w5c-nogroup-001`）→ 12:05:22 Worker 日志"消费组不存在…尝试重建"→"消费者组已创建…从头开始消费"→ 任务 518 SUCCEEDED、retry=0。（首次验证任务 517 同样通过。）

### 1.3 优雅停机（A4）

- **问题**：Worker 是 daemon 裸线程，`@PreDestroy` 只置 `running=false`，进程退出直接中断在途任务；调度器默认单线程，relay/scanner/reclaimer/renewer 互相排队。
- **方案**：
  - `StreamWorker.stop()`（`@PreDestroy`）：置 `running=false` → 在 `taskhub.worker.shutdown-await-seconds`（默认 15s）窗口内 `join` 每个消费线程 → 超时仍存活才 `interrupt()` 并 WARN（在途任务由租约回收兜底）；正常退出时主动删除本消费者心跳键并清理 XAUTOCLAIM 游标。
  - `config/TaskSchedulingConfig`：提供 `ThreadPoolTaskScheduler` Bean（`taskhub.scheduler.pool-size` 默认 4，线程名 `taskhub-sched-`，停机等待在途定时任务最多 5s）。
  - `StreamWorker` 可中断退避睡眠 `sleepQuietly`：被 interrupt 时退出循环而不是继续空转。
- **证据**：`StreamWorkerStopTest`（2 例）：等待窗口 5s 时 `stop()` 等到循环自行退出（耗时 < 4s）；等待窗口 0 时立即中断返回（< 1s）。
- **诚实边界**：Windows 下未能方便地向后台 java 进程发送优雅停机信号，**进程级 SIGTERM/ContextClose 的 E2E 未实测**；自动化单测覆盖了 join 等待、超时中断与快速返回逻辑。建议第 5 周在 Linux/容器（SIGTERM）做一次真实停机复验。

### 1.4 多实例 scanner 补投竞态（A6）

- **问题**：`OutboxScanner` 先 `selectDueWaiting` 再 `republish`（无条件写事件 + `dispatch_count+1`）。选中后任务被领取/完成，或两个 scanner 实例同时选中 → 多写重复事件（第 4 周实测 60 任务 62 条事件）。
- **方案**：
  - `TaskMapper.tryUpdateDispatchMeta(id, expectedDispatchCount)`：
    `UPDATE task SET dispatch_count=dispatch_count+1, last_dispatch_at=NOW() WHERE id=? AND status='WAITING' AND dispatch_count=?`
  - `OutboxScanner.republish(task)` 事务内：**先 CAS**，影响 0 行 → 直接返回不写事件；影响 1 行 → 同事务写 PENDING 事件（写失败整体回滚）。
  - 同时 `scan-limit`、`interval-ms` 属性化。
- **证据**：
  - 单测 `OutboxScannerTest`（5 例）：CAS 成功写事件 / CAS 失败不写 / 活跃事件不尝试 CAS / 冷启动跳过 / 单条失败不影响后续。
  - 任务 416 运行时日志：claim 刚发生 → scanner `tryUpdateDispatchMeta(416, 0)` 返回 0 → "状态或投流计数已变化…放弃本次补投"；该任务 `outbox_event` 仅 1 条（修复前会再补一条）。
  - 回归压测：**100 任务（417–516）→ 恰好 100 条事件、0 条重复补投、100/100 恰好成功一次**（修复前 60 任务曾出现 62 条事件）；最终构建再做 100 任务（520–619）→ 同样 100 条事件、`any_republished=0`、100/100 exactly-once。
  - 残留边界：若任务确实 `WAITING` 且到期、事件已 SENT 但排队未被消费（例如所有 Worker 被慢任务占用超过冷却窗口），scanner 仍可能按"补投恢复"语义补发重复事件——这是既定恢复策略，由终态跳过/claim 守卫消化；CAS 只消除状态变化与并发抢占导致的重复。

### 1.5 配置硬编码（A11）

全部迁到 `application.yml` 的 `taskhub.*`（均有 `@Value` 默认值，兼容旧键）：

| 键 | 默认 | 原硬编码 |
|---|---|---|
| `taskhub.default-max-retries` | 3 | `TaskService` 中 `setMaxRetries(3)` |
| `taskhub.stream.key` / `taskhub.stream.group` | `taskhub:stream` / `taskhub-workers` | `TaskStreamConfig` static 常量（已删除，改为注入配置 Bean） |
| `taskhub.stream.maintenance-enabled` | true | 新增 |
| `taskhub.stream.maintenance-interval-ms` | 60000 | 新增 |
| `taskhub.stream.consumer-heartbeat-ttl-ms` | 30000 | 新增（取代原 consumer-idle-ms 方案，见 1.6 缺陷记录） |
| `taskhub.worker.pending-claim-interval-ms` | 5000 | `StreamWorker.PENDING_CLAIM_INTERVAL_MS` |
| `taskhub.worker.lease-seconds` | 30 | `StreamMessageProcessor.LEASE_SECONDS` |
| `taskhub.worker.shutdown-await-seconds` | 15 | 新增 |
| `taskhub.relay.batch-limit` / `interval-ms` | 50 / 5000 | `OutboxRelay.BATCH_LIMIT` / `@Scheduled(fixedDelay=5000)` |
| `taskhub.scanner.scan-limit` / `interval-ms` | 100 / 5000 | `OutboxScanner.SCAN_LIMIT` / `fixedDelay` |
| `taskhub.lease.reclaim-limit` / `reclaim-interval-ms` | 100 / 5000 | `LeaseReclaimer.RECLAIM_LIMIT` / `fixedDelay` |
| `taskhub.lease.renew-interval-ms` | 10000 | 新增（心跳） |
| `taskhub.scheduler.pool-size` | 4 | 新增（调度线程池） |

- **证据**：单测 `claimUsesConfiguredLeaseSeconds`、`submitUsesConfiguredDefaultMaxRetries`、`TaskStreamConfigTest`（自定义 stream/group 名称）；E2E 用非默认 stream `taskhub:stream:w5c` / group `w5c-workers`、`batch-limit=20`、`scan-limit=50` 等覆盖启动并全部生效（日志与 Redis 实际 key 核对）。

### 1.6 XAUTOCLAIM 游标 + XTRIM + XGROUP DELCONSUMER（A7/A8 流维护）

- **XAUTOCLAIM next-start 游标**（`PendingMessageReclaimer`）：
  - 按 workerId 维护 `ConcurrentHashMap<String,String>` 游标；每轮把上次返回的 `nextStartId` 作为下一次 `startId`；返回 `0-0` 时重置为从头；`forgetWorker` 在 Worker 退出时清理。
- **安全 XTRIM**（`redis/StreamMaintenance`）：
  - 每 `taskhub.stream.maintenance-interval-ms`（默认 60s）执行一次；
  - 阈值：PEL 非空 → 最小 pending 消息 ID；PEL 为空 → 组 `lastDeliveredId`；组不存在/0-0 → 跳过；
  - 原生 `XTRIM key MINID <阈值>`（精确修剪，非 `~`），只删严格小于阈值的条目，pending 与未投递消息均保留。
- **XGROUP DELCONSUMER 清理死消费者**：
  - 只删"pending==0 **且** 心跳键不存在"的消费者（待补：心跳键 `taskhub:consumer:{group}:{workerId}`，TTL=`consumer-heartbeat-ttl-ms`，Worker 每轮循环与每批处理后刷新；Worker 正常退出主动删键）。
- **实测发现并修正的真实缺陷**：最初用 `XINFO CONSUMERS idle > 阈值` 判死，E2E 中 Redis 6.2 对**存活但空闲阻塞在 XREADGROUP 的 Worker** idle 也持续增长（任务 416 执行 40s 时被误删；之后空闲 worker 12:01:50 也被删）→ 改为心跳键判活，存活 Worker 不再被删（修复后多轮维护均未出现存活消费者清理日志）。`consumer-idle-ms` 属性已废弃并替换为 `consumer-heartbeat-ttl-ms`。
- **证据**（运行 B，stream `taskhub:stream:w5c`，预置：12 条幽灵 PEL + dead-1/dead-2 死消费者）：
  - 游标：`startId=0-0 认领 10 条，nextStart=1798776276057-1` → 下一轮 `startId=1798776276057-1 认领 2 条，nextStart=0-0`；
  - 死消费者清理：dead-1、dead-2 启动首轮即被删；ghost-w5c 在其 12 条 pending 被 XAUTOCLAIM 认领并 ack 后（pending 归零、无心跳键）被删；
  - 存活判定：存活消费者 `LAPTOP-MRGD8U6G-229db6bc` 在心跳 TTL=8s、维护周期=4s 的配置下经历多轮维护与 36s 慢任务后从未被清理；Redis 中仅剩它，心跳键存在；
  - XTRIM：`XLEN 12 → 1`（日志：XTRIM 删除 11 条，minId=最后一条 ID）；XPENDING 归零；后续 100 任务消费后再次修剪到 1 条；
  - 最终构建冒烟：被强杀的旧消费者 `…229db6bc`（心跳键过期、pending=0）在重启首轮被清理，新消费者 `…268479bf` 保留；任务 648 SUCCEEDED。

---

## 2. 测试与验证结果

**测试：`mvn package` 全量 66/66 通过**（真实 MySQL 8.0 + 虚拟机 Redis 6.2.14）：

| 测试类 | 例数 | 变化 |
|---|---|---|
| `TaskMapperTest` | 19 | +2（tryUpdateDispatchMeta CAS 两例、renewLease 一例）且原用例改用 CAS 语义 |
| `OutboxEventMapperTest` | 10 | 不变 |
| `StreamMessageProcessorTest` | 9 | +1（配置化 leaseSeconds；注入 LeaseRenewer 校验注册/注销） |
| `TaskServiceTest` | 5 | +1（配置化 default-max-retries） |
| `StreamDispatcherTest` | 1 | 适配 TaskStreamConfig 注入 |
| `LeaseReclaimerTest` | 4 | 适配构造函数 |
| `LeaseRenewerTest` | 4 | 新增 |
| `TaskStreamConfigTest` | 4 | 新增 |
| `OutboxScannerTest` | 5 | 新增 |
| `StreamMaintenanceTest` | 3 | 新增 |
| `StreamWorkerStopTest` | 2 | 新增 |

**E2E 运行配置说明**（测试专用覆盖，非生产默认）：
- 独立流 `taskhub:stream:w5` / `w5c`，group `w5-workers` / `w5c-workers`；`pending-min-idle-seconds=6`（**小于租约 30s，仅为加速幽灵终态消息的游标验证**，生产应保持 > 租约）；`maintenance-interval-ms=4000`、`consumer-heartbeat-ttl-ms=8000`、`relay/scanner interim=2000` 等均为缩短等待。
- 生产默认值仍在 `application.yml`（min-idle 60s、heartbeat TTL 30s、维护 60s、租约 30s/续租 10s 等）。

**E2E 场景汇总**：

| 缺口 | 场景 | 结果 |
|---|---|---|
| 1 心跳 | 慢任务 40s / 36s 跨租约 | 续租 8 / 7 次，0 次回收，SUCCEEDED retry=0 |
| 2 NOGROUP | 运行中销毁消费组后提交 | Worker 检测 NOGROUP 自动重建组，任务 SUCCEEDED（517、518） |
| 3 优雅停机 | 单测：等待窗口 5s / 0s | stop 等待退出 <4s；超时立即中断 <1s（进程级实测未做，见边界） |
| 4 scanner 竞态 | 两轮 100 任务压测 + 416 实时 CAS 跳过 | 100 任务→100 事件、0 重复补投、100/100 恰好一次（两轮） |
| 5 配置化 | 全量非默认属性启动 | 日志/Redis key/批量/间隔/租约全部生效；单测覆盖配置值 |
| 6 流维护 | 12 条幽灵 PEL + 死消费者 + 旧实例强杀 | 游标 0-0→id 分页认领；死消费者按心跳清理、存活保留；XLEN 12→1；XPENDING 0 |

---

## 3. 未解决 / 仍需注意

1. **进程级优雅停机未实测**：仅有单元测试；Windows 环境难向后台 java 发优雅信号，建议 Linux/容器 SIGTERM 复验（`@PreDestroy` 逻辑已就绪）。
2. **心跳判定依赖 Redis 心跳键**：多 Worker/多实例下每个消费者每轮一次 `SET EX`（≤2s 一次），Redis 压力略增；心跳 TTL 应明显大于续租循环间隔（默认 30s vs ≤2s）。
3. **慢任务执行期间心跳键会过期**：靠"该消费者 pending>0 不删"保护；ack 后立即补刷新心跳（已实现），竞态窗口极小但理论存在（若维护恰在 ack 与刷新之间命中会误删消费者名，Worker 下次 XREADGROUP 会重建，不影响任务正确性）。
4. **scanner 残留重复边界**：仍可能对"WAITING 到期但事件已 SENT 且排队未消费"的任务补投（恢复语义，良性重复由 Worker 消化）；如需彻底消除需持久化"最近一次分发状态"或在队列积压时抑制补投。
5. **第 4 周遗留边界未在本轮处理**：XTRIM 后流中永远保留 1 条（lastDeliveredId 自身）；消费者清理不删有 pending 的死消费者（等任务被回收/认领后再删）；A3 单机 Redis 无 HA/持久化约定、A5 `AlwaysFailHandler` 去留、A9 业务幂等契约、A12 管理面/指标、A13 输入校验 等按 docs/08 清单留待第 5 周及以后。
6. 数据库/Redis 验证仍依赖外部环境（本机 MySQL + 虚拟机 Redis 曾两次离线，测试/验证需 Redis 在线）。

---

## 4. 下一步

- 按 docs/08 清单进入第 5 周 Starter 封装（注意：本轮已提前把配置集中到 `taskhub.*`、心跳/维护/优雅停机等组件化集中，Starter 阶段直接抽象为 `@ConfigurationProperties` 与自动配置即可；`SlowDemoHandler` 等演示处理器随 demo-app 移出 Starter）。
- 补验证：进程级优雅停机（Linux/容器 SIGTERM）；第 3/4 周反向讲解。
