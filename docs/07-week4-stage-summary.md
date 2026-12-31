# TaskHub 第 4 周阶段总结

> 日期：2026-12-31
> 状态：代码实现完成（4-M1–M5）；**测试 44/44 通过**；端到端与故障注入 7 项有实测证据；未完成：Redis 掉线提交验证（第 3 周遗留）、两周反向讲解、XTRIM、心跳续租。

## 1. 本周靶子与达成情况

| 第 4 周靶子 | 实现 | 运行时证据 |
|---|---|---|
| 持有者失联可回收（任务行层） | ✅ `LeaseReclaimer` + 回收 SQL + `idx_lease` | ✅ 任务 223 回收→退避→SUCCEEDED；224 耗尽→DEAD |
| 消息层失联可回收（PEL 层） | ✅ `PendingMessageReclaimer`（Lettuce 原生 XAUTOCLAIM）+ Worker 接入 | ✅ 幽灵消费者 PEL 消息 60s 后被认领 → 终态跳过 ack → XPENDING 归零 |
| relay 多实例 | ✅ `owner`/`claimed_at` + owner 守卫 + `resetStaleSending`；去掉启动全量重置 | ✅ 过期 SENDING 被接管转发；双实例同时抢占 60 任务（30/25 条）全部成功 |
| 批量拉取 + 多 Worker 并发 | ✅ 线程数/batch 可配；每线程独立 workerId | ✅ 单实例 4 线程：100 任务约 6s 全 SUCCEEDED、每任务恰好 1 次成功、4 线程 24/26/25/25；双实例 60 任务 41/19 |
| `dispatch_count` 封顶 | ✅ scanner 过滤 `dispatch_count < 20` | ✅ 任务 225（dispatch_count=20）静置后事件数 0，保持 WAITING |

## 2. 已完成成果

**设计文档**：docs/06（租约回收、XAUTOCLAIM、relay 多实例、批量并发、封顶；含知识地图、SQL、异常场景、边界、验证证据）

**代码模块**：

- **4-M1 租约回收**：`sql/V4__week4_lease_and_relay_owner.sql`（outbox owner/claimed_at、task idx_lease）；`schema.sql` 同步；`claim` 租约截止改由数据库时钟计算（`DATE_ADD(NOW(), INTERVAL #{leaseSeconds} SECOND)`）；`TaskMapper`：`selectExpiredProcessing` / `markReclaimedRetry` / `markReclaimedDead`；`lease/LeaseReclaimer`（每 5s，回收消耗 retry_count、耗尽转 DEAD、守卫含租约过期）
- **4-M2 XAUTOCLAIM**：`redis/PendingMessageReclaimer`（Spring Data Redis 3.2.5 无 XAUTOCLAIM API，走 Lettuce 原生 `xautoclaim`，返回 `MapRecord` 复用同一分支表）；`StreamWorker` 每 5s 认领一次闲置 PEL 消息（阈值 `pending-min-idle-seconds=60` > 租约 30s）
- **4-M3 relay 多实例**：`OutboxEvent` 增 `owner/claimedAt`；`OutboxEventMapper` 全部迁移带 owner 守卫；`resetStaleSending(leaseSeconds)` 替换 `resetOrphanSending`；`OutboxRelay` 生成 relayId、每轮先回收过期 SENDING、只取回自己 owner 的批次、markSent/revert 影响 0 行视为所有权被接管并跳过
- **4-M4 批量 + 多线程**：`StreamWorker` 支持 `taskhub.worker.threads`（默认 1，可用 `WORKER_THREADS` 覆盖）个消费线程与 `batch-size`（默认 10）批量拉取；每线程独立 workerId
- **4-M5 封顶**：`OutboxScanner` 读 `taskhub.scanner.max-dispatch-count`（默认 20）传给 `selectDueWaiting`
- 配置集中在 `application.yml` 的 `taskhub.*`；`test` profile 下 relay/scanner/reclaimer/worker 均不启动

## 3. 验证证据

**测试**：`mvn test` **44/44 通过**（真实 MySQL 8.0.42 + 虚拟机 Redis 6.2.14；V4 迁移已执行）：

| 测试类 | 例数 |
|---|---|
| `TaskMapperTest` | 17 |
| `OutboxEventMapperTest` | 10 |
| `StreamMessageProcessorTest` | 8 |
| `TaskServiceTest` | 4 |
| `LeaseReclaimerTest` | 4 |
| `StreamDispatcherTest` | 1 |

**端到端 / 故障注入**（详见 docs/06 第 8 节）：

| 场景 | 证据（摘要） |
|---|---|
| 租约回收（可重试） | 任务 223：ghost-worker 过期租约 → 回收 retry 1/3 退避 → scanner → relay → SUCCEEDED（retry_count=1） |
| 租约回收（耗尽） | 任务 224（retry_count=2/3）→ DEAD，last_error 保留"第 3 次尝试耗尽重试" |
| 过期 SENDING 接管 | 事件 128（dead-relay，claimed_at 120s 前）→ resetStaleSending 1 条 → 重转发 → 任务 226 SUCCEEDED |
| 投流封顶 | 任务 225（dispatch_count=20）保持 WAITING，事件 0 条 |
| XAUTOCLAIM | 幽灵消费者 PEL 消息 `1798691251428-0`（taskId 222 已 SUCCEEDED）60s 后被认领 → ack+跳过；XPENDING 0 |
| 单实例 4 线程并发 | 100 任务（227–326）约 6s 全 SUCCEEDED；每任务 1 次成功；4 线程 24/26/25/25；0 守卫失败 |
| 双实例 relay + Worker | 60 任务（327–386）约 5s 全 SUCCEEDED；两 relay 同时抢占（30/25 条）；执行分布 8080=41、8081=19；事件 62 条全 SENT |
| 第 3 周欠账：fail-demo | id=387：retry 0→1→2 → DEAD（约 12s），dispatch_count=3，last_error 保留 |

**观察到的良性竞态**：压力下 scanner 补投出现 2 次重复事件（60 任务 62 条事件；任务 226 额外补投 1 次）——`selectDueWaiting` 读到 WAITING 后、写事件前任务已完成。多出的消息被 Worker 终态跳过，成功日志每任务仍恰好 1 次，**无重复执行**。

## 4. 未解决问题（诚实清单）

1. **Redis 运行中掉线时提交不丢**（第 3 周遗留）：仍未验证（需在 VM 内停 Redis 容器后按既定顺序执行）。
2. **反向讲解**：第 3 周 6 题 + 第 4 周检验题均未做。
3. **心跳续租未做**：租约固定 30s，处理器必须显著快于租约；超时任务会被误回收并消耗一次重试预算（at-least-once 下可能重复执行）。
4. **回收计入 `retry_count`**：慢任务与真崩溃共享同一预算；若后续需要区分，可加 `reclaim_count` 列。
5. **scanner 补投竞态**：会偶发多为已成功任务补投事件（多一条消息，被终态跳过）；不是错误，但可用"补投前复查状态"减少冗余。
6. **XAUTOCLAIM 未用 next-start 游标**：每轮从 `0-0` 取一笔 batch（默认 10）；PEL 规模大时扫描效率需改为游标分页。
7. **XTRIM 流裁剪**仍未做（部署期课题）。
8. **V4 迁移脚本不可重复执行**（与 V3 相同，属预期）。

## 5. 技术决策（本周新增）

- 租约截止用 DB 时钟 `NOW()+INTERVAL`（与回收条件同源），不依赖应用与数据库时钟一致
- 回收 = 守卫 UPDATE + retry_count+1 + 退避 + 清所有权；回收只改任务行、不写流（XADD 作者唯一：relay）
- 回收守卫含 `lease_deadline < NOW()`：持有者抢先提交成功则回收影响 0 行（结果优先）；回收先成功则旧提交被守卫拒绝、不 ack → 重投
- XAUTOCLAIM（消息层）与租约回收（任务行层）职责分离：前者清"已终态未 ack"的僵尸 PEL，后者救"PROCESSING 卡死"
- PEL 闲置阈值 60s > 租约 30s：宁晚不抢活持有者
- Spring Data Redis 3.2.5 未暴露 XAUTOCLAIM → 经 `RedisCallback` 调 Lettuce 原生 `xautoclaim`，封装在 `PendingMessageReclaimer`
- relay 多实例：owner + claimed_at 构成 SENDING 租约；所有迁移带 owner 守卫；去掉启动全量重置（否则抢走存活实例事件）
- 多 Worker：线程数可配、每线程独立 workerId（同组竞争）；批量 COUNT=10
- `dispatch_count` 封顶 20 = 停止自动补投、留在 WAITING 供排查（不能把"无消费者"判成任务失败）

## 6. 下一阶段任务

1. 第 5 周：`taskhub-spring-boot-starter` 封装（自动配置、`@ConditionalOnMissingBean`、`@ConfigurationProperties`、SPI 处理器注册、线程池生命周期、自动配置测试）
2. 补验证欠账：Redis 运行中掉线提交不丢；反向讲解（第 3 周 6 题 + 本周下方检验题）
3. 可选改进：心跳续租、XAUTOCLAIM next-start 游标、scanner 补投前复查状态、XTRIM

## 7. 反向讲解检验（第 4 周，待学员作答）

1. 租约回收为什么把"回收"也算进 `retry_count`？如果不计数，一个让 Worker 必崩的任务会发生什么？代价是什么（提示：慢任务）？
2. 租约回收与 XAUTOCLAIM 各自治什么病？为什么 PEL 闲置阈值（60s）必须大于租约（30s）？如果反过来（阈值 10s < 租约 30s）会发生什么？
3. relay 多实例为什么必须去掉"启动时把全部 SENDING 重置为 PENDING"？`owner + claimed_at` 的 SENDING 租约如何保证两个 relay 不双抢、旧实例不会破坏新状态？
4. 回收 UPDATE 的守卫为什么要包含 `lease_deadline < NOW()` 与 `status='PROCESSING'`？扫描到回收之间，原持有者恰好提交 SUCCEEDED 会怎样？反过来回收先成功会怎样？
5. 为什么 `dispatch_count` 达到封顶后选择"停止补投、留 WAITING"而不是"转 DEAD"？

## 进展日志

- 2026-12-31：第 4 周实现（4-M1–M5）：租约回收、XAUTOCLAIM、relay 多实例（owner/claimed_at）、批量拉取、多 Worker 线程、dispatch_count 封顶；mvn test 44/44 通过；端到端/故障注入 7 项有证据（含顺带补跑 fail-demo 重试→死信）；Redis 掉线提交与两周反向讲解仍待做。文档 docs/06、docs/07 成文并推送 GitHub。
