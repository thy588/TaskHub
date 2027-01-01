# TaskHub 设计记录 04：第 3 周——Outbox + 失败重试 + 死信

> 日期：2026-12-30（第 3 周）
> 状态：设计定稿，待实现（实现排期见第 9 节）

## 1. 问题背景

第 2 周遗留两个"滞留洞"和一个 defer 的失败分支：

- **洞 A（提交侧）**：submit 里"库已提交、XADD 前"崩溃 → 任务行 WAITING，流里无消息 → 永久滞留
- **洞 B（降级侧）**：未注册类型释放 claim 回 WAITING + ack → 活回去了，指派单销案了 → 永久滞留
- **失败分支 defer**：处理器抛异常时"不 ack 留 PEL"只是应急，重试机制（计数、退避、终止）未实现

朴素解法"把 XADD 放进同一个事务"行不通：MySQL 事务管不到 Redis，跨系统无原子提交（无协调者）。问题重新表述为：**两个系统无法原子写时，如何保证"任务需要被分发"的意图永不丢失？**

## 2. 初始理解（学员方案要点）

- 防重转发：先查"是否已转发"标志再转发（方向对，但先查后写是非原子竞态——第 1 周同类问题）
- 退避公式：独立推导出指数退避 + 全抖动（full jitter），k=min(次数,10)，基准 1 秒——正确且完整
- 失败分支：ack 纪律答对（不 ack 留 PEL）；但只提 retry_count 一个字段，缺退避时钟与状态回归
- 困惑点（教学后澄清）：PEL 是组级清单条目记名；消息存在性 ≠ 指派性；Outbox 事件自包含原则

## 3. 补充的知识

1. **Outbox 核心转换**：跨系统原子写做不到 → 同库双行事务做得到（task + outbox_event 同事务提交，意图固化）；Redis 写入降级为"可重试的异步转发"
2. **三态机 PENDING→SENDING→SENT**：SENDING 表示"已抢到、结局未知"，让崩溃可见；CAS 抢占防并发，启动重置防孤儿
3. **崩溃窗口下移**：双写的"库-流之间"窗口 → Outbox 的"XADD 后-标 SENT 前"窗口；后者意图已固化，重启即恢复
4. **重复转发不可避免**：源头去重不可能（流无内容查重；消息 ID 存储本身在同一窗口内）。接受"至少一次转发"，下游幂等消化
5. **对称公式**：第 2 周"至少一次投递 + 消费端幂等"；第 3 周"至少一次转发 + 同一个下游幂等"——消化重复的机制是同一个 Worker 分支表
6. **全抖动指数退避**：delay = random(0, 2^min(k,10)) 秒；增长给下游恢复时间，抖动防重试风暴（惊群）
7. **两个计数器分工**：retry_count（执行失败，Worker 侧）/ dispatch_count（投流尝试，scanner 侧）
8. **路 B 的 ack 选择**：失败后转 WAITING + 退避 + ack，重试由 scanner 统一触发（可控），不依赖第 4 周才有的 PEL 重投递

## 4. 最终方案

### 4.1 数据模型

**新增 outbox_event 表**（事件行自包含：relay 转发零额外查询）：

```sql
CREATE TABLE IF NOT EXISTS outbox_event (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    task_id     BIGINT UNSIGNED NOT NULL COMMENT '关联任务（排查用，转发逻辑不依赖它）',
    status      VARCHAR(16)     NOT NULL COMMENT 'PENDING/SENDING/SENT',
    payload     TEXT            NOT NULL COMMENT '转发所需全部内容（提交时刻快照，如 {"taskId":23}）',
    created_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    last_error  VARCHAR(1024)        NULL COMMENT '转发失败原因',
    PRIMARY KEY (id),
    KEY idx_outbox_scan (status, created_at),
    KEY idx_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Outbox 事件表：提交与分发的原子桥梁';
```

**task 表变更**：

```sql
ALTER TABLE task
    ADD COLUMN dispatch_count   INT          NOT NULL DEFAULT 0 COMMENT '投流次数（scanner 退避计数）',
    ADD COLUMN last_dispatch_at DATETIME          NULL COMMENT '上次投流时间（scanner 冷却）';
```

**claim 守卫升级**（追加退避条件）：

```sql
UPDATE task SET status='PROCESSING', owner=#{owner}, lease_deadline=#{leaseDeadline}
WHERE id=#{id} AND status='WAITING' AND next_execute_time <= NOW()
```

### 4.2 submit 改造（Outbox 化）

```java
@Transactional  // 事务回归：两个写操作都是 MySQL，同库事务管得住
public Task submit(...) {
    // 幂等三重保障不变（SELECT 快速路径 → INSERT → 唯一约束兜底）
    // INSERT task 后：INSERT outbox_event(status=PENDING, payload={"taskId":id})
    // 不再 XADD！XADD 的唯一作者变为 relay
}
```

副作用：幽灵消息分支在提交路径上从此不可能（事件行与任务行同生共死，事件存在 ⇒ 任务存在）。分支保留作防御（重放/人工场景）。

### 4.3 relay（转发器，职责 1）

```
启动时（一次）：UPDATE outbox_event SET status='PENDING' WHERE status='SENDING'   -- 孤儿重置
每 5 秒（@Scheduled）：
  A. 抢占：UPDATE ... SET status='SENDING' WHERE status='PENDING' ORDER BY created_at LIMIT 50   -- CAS
  B. 逐条：XADD payload → 成功：标 SENT；失败（Redis 不可用）：回 PENDING + last_error
```

- 单实例假设（本周）；多实例需 owner 列（第 4 周）
- 所有 XADD 的唯一作者 = relay（scanner 只写事件，不直写流）

### 4.4 scanner（补救扫描器，职责 2）

```
每 5 秒：
  1. 查询到期任务：SELECT * FROM task WHERE status='WAITING' AND next_execute_time <= NOW()
  2. Java 侧过滤（两个）：
     a. 冷却：last_dispatch_at == null || now - last_dispatch_at >= backoff(dispatch_count)
     b. 防风暴：无 PENDING/SENDING 事件（countPendingByTaskId == 0）
  3. 对通过者（同一事务）：
     - INSERT outbox_event(PENDING, payload={"taskId":id})
     - UPDATE task SET dispatch_count=dispatch_count+1, last_dispatch_at=NOW() WHERE id=?
```

扫描条件收敛为：`WAITING ∧ next_execute_time ≤ NOW()`；冷却由 last_dispatch_at + dispatch_count 表达。

### 4.5 失败分支（路 B）与耗尽路径

处理器执行抛异常后（Worker 侧）：

```
newCount = retry_count + 1
if (newCount >= max_retries) {
    守卫提交 DEAD：UPDATE task SET status='DEAD', last_error=#{err}
                    WHERE id=? AND owner=? AND status='PROCESSING'   → ack
} else {
    守卫提交退避：UPDATE task SET status='WAITING', retry_count=retry_count+1,
                    next_execute_time=#{now+backoff(newCount)}, owner=NULL, lease_deadline=NULL
                    WHERE id=? AND owner=? AND status='PROCESSING'   → ack
}
```

- ack 纪律不变：只有守卫提交成功（影响行数 1）才 ack；rows=0（所有权中途丢失）不 ack
- 语义：max_retries = 最大执行次数（含首次），retry_count 记录失败次数
- 退避由 scanner 的到期扫描自然触发重投（claim 守卫的 next_execute_time 条件兜底）

### 4.6 降级升级 (c)

未注册类型：claim 后查名录为空 → 守卫提交 DEAD（last_error="未注册处理器: {type}"）→ ack。释放 claim（releaseClaim）保留，第 4 周租约监管者复用。

### 4.7 退避工具

```java
backoffSeconds(k) = ThreadLocalRandom.current().nextInt(0, 2^min(k, 10))   // 全抖动，[0, 2^k) 秒
```

执行侧重试（k=retry_count）与投流侧重试（k=dispatch_count）共用同一公式。

### 4.8 数据链走查（submit → 执行）

```
submit（事务）：task(WAITING) + outbox_event(PENDING) 同生共死
relay：PENDING→SENDING(CAS) → XADD → SENT
组投递：消息 {taskId} → Worker
Worker：读库分支 → claim(守卫+退避条件) → 处理器执行 → markSucceeded(守卫) → ack
失败路径：markFailedRetry/markDead(守卫) → ack → scanner 到期重投
补救路径：scanner 扫 WAITING 到期 ∧ 冷却 ∧ 无活跃事件 → 写事件 → relay 转发
```

## 5. 权衡取舍

- **意图固化 vs 即时转发**：选同库事务固化 + 异步转发；跨系统原子写不可得
- **事件自包含 payload**：转发零查询、快照语义；代价是事件行与任务行数据冗余一份 taskId（可接受）
- **三态而非布尔**：SENDING 让崩溃可见；代价是多一次状态流转
- **路 B（ack + scanner 重投）vs 路 A（不 ack 等 PEL 重投递）**：选 B——重试触发可控，不依赖第 4 周的 XAUTOCLAIM
- **scanner 防风暴过滤**：排除已有 PENDING/SENDING 事件的任务，避免 relay 停机后的事件洪峰
- **relay 单实例**：本周简化；多实例需 owner 列（第 4 周）
- **重复转发不源头去重**：不可能（无内容查重、消息 ID 存储同窗口），下游幂等消化
- **【定稿修正】**上一轮曾提出"next_execute_time 是两个计数器的共同语言"——整合时发现冲突：scanner 若用它做冷却闸，会把时间写到未来，worker 立即 claim 反被守卫拒绝。修正为双字段分工：next_execute_time 只管执行侧退避（失败分支写），scanner 冷却用 last_dispatch_at + dispatch_count

## 6. 关键异常场景

| 场景 | 处理 |
|---|---|
| 库提交后、XADD 前崩溃（洞 A） | 不可能发生：XADD 已从 submit 移除；事件行与任务行同事务 |
| relay 死在 XADD 后、标 SENT 前 | 启动重置 SENDING→PENDING → 重转发 → 重复消息 → 分支表消化（SUCCEEDED 跳过 / claim 互斥） |
| relay 并发抢同一事件 | CAS 抢占，影响行数定胜负 |
| Redis 停机时提交 | 任务+事件正常落库；relay 重试至恢复；任务不丢 |
| 处理器执行失败 | 路 B：退避回 WAITING + ack；scanner 到期重投 |
| 重试耗尽 | 守卫提交 DEAD + last_error + ack |
| 未注册类型 | 降级 (c)：直接 DEAD + last_error + ack（热环从源头消失） |
| 遗留滞留任务（如 24 号） | scanner 扫到 → 事件 → relay → Worker → 降级 (c) 转 DEAD（历史自动止血） |
| scanner 与 PEL 未投递消息重叠 | 良性重复消息，claim 守卫互斥，ack+跳过 |
| 消息未到退避期却被投递（病理） | claim 守卫 next_execute_time 条件拦截 → ack+跳过 → scanner 到期重投，自愈 |

## 7. 测试验证结果

**3-M1 至 3-M5 代码全部实现；测试 31/31 通过；端到端与 3 项故障注入已有实测证据；2 项验证当时未完成——第 4 周补验：重试→死信端到端已通过（fail-demo，任务 id=387：retry 0→1→2 → DEAD，last_error 保留），仅剩"Redis 运行中掉线时提交不丢"未验证。**

### 已实现

- **3-M1 持久层**：`schema.sql`（outbox_event 表 + task 两新列）、`sql/V3__week3_outbox.sql`（既有库一次性迁移）、`OutboxEvent` / `OutboxEventStatus`、`OutboxEventMapper`（insert / selectById / claimPending / selectSending / markSent / revertToPending / resetOrphanSending / countActiveByTaskId）、`TaskMapper` 扩展（claim 退避条件、markFailedRetry、markDead、selectDueWaiting、updateDispatchMeta）
- **3-M2 提交改造**：`TaskService.submit` 事务回归（同事务写 task + outbox_event），撤掉直接 XADD；`StreamDispatcher` 改为 `dispatchPayload(String payloadJson)`（relay 唯一 XADD 作者）；幂等表达落地方案 B（去掉 SELECT 快速路径，见 docs/01 第 9.3 节）
- **3-M3 relay**：`outbox/OutboxRelay`——`@PostConstruct` 孤儿重置 + `@Scheduled(fixedDelay=5000)` 抢占/转发/标记循环（失败回退 PENDING + last_error）
- **3-M4 scanner + 退避**：`util/BackoffUtil`（全抖动指数，`random(0, 2^min(k,10))` 秒）、`outbox/OutboxScanner`——到期扫描 + 冷却过滤 + 防风暴过滤 + 单任务事务写事件与投流元数据
- **3-M5 Worker 失败分支 + 降级 (c)**：`StreamMessageProcessor` 执行异常走路 B（退避三元组 + ack；耗尽转 DEAD + ack；守卫失败不 ack）；未注册类型直接 `markDead`
- 启用 `@EnableScheduling`；relay / scanner 均 `@Profile("!test")`，与 StreamWorker 一致
- 演示处理器 `handler/impl/AlwaysFailHandler`（`task_type=fail-demo`，每次抛异常）——仅为重试/死信取证而加

### 已验证（实测证据，2026-12-30）

**测试**：`mvn test` **31/31 通过**（真实 MySQL + 虚拟机 Redis），修复后连跑两次结果稳定。

| 测试类 | 例数 | 覆盖 |
|---|---|---|
| `OutboxEventMapperTest` | 7 | 三态流转、CAS 抢占与 limit、孤儿重置、防风暴计数、SENT 终态 |
| `TaskMapperTest` | 11 | claim 退避闸门（未到期拒绝/到期放行）、退避三元组、所有权守卫、DEAD、到期扫描、投流元数据独立性 |
| `StreamMessageProcessorTest` | 8 | 分支表、未注册转 DEAD、异常退避 + ack、守卫失败不 ack |
| `TaskServiceTest` | 4 | 方案 B：重复提交撞唯一索引 → 复查返回且不写事件；新提交同事务写 PENDING 事件 |
| `StreamDispatcherTest` | 1 | `dispatchPayload` 消息体内容 |

**端到端**（本地 MySQL 8.0 + 虚拟机 Redis 6.2.14）：

| 场景 | 结果 | 证据 |
|---|---|---|
| Outbox 完整链路 | ✅ | 任务 134（send-email）：POST → 事件 PENDING → relay 转发 → Worker → SUCCEEDED；事件表 3 条全部 SENT |
| 历史滞留自动止血 | ✅ | 第 2 周滞留的 6/7/24 号被 scanner 补投（`dispatch_count=1`）：6 号 SUCCEEDED；7/24 号（未注册类型）转 DEAD，`last_error="未注册处理器: sms"` |
| 降级 (c) 未注册转 DEAD | ✅ | 任务 135（sms）提交后直接 DEAD，无热环 |
| relay 崩溃窗口 | ✅ | 注入事件 49 为 SENDING（模拟 XADD 成功、标 SENT 前宕机）→ 重启后 `resetOrphanSending` 影响 1 行 → relay 重转发 1 条（产生重复消息）→ Worker 读库见 SUCCEEDED → **ack+跳过，未重复执行** |

### 未验证（诚实清单）

1. **重试→死信端到端**：`AlwaysFailHandler` 已实现并打包，但验证时虚拟机 Redis 掉线、应用 fail-fast 未能启动，任务未提交成功。**"可重试"这一靶子目前只有单测证据，没有运行时证据。**
2. **Redis 停机时提交不丢**：未执行。另有一处设计澄清——`TaskStreamConfig` 启动 fail-fast，Redis 不在线时应用起不来，因此该场景只能验证"**运行中 Redis 掉线**"：应用已启动 → 停 Redis → 提交（提交路径不碰 Redis，任务+事件照常落库）→ 恢复 Redis → relay 重试转发。
3. **第 3 周反向讲解**（docs/05 第 7 节 5 题）未做。
4. **流裁剪、relay 多实例、dispatch_count 封顶**：第 4 周课题，见第 8 节。

### 实现中与定稿的差异（需知悉）

1. **【缺陷修复】提交路径不再写 `next_execute_time`，留 NULL = 立即可执行**：集成测试实测发现 MySQL `DATETIME`（无小数秒）写入带小数秒的值会**四舍五入到下一秒**（实测 `17:46:27.700` → `17:46:28`），导致 M1 新增的 `next_execute_time <= NOW()` 闸门在约半秒内不成立，任务刚提交就可能领不到（靠 scanner 自愈，但白跑一轮）。NULL 由 claim / selectDueWaiting 的 `IS NULL` 分支处理，彻底不依赖应用与数据库的时钟。
2. **claim 的退避条件写成 `(next_execute_time IS NULL OR next_execute_time <= NOW())`**：定稿写的是裸 `next_execute_time <= NOW()`，但该列可空，NULL 参与比较得 NULL → 恒不成立，历史上 `next_execute_time` 为 NULL 的行会被永久拒领。
3. **relay 抢占采用"批量 CAS + 再查 SENDING"两步**（定稿第 4.3 节即此形态）。前提是单实例 + 启动孤儿重置；多实例化需 owner 列（第 4 周）。
4. **scanner 的补投写库用 `TransactionTemplate` 逐任务提交**，而非整批一个事务：单条失败不牵连其余任务。
5. **`submit` 标注 `@Transactional(noRollbackFor = DuplicateKeyException.class)`**：方案 B 下重复提交全部走异常流，catch 分支需要在同一事务里复查（MySQL 唯一键冲突不中止事务，但 Spring 默认会标记 rollback-only）。
6. **幽灵消息注释已更正**：原注释写"投流成功而写库失败"，在 Outbox 设计下该因果不成立（事件与任务同事务，事件存在 ⇒ 任务存在），注释改为防御性场景说明。

## 8. 尚未掌握 / 后续展开

- relay 多实例化（outbox_event 加 owner 列 + CAS 防争抢）——第 4 周
- PEL 重投递可控化（XAUTOCLAIM）与租约监管者——第 4 周
- dispatch_count 无上限增长（投流失败循环）的封顶——第 4 周压测后定
- 流裁剪（XTRIM MAXLEN/MINID，避开未投递消息）——部署期课题
- submit 的 A/B/C 表达修正：**已定方案 B**（2026-12-30，见 docs/01 第 9.3 节）

## 9. 实现排期（模式 C：一次一个模块）

| 模块 | 职责 | 关键输入/输出 | 验收标准 |
|---|---|---|---|
| 3-M1 持久层扩展 | outbox_event 表+实体+Mapper；task 两新列；claim 退避条件；markFailedRetry/markDead/selectDueWaiting/updateDispatchMeta | schema + DDL；Mapper 方法 | 编译通过；Mapper 集成测试（真实 MySQL） |
| 3-M2 提交改造 | submit 事务化（task+event 同事务）；撤直接 XADD；StreamDispatcher 改 dispatchPayload(payload) | submit 请求 | 单测：两行同事务；重复提交不产生事件 |
| 3-M3 relay | 启动孤儿重置 + 抢占-转发-标记循环 | outbox PENDING 事件 | M2 积压事件真实转发上流；杀进程故障注入 → 重复转发被消化 |
| 3-M4 scanner + BackoffUtil | 到期扫描 + 冷却 + 防风暴过滤 + 写事件/更新投流元数据 | task 表 | 扫描条件单测；遗留 24 号自动重投→转 DEAD 端到端 |
| 3-M5 Worker 失败分支 + 降级 (c) | 异常→退避三元组+ack；耗尽→DEAD；未注册→DEAD | 处理器执行结果 | 分支单测；失败处理器三次执行转 DEAD 端到端 |
| 3-M6 故障验证 + 收尾 | Redis 停机提交不丢；relay 崩溃窗口；重试端到端；未注册转 DEAD；docs/05 阶段总结；反向讲解 | 故障注入 | 四项故障注入证据 + 阶段总结推送 GitHub |

排序理由：M1 是地基；M2 接入 Outbox（此时事件积压为预期中间态）；M3 疏通转发；M4 接上补救；M5 完善消费侧失败语义；M6 用故障注入证明整个第 3 周的靶子（不丢、可重试、有死信）。

## 进展日志

- 2026-12-30：第 3 周设计定稿（Outbox + 路 B 重试 + 降级 (c) + 双计数器退避）。定稿过程中修正一处整合错误：next_execute_time 单字段双闸冲突 → last_dispatch_at/dispatch_count 与 next_execute_time 分工。实现排期 M1–M6 待启动。
- 2026-12-30：**3-M1 至 3-M5 代码实现完成**（持久层 / submit Outbox 化 / relay / scanner+BackoffUtil / Worker 失败分支与降级 c）。
- 2026-12-30：执行既有库迁移（`sql/V3__week3_outbox.sql`）→ **全量测试 31/31 通过**（真实 MySQL + 虚拟机 Redis，修复后连跑两次稳定）。测试中发现并修复一个真实缺陷：MySQL `DATETIME` 写入带小数秒会四舍五入到下一秒，导致 `next_execute_time <= NOW()` 闸门偶发拒绝刚提交的任务；修法是提交路径留 NULL = 立即可执行。
- 2026-12-30：端到端与故障注入验证 4 项通过（Outbox 完整链路、历史滞留自动止血、降级 c 转 DEAD、relay 崩溃窗口重复转发被消化）。**未完成 2 项**：重试→死信端到端（验证时 Redis 掉线、应用 fail-fast 未启动）、Redis 运行中掉线时提交不丢。
- 2026-12-30：submit 幂等表达**拍板方案 B**（去掉 SELECT 快速路径），已实现并通过测试。
- 2026-12-31：第 4 周期间补验"重试→死信端到端"——fail-demo（id=387）retry 0→1→2 约 12s 转 DEAD，dispatch_count=3，last_error 保留；本项从"未完成"划掉。仍剩：Redis 运行中掉线时提交不丢。
