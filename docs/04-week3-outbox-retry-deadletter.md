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

待实现后补充（模块 3-M1 至 3-M6 的验收证据）。

## 8. 尚未掌握 / 后续展开

- relay 多实例化（outbox_event 加 owner 列 + CAS 防争抢）——第 4 周
- PEL 重投递可控化（XAUTOCLAIM）与租约监管者——第 4 周
- dispatch_count 无上限增长（投流失败循环）的封顶——第 4 周压测后定
- 流裁剪（XTRIM MAXLEN/MINID，避开未投递消息）——部署期课题
- submit 的 A/B/C 表达修正仍待拍板（方案 B 可顺带解决 SELECT 性能问题）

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
