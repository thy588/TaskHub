# TaskHub 设计记录 01：任务模型与状态机

> 日期：2026-12-27（第 1 周）
> 状态：设计定稿，待实现

## 1. 问题背景

TaskHub 的核心目标：任务提交后，无论服务宕机、消息重复、消费者崩溃，任务最终都能被正确执行且只执行一次。

第一个要解决的问题：任务的数据模型与状态机。任务跨进程、跨时间执行，Worker 执行时服务可能已重启，系统只能依据数据库里持久化的任务记录判断"这个任务到底算不算完成、要不要重新执行"。

## 2. 初始理解（学员第一版方案）

- 状态：等待消费 → 已消费 → 终止；等待与已消费可互转；终止不可逆。
- 字段：全局唯一字段（判别重复提交）、消费者标识字段。

评审发现：
- "已消费"含义模糊（正在执行 / 执行完成混淆）；
- 缺少执行失败路径；
- 终态未拆分（成功 vs 永久失败混装）；
- 等待↔执行中互转的触发条件未定义。

第二版方案补充了：执行中状态、监管者 + 空闲阈值回收机制、可变重试间隔、时间戳字段、任务内容。

## 3. 补充的知识

1. **任务状态机**：任意时刻任务处于且仅处于一个状态；非法转换必须被拒绝。状态是宕机后判断任务命运的唯一持久化依据。
2. **状态变更的原子性**：不能"读出→内存改→写回"，必须是数据库层面的原子操作。
3. **原子抢占（条件更新 / CAS）**：`UPDATE ... WHERE status='WAITING' AND next_execute_time <= NOW()`，以影响行数判定抢占胜负。优于 `SELECT ... FOR UPDATE`（后者需显式事务且持锁更久）。
4. **租约（lease）**：消费者领取任务 = 获得有期限的所有权；超时未续租则被监管者回收。租约需要绝对截止时间字段。
5. **重试配套字段**：重试次数 + 下次可执行时间（退避算法计算间隔，数据库存绝对时间）。
6. **终态拆分**：成功与永久失败（死信）语义不同，永久失败须保留现场供排查。

## 4. 最终方案

### 4.1 状态机

状态：
- `WAITING`：已创建，等待被领取（可领取条件：next_execute_time <= 当前时间）
- `PROCESSING`：已被消费者领取，租约生效
- `SUCCEEDED`：终态，执行成功，结果已落库
- `DEAD`：终态，重试耗尽（死信），保留最后错误信息

转换：

| 转换 | 触发条件 | 动作 |
|---|---|---|
| → WAITING | 任务提交 | 幂等键查重（唯一约束兜底） |
| WAITING → PROCESSING | Worker 抢占 | 条件 UPDATE（status=WAITING AND next_execute_time<=now），写 owner、lease_deadline；影响行数=1 者胜出 |
| PROCESSING → SUCCEEDED | 执行成功 | 写结果，状态落库即终态（第 2 周起 ack 在其后） |
| PROCESSING → WAITING | 执行失败且 retry_count < max_retries | retry_count+1，next_execute_time=now+退避间隔，清 owner |
| PROCESSING → DEAD | 执行失败且 retry_count ≥ max_retries | 记录 last_error（终态） |
| PROCESSING → WAITING | 租约超时 | 监管者回收：清 owner、lease_deadline；retry_count 不变 |

### 4.2 关键纠正（定稿时的必要修正）

学员原方案："重试次数达到阈值后，任务进入等待消费，由监管者回收"。

**这是错误的**：若重试耗尽的任务回到 WAITING，它会被再次领取、再次失败、再次回到 WAITING——无限循环，阈值形同虚设。正确规则：重试耗尽 → 进入终态 `DEAD`。

同时明确两条不同路径：
- **回收（reclaim）**：针对"失联"（崩溃/卡死），不增加 retry_count；
- **重试失败（retry failure）**：针对"执行失败"，才计数并退避。

### 4.3 表结构

```sql
CREATE TABLE task (
  id                BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  idempotency_key   VARCHAR(64)     NOT NULL COMMENT '幂等键，重复提交直接拒绝',
  task_type         VARCHAR(64)     NOT NULL COMMENT '任务类型，路由到对应处理器',
  payload           TEXT            NOT NULL COMMENT '任务内容（JSON）',
  status            VARCHAR(16)     NOT NULL COMMENT 'WAITING/PROCESSING/SUCCEEDED/DEAD',
  owner             VARCHAR(64)          NULL COMMENT '当前持有者（worker 标识）',
  lease_deadline    DATETIME             NULL COMMENT '租约截止时间',
  retry_count       INT           NOT NULL DEFAULT 0 COMMENT '已重试次数',
  max_retries       INT           NOT NULL DEFAULT 3 COMMENT '重试阈值',
  next_execute_time DATETIME          NULL COMMENT '下次可执行时间（退避）',
  last_error        VARCHAR(1024)      NULL COMMENT '最后错误信息（死信排查）',
  result            TEXT               NULL COMMENT '执行结果',
  created_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_idempotency (idempotency_key),
  KEY idx_dispatch (status, next_execute_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='异步任务表';
```

字段与可靠性目标的映射：

| 字段 | 可靠性目标 |
|---|---|
| id | 唯一标识任务 |
| idempotency_key（唯一索引） | 识别重复提交 |
| task_type | 路由到正确处理器 |
| payload | 任务内容，不丢数据 |
| status | 状态机载体，宕机恢复的判断依据 |
| owner + lease_deadline | 所有权/租约：防并发重复执行、故障发现 |
| retry_count + max_retries | 判断继续重试还是进死信 |
| next_execute_time | 支撑退避与延迟调度 |
| last_error | 可排查（死信现场） |
| created_at / updated_at | 超时回收、问题排查 |

索引 `idx_dispatch (status, next_execute_time)` 服务于领取查询：`WHERE status='WAITING' AND next_execute_time <= NOW()`。

### 4.4 写入前验权（防重复执行）

消费者写入结果前必须验证自己仍持有所有权：

```sql
UPDATE task SET status='SUCCEEDED', result=?
WHERE id=? AND owner=? AND status='PROCESSING';
```

影响行数为 0 = 所有权已丢失（被回收），放弃写入。`SELECT ... FOR UPDATE` 也可行但需显式事务且持锁更久，条件 UPDATE 是首选模式。

## 5. 权衡取舍

- **MySQL 轮询先行**：第 1 周用 MySQL 轮询闭环可靠性语义；第 2 周引入 Redis Streams 做分发，MySQL 仍是状态真相来源。
- **自增主键**：起步简单；starter 阶段可评估雪花 ID。
- **DEAD 任务重驱动**：只做手动/管理操作，不做自动。
- **已知边界（留到第 4 周故障注入验证）**：若消费者反复崩溃，任务可能 WAITING↔PROCESSING 循环而 retry_count 不增长，需要"回收次数"或"总尝试次数"兜底——第 4 周实测后再定。

## 6. 关键异常场景覆盖

| 场景 | 处理 |
|---|---|
| 重复提交同一任务 | 幂等键唯一约束拒绝 |
| 消费者崩溃，任务停在 PROCESSING | 监管者按租约超时回收 |
| 执行抛异常（业务失败） | 退避重试，retry_count+1 |
| 重试耗尽 | 进 DEAD 终态，保留 last_error |
| 多 Worker 同时抢同一任务 | 条件 UPDATE，影响行数定胜负 |
| 被回收后旧消费者写结果 | 写入前条件验权，影响行数=0 则放弃 |

## 7. 测试验证结果（2026-12-27）

**单元/集成测试**：`mvn test` 7/7 通过（TaskServiceTest 3、TaskMapperTest 4），BUILD SUCCESS。

关键证据（测试日志）：
- 合法转换 WAITING→PROCESSING：守卫 UPDATE 影响行数 1；
- 非法转换（WAITING 直接跳 SUCCEEDED）：影响行数 0，状态保持 WAITING 不变；
- 幂等键重复插入抛 DuplicateKeyException；
- 并发兜底路径（查询为空→插入冲突→复查返回原任务）由单元测试覆盖。

**端到端验证**（真实启动应用 + curl + 查库）：
- 同一幂等键 uk-live-001 连续 POST 两次：两次响应 id 均为 6，库中只有一条记录；
- 不同幂等键 uk-live-002：正常创建 id=7；
- 结论：幂等三重保障（先查询→插入→唯一索引兜底）工作正常，重复提交不会产生第二条任务。

**已知改进点**：新建任务的响应返回的是内存对象，createdAt/updatedAt 为 null（数据库默认值未回填）。改进方式：插入后按主键回查再返回。留作后续迭代。

## 8. 尚未掌握 / 后续展开

- 第 2 周：Redis Streams 消费者组、XACK 时序、"先处理完再 ack"的原因
- 第 3 周：Transactional Outbox、指数退避实现、死信
- 第 4 周：XAUTOCLAIM、并发压测、上述回收循环边界
- 第 5 周：Starter 自动配置

## 9. 评审记录：幂等提交的竞态分析（2026-12-27）

### 9.1 学员评审发现（check-then-act 竞态）

学员指出 `TaskService.submit` 的"先按幂等键查询、为空才插入"存在 TOCTOU 竞态：查询与插入不是原子操作，并发下多个线程可同时通过查询判断。

评审结论：
- **批评成立**：SELECT 不是保障，只是"快速路径"（拦截常见的重复提交，避免走异常流）。
- **真正保障**：INSERT + 唯一索引 `uk_idempotency` + 捕获 `DuplicateKeyException` 后复查返回。
- **一处修正**：并发后果是"多次插入尝试、部分抛异常"，**不是**"多行数据"——唯一约束保证只有 1 个 INSERT 成功，其余进 catch 复查并返回赢家创建的任务。内存中只有短暂对象，不构成泄漏。
- **表达缺陷**：原代码的结构与注释把 SELECT 伪装成了保障，需要修正表达（见 9.3）。

### 9.2 幂等实现的最小知识地图

| 方式 | 原理 | 适用场景 |
|---|---|---|
| 唯一约束 + 原子插入 | 数据库唯一索引兜底，重复插入被拒绝 | 有自然唯一键（本项目采用） |
| UPSERT 单语句 | INSERT IGNORE / ON DUPLICATE KEY UPDATE / ON CONFLICT | 想避免异常流 |
| 锁串行化 | SELECT ... FOR UPDATE 或 Redis SETNX | 无唯一约束可用时 |
| 幂等表（请求指纹表） | 单独表存"请求指纹 → 结果"，先写指纹再处理 | 网关层、支付回调 |

补充结论：
- 本场景不用 SELECT FOR UPDATE：行锁只能锁"已存在的行"，任务不存在时无行可锁。
- 幂等的根基是"唯一性约束 + 原子写入"；分布式锁等复杂方案是无唯一约束可用时的替代品。
- 消费端幂等（第 2 周）与提交端幂等是同一原则在不同层的落地。

### 9.3 submit 实现的表达修正（2026-12-30 学员拍板：方案 B）

- 方案 A：保留 SELECT 快速路径，注释/文档明确"保障归于唯一约束"。
- 方案 B：去掉 SELECT，直接 INSERT + catch，语义最纯粹。
- 方案 C：单语句 UPSERT（ON DUPLICATE KEY UPDATE + LAST_INSERT_ID 技巧），无异常流但可读性差。
- 当时倾向：教学上 B 最纯粹；工程上 A 的快速路径有实际价值。

**结论：选 B（2026-12-30，第 3 周）。** 理由：

1. 语义最纯粹——幂等保障只有唯一索引一处，代码结构不再把 SELECT 伪装成保障；
2. 顺带消掉学员在代码注释里标注的"每次提交先查一次库"的 IO 开销；
3. 第 3 周 Outbox 化后出现的新约束也支持 B：事件行写在 INSERT 之后，重复提交在 catch 分支返回，
   **不会写第二条事件**（多一条事件 = 多一次转发）；而方案 C 要靠 affected rows 语义判断"新建还是已存在"，
   判断错就会给已存在的任务补事件，风险最高。

代价：重复提交全部走异常流；MySQL 唯一键冲突不中止事务，但 Spring 会把事务标记为 rollback-only，
故 `submit` 用 `@Transactional(noRollbackFor = DuplicateKeyException.class)` 让 catch 分支能在同一事务里复查。

### 9.4 反向讲解

- 第 1 题（幂等三重保障）：学员以代码评审形式完成，质量超出预期（见 9.1）。
- 第 2 题（状态守卫 UPDATE）：学员选择跳过；机制记载于 4.4 节。

## 进展日志

- 2026-12-27：状态机与表结构定稿（含重试耗尽→DEAD 的修正）。持久层选定 MyBatis（原子抢占与验权 SQL 在 mapper 中显式可见，契合教学目标）。GitHub 仓库：github.com/thy588/TaskHub。下一步：第 1 周实现（工程骨架、建表、提交接口、轮询领取执行、测试与故障验证）。
- 2026-12-27：第 1 周实现完成——Spring Boot 3.2.5 + MyBatis 工程骨架、schema.sql 落库（taskhub 库）、幂等提交接口、受守卫的状态转换；mvn test 7/7 通过；端到端重复提交验证通过（同 key 两次 POST 只产生一条记录）。代码与文档提交 GitHub。
- 2026-12-27：学员评审发现 submit 的 check-then-act 竞态（SELECT 非保障，仅为快速路径；保障归于唯一约束 + INSERT + catch 兜底）。幂等实现知识地图已整理（9.2）。submit 表达修正方案 A/B/C 待学员选择（9.3）。
- 2026-12-27：环境记录——本机安装 Redis 未成（官方 MSI 需管理员提权；NuGet 便携包下载失败），尝试产生的垃圾文件已清理。决定改用学员虚拟机中的 Redis：第 2 周设计与编码阶段不依赖本机 Redis，测试验证阶段由学员启动虚拟机 Redis。submit 表达修正 A/B/C 仍待定，不阻塞第 2 周。
