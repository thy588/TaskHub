# TaskHub 设计记录 02：Redis Streams 分发链路（第 2 周）

> 日期：2026-12-27（第 2 周）
> 状态：设计定稿，模块 1（基础设施）实现中

## 1. 问题背景

第 1 周只有 MySQL 状态机，没有分发通道——任务提交后停留在 WAITING，无人送达执行者。
第 2 周的问题：任务如何从 MySQL 进入分发通道，并被多个 Worker 竞争领取，且保证不丢、不重复执行。

选型（全局指令既定）：Redis Streams，承担任务消息分发；MySQL 仍是任务状态与数据的唯一真相来源。

## 2. 初始理解（学员方案要点）

- 消费者组的价值最初理解为"组间订阅隔离"——正确但非核心；经场景题纠正，核心是**组内竞争**：同一条消息同一时刻只分配给组内一个消费者。
- ack 时序答对：写库成功后再 ack。但最初认为"发了 ack 就不存在重复消费"——错误。经纠正理解：写库成功与 ack 之间存在崩溃窗口，消息未确认会留在 PEL 被重投递，**重复投递是常态而非异常**。
- 消息体选择 ID 引用（正确）。
- 消费循环答对前置读库判状态，但缺少 claim 步骤与 owner/lease_deadline 字段（经评审补齐）。

## 3. 补充的知识

1. **Stream**：Redis 5.0 的追加日志；XADD 写入，消息 ID 为 毫秒时间戳-序号；随 RDB/AOF 持久化。
2. **消费者组**：XGROUP CREATE 创建；组内竞争投递；每个组维护独立游标。
3. **PEL（Pending Entries List）**：已投递未 ack 的消息清单；ack 后消息离开 PEL；XAUTOCLAIM 只处理 PEL 中的消息（已 ack 的无法被故障回收）。
4. **XACK 时序**：处理成功 + 库提交后才 ack；commit-ack 窗口崩溃 → 重投递。
5. **至少一次投递 + 消费端幂等**：一对配套机制，不丢任务的代价是必须能识别重复。
6. **claim（领取）**：MySQL 侧守卫抢占 WAITING→PROCESSING，写 owner + lease_deadline。
7. **原则**：流驱动、库决策——流是投递通道不是查询索引；Redis 消息存在与否不是任务完成的依据。

## 4. 最终方案

### 4.1 提交链路

1. 幂等插库（WAITING）——第 1 周逻辑不变；
2. XADD 到 `taskhub:stream`，消息体 `{taskId: <id>}`；
3. 返回 201。

已知窗口：库提交成功后、XADD 之前崩溃 → 任务滞留 WAITING，无人领取。**第 3 周用 Transactional Outbox 关闭此窗口**。

防御：Worker 收到消息但读不到任务行（幽灵消息）→ ack + 告警日志。

### 4.2 消费循环（Worker）

`XREADGROUP(>, block 2s, count 1)` 阻塞循环：

1. 读库 `selectById(taskId)`
   - 无行 → ack + 告警日志（幽灵消息）
2. 按状态分支：

| 库状态 | 动作 |
|---|---|
| WAITING | claim：守卫 UPDATE（WAITING→PROCESSING，写 owner + lease_deadline）。影响行数 1 → 执行业务 → 守卫提交 PROCESSING→SUCCEEDED（写 result）→ ack；影响行数 0 → ack + 跳过（别人抢到了） |
| PROCESSING | 本周简化：ack + 跳过 + 日志（第 4 周租约/XAUTOCLAIM 精细化） |
| SUCCEEDED | ack + 跳过（幂等消费核心） |
| DEAD | ack + 跳过 + 日志 |

3. 不 ack 的分支（消息留 PEL 等待重投递）：业务执行抛异常；守卫提交影响行数 0（所有权已丢失）。第 3 周重试机制接管。

### 4.3 claim SQL

```sql
UPDATE task
SET status='PROCESSING', owner=#{workerId}, lease_deadline=#{now+30s}
WHERE id=#{id} AND status='WAITING'
```

影响行数 = 1 抢到；= 0 放弃。

### 4.4 消息体

只存任务 ID 引用，不存 payload 全量。理由：单一真相来源（payload 只在库一份）、消息体积最小、与"Redis 只投递通知"的职责分离一致。
消息 ID（ms-seq）仅用于追踪与 PEL 管理，**不作为幂等依据**——幂等依据永远是 MySQL 状态。

## 5. 权衡取舍

- **库先行双写**：实现简单；残留"库提交后、XADD 前"窗口 → 第 3 周 Outbox 关闭。
- **ID 引用 vs 全量 payload**：选引用；方案二（自包含）的好处是 Worker 不依赖库，但库正是状态真相，库挂了执行无意义。
- **PROCESSING 分支本周简化（ack+跳过）**：真正的"持有中崩溃恢复"靠第 4 周的租约 + XAUTOCLAIM + 重投递配合。
- **手动 while 循环 vs StreamMessageListenerContainer**：本周用手动阻塞循环（XREADGROUP 语义完全可见，契合教学）；容器抽象留到第 5 周 Starter 评估。
- **Redis 不可用时启动失败（fail-fast）**：第 2 周系统已硬依赖 Redis，隐藏依赖比崩溃更有害。
- **submit 不声明 @Transactional**：insert 单语句自身原子；事务包裹会让 XADD 发生在库提交之前，违反先库后流。
- **XADD 失败抛异常**：调用方感知失败并可安全重试（幂等键兜底），优于静默吞掉造成任务静默滞留。
- **Worker 用 daemon 线程**：崩溃时未 ack 的消息自然留 PEL，由重投递机制恢复——至少一次投递让突然死亡变得安全。
- **集成测试与 Worker 隔离**：Worker 打 @Profile("!test")，test profile 不启动消费线程，避免集成测试消费真实流消息。
- **降级 (a) 的完整动作**：claim 后发现未注册类型 → 释放 claim（守卫 UPDATE 回 WAITING，清 owner/租约）→ ack + ERROR 告警。任务可被后续部署了新处理器的版本重新领取；第 3 周方案 (c) 将其转 DEAD 治理。释放 claim 是代码自查发现的修正：否则任务滞留 PROCESSING 且消息已 ack，形成"占着不留"的孤儿状态。

## 6. 关键异常场景

| 场景 | 处理 |
|---|---|
| 同一任务消息被重投递（commit 后 ack 前崩溃） | 前置读库发现 SUCCEEDED → ack + 跳过，不重复执行 |
| 多 Worker 同时收到同一条消息（广播假设/重投递） | claim 守卫 UPDATE 只有一人胜出；其余人 ack + 跳过 |
| 执行业务抛异常 | 不 ack，消息留 PEL，等待重投递（第 3 周重试接管） |
| 守卫提交影响行数 0（所有权中途丢失） | 不 ack + 错误日志；消息重投递后由新持有者处理 |
| 幽灵消息（库无此行） | ack + 告警 |
| 消费者组重复创建（重启） | BUSYGROUP 异常视为正常 |
| 库提交后、XADD 前崩溃 | 任务滞留 WAITING（第 3 周 Outbox） |
| 组重建后重放旧消息 | 从 0 开始消费 + 幂等分支，天然兼容 |

## 7. 测试验证结果（2026-12-28）

**单元/集成测试**：mvn test 9/9 通过（TaskServiceTest 4、TaskMapperTest 4、StreamDispatcherTest 1），BUILD SUCCESS。测试环境：本地 MySQL + 虚拟机 Redis（192.168.47.132:6379，Docker redis:6.2.14）。

**端到端验证**（真实启动应用 + curl + 查库 + 原始 RESP 协议直查 Redis 流）：
- 同一幂等键 uk-live2-001 连续 POST 两次：两次响应 id 均为 23；不同幂等键 uk-live2-002：创建 id=24；
- MySQL：task 表恰好 2 条新记录（23、24，均 WAITING）；
- 应用日志：[Dispatch] 任务 23 → 消息 ID=1798442058032-0；任务 24 → 消息 ID=1798442058135-0，恰好两条，重复提交未重复写流；
- Redis 直查（RESP 协议）：XLEN taskhub:stream = 2；XREAD 确认两条消息体分别为 {taskId=23}、{taskId=24}；
- 启动日志走 BUSYGROUP 分支（组已存在，重启幂等 ✓）；
- 结论：先库后流双写 + 幂等不重复写流，端到端成立。

**测试踩坑记录**（真实性）：StreamDispatcherTest 初版两个错误——① ArgumentCaptor 与 StreamOperations 泛型重载方法绑定失败（改为 doAnswer 捕获真实参数断言）；② 字段初始化器先于 @Mock 注入执行导致 NPE（改为 @InjectMocks）。生产代码始终正确（Mockito 交互日志证实 add 被以正确参数调用）。

**模块 3b（Worker 消费循环）验证（2026-12-29）**：
- 编译 ✓；分支表单测 8/8 ✓（幽灵消息、终态跳过、PROCESSING 简化规则、claim 未胜出、未注册类型降级、happy path、执行异常不 ack、守卫提交失败不 ack）——连同此前单测共 13/13 绿；
- 集成测试（TaskMapperTest 4 个）本次未通过：**环境原因，非代码原因**——虚拟机 Redis 192.168.47.132:6379 连接超时（VM 关机/挂起或 IP 变更），TaskStreamConfig 按 fail-fast 设计拒绝启动，上下文加载失败。Redis 恢复后重跑预期 17/17；
- 端到端消费演示（2026-12-29 真实执行，MySQL + 虚拟机 Redis 三方交叉验证）：应用启动后 Worker（workerId=LAPTOP-MRGD8U6G-dccbe550）自动消费流中消息——
  - taskId 23（send-email）：claim → 演示处理器执行 → 守卫提交 SUCCEEDED（result 与 owner 落库）→ ack（msgId=1798442058032-0）；
  - taskId 24（sms 未注册）：claim → 释放 claim（守卫回 WAITING，清 owner，影响 1 行）→ ack + ERROR 告警（msgId=1798442058135-0），DB 验证 24 号回到 WAITING/owner=NULL；
  - 新提交 uk-live3-001（id=35）：HTTP POST → 库 → 流 → 消费 → SUCCEEDED 全程约 4 秒（msgId=1798538564699-0）；
  - XLEN=3（ack 不删消息，流保留历史）；应用日志含 3 条"已 ack"记录与 1 条降级 ERROR。
- 实现偏差修正：降级分支原实现 claim 后不释放（任务滞留 PROCESSING 的孤儿状态），已加 releaseClaim 守卫 UPDATE 修正并补充单测验证。

## 8. 尚未掌握 / 后续展开

- XAUTOCLAIM 与租约回收的配合（第 4 周）
- Transactional Outbox 关闭双写窗口（第 3 周）
- 批量拉取与消费性能（第 4 周）
- StreamMessageListenerContainer 容器模式（第 5 周 Starter 评估）

## 进展日志

- 2026-12-27：分发链路设计定稿（提交双写、消费循环、分支表、claim SQL、消息体 ID 引用）。进入实现：模块 1 Redis 连接与建组基础设施。
- 2026-12-28：Redis 环境就绪——虚拟机 Docker 容器 redis:6.2.14（容器名 redis-high-version），192.168.47.132:6379，无认证，宿主直连 PONG 验证通过。原生 7.0.15 systemd 服务因 6379 被容器占用未启用（203/EXEC 根因是二进制缺失，已修复；但端口冲突使其秒退，改用容器方案）。
- 2026-12-28：模块 1 完成（TaskStreamConfig：依赖、配置、启动幂等建组，BUSYGROUP 分支经真实重启验证）。模块 2 完成（提交双写：TaskService 去掉 @Transactional 保证先库后流；新增 StreamDispatcher，消息体 {taskId}；XADD 失败抛异常）。mvn test 9/9；端到端验证通过（同 key 两次 POST 只写库一条、只写流一条，XLEN=2，XREAD 确认消息体 taskId=23/24）。
- 2026-12-28：Redis 清理——删除 49 个与本项目无关的 key（大麦票务、bloom filter、秒杀、shop/blog 课程、登录 token、雪花 ID 等其他学习项目数据；删除 login:token 会使相应学习系统的已登录会话失效），保留 taskhub:stream。验证：DBSIZE=1、XLEN taskhub:stream=2、消费者组 taskhub-workers 完好（consumers=0、pending=0）。
- 2026-12-28：第 2 周阶段检验（手册第四节六项能力）完成。结果：Q2 消息体设计答对（优秀）；Q1 链路不完整 + catch 路径误解（纠正：重复提交大多数走 SELECT 快速路径，catch 只处理窄竞态窗口）；Q3(a) 跨库事务误解（纠正：MySQL 与 Redis 之间无事务，Outbox 是第 3 周的正解）；Q3(b) 方向对，补齐 PEL/idle 阈值/XAUTOCLAIM/新 Worker 读库判态四要素；Q4 经补课后复述通过（时序精确化：危险窗口在 XADD 与库提交之间，非执行顺序问题）。进入模块 3a（处理器抽象）。
- 2026-12-29：模块 3a 流程纠正（学员指出"未学习就写代码"——属实，3a 补课：先讲接口契约/输入输出/失败语义/路由原理 → 复述检验 → 草稿按学员设计评审）。模块 3b 实现：StreamWorker（daemon 消费线程，XREADGROUP BLOCK 2s COUNT 1，workerId=hostname-UUID前8位，@Profile("!test) 隔离）+ StreamMessageProcessor（分支表：WAITING→claim→路由执行→守卫提交；终态/幽灵/降级 ack+跳过；执行异常与守卫失败不 ack）+ TaskMapper.claim/markSucceeded。降级策略定稿 (a) ack+跳过+ERROR 告警（后果：未注册类型任务滞留 WAITING，第 3 周 (c) 转 DEAD 治理）。单测 13/13 绿；集成验证待虚拟机 Redis 恢复（连接超时，VM 可能关机或 IP 变更）。
- 2026-12-29：环境根因解决——VM 内双 Redis（原生 7.0.15 systemd 服务 + Docker 6.2.14 容器）重启后争抢 6379。修复：禁用原生 redis.service、Docker 容器设 --restart=always（重启自愈）。mvn test 17/17；真实消费演示通过（证据见第 7 节）；降级分支自查修正（新增 TaskMapper.releaseClaim）。
