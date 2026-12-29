# TaskHub 第 2 周阶段总结

> 日期：2026-12-29
> 状态：第 2 周核心闭环完成（设计 → 实现 → 测试 → 真实环境端到端验证）

## 1. 已完成成果

**设计文档**：docs/01（第 1 周）、docs/02（第 2 周分发链路定稿，含评审记录与验证证据）

**代码模块**（全部已提交 GitHub main 分支）：
- 模块 1：TaskStreamConfig——Redis 连接配置 + 启动幂等建组（BUSYGROUP 分支）
- 模块 2：提交双写——先库后流；StreamDispatcher；submit 去除 @Transactional 保证时序
- 模块 3a：处理器抽象——TaskHandler 契约 / TaskHandlerRegistry 路由 / SendEmailHandler 演示
- 模块 3b：Worker 消费循环——StreamWorker（daemon 线程，XREADGROUP BLOCK 2s COUNT 1）+ StreamMessageProcessor（分支表）+ TaskMapper.claim / markSucceeded / releaseClaim 三个守卫 UPDATE

**验证**：
- mvn test 17/17（分支表单测覆盖全部状态分支与两条"不 ack"纪律）
- 真实环境端到端（本地 MySQL + 虚拟机 Docker Redis 6.2.14）：
  - 任务 23 send-email：claim → 执行 → 守卫提交 SUCCEEDED → ack
  - 任务 24 sms 未注册：claim → 释放 claim → 回 WAITING → ack + ERROR 告警
  - 新任务 35：POST → 库 → 流 → 消费 → SUCCEEDED 约 4 秒
  - XLEN=3（ack 不删消息），应用日志含 3 条 ack 记录

**环境**：
- Redis：虚拟机 Docker 容器 redis:6.2.14（192.168.47.132:6379，无认证，--restart=always 自愈）
- 根因修复：禁用原生 redis.systemd 服务（消除双安装对 6379 的争夺，实现"重启后自动恢复"）
- IP：静态 192.168.47.132

## 2. 未解决问题（诚实清单）

1. 双写窗口：库提交后、XADD 前崩溃 → 任务滞留 WAITING，无自动恢复（第 3 周 Outbox 关闭）
2. 执行失败重试：当前"不 ack 留 PEL"，retry_count/指数退避/死信未实现（第 3 周）
3. 降级 (a) 的任务滞留 WAITING：无自动重试；第 3 周方案 (c) 转 DEAD 治理
4. PROCESSING 分支简化（ack+跳过）：执行中崩溃的重投递会被跳过，需第 3/4 周租约 + XAUTOCLAIM 治理
5. submit 的 A/B/C 表达修正待学员拍板（方案 B 可同时解决学员标注的 SELECT 性能问题）
6. 业务副作用幂等（邮件发几封）由处理器实现者保证，处理器契约未强制（第 5 周 Starter 细化）
7. XPENDING 数值未单独探针验证（ack 证据来自应用日志的三条"已 ack"记录）
8. 模块 4（编码化端到端集成测试）未做：以真实演示 + 17 个单测为验证证据，是否补编码化测试由学员定

## 3. 技术决策（两周汇总）

- MySQL 是任务状态与数据的唯一真相来源；Redis 只负责投递（流驱动、库决策）
- 状态机 4 状态 6 转换；守卫 UPDATE（影响行数定胜负）贯穿 claim / 提交 / 释放
- 双写顺序先库后流；submit 不声明 @Transactional（XADD 必须在库提交生效之后）
- 消息体只存 taskId 引用；流消息 ID 仅作追踪，不作幂等依据
- 消费者组内竞争 + PEL + "提交成功后才 ack"的时序
- 幂等消费 = 读库分支表（终态 → ack+跳过）
- workerId = hostname-UUID前8位（同时作 owner 字段与 consumer 名，PEL 按名记账）
- 未注册类型降级 (a)：释放 claim + ack + ERROR 告警
- Worker 用 daemon 线程（崩溃时未 ack 消息由 PEL 重投递兜底）
- test profile 隔离 Worker（@Profile("!test")），集成测试不消费真实流
- fail-fast：Redis 不可用时应用拒绝启动

## 4. 下一阶段任务

1. 第 2 周收尾：学员反向讲解（下方检验题）→ 定稿
2. 可选：模块 4 编码化集成测试
3. 第 3 周：Transactional Outbox（关闭双写窗口）、失败重试（retry_count+1、指数退避）、死信（含未注册类型的 (c) 方案）、submit 表达修正 A/B/C 拍板
4. 第 4 周：租约监管者、XAUTOCLAIM、批量拉取、多 Worker 压测
5. 第 5 周：taskhub-spring-boot-starter 封装

## 5. 反向讲解检验（第 2 周，学员作答）

1. 一个任务从 POST /tasks 到 SUCCEEDED 的完整路径：每一步谁写库、谁写流、何时 ack？
2. 为什么 ack 必须在守卫提交之后？commit 与 ack 之间崩溃会怎样？系统靠什么恢复？
3. 重复投递落到 Worker 时，哪些分支保证不重复执行？核心依据为什么是 MySQL 而不是流？
4. 降级时为什么要"释放 claim"？不释放会造成什么状态？（结合本次 releaseClaim 修正回答）

### 检验结果（2026-12-29）

- **通过项**：ack 时序与理由（commit 后 ack）、幽灵任务后果、claim 守卫、崩溃兜底逻辑、MySQL 为真相、降级的本质（释放 claim 回 WAITING）
- **纠正项**（讲评后纠正）：
  1. 提交侧/消费侧守卫混淆——提交侧靠唯一约束去重，消费侧靠 claim 守卫互斥，两侧机制不同；
  2. "流 idle 到期 → 死信"错误——三个时钟独立：lease_deadline（库，回收）、PEL idle（流，转交重投递）、retry_count（库，达阈值转 DEAD）；
  3. 降级顺序与"重消费"机制缺口——ack 后传票作废，任务行回 WAITING 但无消息可领，需 relay 重新投流（第 3 周）；
  4. Outbox 机制表述——非跨系统原子，而是"本地原子（同库事务写 outbox）+ 异步转发 + 下游幂等兜底"
- **收口复述**：学员明确要求直接给答案（手册第八节允许），机制已由导师完整讲解并记录于 docs/02 与本文件；第 3 周重试/死信设计时需回看"三个时钟"模型
- **遗留观察**：PEL idle 阈值设定原则（> P99 执行耗时、与租约量级对齐）已讲，第 4 周实现

## 进展日志

- 2026-12-29：第 2 周阶段总结成文。待学员完成反向讲解后，第 2 周正式闭环。
