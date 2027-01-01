# TaskHub 第 3 周阶段总结

> 日期：2026-12-30
> 状态：代码实现完成（M1–M5）；**测试 31/31 通过**；端到端与 3 项故障注入有实测证据；**2 项验证当时未完成**——第 4 周补验 1 项：重试→死信端到端已通过（fail-demo，id=387）；仍剩 Redis 运行中掉线时提交不丢；反向讲解未做。

## 1. 本周靶子与达成情况

| 第 3 周靶子 | 实现 | 运行时证据 |
|---|---|---|
| 提交不丢（关闭双写窗口） | ✅ 已实现（Outbox 同库双行事务） | ✅ 端到端链路 + relay 崩溃窗口均通过 |
| 可重试（退避 + 计数） | ✅ 已实现（路 B + 全抖动指数退避） | ✅ 第 4 周补验：fail-demo（id=387）retry 0→1→2，退避后重投通过（另见单测） |
| 有死信（DEAD + 现场） | ✅ 已实现（耗尽转 DEAD、降级 c） | ✅ 降级 c 端到端通过；第 4 周补验重试耗尽转 DEAD（id=387，last_error 保留） |

结论：**"提交不丢"已验证；"有死信"部分验证；"可重试"仍停在"已实现 + 单测"，没有运行时证据。**

## 2. 已完成成果

**设计文档**：docs/04（Outbox + 路 B 重试 + 降级 c + 双计数器退避，含评审记录、崩溃窗口推演、实现排期 M1–M6、验证证据）

**代码模块**：

- **3-M1 持久层**：`outbox_event` 表 + `task` 两新列（`dispatch_count` / `last_dispatch_at`）；`sql/V3__week3_outbox.sql` 既有库迁移脚本；`OutboxEvent` / `OutboxEventStatus`；`OutboxEventMapper`（CAS 抢占、孤儿重置、活跃事件计数）；`TaskMapper` 扩展（claim 退避闸门、`markFailedRetry` / `markDead` / `selectDueWaiting` / `updateDispatchMeta`）
- **3-M2 提交改造**：`submit` 事务回归，同事务写 task + outbox_event，撤掉直接 XADD；`StreamDispatcher` 改为 `dispatchPayload(payloadJson)`；幂等表达落地方案 B
- **3-M3 relay**：`OutboxRelay`——启动孤儿重置 + 每 5 秒抢占/转发/标记，失败回退 PENDING
- **3-M4 scanner + 退避**：`BackoffUtil`（`random(0, 2^min(k,10))` 秒全抖动）；`OutboxScanner`——到期扫描 + 冷却 + 防风暴，只写事件不写流
- **3-M5 Worker 失败分支 + 降级 (c)**：执行异常 → 退避三元组 + ack；耗尽 → DEAD + ack；未注册类型 → 直接 DEAD
- 演示处理器 `AlwaysFailHandler`（`task_type=fail-demo`）：仅为重试/死信取证而加，是否保留待定

## 3. 验证证据

**测试**：`mvn test` **31/31 通过**（真实 MySQL 8.0 + 虚拟机 Redis 6.2.14；修复后连跑两次稳定）

| 测试类 | 例数 |
|---|---|
| `OutboxEventMapperTest` | 7 |
| `TaskMapperTest` | 11 |
| `StreamMessageProcessorTest` | 8 |
| `TaskServiceTest` | 4 |
| `StreamDispatcherTest` | 1 |

**端到端 / 故障注入**（4 项通过）：

| 场景 | 证据 |
|---|---|
| Outbox 完整链路 | 任务 134：POST → 事件 PENDING → relay 转发 → Worker → SUCCEEDED；事件表全部 SENT |
| 历史滞留自动止血 | 第 2 周滞留的 6/7/24 号被 scanner 补投（`dispatch_count=1`）：6 号 SUCCEEDED，7/24 号转 DEAD（`last_error="未注册处理器: sms"`） |
| 降级 (c) 未注册转 DEAD | 任务 135（sms）直接 DEAD，无热环 |
| relay 崩溃窗口 | 注入事件 49 为 SENDING → 重启后孤儿重置 1 行 → 重转发 1 条（重复消息）→ Worker 见 SUCCEEDED **ack+跳过，未重复执行** |

**测试中发现并修复的真实缺陷**：MySQL `DATETIME`（无小数秒）写入带小数秒的值会**四舍五入到下一秒**（实测 `17:46:27.700` → `17:46:28`），使 M1 新增的 `next_execute_time <= NOW()` 闸门偶发拒绝刚提交的任务。修法：提交路径不写应用当前时间，留 `NULL` = 立即可执行，由 claim / scanner 的 `IS NULL` 分支处理，彻底不依赖应用与数据库时钟。

## 4. 未解决问题（诚实清单）

1. **验证欠账（当时最大缺口）**：重试→死信端到端、Redis 运行中掉线时提交不丢——两项当时都没有运行时证据。**第 4 周更新：重试→死信端到端已补验通过（fail-demo，id=387）；仍剩 Redis 运行中掉线时提交不丢未验证。**后者的正确验证顺序是：应用已启动 → 停 Redis → 提交（提交路径不碰 Redis）→ 恢复 Redis → 观察 relay 重试转发（因为 `TaskStreamConfig` 启动 fail-fast，Redis 不在线时应用起不来）。
2. **提交成功 ≠ 已投递**：Outbox 化之后，任务要等 relay（≤5 秒）才出现在流里。接口响应语义变了。
3. **relay 单实例假设**：批量 CAS + 再查 SENDING 的安全性依赖"启动重置保证 SENDING 无上一程遗留"。多实例需 owner 列（第 4 周）。
4. **PROCESSING 崩溃型失败仍无人回收**：路 B 只覆盖"处理器抛异常"；Worker 进程崩溃导致的任务停留 PROCESSING 需第 4 周租约监管者。
5. **`dispatch_count` 无上限**：投流失败循环没有封顶（不同于 retry_count 有 max_retries）。第 4 周压测后定。
6. **流增长**：不删消息 + 重复投递叠加，Redis 内存持续增长；XTRIM 裁剪需避开未投递消息（部署期课题）。
7. **业务副作用幂等**（邮件发几封）由处理器实现者保证，契约未强制（第 5 周 Starter 细化）。
8. **`AlwaysFailHandler` 去留**：演示用处理器已进代码，是否长期保留由学员定。

## 5. 技术决策（本周新增）

- 跨系统原子写做不到 → 同库双行事务固化意图 + 异步转发（Outbox 核心转换）
- 事件行自包含 payload：relay 转发零额外查询，快照语义
- 三态机 PENDING/SENDING/SENT：SENDING 让崩溃可见；CAS 抢占防并发，启动重置防孤儿
- 重复转发不可避免（源头去重不可能）→ 至少一次转发 + 下游幂等（与第 2 周"至少一次投递 + 消费端幂等"对称，消化机制是同一个 Worker 分支表）
- 路 B：执行失败 ack + 转 WAITING + 退避，重试由 scanner 触发（可控），不依赖第 4 周的 XAUTOCLAIM
- 双计数器分工：`retry_count` + `next_execute_time` 管执行侧退避；`dispatch_count` + `last_dispatch_at` 管投流冷却
- 全抖动指数退避：增长给下游恢复时间，抖动防重试风暴
- 降级 (c)：未注册类型直接 DEAD，热环从源头消失
- scanner 只写事件不写流：全系统 XADD 的作者只有 relay
- submit 事务回归（与第 2 周"去事务"相反）：两个写操作都是 MySQL，同库事务管得住
- **submit 幂等表达定为方案 B**（去掉 SELECT 快速路径，保障只有唯一索引一处；事件行写在 INSERT 之后，重复提交在 catch 分支返回，不会写第二条事件）
- 提交路径 `next_execute_time` 留 NULL = 立即可执行（规避 DATETIME 舍入与时钟偏差）

## 6. 下一阶段任务

1. **补第 3 周验证欠账**：重试→死信端到端（`fail-demo` 任务）；Redis 运行中掉线时提交不丢；补 docs/04 第 7 节
2. 第 3 周反向讲解（下方检验题）
3. 第 4 周：租约监管者、XAUTOCLAIM、relay 多实例化（owner 列）、批量拉取、多 Worker 压测
4. 第 5 周：taskhub-spring-boot-starter 封装

## 7. 反向讲解检验（第 3 周，待学员作答）

1. Outbox 把"跨系统原子写"换成了什么？为什么这个替换是成立的、代价是什么？
2. relay 崩溃在"XADD 成功后、标 SENT 前"，重启后系统一步步怎么恢复？为什么最终不会重复执行？
3. 执行失败为什么选"ack + scanner 重投"而不是"不 ack 等 PEL 重投递"？耗尽时任务行发生什么？
4. `retry_count` 和 `dispatch_count` 为什么必须是两个字段？能不能都用 `next_execute_time` 表达？（结合定稿时的修正回答）
5. 为什么降级从 (a) 释放 claim 升级为 (c) 直接转 DEAD？如果保留 (a) 加上 scanner 会发生什么？
6. 提交路径的 `next_execute_time` 为什么留 NULL 而不是写"当前时间"？（结合本周实测到的 DATETIME 舍入回答）

## 进展日志

- 2026-12-30：第 3 周阶段总结成文。代码实现完成（M1–M5），测试 31/31 通过，端到端与 3 项故障注入有证据；重试→死信端到端与 Redis 掉线提交两项验证未完成；反向讲解待做。
