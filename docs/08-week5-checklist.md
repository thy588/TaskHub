# 前四周自检报告 + 第 5 周任务清单（taskhub-spring-boot-starter）

> 日期：2027-01-01
> 用途：进入第 5 周前的自检结论与第 5 周排期清单。自检基于对 `src/main`、`src/test`、`docs/01–07`、`README.md`、`pom.xml`、`sql/` 的通读；不轻信"文档写了"——已核对代码与运行时证据的对应关系。

---

## 1. 四周目标达成总览

| 周 | 靶子 | 实现 | 测试/运行时证据 | 结论 |
|---|---|---|---|---|
| 第 1 周 | 任务模型 + 状态机 + MySQL 持久化 + 幂等提交 | ✅ | 单测 + 提交/查询验证（docs/01） | 达标 |
| 第 2 周 | Redis Streams 分发 + 消费组 + 幂等消费 + 先库后流 | ✅ | 17 测时点 + 端到端证据（docs/02/03） | 达标；"先库后流"已被第 3 周 Outbox 取代（演进正常） |
| 第 3 周 | Outbox + 重试退避 + 死信 | ✅ | 31 测时点 + 4 项故障注入；**fail-demo 重试→DEAD 于第 4 周补验通过（id=387）** | 基本达标；仅剩 1 项验证欠账 |
| 第 4 周 | 租约回收 + XAUTOCLAIM + relay 多实例 + 批量 + 多 Worker | ✅ | **44/44 测试**；7 项端到端/故障注入（docs/06 第 8 节） | 达标；存在已记录的边界（见下） |

**当前验证快照**：`mvn test` 44/44；E2E 证据覆盖：租约回收可重试（223）、租约耗尽 DEAD（224）、投流封顶（225）、过期 SENDING 接管（226/事件 128）、XAUTOCLAIM 清理 PEL、单实例 4 线程 100 任务无重复执行、双实例 relay+Worker 60 任务全部成功、fail-demo 重试→死信（387）。

---

## 2. 自检发现：遗漏与缺口

> 2027-01-01 更新：优先六项实现缺口已补齐（心跳续租 A1、NOGROUP 自愈 A2、优雅停机 A4、scanner CAS A6、配置硬编码 A11、XAUTOCLAIM 游标/XTRIM/DELCONSUMER A7/A8 流维护部分），设计与证据见 `docs/09-hardening-gaps-1-6.md`；本表其余项（A3、A5、A9、A10 部分、A12、A13 等）仍按第 5 周清单处理。

### A. 实现缺口（按严重度）

| # | 缺口 | 位置/证据 | 影响 | 建议归属 |
|---|---|---|---|---|
| A1 | **无心跳/租约续期** | `StreamMessageProcessor.LEASE_SECONDS=30` 固定；docs/06 第 6 节列为边界 | 处理器执行 >30s 被误回收并消耗一次 retry，可能重复执行（at-least-once） | 第 5 周可选；至少把租约时长做成配置项并在契约中声明 |
| A2 | **运行期 Redis 消费者组丢失不自愈** | `TaskStreamConfig.initConsumerGroup()` 只在 `@PostConstruct` 建组 | Redis 运行时重启且数据丢失（无持久化时）→ 组消失 → Worker 每轮 XREADGROUP 报 NOGROUP 只记日志、不重建组；直到应用重启才恢复 | 第 5 周容错加固（检测 NOGROUP 重建 / 周期 ensureGroup）；与"Redis 掉线恢复"验证一起做 |
| A3 | **单机 Redis、无 HA / 无持久化约定** | `REDIS_HOST` 单点 | Redis 整体故障期间只有 relay 回退 PENDING 在等它；恢复后若数据丢失，流/组需自愈（依赖 A2 + scanner 补投，但有封顶 20） | 记录为部署边界，不在第 5 周范围 |
| A4 | **无优雅停机与在途任务收尾** | `StreamWorker` daemon 线程 + `running=false`；进程退出直接中断 | 停机时在途任务停在 PROCESSING，要等 30s 租约回收 + scanner 重投；调度线程默认单线程，relay/scanner/reclaimer 相互排队 | 第 5 周 Starter 生命周期必做项 |
| A5 | **`AlwaysFailHandler` 去留未定** | `handler/impl/AlwaysFailHandler.java`（docs/05 未解决 8） | 演示处理器留在主代码里；Starter 不应自动注册演示 handler | 第 5 周拆分模块时定：移入 demo 应用，Starter 不打包 |
| A6 | **多实例 scanner 无抢占/无竞态防护** | `OutboxScanner.republish()` 读后写；`cooldownPassed` 用内存时钟 | 压力下已观测到 2 次良性重复补投事件（60 任务 62 条事件；任务 226 额外 1 条），均被 Worker 终态跳过、无重复执行；多实例时重复概率更高 | 第 5 周可选修：事务内复查状态/CAS 扣减 dispatch_count；不修则明确"良性重复"边界 |
| A7 | **XAUTOCLAIM 无 next-start 游标** | `PendingMessageReclaimer.claimIdlePending` 每轮从 `0-0` 取 count | PEL 长期积压很大时扫描效率低（每轮最多扫 count×10 条目） | 记录；压测 PEL 规模后再做 |
| A8 | **无 XTRIM / 无数据保留策略** | stream 只增不减；task / outbox_event 表无归档清理 | Redis 内存与 MySQL 表无限增长；死消费者名（每次重启/每线程 UUID 新名）留在组里不清理（`XGROUP DELCONSUMER` 未做） | 部署期课题；Starter 文档写明 |
| A9 | **业务副作用幂等未强制** | `TaskHandler` 契约只有 `getType()/execute()`；docs/03/05 已列为待办 | at-least-once 下处理器可能被再次调用（如租约误回收、崩溃重投），邮件发几封靠实现者自觉 | 第 5 周 Starter 契约细化（文档 + 推荐的幂等键/上下文） |
| A10 | **无测试覆盖的组件** | `StreamWorker`、`PendingMessageReclaimer`、`OutboxRelay`、`OutboxScanner`、`TaskController`、`TaskStreamConfig`、`TaskHandlerRegistry` | 现有 44 测集中在 mapper/processor/service/reclaimer；这些组件只有端到端/人工证据，没有自动化回归保护 | 第 5 周自动配置测试 + 迁移时补最小单测（尤其是 OutboxRelay/OutboxScanner 的守卫分支） |
| A11 | **配置硬编码分散** | `LEASE_SECONDS`（processor）、`BATCH_LIMIT=50`/`fixedDelay=5s`（relay）、`SCAN_LIMIT=100`/`fixedDelay=5s`（scanner）、`maxRetries=3`（TaskService）、`STREAM_KEY/GROUP_NAME` static 常量（TaskStreamConfig） | 无法从外部配置覆盖；Starter 必需属性化 | 第 5 周 M2 |
| A12 | **查询/运维面很薄** | 仅 `POST /tasks`、`GET /tasks/{id}`；无列表、无 DEAD 重投/取消、无 PEL/积压/DEAD 指标（无 actuator） | 排查滞留任务只能直接写 SQL；"封顶停在 WAITING"的任务没有告警出口 | 可选：Starter 提供 HealthIndicator/基础指标；管理 API 延后 |
| A13 | **输入校验弱** | `TaskController` 仅非空手写校验；无 payload 大小、idempotencyKey 长度校验；无 Bean Validation 依赖 | 超长字段会在 SQL 层报错返回 500 | 第 5 周小项（或明确交由业务应用校验） |

### B. 文档 / 证据 / 流程欠账

| # | 欠账 | 状态 |
|---|---|---|
| B1 | **Redis 运行中掉线时提交不丢**未验证（第 3 周遗留） | 仍未验证（需应用在线时停 VM 内 Redis 容器 → 提交 → 恢复 → 观察 relay 自动转发） |
| B2 | 反向讲解：第 3 周 6 题 + 第 4 周 5 题未作答 | 待学员；属于进入第 5 周前的学习闭环 |
| B3 | docs/04、docs/05 仍把 fail-demo 标为未完成 | **本次自检已回写**（docs/04 第 7 节/进展日志、docs/05 状态行/靶子表/未解决 1） |
| B4 | 代码注释里夹带学员提问式笔记（如 `TaskController` "注解不懂"、`StreamMessageProcessor` "为什么会 null"） | 不影响功能；作为公开交付物可在 Starter 重构时顺手整理（保留教学价值 vs 仓库可读性，由学员定） |
| B5 | `TaskMapper` 类注释已过时（"本周只放三个最关键的方法…第二、四周补充"） | 第 5 周拆分时更新 |
| B6 | docs/03 未解决 8：模块 4（编码化端到端集成测试）未做 | 第 5 周自动配置测试 + 迁移 6 个测试类时一并补强 |

### C. 已核对确认无问题（避免误报）

- 状态机守卫：claim / markSucceeded / markFailedRetry / markDead / 回收三件套均带状态+owner(+租约过期)守卫，影响行数定胜负。
- 提交幂等：仅靠 `uk_idempotency`，`noRollbackFor=DuplicateKeyException` 的事务语义正确（docs/01 §9.3 + 单测）。
- 事务内双写：`submit` 同事务写 task + outbox_event；scanner 补投事务内写事件 + 投流元数据。
- relay 多实例：owner/claimed_at 与全部 owner 守卫已实现并双实例实测；启动全量重置已删除。
- 租约时钟：`claim` 与 `LeaseReclaimer` 都用数据库 `NOW()`（第 3 周 DATETIME 舍入教训已固化）。
- 配置 `application.yml` 的 `taskhub.*` 第 4 周 5 个键均有 `@Value` 默认值兜底。
- 迁移脚本：`sql/V3`、`sql/V4` 均已在本地库执行并在 schema.sql 同步（新库可直接建表）。

---

## 3. 第 5 周目标与边界

**本周唯一主线：把四周成果封装成 `taskhub-spring-boot-starter`**——业务方"引依赖 → 配两三个属性 → 写一个 `TaskHandler` Bean → 启动即用"，同时不破坏已有的可靠语义与 44 测。

**明确边界（本周不做，写入文档）**：
- Redis HA / 集群、XTRIM 与数据保留、XAUTOCLAIM 游标分页、管理后台/任务列表 API、多租户隔离、Web 控制台。
- 心跳续租：本周只做"租约时长可配 + 契约文档化"；若要实现，列为可选加分项（5-M6 可选）。

**前置决策（M0 先拍板）**：
1. **工程形态**：推荐 Maven 多模块——`taskhub-spring-boot-starter/`（核心：自动配置 + 全部业务组件 + resources）与 `taskhub-demo-app/`（Controller/DTO/启动类/演示 handler）。理由：Starter 不能强依赖 `spring-boot-starter-web`；现有测试/应用要能继续跑。若不拆模块（单模块内分包），Starter 的 `@ConditionalOnClass` 与依赖裁剪会更别扭。
2. **演示处理器去留**：建议 `SendEmailHandler`/`AlwaysFailHandler` 移到 demo-app（Starter 不自动注册任何业务 handler）。
3. **HTTP 接口归属**：Starter 不默认暴露 Controller；可提供可选 `taskhub.http.enabled=false` 的内置 Controller（`@ConditionalOnProperty` + `@ConditionalOnClass(WebMvc)`），或只留 demo-app 的 Controller。二选一，写进 docs/08。
4. **Starter 名称/坐标**：`com.thy588.taskhub:taskhub-spring-boot-starter:0.2.0`（或 0.1.0 续用），包名 `com.thy588.taskhub.autoconfigure`。

---

## 4. 第 5 周任务清单（可勾选）

### 5-M0 前置收尾（阶段开始先做，不做完不进入 M1）

- [ ] 补验证 B1：应用在线 → 停 VM 内 Redis 容器 → `POST /tasks` 返回成功且任务 WAITING/事件 PENDING → 恢复 Redis → ≤ 若干轮后 relay 自动转发 → SUCCEEDED；把证据写入 docs/05 与 README
- [ ] 决定 AlwaysFailHandler / SendEmailHandler 去留（建议移入 demo-app）并记录
- [ ] 学员完成第 3 周 6 题 + 第 4 周 5 题反向讲解（可分批，不阻塞编码）
- [ ] 拍板第 3 节 4 项前置决策 → 写成 `docs/08-week5-starter-design.md` 开头"定稿决策"节

### 5-M1 模块拆分与依赖裁剪

- [ ] 新建父 POM（`<packaging>pom</packaging>`）管理两个模块：`taskhub-spring-boot-starter`、`taskhub-demo-app`
- [ ] Starter 依赖：`spring-boot-autoconfigure`、`spring-boot-starter-jdbc`/mybatis-spring-boot-starter、`spring-boot-starter-data-redis`、mysql driver（`runtime`? 由业务提供更合理，需决策并写入文档）、`spring-boot-configuration-processor`（optional，生成 metadata）
- [ ] Starter **不引** `spring-boot-starter-web`、不引演示 handler、不引 Lombok 到运行期依赖（如继续用 Lombok，compile-only/optional）
- [ ] `AutoConfiguration.imports`：`META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
- [ ] 包结构：`com.thy588.taskhub.autoconfigure`（配置类/属性类/条件类）与核心包保持；demo-app 只含启动类、Controller、DTO、演示 handler
- [ ] `mvn install` 后空项目能引到 Starter（验收见 5-M7）
- [ ] 迁移后现有 44 测仍全绿（测试类归属：mapper/processor/service/reclaimer 移入 starter 测试；controller 测留 demo-app）

### 5-M2 配置属性（`@ConfigurationProperties(prefix = "taskhub")`）

- [ ] `TaskHubProperties`（或分组嵌套 `Worker/Relay/Scanner/Stream/Schema`）覆盖并校验：
  - [ ] `taskhub.enabled`（总开关，默认 true）
  - [ ] `taskhub.stream.key`（默认 `taskhub:stream`）、`group`（默认 `taskhub-workers`）——**替换 static 常量**，所有引用改走配置 Bean（注意 `PendingMessageReclaimer` 也要用）
  - [ ] `taskhub.worker.enabled`、`threads`（1）、`batch-size`（10）、`pending-min-idle-seconds`（60）、**`lease-seconds`（30，从 `StreamMessageProcessor.LEASE_SECONDS` 迁出）**、`claim-interval`（5s）
  - [ ] `taskhub.relay.enabled`、`lease-seconds`（60）、`batch-limit`（50）、`interval`（5s）
  - [ ] `taskhub.scanner.enabled`、`max-dispatch-count`（20）、`scan-limit`（100）、`interval`（5s）
  - [ ] `taskhub.schema-init.enabled`（默认值需决策：false 让业务自己执行 DDL，还是 true 自动建表——推荐 true + 文档说明）
- [ ] `@Validated` + `@Min/@NotBlank`：非法配置启动即失败且信息清晰；并校验 `pending-min-idle-seconds > lease-seconds`（或至少 warn）
- [ ] 兼容现有 `taskhub.*` 键名（`application.yml` 里的键不改名，避免升级破坏）
- [ ] 时间类属性用 `Duration`（`5s`/`60s`）还是 int 秒：建议 Duration 并保持旧键可解析（或明确迁移说明）
- [ ] 生成 `spring-configuration-metadata.json`，IDE 有补全；写一份配置表进 README

### 5-M3 自动配置

- [ ] `TaskHubAutoConfiguration`：`@AutoConfiguration(after = {RedisAutoConfiguration, DataSourceAutoConfiguration, MybatisAutoConfiguration})` + `@MapperScan`（或 `@Import` mapper 扫描配置），全部 Bean 用 `@Bean` 显式声明
- [ ] `@EnableScheduling` 的归属：不能在库类上硬编码导致业务应用无法控制——在自动配置类上加 `@ConditionalOnMissingBean` 的调度配置或文档说明；验证 demo-app 不加 `@EnableScheduling` 也能跑
- [ ] 总开关 `@ConditionalOnProperty(prefix="taskhub", name="enabled", matchIfMissing=true)` + 分组件开关（worker/relay/scanner/lease），**替换 `@Profile("!test")`**（测试改用属性关闭；确认去掉 Profile 后现有测试行为不变）
- [ ] `@ConditionalOnMissingBean` 覆盖点：`TaskService`、`TaskHandlerRegistry`、`StreamMessageProcessor`、`StreamWorker`、`OutboxRelay`、`OutboxScanner`、`LeaseReclaimer`、`PendingMessageReclaimer`、`TaskStreamConfig`、`TaskHubProperties`、`TaskDispatcher`/`StreamDispatcher`——业务可替换任一协作者
- [ ] `@ConditionalOnClass`/`@ConditionalOnBean`：缺 Redis / DataSource 时的行为明确（启动失败 or 不装配核心组件 + 清晰报错）
- [ ] 确认 `TaskhubApplication` 简化为 `@SpringBootApplication`（或保留 `@EnableScheduling` 也无害，验证两种都可）
- [ ] 自动配置不在 test 上下文触发后台调度（用属性关闭或 `@ConditionalOnProperty`），保证测试纯净可预期

### 5-M4 处理器 SPI 与业务契约

- [ ] 保留"Spring Bean 即插件"：业务只需声明 `@Bean`/`@Component` 实现 `TaskHandler`；注册表保持 `List<TaskHandler>` 注入
- [ ] **重名校验**：`taskType` 重复在启动时抛清晰异常（列出冲突的类名），不要依赖 `Collectors.toMap` 的默认报错
- [ ] 契约文档化（docs/08）：
  - [ ] `execute(Task)` 返回值写入 `result`（长度限制、null 语义）
  - [ ] 抛异常 = 可重试失败；不可重试错误如何表达？（可考虑增加 `NonRetryableTaskException` 直接 DEAD，列为可选项，不做也不缺陷）
  - [ ] **幂等要求**：至少一次执行，处理器需按 `taskId`/业务键幂等（邮件去重、重复扣款防护）
  - [ ] **执行时长契约**：必须显著小于 `lease-seconds`（默认 30s）；超时后果（被回收计一次失败、可能重复执行）
  - [ ] 处理器内不得吞掉 `InterruptedException` 等约定
- [ ] 程序化提交 API：`TaskHubClient` / `TaskPublisher` 接口 + 默认实现（submit/get），Controller 只做 HTTP 适配（放 demo-app 或可选自动配置）
- [ ] 提交参数：`maxRetries` 默认值从 `TaskService` 硬编码 3 迁到配置（`taskhub.default-max-retries`）；是否允许按提交覆盖（可选，需改 `SubmitTaskRequest`）
- [ ] 可选：提交时校验 taskType 是否已注册 handler（避免入队即 DEAD）；需权衡"应用尚未部署 handler 时的前向兼容"，写决策

### 5-M5 数据库 Schema 与资源打包

- [ ] Starter 内置 DDL 资源：`META-INF/taskhub/schema.sql`（新库基线，等于当前 schema.sql）+ 迁移说明（V3/V4 历史库如何升）
- [ ] `taskhub.schema-init.enabled=true` 时用 `ResourceDatabasePopulator`/自定义 `ApplicationRunner` 执行（需处理与业务 `spring.sql.init` 的顺序与重复执行幂等）；false 时文档给出执行方式
- [ ] demo-app 移除 `spring.sql.init` 依赖的 schema.sql（或保留用于对照测试），确保 Starter 自身可建表
- [ ] MyBatis mapper XML 打包与加载验证：`classpath*:mapper/*.xml` 是否被业务应用的 `mybatis.mapper-locations` 覆盖冲突 → 自动配置里给默认值或文档提示；`mybatis.configuration.map-underscore-to-camel-case=true` 是否必须（当前依赖它）→ 在配置中显式保证
- [ ] 确认 `sql/V3`、`sql/V4` 与 `schema.sql` 三者一致（第 4 周已同步，Starter 基线再对一遍）

### 5-M6 生命周期、并发与容错

- [ ] Worker 线程管理改用 Spring 生命周期：`SmartLifecycle` + 线程池（或 `ThreadPoolTaskExecutor`），启动顺序：先确保消费组存在 → 再启动消费；停止时 `running=false` + 等待在途任务（可配置 `shutdown-await`），超时再中断
- [ ] 定时任务调度：配置独立 `TaskScheduler` 线程池（≥3，避免 relay/scanner/reclaimer 在默认单线程上互相排队）；间隔改为可配
- [ ] 运行期 Redis 容错（对应 A2）：worker XREADGROUP / XAUTOCLAIM / relay XADD 遇 `NOGROUP` 时尝试重建消费组（带节流），其他 Redis 异常保持退避重试并降噪日志
- [ ] 关闭组件后的依赖安全：`worker.enabled=false` 时 `PendingMessageReclaimer` 不强行创建导致启动报错（用 `@ConditionalOnBean`/同条件包裹）；`relay.enabled=false` 时 scanner 是否也需联动关闭（scanner 只写事件不转发会积压）→ 决策并文档化
- [ ] 可选加分：`LeaseRenewer` 心跳续租（在途任务定期 UPDATE `lease_deadline = NOW()+lease`，条件 `owner=? AND status='PROCESSING'`），并实测"执行 40s 的任务不被误回收"
- [ ] 可选加分：`TaskHubHealthIndicator`（暴露 PEL 长度、PROCESSING 数、DEAD 数、WAITING 超封顶数）或基础 Micrometer 指标

### 5-M7 测试与验收

- [ ] 自动配置测试（不依赖真实 Redis/MySQL）：`ApplicationContextRunner` 覆盖——
  - [ ] 默认属性下核心 Bean 全部装配、后台组件按开关装配
  - [ ] `taskhub.enabled=false` → 全部不装配
  - [ ] `worker.enabled=false` / `relay.enabled=false` / `scanner.enabled=false` 分别生效且无缺失依赖报错
  - [ ] `@ConditionalOnMissingBean` 覆盖生效（自定义 TaskService/TaskHandlerRegistry 优先）
  - [ ] 属性绑定与默认值、非法值（线程数 0、min-idle < lease、空 stream key）启动失败
  - [ ] metadata 生成存在
- [ ] 现有 44 测迁移到新模块后全绿；给新增单测：
  - [ ] `OutboxRelayTest`（Mockito：抢占 0 不转发、转发成功/失败回退、markSent 返回 0 视为所有权丢失、token/owner 守卫）
  - [ ] `OutboxScannerTest`（冷却闸、活跃事件防风暴、封顶过滤、补投失败继续）
  - [ ] `TaskHandlerRegistryTest`（重名启动失败、未注册返回 null）
  - [ ] `StreamWorker` 批量/停止/异常退避的最小测试（可用 Mockito + fake records）
  - [ ] `PendingMessageReclaimer` 解析 RESP→MapRecord 的单测（如可行；否则靠 E2E）
- [ ] 端到端验收（真实 MySQL + VM Redis）：
  - [ ] 启动 demo-app（仅引 Starter）：自动建表（若开 schema-init）、自动建组、4 线程消费
  - [ ] 现有 7 项 E2E 场景用 Starter 版本重跑一遍（至少：Outbox 完整链路、租约回收、XAUTOCLAIM、双实例 relay、100 并发压测）
  - [ ] 关掉所有后台组件（纯库模式：业务只 submit，不自带 worker/relay）→ 另一实例开组件 → 任务仍被消费（验证 Starter 组件可独立裁剪）
- [ ] `mvn clean verify` 一键全绿；构建产物可 `mvn install` 到本地仓库

### 5-M8 文档与交付

- [ ] `docs/08-week5-starter-design.md`：定稿（模块图、自动配置清单、属性表、契约、组件开关、失败语义、边界）
- [ ] `docs/09-week5-stage-summary.md`：总结 + 验证证据 + 未解决清单 + 第 5 周反向讲解题
- [ ] `README.md`：Starter 快速开始（依赖坐标、最小配置、写一个 Handler、启动）、配置表、从旧版迁移（V3/V4、键兼容）、模块说明
- [ ] 回写 docs/01–07 中与 Starter 化相关的旧假设（如 docs/02 第 129 行"容器模式第 5 周评估"→给出结论：继续自管线程/或改容器，写清选择）
- [ ] 清理/更新过时注释（`TaskMapper` 类注释、学员提问式注释去留）
- [ ] 提交并推送 GitHub

---

## 5. 明确不做 / 延后（避免第 5 周范围膨胀）

| 项 | 结论 | 理由 |
|---|---|---|
| 心跳续租（LeaseRenewer） | 可选加分，不列为必做 | 当前契约"执行远小于 30s"可用；做了更好，但会加在途登记与测试面 |
| XTRIM / 数据保留清理 | 延后（部署课题） | 不影响正确性；文档给出建议（`XTRIM MINID`/定期归档） |
| XAUTOCLAIM next-start 游标 | 延后 | PEL 未压测到需要；改造成本低但先记边界 |
| scanner 竞态修复 | 可选 | 已证实良性（无重复执行）；若要修，用事务内复查 status 即可 |
| 管理 API（列表/重试/取消 DEAD） | 延后 | 非 Starter 封装主线；先把自动配置做扎实 |
| Redis 集群/HA/持久化 | 延后（环境课题） | 单机 Redis 是本机虚拟机环境约束 |
| Flyway/Liquibase 集成 | 延后 | 先用内置 schema.sql + 手工迁移说明 |

---

## 6. 第 5 周验收标准（Definition of Done）

1. 一个全新的最小 Spring Boot 应用（只含 Starter 依赖 + DataSource/Redis 连接配置 + 一个 `TaskHandler` Bean + `POST` 调用或 `TaskHubClient` 调用）能启动、自动建表建组、提交并执行任务到 SUCCEEDED——不需要复制任何 `com.thy588.taskhub` 源码，也不需要手动 `@EnableScheduling`/`@MapperScan`。
2. 只改配置即可：关掉 worker/relay/scanner 任一组件；切换 stream key/group；调整线程数/批量/租约/封顶；`taskhub.enabled=false` 完全退化为普通 Spring Boot 应用。
3. 自动配置测试覆盖全部开关与 `@ConditionalOnMissingBean` 覆盖点，无真实中间件依赖；迁移后的全量测试（含新增单测）全绿；`mvn clean verify` 通过。
4. E2E 验收场景（Outbox 链路、租约回收、XAUTOCLAIM、双实例 relay、并发压测）在 Starter 形态下复验通过，证据写入 docs/09。
5. 文档齐全：docs/08、docs/09、README 快速开始与配置表；未解决事项诚实列出。

---

## 7. 第 5 周反向讲解检验题（阶段末作答）

1. `@ConditionalOnMissingBean` 解决什么问题？为什么 Starter 里几乎每个 Bean 都要考虑它？哪些 Bean 反而**不该**开放覆盖（想想守卫语义/常量）？
2. 为什么 Starter 不能强依赖 `spring-boot-starter-web`？`@ConditionalOnClass(WebMvc)` + `@ConditionalOnProperty` 如何让"默认不带 HTTP、按需开启"成为可能？
3. `@Profile("!test")` 换成 `@ConfigurationProperties` 开关的好处是什么？测试里怎样证明"关掉 worker 后 relay 仍能独立工作、但 scanner 不会无限积压"？
4. 优雅停机时为什么"等在途任务完成"比"直接 set running=false"更重要？如果停机发生在"任务已执行成功、标 SENT/SUCCEEDED 之前"，分别由哪套机制兜底（租约回收 / XAUTOCLAIM / outbox SENDING 租约）？
5. 为什么 Starter 要给 `pending-min-idle-seconds > lease-seconds` 做校验或告警？反过来配置会在什么场景下造成重复执行？
6. 已经实现的系统里，哪些可靠性语义属于"框架保证"（守卫、租约、outbox），哪些属于"业务必须遵守的契约"（处理器幂等、执行时长）？Starter 如何把后者的边界说清楚而不越权？
