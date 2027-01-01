# TaskHub

可靠异步任务执行机制的研究性 Java 后端项目。

## 技术主线

1. **可靠性与消息投递**：幂等、状态机、重试、死信、Transactional Outbox
2. **分布式调度与并发控制**：MySQL + Redis Streams 消费者组
3. **Spring Boot Starter 工程封装**

## 当前进度（约 5 周计划）

- 第 1 周 ✅ 任务模型 + 状态机 + MySQL 持久化 + 幂等提交
- 第 2 周 ✅ Redis Streams 分发 + 消费者组 + 幂等消费 + 先库后流双写（Worker 随应用启动自动消费）
- 第 3 周 ✅ Transactional Outbox + 失败重试（指数退避）+ 死信
- 第 4 周 ✅ 租约回收 + XAUTOCLAIM + 批量拉取 + 多 Worker 并发 + relay 多实例
- 第 4 周加固 ✅ 心跳续租 + 消费组丢失自愈 + 优雅停机 + scanner CAS + 配置化 + 流维护（见 docs/09）
- 第 5 周：taskhub-spring-boot-starter 封装

## 项目结构

```
src/main/java/com/thy588/taskhub
├── TaskhubApplication.java   # 启动类（@EnableScheduling）
├── domain/                   # Task / OutboxEvent 实体 + 状态枚举
├── mapper/                   # TaskMapper / OutboxEventMapper（MyBatis，守卫 UPDATE 全部显式可见）
├── service/TaskService.java  # 幂等提交（同事务写 task + outbox_event）+ 查询 + 受守卫状态转换
├── outbox/                   # 第 3-4 周：OutboxRelay（多实例 relay）、OutboxScanner（补救扫描 + 封顶）
├── lease/                    # 第 4 周：LeaseReclaimer（租约过期回收）
├── redis/                    # 建组基建、StreamDispatcher、StreamWorker（批量/多线程）、StreamMessageProcessor（分支表）、PendingMessageReclaimer（XAUTOCLAIM）
├── handler/                  # TaskHandler 契约 + 注册表 + 演示处理器
├── util/BackoffUtil.java     # 全抖动指数退避
└── controller/               # POST /tasks、GET /tasks/{id}
```

## 运行

1. MySQL，数据库 `taskhub`（`schema.sql` 已提供；Spring Boot 启动时自动执行建表）
   - 2027-01-01 起数据已迁移到虚拟机 MySQL（192.168.47.132:3306，5.7.44），应用默认连虚拟机（`MYSQL_HOST` 可覆盖，连本地旧库设 `MYSQL_HOST=127.0.0.1`）；迁移记录见 `docs/10-migration-to-vm-mysql.md`
   - 既有库需依次执行迁移：`sql/V3__week3_outbox.sql`、`sql/V4__week4_lease_and_relay_owner.sql`
2. Redis ≥ 6.2（Streams/XAUTOCLAIM 需要；当前由虚拟机 Docker 容器提供：192.168.47.132:6379，无认证，--restart=always）
3. 环境变量（密码不进仓库）：
   - `MYSQL_PASSWORD` = MySQL 密码（必需）
   - `MYSQL_HOST` / `MYSQL_PORT`（默认 192.168.47.132:3306，虚拟机 MySQL）
   - `REDIS_HOST` / `REDIS_PORT`（默认 127.0.0.1:6379；虚拟机 Redis 请设 `REDIS_HOST=192.168.47.132`）
   - `WORKER_THREADS`（可选，默认 1）覆盖 `taskhub.worker.threads`
   - IDEA：Run/Debug Configurations → Environment variables 中添加
4. 运行 `TaskhubApplication.main()` 或 `mvn spring-boot:run`
   - Redis 不可用时应用启动失败（fail-fast，刻意设计）
   - 应用启动后：自动幂等建消费者组 + 启动后台 Worker 线程消费流；relay/scanner/租约监管者按定时任务运行
   - 可调参数见 `application.yml` 的 `taskhub.*`：stream key/group 与维护、worker threads/batch-size/lease-seconds/心跳、relay 与 scanner 批量/间隔、lease 回收与续租、scheduler 线程池、default-max-retries 等

## API

- `POST /tasks` 提交任务（幂等，重复提交返回原任务）
- `GET /tasks/{id}` 查询任务

示例：

```bash
curl -X POST http://localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"idempotencyKey":"order-123","taskType":"send-email","payload":"{\"orderId\":\"O-1\"}"}'

curl http://localhost:8080/tasks/1
```

## 设计文档

- `docs/01-task-model-and-state-machine.md`：任务模型与状态机定稿（第 1 周，含异常场景覆盖与权衡记录）
- `docs/02-redis-streams-dispatch.md`：分发链路定稿（第 2 周，含评审记录与端到端验证证据）
- `docs/03-week2-stage-summary.md`：第 2 周阶段总结（含检验结果与未解决问题诚实清单）
- `docs/04-week3-outbox-retry-deadletter.md`：第 3 周设计（Transactional Outbox、路 B 重试、降级 c、双计数器退避）
- `docs/05-week3-stage-summary.md`：第 3 周阶段总结
- `docs/06-week4-lease-xautoclaim-concurrency.md`：第 4 周设计（租约回收、XAUTOCLAIM、relay 多实例、批量并发）
- `docs/07-week4-stage-summary.md`：第 4 周阶段总结
- `docs/08-week5-checklist.md`：前四周自检报告 + 第 5 周（Starter 封装）任务清单
- `docs/09-hardening-gaps-1-6.md`：自检前六项缺口补齐记录（心跳续租、NOGROUP 自愈、优雅停机、scanner 竞态、配置化、XAUTOCLAIM 游标/流维护）
- `docs/10-migration-to-vm-mysql.md`：数据迁移到虚拟机 MySQL 5.7 的记录（兼容处理、时区、校验与应用切换）
