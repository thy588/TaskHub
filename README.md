# TaskHub

可靠异步任务执行机制的研究性 Java 后端项目。

## 技术主线

1. **可靠性与消息投递**：幂等、状态机、重试、死信、Transactional Outbox
2. **分布式调度与并发控制**：MySQL + Redis Streams 消费者组
3. **Spring Boot Starter 工程封装**

## 当前进度（约 5 周计划）

- 第 1 周 ✅ 任务模型 + 状态机 + MySQL 持久化 + 幂等提交
- 第 2 周 ✅ Redis Streams 分发 + 消费者组 + 幂等消费 + 先库后流双写（Worker 随应用启动自动消费）
- 第 3 周 ▶ Transactional Outbox + 失败重试（指数退避）+ 死信
- 第 4 周：租约回收 + XAUTOCLAIM + 批量拉取 + 多 Worker 并发
- 第 5 周：taskhub-spring-boot-starter 封装

## 项目结构

```
src/main/java/com/thy588/taskhub
├── TaskhubApplication.java   # 启动类
├── domain/                   # Task 实体 + TaskStatus 状态机（WAITING/PROCESSING/SUCCEEDED/DEAD）
├── mapper/                   # TaskMapper（MyBatis，守卫 UPDATE 全部显式可见）
├── service/TaskService.java  # 幂等提交（先库后流）+ 查询 + 受守卫状态转换
├── redis/                    # 第 2 周：建组基建、StreamDispatcher（写流）、StreamWorker（消费循环）、StreamMessageProcessor（分支表）
├── handler/                  # 第 2 周：TaskHandler 契约 + 注册表 + 演示处理器
└── controller/               # POST /tasks、GET /tasks/{id}
```

## 运行

1. MySQL 8.x，数据库 `taskhub`（`schema.sql` 已提供；Spring Boot 启动时自动执行建表）
2. Redis ≥ 6.2（Streams/XAUTOCLAIM 需要；当前由虚拟机 Docker 容器提供：192.168.47.132:6379，无认证，--restart=always）
3. 环境变量（密码不进仓库）：
   - `MYSQL_PASSWORD` = 本地 MySQL 密码
   - `REDIS_HOST` / `REDIS_PORT`（默认 127.0.0.1:6379）
   - IDEA：Run/Debug Configurations → Environment variables 中添加
4. 运行 `TaskhubApplication.main()` 或 `mvn spring-boot:run`
   - Redis 不可用时应用启动失败（fail-fast，刻意设计）
   - 应用启动后：自动幂等建消费者组 + 启动后台 Worker 线程消费流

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
