# TaskHub

可靠异步任务执行机制的研究性 Java 后端项目。

## 技术主线

1. **可靠性与消息投递**：幂等、状态机、重试、死信
2. **分布式调度与并发控制**：MySQL + Redis Streams 消费者组
3. **Spring Boot Starter 工程封装**

## 第 1 周范围

任务模型 + 状态机 + MySQL 持久化 + 幂等提交接口。

## 运行

1. MySQL 8.x，数据库 `taskhub`（`schema.sql` 已提供；Spring Boot 启动时也会自动执行建表）
2. 设置环境变量 `MYSQL_PASSWORD` 为本地 MySQL 密码（密码不写进任何提交到仓库的文件）
   - IDEA：Run/Debug Configurations → Environment variables → 添加 `MYSQL_PASSWORD=你的密码`
3. 第 2 周起需要 Redis（计划由虚拟机提供）：设置 `REDIS_HOST` / `REDIS_PORT`，默认 127.0.0.1:6379；Redis 不可用时应用启动失败（fail-fast）
4. 运行 `TaskhubApplication.main()`，或 `mvn spring-boot:run`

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

- `docs/01-task-model-and-state-machine.md`：任务模型与状态机定稿（含异常场景覆盖与权衡记录）
