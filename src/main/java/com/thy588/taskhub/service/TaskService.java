package com.thy588.taskhub.service;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.mapper.TaskMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 任务服务。
 *
 * <p>第 1 周范围：幂等提交 + 查询 + 受守卫的状态转换。
 * <p>第 2 周范围：提交链路双写第二步——入库成功后写 Redis Stream（先库后流）。
 * <p>第 3 周范围：Outbox 化——提交改为"同库双行事务"（task + outbox_event）
 */
@Service
public class TaskService {

    private final TaskMapper taskMapper;
    private final OutboxEventMapper outboxEventMapper;

    /** 默认最大重试次数（taskhub.default-max-retries，默认 3；第 5 周从硬编码迁出） */
    private final int defaultMaxRetries;

    public TaskService(TaskMapper taskMapper,
                       OutboxEventMapper outboxEventMapper,
                       @Value("${taskhub.default-max-retries:3}") int defaultMaxRetries) {
        this.taskMapper = taskMapper;
        this.outboxEventMapper = outboxEventMapper;
        this.defaultMaxRetries = Math.max(1, defaultMaxRetries);
    }

    /**
     * 提交任务（幂等）。
     *
     * <p>幂等保障：
     * 1. 直接 INSERT，唯一索引 uk_idempotency 是**唯一**的保障；
     * 2. 撞唯一索引时捕获 DuplicateKeyException，复查并返回已存在的任务；
     * 3. 不再有"先 SELECT 的快速路径"——它不是保障，只是多一次 IO。
     *
     * <p>第 3 周的 Outbox 化（与第 2 周"去掉事务"恰好相反）：
     * 事务回归，因为现在两个写操作**都是 MySQL**，同库本地事务管得住——
     * 任务行与事件行同生共死，"该被分发"的意图永不丢失。
     * XADD 交给 relay 异步转发：转发失败可重试，转发重复由下游幂等消化。
     *
     * <p>事务边界的注意点：MySQL 的唯一键冲突不会中止事务，但 Spring 默认会把事务标记为
     * rollback-only，因此用 noRollbackFor 放行该异常，让 catch 分支能在同一事务里复查。
     */
    //这里的幂等键是怎么实现的，谁来实现，有没有可能任务类型和任务内容都相同，但是幂等键不同，导致本来应该执行一次的任务被执行多次
    @Transactional(noRollbackFor = DuplicateKeyException.class)
    public Task submit(String idempotencyKey, String taskType, String payload) {
        Task task = new Task();
        task.setIdempotencyKey(idempotencyKey);
        task.setTaskType(taskType);
        task.setPayload(payload);
        task.setStatus(TaskStatus.WAITING);
        task.setRetryCount(0);
        // 第 5 周：最大重试次数从配置读取（taskhub.default-max-retries，默认 3）
        task.setMaxRetries(defaultMaxRetries);
        // next_execute_time 故意留 NULL = "立即可执行"。
        // 不写应用当前时间的原因（3-M1 集成测试实测发现）：列类型是 DATETIME（无小数秒），
        // MySQL 写入带小数秒的值会四舍五入——17:46:27.700 会被存成 17:46:28，
        // 于是 claim 的 next_execute_time <= NOW() 闸门在约半秒内不成立，
        // 任务刚提交就可能领不到（靠 scanner 自愈，但白跑一轮）。
        // NULL 由 claim / selectDueWaiting 的 IS NULL 分支处理，不依赖任何时钟。
        //所以这个问题是怎么处理解决的

        try {
            taskMapper.insert(task);
        } catch (DuplicateKeyException e) {
            // 幂等兜底：重复提交（含并发）撞唯一索引——复查并返回已存在的任务，不写事件
            Task created = taskMapper.selectByIdempotencyKey(idempotencyKey);
            if (created == null) {
                throw e; // 理论上不会发生，保守地向外抛
            }
            return created;
        }

        // Outbox 第二写：分发意图与任务行在同一个本地事务里固化。
        // payload 自包含（流消息体只含 taskId 引用），relay 转发时零额外查询。
        OutboxEvent event = new OutboxEvent();
        event.setTaskId(task.getId());
        event.setStatus(OutboxEventStatus.PENDING);
        event.setPayload("{\"taskId\":" + task.getId() + "}");
        outboxEventMapper.insert(event);

        return task;
    }

    /** 按主键查询任务，不存在时返回 null（由控制器映射为 404） */
    public Task getTask(Long id) {
        return taskMapper.selectById(id);
    }

    /**
     * 受守卫的状态转换。
     *
     * @return true=转换成功；false=被拒绝（当前状态与 from 不符，或任务不存在）
     */
    @Transactional
    public boolean transition(Long id, TaskStatus from, TaskStatus to) {
        return taskMapper.updateStatusWithGuard(id, from, to) == 1;
    }
}
