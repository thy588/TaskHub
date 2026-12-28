package com.thy588.taskhub.service;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.redis.StreamDispatcher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 任务服务。
 *
 * <p>第 1 周范围：幂等提交 + 查询 + 受守卫的状态转换。
 * 第 2 周范围：提交链路增加双写第二步——入库成功后写 Redis Stream（先库后流）。
 */
@Service
public class TaskService {

    private final TaskMapper taskMapper;
    private final StreamDispatcher streamDispatcher;

    public TaskService(TaskMapper taskMapper, StreamDispatcher streamDispatcher) {
        this.taskMapper = taskMapper;
        this.streamDispatcher = streamDispatcher;
    }

    /**
     * 提交任务（幂等）。
     *
     * <p>幂等三重保障：
     * 1. 先按幂等键查询，命中则直接返回原任务（重复提交不产生新任务，也不重复写流）；
     * 2. 未命中则插入新任务，初始状态 WAITING；
     * 3. 并发场景下"查询"与"插入"之间可能撞上唯一索引，
     *    捕获 DuplicateKeyException 后复查并返回对方创建的任务。
     *
     * <p>双写顺序：先库后流。insert 是单语句原子提交，本方法不再声明 @Transactional——
     * 若声明事务，XADD 会发生在库提交之前，违反先库后流。
     * 已知窗口：库已提交、流写入失败 → 任务滞留 WAITING（第 3 周 Outbox 关闭）。
     */
    public Task submit(String idempotencyKey, String taskType, String payload) {
        //根据幂等键进行查库操作，检查是否已有任务
        //这里的查库操作会有并发性能问题，大量请求都去执行大量的io操作，性能肯定很差
        Task existing = taskMapper.selectByIdempotencyKey(idempotencyKey);
        if (existing != null) {
            return existing;
        }

        Task task = new Task();
        task.setIdempotencyKey(idempotencyKey);
        task.setTaskType(taskType);
        task.setPayload(payload);
        task.setStatus(TaskStatus.WAITING);
        task.setRetryCount(0);
        task.setMaxRetries(3);
        task.setNextExecuteTime(LocalDateTime.now());

        try {
            taskMapper.insert(task);
        } catch (DuplicateKeyException e) {
            // 并发兜底：另一个请求已抢先插入同一个幂等键
            Task created = taskMapper.selectByIdempotencyKey(idempotencyKey);
            if (created == null) {
                throw e; // 理论上不会发生，保守地向外抛
            }
            return created;
        }
        // 双写第二步：入库已提交，写分发流（消息体只含任务 ID）
        streamDispatcher.dispatch(task.getId());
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
