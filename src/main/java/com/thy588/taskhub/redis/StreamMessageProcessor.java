package com.thy588.taskhub.redis;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.handler.TaskHandler;
import com.thy588.taskhub.handler.TaskHandlerRegistry;
import com.thy588.taskhub.mapper.TaskMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 流消息处理器：消费循环里的分支表逻辑（第 2 周模块 3b 核心）。
 *
 * <p>设计依据：docs/02-redis-streams-dispatch.md 4.2 节。
 *
 * <p>可靠性纪律：
 * 1. 所有状态判断以 MySQL 为唯一真相（流驱动、库决策）；
 * 2. 只有返回 true 的分支才允许 ack——"还需要人处理"的消息一律留 PEL；
 * 3. claim 与 markSucceeded 都是带守卫的条件 UPDATE，影响行数定胜负。
 */
@Component
public class StreamMessageProcessor {

    /** 租约时长（秒）：第 4 周监管者据此判断持有者是否失联 */
    public static final long LEASE_SECONDS = 30;

    private static final Logger log = LoggerFactory.getLogger(StreamMessageProcessor.class);

    private final TaskMapper taskMapper;
    private final TaskHandlerRegistry handlerRegistry;

    public StreamMessageProcessor(TaskMapper taskMapper, TaskHandlerRegistry handlerRegistry) {
        this.taskMapper = taskMapper;
        this.handlerRegistry = handlerRegistry;
    }

    /**
     * 处理一条已投递的消息。
     *
     * @param record   流消息（消息体含 taskId 字段）
     * @param workerId 本工位的标识（写入 owner，参与守卫）
     * @return true=可以 ack（已终态处理或已降级跳过）；false=不能 ack（消息留 PEL 等待重投递）
     */
    //往后的性能考虑：
    // 消息一直存在流中，前面先拿到任务id，紧接着就是查库操作
    // 可以查完库后再放到缓存中
    // 往后拿到任务id可以直接查缓存不用查库
    public boolean process(MapRecord<String, ?, ?> record, String workerId) {
        Object taskIdObj = record.getValue().get("taskId");
        //为什么会null，什么情况会触发，taskidobj这个是什么
        if (taskIdObj == null) {
            log.warn("[Worker] 消息缺少 taskId 字段，ack+跳过: msgId={}", record.getId());
            return true;
        }
        Long taskId;
        try {
            taskId = Long.valueOf(taskIdObj.toString());
            //taskid本身可能出现异常
        } catch (NumberFormatException e) {
            log.warn("[Worker] taskId 非法，ack+跳过: msgId={}, taskId={}", record.getId(), taskIdObj);
            return true;
        }
//-------------------------------以上是拿到任务id--------------------------------------------------------
        Task task = taskMapper.selectById(taskId);
        //这一步是前面投递消息的时候，先写库再投流可能出现的异常，导致投流成功而写库失败
        if (task == null) {
            log.warn("[Worker] 幽灵消息：任务 {} 在 MySQL 不存在，ack+跳过", taskId);
            return true;
        }

        switch (task.getStatus()) {
            case WAITING:
                return processWaiting(task, workerId);
            case PROCESSING:
                // 本周简化规则：不执行、ack+跳过+日志。
                // 已知边界：执行中崩溃的重投递会被此分支跳过（任务停留 PROCESSING），
                // 第 3 周重试 + 第 4 周租约回收共同治理。
                log.info("[Worker] 任务 {} 处于 PROCESSING（持有者 {}），本周简化规则：ack+跳过",
                        taskId, task.getOwner());
                return true;
            case SUCCEEDED:
            case DEAD:
                // 终态：重复投递的幂等消费核心——不重复执行，直接确认消息
                log.debug("[Worker] 任务 {} 已处于终态 {}，ack+跳过", taskId, task.getStatus());
                return true;
            default:
                log.warn("[Worker] 任务 {} 状态未知，ack+跳过", taskId);
                return true;
        }
    }

    /** WAITING 分支：claim 抢占 → 路由处理器执行 → 守卫提交 */
    private boolean processWaiting(Task task, String workerId) {
        //worker占有任务并处理的截止时间：当前时间加30秒
        int claimRows = taskMapper.claim(task.getId(), workerId,
                LocalDateTime.now().plusSeconds(LEASE_SECONDS));
        //原子操作，update语句会返回影响的行数，影响0行代表抢占失败
        if (claimRows == 0) {
            // 抢占失败：其他工位已领取，本条消息对本工位已完成使命
            //为什么未胜出要发ack，这不就代表了消息已经被消费了吗，但是实际上抢占失败和已消费是两个东西
            log.debug("[Worker] 任务 {} claim 未胜出，ack+跳过", task.getId());
            return true;
        }

        TaskHandler handler = handlerRegistry.getHandler(task.getTaskType());
        if (handler == null) {
            // 降级策略 (a)：未注册类型 → 释放 claim（守卫回 WAITING，清 owner/租约）→ ack + ERROR 告警。
            // 释放后任务可被后续部署了新处理器的版本重新领取；第 3 周方案 (c) 将其转 DEAD 治理。
            int released = taskMapper.releaseClaim(task.getId(), workerId);
            log.error("[Worker] 任务 {} 的类型 [{}] 未注册处理器，claim 已释放（影响 {} 行），ack+跳过，回到 WAITING 待治理",
                    task.getId(), task.getTaskType(), released);
            return true;
        }

        String result;
        try {
            result = handler.execute(task);
        } catch (Exception e) {
            // 业务执行失败：不 ack，消息留 PEL 等待重投递（第 3 周重试机制接管）
            log.error("[Worker] 任务 {} 执行抛异常，不 ack，留 PEL 等待重投递", task.getId(), e);
            return false;
        }

        int commitRows = taskMapper.markSucceeded(task.getId(), workerId, result);
        if (commitRows == 0) {
            // 守卫提交失败：所有权中途丢失（被监管者回收），本次执行结果作废
            //任务执行成功但是更新状态失败，为什么
            log.error("[Worker] 任务 {} 守卫提交失败（所有权已丢失），不 ack", task.getId());
            return false;
        }

        log.info("[Worker] 任务 {} 执行成功并提交 SUCCEEDED，ack", task.getId());
        return true;
    }
}
