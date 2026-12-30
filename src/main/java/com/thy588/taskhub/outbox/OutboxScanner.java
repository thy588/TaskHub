package com.thy588.taskhub.outbox;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.util.BackoffUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Outbox scanner：补救扫描器（docs/04 第 4.4 节）。
 *
 * <p>它治的是"任务行认为该做，但流里没有指派单"的滞留：
 * <ul>
 *   <li>第 2 周遗留的历史任务（如未注册类型被降级释放的 24 号）；</li>
 *   <li>执行失败走路 B 后回到 WAITING 等退避到期的任务；</li>
 *   <li>任何"双写窗口"之外的投流缺口。</li>
 * </ul>
 *
 * <p>关键设计：scanner **不直接 XADD**，只往 outbox_event 写"重新分发"事件——
 * 全系统 XADD 的作者只有 relay，转发的崩溃恢复与幂等兜底因此只有一套机制。
 *
 * <p>两道过滤防热环：
 * <ol>
 *   <li><b>冷却</b>：now - last_dispatch_at &gt;= backoff(dispatch_count)，带随机抖动；</li>
 *   <li><b>防风暴</b>：该任务已有 PENDING/SENDING 事件时不再补投（relay 停机后的事件洪峰）。</li>
 * </ol>
 *
 * <p>与 PEL 中尚未投递的旧消息可能短暂重叠 → 产生重复消息，claim 守卫互斥，良性。
 *
 * <p>test profile 下不启动。
 */
@Component
@Profile("!test")
public class OutboxScanner {

    private static final Logger log = LoggerFactory.getLogger(OutboxScanner.class);

    /** 单轮扫描上限 */
    private static final int SCAN_LIMIT = 100;

    private final TaskMapper taskMapper;
    private final OutboxEventMapper outboxEventMapper;
    private final TransactionTemplate transactionTemplate;

    public OutboxScanner(TaskMapper taskMapper,
                         OutboxEventMapper outboxEventMapper,
                         TransactionTemplate transactionTemplate) {
        this.taskMapper = taskMapper;
        this.outboxEventMapper = outboxEventMapper;
        this.transactionTemplate = transactionTemplate;
    }

    /** 每 5 秒扫描一次到期任务，通过两道过滤的补投一条事件 */
    @Scheduled(fixedDelay = 5000)
    public void scanOnce() {
        List<Task> due = taskMapper.selectDueWaiting(SCAN_LIMIT);
        if (due.isEmpty()) {
            return;
        }

        int republished = 0;
        for (Task task : due) {
            if (!cooldownPassed(task)) {
                continue;
            }
            if (outboxEventMapper.countActiveByTaskId(task.getId()) > 0) {
                continue; // 已有活跃事件，relay 会转发，无需补投
            }
            if (republish(task.getId())) {
                republished++;
            }
        }
        if (republished > 0) {
            log.info("[Scanner] 到期任务 {} 个，补投事件 {} 条", due.size(), republished);
        }
    }

    /**
     * 冷却闸：从未投流（last_dispatch_at 为 NULL）立即放行；
     * 投流过则要求已过去的时间不少于 backoff(dispatch_count)。
     */
    private boolean cooldownPassed(Task task) {
        LocalDateTime last = task.getLastDispatchAt();
        if (last == null) {
            return true;
        }
        int dispatchCount = task.getDispatchCount() == null ? 0 : task.getDispatchCount();
        long elapsed = Duration.between(last, LocalDateTime.now()).getSeconds();
        return elapsed >= BackoffUtil.backoffSeconds(dispatchCount);
    }

    /**
     * 补投：写事件 + 更新投流元数据，必须在同一个事务里。
     * 只写事件，不写流——转发是 relay 的职责。
     */
    private boolean republish(Long taskId) {
        try {
            transactionTemplate.executeWithoutResult(tx -> {
                OutboxEvent event = new OutboxEvent();
                event.setTaskId(taskId);
                event.setStatus(OutboxEventStatus.PENDING);
                event.setPayload("{\"taskId\":" + taskId + "}");
                outboxEventMapper.insert(event);
                taskMapper.updateDispatchMeta(taskId);
            });
            log.debug("[Scanner] 任务 {} 已补投事件", taskId);
            return true;
        } catch (Exception e) {
            // 单条失败不影响其余任务；下轮扫描会重试
            log.error("[Scanner] 任务 {} 补投失败", taskId, e);
            return false;
        }
    }
}
