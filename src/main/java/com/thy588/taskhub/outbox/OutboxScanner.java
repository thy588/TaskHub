package com.thy588.taskhub.outbox;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.util.BackoffUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Outbox scanner：补救扫描器
 *
 * <p>它治的是"任务行认为该做，但流里没有指派单"的滞留：
 * <ul>
 *   <li>执行失败走重试后回到 WAITING 等退避到期的任务；</li>
 *   <li>任何"双写窗口"之外的投流缺口。</li>
 * </ul>
 *
 * <p>关键设计：scanner **不直接 XADD**，只往 outbox_event 写"重新分发"事件——
 * 全系统只有relay能重新投流，转发的崩溃恢复与幂等兜底因此只有一套机制。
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

    private final TaskMapper taskMapper;
    private final OutboxEventMapper outboxEventMapper;
    private final TransactionTemplate transactionTemplate;

    /** 单轮扫描上限（taskhub.scanner.scan-limit，默认 100） */
    private final int scanLimit;

    /**
     * 补投封顶（第 4 周）：dispatch_count 达到该值的任务停止自动补投（留在 WAITING 供人工/告警排查）。
     * 目的：无消费者等场景下，防止事件表与流被无限灌入（第 3 周遗留的"dispatch_count 无上限"）。
     * 选 20 的依据：退避指数在 10 封顶（1024s），10 次后每次间隔约 17 分钟，20 次约 3 小时——
     * 足够覆盖一次常规故障恢复窗口，又不至于让失败循环无限堆积事件。
     */
    private final int maxDispatchCount;

    public OutboxScanner(TaskMapper taskMapper,
                         OutboxEventMapper outboxEventMapper,
                         TransactionTemplate transactionTemplate,
                         @Value("${taskhub.scanner.max-dispatch-count:20}") int maxDispatchCount,
                         @Value("${taskhub.scanner.scan-limit:100}") int scanLimit) {
        this.taskMapper = taskMapper;
        this.outboxEventMapper = outboxEventMapper;
        this.transactionTemplate = transactionTemplate;
        this.maxDispatchCount = maxDispatchCount;
        this.scanLimit = Math.max(1, scanLimit);
    }

    /** 每 5 秒扫描一次到期任务，通过两道过滤的补投一条事件 */
    //职责就是把SENT改为PENDING
    //这个扫描器只要是到了退避时间，且事件状态是SENT就直接做重投，缺少判断，任务只要是投流成功，事件状态就是SENT
    //但是没有区分任务是否需要被重新执行，这里的做法是不区分，一股脑全都重新投流，因为下游有守卫兜底
    //已经被执行成功的任务再次投流，下游也不会重新执行，对此无影响。本身就需要被重新执行的任务也同样被投流，这才是主要目的
    @Scheduled(fixedDelayString = "${taskhub.scanner.interval-ms:5000}")
    public void scanOnce() {
        List<Task> due = taskMapper.selectDueWaiting(scanLimit, maxDispatchCount);
        if (due.isEmpty()) {
            return;
        }

        int republished = 0;
        for (Task task : due) {
            //小于退避时间略过
            if (!cooldownPassed(task)) {
                continue;
            }
            //只改SENT状态
            if (outboxEventMapper.countActiveByTaskId(task.getId()) > 0) {
                continue; // 已有活跃事件，relay 会转发，无需补投
            }
            int expectedDispatchCount = task.getDispatchCount() == null ? 0 : task.getDispatchCount();
            if (republish(task.getId(), expectedDispatchCount)) {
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
        //最近投流时间到现在，这期间的时间
        long elapsed = Duration.between(last, LocalDateTime.now()).getSeconds();
        return elapsed >= BackoffUtil.backoffSeconds(dispatchCount);
    }

    /**
     * 补投：CAS 更新投流元数据 + 写事件，必须在同一个事务里（第 5 周竞态修复）。
     *
     * <p>顺序与守卫：
     * <ol>
     *   <li>先执行 {@code tryUpdateDispatchMeta(id, 扫描时读到的 dispatch_count)}：
     *       WHERE status='WAITING' AND dispatch_count=期望值；</li>
     *   <li>影响 0 行 = 任务在"选中→补投"之间已被领取/完成/转 DEAD，或被另一 scanner 抢先补投
     *       → 直接返回，不写事件（修复此前观测到的 60 任务 62 条事件竞态）；</li>
     *   <li>影响 1 行 → 同一事务内写 PENDING 事件；插入失败则整体回滚（计数一并回滚）。</li>
     * </ol>
     * 只写事件，不写流——转发是 relay 的职责。
     */
    private boolean republish(Long taskId, int expectedDispatchCount) {
        try {
            Boolean republished = transactionTemplate.execute(tx -> {
                int rows = taskMapper.tryUpdateDispatchMeta(taskId, expectedDispatchCount);
                if (rows == 0) {
                    return false;
                }
                OutboxEvent event = new OutboxEvent();
                event.setTaskId(taskId);
                event.setStatus(OutboxEventStatus.PENDING);
                event.setPayload("{\"taskId\":" + taskId + "}");
                outboxEventMapper.insert(event);
                return true;
            });
            if (!Boolean.TRUE.equals(republished)) {
                log.debug("[Scanner] 任务 {} 状态或投流计数已变化（已被领取/完成/并发补投），放弃本次补投", taskId);
                return false;
            }
            log.debug("[Scanner] 任务 {} 已补投事件", taskId);
            return true;
        } catch (Exception e) {
            // 单条失败不影响其余任务；下轮扫描会重试
            log.error("[Scanner] 任务 {} 补投失败", taskId, e);
            return false;
        }
    }
}
