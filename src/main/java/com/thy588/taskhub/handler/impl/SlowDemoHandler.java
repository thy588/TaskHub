package com.thy588.taskhub.handler.impl;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.handler.TaskHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 演示处理器：slow-demo——睡眠指定毫秒数（payload 为毫秒整数字符串，如 "40000"）。
 *
 * <p>存在的唯一目的：为第 5 周"租约心跳续期"提供可观察的端到端证据——
 * 执行 40s 的任务跨过默认 30s 租约，验证 LeaseRenewer 续租后不被 LeaseReclaimer 误回收。
 * 真实系统里慢任务由业务处理器自己产生，这里用睡眠模拟。
 */
@Component
public class SlowDemoHandler implements TaskHandler {

    private static final Logger log = LoggerFactory.getLogger(SlowDemoHandler.class);

    @Override
    public String getType() {
        return "slow-demo";
    }

    @Override
    public String execute(Task task) {
        long sleepMillis;
        try {
            sleepMillis = Long.parseLong(task.getPayload() == null ? "" : task.getPayload().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("slow-demo 的 payload 必须是毫秒整数，实际: " + task.getPayload(), e);
        }
        if (sleepMillis < 0 || sleepMillis > 300_000) {
            throw new IllegalArgumentException("slow-demo 的 sleepMillis 须在 0..300000 之间: " + sleepMillis);
        }
        log.info("[SlowDemo] 任务 id={} 开始睡眠 {}ms（演示租约心跳续期）", task.getId(), sleepMillis);
        try {
            Thread.sleep(sleepMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("slow-demo 被中断（停机或线程中断）", e);
        }
        log.info("[SlowDemo] 任务 id={} 睡眠结束", task.getId());
        return "slept " + sleepMillis + "ms";
    }
}
