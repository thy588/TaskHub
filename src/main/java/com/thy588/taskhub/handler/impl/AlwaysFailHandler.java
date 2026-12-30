package com.thy588.taskhub.handler.impl;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.handler.TaskHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 演示处理器：fail-demo——**每次执行都抛异常**。
 *
 * <p>存在的唯一目的：为第 3 周的"失败重试 → 耗尽转死信"提供可观察的端到端证据。
 * 真实系统里处理器抛异常是异常情况（下游接口挂了），这里把它变成常态，
 * 于是可以稳定观察：退避三元组 → scanner 到期重投 → retry_count 达 max_retries → DEAD。
 *
 * <p>它不产生任何业务副作用，也不该被真实业务使用（task_type=fail-demo 仅供演示）。
 */
@Component
public class AlwaysFailHandler implements TaskHandler {

    private static final Logger log = LoggerFactory.getLogger(AlwaysFailHandler.class);

    @Override
    public String getType() {
        return "fail-demo";
    }

    @Override
    public String execute(Task task) {
        log.warn("[FailDemo] 任务 id={} 故意抛异常（演示重试与死信），当前 retry_count={}",
                task.getId(), task.getRetryCount());
        throw new RuntimeException("演示：下游邮件接口不可用");
    }
}
