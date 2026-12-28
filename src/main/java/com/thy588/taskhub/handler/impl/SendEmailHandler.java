package com.thy588.taskhub.handler.impl;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.handler.TaskHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 演示处理器：send-email。
 *
 * <p>第 2 周它只记录日志并返回结果字符串（不真的发邮件）——
 * 业务无副作用，便于观察状态流转。
 * 第 3 周重试机制到位后，可以换成真实发送逻辑（幂等由实现者保证）。
 */
@Component
public class SendEmailHandler implements TaskHandler {

    private static final Logger log = LoggerFactory.getLogger(SendEmailHandler.class);

    @Override
    public String getType() {
        return "send-email";
    }

    @Override
    public String execute(Task task) {
        log.info("[SendEmail] 任务 id={} 执行演示发送，payload={}", task.getId(), task.getPayload());
        return "email sent (demo): " + task.getPayload();
    }
}
