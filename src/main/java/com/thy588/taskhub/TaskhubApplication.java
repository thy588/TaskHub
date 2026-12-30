package com.thy588.taskhub;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * TaskHub 启动类。
 *
 * <p>第 1 周范围：任务模型 + 状态机 + MySQL 持久化 + 幂等提交接口。
 * <p>第 3 周起启用定时调度：Outbox relay（转发）与 scanner（补救扫描）都是 @Scheduled 组件。
 */
@SpringBootApplication
@EnableScheduling
public class TaskhubApplication {

    public static void main(String[] args) {
        SpringApplication.run(TaskhubApplication.class, args);
    }
}
