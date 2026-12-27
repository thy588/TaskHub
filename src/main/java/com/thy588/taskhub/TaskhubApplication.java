package com.thy588.taskhub;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * TaskHub 启动类。
 *
 * <p>第 1 周范围：任务模型 + 状态机 + MySQL 持久化 + 幂等提交接口。
 * 后续周次会在这个基础上接入 Redis Streams 分发、可靠性机制与 Starter 封装。
 */
@SpringBootApplication
public class TaskhubApplication {

    public static void main(String[] args) {
        SpringApplication.run(TaskhubApplication.class, args);
    }
}
