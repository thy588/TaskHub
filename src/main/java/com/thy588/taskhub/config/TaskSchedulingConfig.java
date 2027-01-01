package com.thy588.taskhub.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * 定时任务调度线程池（第 5 周缺口 3：优雅停机 / 并发隔离）
 *
 * <p>为什么需要：Spring 默认的 @Scheduled 调度器只有 1 个线程——
 * relay、scanner、租约监管者、心跳续期、流维护全挤在一条线上，
 * 任一轮次阻塞（例如 Redis 抖动时 relay 批量超时）都会拖慢租约续期与回收。
 *
 * <p>线程数通过 taskhub.scheduler.pool-size（默认 4）配置；
 * 停机时等待正在执行的定时任务完成（最多 5 秒）。
 */
@Configuration
public class TaskSchedulingConfig {

    @Bean
    public ThreadPoolTaskScheduler taskScheduler(
            @Value("${taskhub.scheduler.pool-size:4}") int poolSize) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(Math.max(1, poolSize));
        scheduler.setThreadNamePrefix("taskhub-sched-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(5);
        return scheduler;
    }
}
