package com.thy588.taskhub.util;

import java.time.LocalDateTime;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 全抖动指数退避（exponential backoff with full jitter）。
 *
 * <p>公式：delay = random(0, 2^min(k, 10)) 秒，基准 1 秒（docs/04 第 4.7 节）。
 *
 * <p>两个作用缺一不可：
 * <ul>
 *   <li><b>增长</b>：任务失败往往意味着下游故障，立即重试是对故障下游持续加压；
 *       指数增长主动让出恢复时间。</li>
 *   <li><b>抖动</b>：确定性退避会让同时失败的一批任务在同一时刻齐刷刷重试
 *       （重试风暴/惊群），抖动把重试时刻打散。</li>
 * </ul>
 *
 * <p>上限 min(k,10)：避免 2^k 无限膨胀（k=10 时上界 1024 秒，约 17 分钟）。
 *
 * <p>两个计数器共用本公式但落地字段不同（docs/04 第 5 节定稿修正）：
 * 执行侧 k=retry_count（写 next_execute_time），投流侧 k=dispatch_count（配合 last_dispatch_at 冷却）。
 */
public final class BackoffUtil {

    /** 指数上限：k 超过它之后按它计算，防止退避时间无限膨胀 */
    private static final int MAX_EXPONENT = 10;

    private BackoffUtil() {
    }

    /**
     * 计算退避秒数，取值范围 [0, 2^min(k,10))。
     *
     * <p>k=0 时上界为 1，恒返回 0 —— 立即重试。这不是缺陷：
     * "从未投流"的任务（dispatch_count=0）第一次扫描就该立刻补救。
     */
    public static long backoffSeconds(int k) {
        int exponent = Math.min(Math.max(k, 0), MAX_EXPONENT);
        int bound = 1 << exponent; // 恒 >= 1，nextInt(bound) 不会抛 IllegalArgumentException
        return ThreadLocalRandom.current().nextInt(bound);
    }

    /** 退避后的时刻 = now + backoffSeconds(k) */
    public static LocalDateTime backoffAt(int k) {
        return LocalDateTime.now().plusSeconds(backoffSeconds(k));
    }
}
