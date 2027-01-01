package com.thy588.taskhub.redis;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Worker：消费者组中的一个消费实例（第 2 周模块 3b，第 4 周升级，第 5 周加固）
 *
 * <p>第 4 周：
 * <ul>
 *   <li>多 Worker 并发：线程数可配（taskhub.worker.threads）；每个线程独立消费者名（workerId = 主机名-UUID前8位）</li>
 *   <li>批量拉取：XREADGROUP COUNT = taskhub.worker.batch-size</li>
 *   <li>XAUTOCLAIM 认领：每 5 秒扫描 PEL，认领闲置超过 pending-min-idle-seconds 的消息</li>
 * </ul>
 *
 * <p>第 5 周加固：
 * <ul>
 *   <li><b>NOGROUP 自愈</b>：Redis 运行期重启丢数据导致消费组消失时，Worker 检测 NOGROUP →
 *       调 TaskStreamConfig.ensureConsumerGroup() 重建组后继续消费（不再只能靠重启应用恢复）</li>
 *   <li><b>优雅停机</b>：stop() 置 running=false 后 join 等待消费线程完成在途任务（最多
 *       taskhub.worker.shutdown-await-seconds 秒），超时才 interrupt 并告警（在途任务由租约回收兜底）</li>
 *   <li>配置化：stream key/group、batch、租约、认领间隔、停机等待时长全部来自 taskhub.* 属性</li>
 * </ul>
 *
 * <p>可靠性纪律不变：只有 processor 返回 true 才 ack；false 的消息留 PEL 等待 XAUTOCLAIM 重投。
 * test profile 下不启动（避免集成测试消费真实流消息）。
 */
@Component
@Profile("!test")
public class StreamWorker implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamWorker.class);

    private final StringRedisTemplate redisTemplate;
    private final StreamMessageProcessor processor;
    private final PendingMessageReclaimer pendingMessageReclaimer;
    private final TaskStreamConfig streamConfig;
    private final int threads;
    private final int batchSize;
    private final long pendingMinIdleSeconds;
    private final long pendingClaimIntervalMs;
    private final int shutdownAwaitSeconds;
    private final long consumerHeartbeatTtlMs;

    private final List<Thread> workerThreads = new ArrayList<>();
    private volatile boolean running = true;

    public StreamWorker(StringRedisTemplate redisTemplate,
                        StreamMessageProcessor processor,
                        PendingMessageReclaimer pendingMessageReclaimer,
                        TaskStreamConfig streamConfig,
                        @Value("${taskhub.worker.threads:1}") int threads,
                        @Value("${taskhub.worker.batch-size:10}") int batchSize,
                        @Value("${taskhub.worker.pending-min-idle-seconds:60}") long pendingMinIdleSeconds,
                        @Value("${taskhub.worker.pending-claim-interval-ms:5000}") long pendingClaimIntervalMs,
                        @Value("${taskhub.worker.shutdown-await-seconds:15}") int shutdownAwaitSeconds,
                        @Value("${taskhub.stream.consumer-heartbeat-ttl-ms:30000}") long consumerHeartbeatTtlMs) {
        this.redisTemplate = redisTemplate;
        this.processor = processor;
        this.pendingMessageReclaimer = pendingMessageReclaimer;
        this.streamConfig = streamConfig;
        this.threads = Math.max(1, threads);
        this.batchSize = Math.max(1, batchSize);
        this.pendingMinIdleSeconds = pendingMinIdleSeconds;
        this.pendingClaimIntervalMs = Math.max(0, pendingClaimIntervalMs);
        this.shutdownAwaitSeconds = Math.max(0, shutdownAwaitSeconds);
        this.consumerHeartbeatTtlMs = Math.max(1000, consumerHeartbeatTtlMs);
    }

    /** workerId = 主机名-UUID前8位：UUID 保证全局唯一，主机名只为运维可读 */
    private String generateWorkerId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            host = "unknown-host";
        }
        return host + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Override
    public void run(ApplicationArguments args) {
        for (int i = 1; i <= threads; i++) {
            String workerId = generateWorkerId();
            Thread workerThread = new Thread(() -> {
                try {
                    consumeLoop(workerId);
                } finally {
                    pendingMessageReclaimer.forgetWorker(workerId);
                    try {
                        // 退出时主动删心跳键，便于流维护立即清理这个消费者名（pending 必须为 0）
                        redisTemplate.delete(streamConfig.consumerHeartbeatKey(workerId));
                    } catch (Exception ignored) {
                        // 退出清理失败无妨：键有 TTL，到期自然消失
                    }
                }
            }, "taskhub-worker-" + i);
            // daemon：优雅停机由 stop() 的 join 负责；daemon 只是最后一道保险（极端情况下进程可退出，
            // 未 ack 消息与未续租的 PROCESSING 任务分别由 XAUTOCLAIM / 租约监管者兜底）
            workerThread.setDaemon(true);
            workerThread.start();
            workerThreads.add(workerThread);
            log.info("[Worker] 已启动消费线程 {}: workerId={}, group={}, stream={}, batchSize={}, pendingMinIdle={}s",
                    i, workerId, streamConfig.groupName(), streamConfig.streamKey(),
                    batchSize, pendingMinIdleSeconds);
        }
    }

    private void consumeLoop(String workerId) {
        long lastPendingClaimAt = 0;
        while (running) {
            try {
                // 0. 刷新消费者存活心跳键（TTL）：流维护据此判断消费者是否还活着，避免误删空闲阻塞的 Worker
                touchHeartbeat(workerId);

                // 1. 周期性 XAUTOCLAIM：认领 PEL 中闲置过久的消息（崩溃消费者的遗留 / commit 后未 ack）
                long now = System.currentTimeMillis();
                if (now - lastPendingClaimAt >= pendingClaimIntervalMs) {
                    lastPendingClaimAt = now;
                    List<MapRecord<String, String, String>> pending = pendingMessageReclaimer.claimIdlePending(
                            workerId, Duration.ofSeconds(pendingMinIdleSeconds), batchSize);
                    if (!pending.isEmpty()) {
                        log.warn("[Worker] XAUTOCLAIM 认领 {} 条闲置 pending 消息: workerId={}",
                                pending.size(), workerId);
                        processBatch(workerId, pending);
                    }
                }

                // 2. XREADGROUP BLOCK 2s COUNT batchSize，">" = 只领从未投递的新消息
                List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().read(
                        Consumer.from(streamConfig.groupName(), workerId),
                        StreamReadOptions.empty().count(batchSize).block(Duration.ofSeconds(2)),
                        StreamOffset.create(streamConfig.streamKey(), ReadOffset.lastConsumed()));

                if (records == null || records.isEmpty()) {
                    continue; // 阻塞超时：无新消息，继续下一轮
                }

                processBatch(workerId, records);
            } catch (Exception e) {
                // 第 5 周：NOGROUP 自愈——Redis 运行期重启丢数据/消费组被删时重建消费组
                if (TaskStreamConfig.isNoGroup(e)) {
                    log.warn("[Worker] 消费组不存在（Redis 可能重启丢失数据或被删除），尝试重建: stream={}, group={}",
                            streamConfig.streamKey(), streamConfig.groupName());
                    try {
                        streamConfig.ensureConsumerGroup();
                    } catch (Exception ensureError) {
                        log.error("[Worker] 重建消费组失败（下轮继续尝试）: {}", ensureError.toString());
                    }
                    if (!sleepQuietly(1000)) {
                        break;
                    }
                    continue;
                }
                // 循环级保护：Redis 抖动/网络异常不杀死消费线程
                log.error("[Worker] 消费循环异常，2 秒后重试", e);
                if (!sleepQuietly(2000)) {
                    break;
                }
            }
        }
        log.info("[Worker] 消费循环停止: workerId={}", workerId);
    }

    /** 可被 stop() 中断的睡眠：中断返回 false（调用方应退出循环） */
    private boolean sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** 逐条执行分支表，按返回值决定是否 ack */
    private void processBatch(String workerId, List<? extends MapRecord<String, ?, ?>> records) {
        for (MapRecord<String, ?, ?> record : records) {
            boolean shouldAck = processor.process(record, workerId);
            if (shouldAck) {
                redisTemplate.opsForStream()
                        .acknowledge(streamConfig.streamKey(), streamConfig.groupName(), record.getId());
                log.debug("[Worker] 已 ack: msgId={}", record.getId());
            } else {
                log.warn("[Worker] 未 ack（消息留 PEL 等待 XAUTOCLAIM 重投）: msgId={}", record.getId());
            }
        }
        // 批处理结束立即续心跳：长任务可能让心跳键在执行期间过期，ack 后尽快补上，
        // 缩小"pending 刚归零但心跳键还没恢复"的竞态窗口（流维护不会误删存活 Worker）
        touchHeartbeat(workerId);
    }

    /** 刷新本消费者的存活心跳键（TTL = taskhub.stream.consumer-heartbeat-ttl-ms） */
    private void touchHeartbeat(String workerId) {
        redisTemplate.opsForValue().set(streamConfig.consumerHeartbeatKey(workerId),
                "alive", Duration.ofMillis(consumerHeartbeatTtlMs));
    }

    /**
     * 优雅停机（第 5 周）：先通知循环退出，再在超时窗口内等待每个消费线程把在途任务做完。
     * 超时仍存活的线程才 interrupt，并告警——它们的任务会被租约回收（最坏情况下重复执行一次）。
     */
    @PreDestroy
    public void stop() {
        running = false;
        if (workerThreads.isEmpty()) {
            return;
        }
        log.info("[Worker] 开始优雅停机：等待 {} 个消费线程完成在途任务（最多 {}s）",
                workerThreads.size(), shutdownAwaitSeconds);
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(shutdownAwaitSeconds);
        int timedOut = 0;
        for (Thread workerThread : workerThreads) {
            if (workerThread == Thread.currentThread()) {
                continue;
            }
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs > 0) {
                try {
                    workerThread.join(remainingMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (workerThread.isAlive()) {
                timedOut++;
                workerThread.interrupt();
            }
        }
        if (timedOut > 0) {
            log.warn("[Worker] 优雅停机超时：{} 个消费线程仍有未完成任务，已中断（在途任务由租约回收兜底）",
                    timedOut);
        } else {
            log.info("[Worker] 消费线程已全部退出（优雅停机完成）");
        }
    }
}
