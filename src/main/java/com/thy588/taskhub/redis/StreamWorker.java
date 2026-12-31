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

/**
 * Worker：消费者组中的一个消费实例（第 2 周模块 3b，第 4 周升级）
 *
 * <p>第 4 周升级点：
 * <ul>
 *   <li><b>多 Worker 并发</b>：线程数可配（taskhub.worker.threads，默认 1）；每个线程是独立的
 *       消费者名（workerId = 主机名-UUID前8位），同组内竞争；部署上也可多实例（组内竞争语义相同）。</li>
 *   <li><b>批量拉取</b>：XREADGROUP COUNT = taskhub.worker.batch-size（默认 10），一次阻塞读多条。</li>
 *   <li><b>XAUTOCLAIM 认领</b>：每 5 秒扫描一次 PEL，把闲置超过
 *       taskhub.worker.pending-min-idle-seconds（默认 60s，需大于租约 30s）的消息转给自己处理——
 *       清理"已提交未 ack"的僵尸消息，也让崩溃消费者的消息更快重投递。</li>
 * </ul>
 *
 * <p>可靠性纪律不变：只有 processor 返回 true 才 ack；false 的消息留 PEL 等待 XAUTOCLAIM 重投。
 *
 * <p>test profile 下不启动（避免集成测试消费真实流消息）。
 */
@Component
@Profile("!test")
public class StreamWorker implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamWorker.class);

    /** PEL 认领扫描间隔：不需要每轮都扫，5 秒一次足够 */
    private static final long PENDING_CLAIM_INTERVAL_MS = 5000;

    private final StringRedisTemplate redisTemplate;
    private final StreamMessageProcessor processor;
    private final PendingMessageReclaimer pendingMessageReclaimer;
    private final int threads;
    private final int batchSize;
    private final long pendingMinIdleSeconds;

    private final List<Thread> workerThreads = new ArrayList<>();
    private volatile boolean running = true;

    public StreamWorker(StringRedisTemplate redisTemplate,
                        StreamMessageProcessor processor,
                        PendingMessageReclaimer pendingMessageReclaimer,
                        @Value("${taskhub.worker.threads:1}") int threads,
                        @Value("${taskhub.worker.batch-size:10}") int batchSize,
                        @Value("${taskhub.worker.pending-min-idle-seconds:60}") long pendingMinIdleSeconds) {
        this.redisTemplate = redisTemplate;
        this.processor = processor;
        this.pendingMessageReclaimer = pendingMessageReclaimer;
        this.threads = Math.max(1, threads);
        this.batchSize = Math.max(1, batchSize);
        this.pendingMinIdleSeconds = pendingMinIdleSeconds;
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
            Thread workerThread = new Thread(() -> consumeLoop(workerId), "taskhub-worker-" + i);
            // daemon：进程退出时不必等它。安全论证：崩溃时未 ack 的消息自然留 PEL，
            // 由租约监管者 + XAUTOCLAIM 恢复——"至少一次投递"让 daemon 的突然死亡变得安全。
            workerThread.setDaemon(true);
            workerThread.start();
            workerThreads.add(workerThread);
            log.info("[Worker] 已启动消费线程 {}: workerId={}, group={}, stream={}, batchSize={}, pendingMinIdle={}s",
                    i, workerId, TaskStreamConfig.GROUP_NAME, TaskStreamConfig.STREAM_KEY,
                    batchSize, pendingMinIdleSeconds);
        }
    }

    private void consumeLoop(String workerId) {
        long lastPendingClaimAt = 0;
        while (running) {
            try {
                // 1. 周期性 XAUTOCLAIM：认领 PEL 中闲置过久的消息（崩溃消费者的遗留 / commit 后未 ack）
                long now = System.currentTimeMillis();
                if (now - lastPendingClaimAt >= PENDING_CLAIM_INTERVAL_MS) {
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
                        Consumer.from(TaskStreamConfig.GROUP_NAME, workerId),
                        StreamReadOptions.empty().count(batchSize).block(Duration.ofSeconds(2)),
                        StreamOffset.create(TaskStreamConfig.STREAM_KEY, ReadOffset.lastConsumed()));

                if (records == null || records.isEmpty()) {
                    continue; // 阻塞超时：无新消息，继续下一轮
                }

                processBatch(workerId, records);
            } catch (Exception e) {
                // 循环级保护：Redis 抖动/网络异常不杀死消费线程
                log.error("[Worker] 消费循环异常，2 秒后重试", e);
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        log.info("[Worker] 消费循环停止: workerId={}", workerId);
    }

    /** 逐条执行分支表，按返回值决定是否 ack */
    private void processBatch(String workerId, List<? extends MapRecord<String, ?, ?>> records) {
        for (MapRecord<String, ?, ?> record : records) {
            boolean shouldAck = processor.process(record, workerId);
            if (shouldAck) {
                redisTemplate.opsForStream()
                        .acknowledge(TaskStreamConfig.STREAM_KEY, TaskStreamConfig.GROUP_NAME, record.getId());
                log.debug("[Worker] 已 ack: msgId={}", record.getId());
            } else {
                log.warn("[Worker] 未 ack（消息留 PEL 等待 XAUTOCLAIM 重投）: msgId={}", record.getId());
            }
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
    }
}
