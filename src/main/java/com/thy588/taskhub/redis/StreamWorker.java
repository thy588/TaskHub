package com.thy588.taskhub.redis;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.util.List;
import java.util.UUID;

/**
 * Worker：消费者组中的一个消费实例（第 2 周模块 3b）。
 *
 * <p>物理形态：本周 = 应用内的一个后台线程；部署形态上（第 4 周）= 消费者组中的多个应用实例。
 *
 * <p>职责：阻塞拉取消息 → 委托 StreamMessageProcessor 执行分支表 → 按返回值 ack。
 * 可靠性纪律：只有 processor 返回 true 才 ack；false 的消息留 PEL 等待重投递。
 *
 * <p>test profile 下不启动（避免集成测试消费真实流消息）。
 */
@Component
@Profile("!test")
public class StreamWorker implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamWorker.class);

    private final StringRedisTemplate redisTemplate;
    private final StreamMessageProcessor processor;
    private final String workerId;

    private volatile boolean running = true;

    public StreamWorker(StringRedisTemplate redisTemplate, StreamMessageProcessor processor) {
        this.redisTemplate = redisTemplate;
        this.processor = processor;
        this.workerId = generateWorkerId();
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
        Thread workerThread = new Thread(this::consumeLoop, "taskhub-worker");
        // daemon：进程退出时不必等它。安全论证：崩溃时未 ack 的消息自然留 PEL，
        // 由重投递机制恢复——"至少一次投递"让 daemon 的突然死亡变得安全。
        workerThread.setDaemon(true);
        workerThread.start();
        log.info("[Worker] 已启动消费线程: workerId={}, group={}, stream={}",
                workerId, TaskStreamConfig.GROUP_NAME, TaskStreamConfig.STREAM_KEY);
    }

    private void consumeLoop() {
        while (running) {
            try {
                // XREADGROUP BLOCK 2s COUNT 1，">" = 只领从未投递的新消息
                List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().read(
                        Consumer.from(TaskStreamConfig.GROUP_NAME, workerId),
                        StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                        StreamOffset.create(TaskStreamConfig.STREAM_KEY, ReadOffset.lastConsumed()));

                if (records == null || records.isEmpty()) {
                    continue; // 阻塞超时：无新消息，继续下一轮
                }

                for (MapRecord<String, Object, Object> record : records) {
                    boolean shouldAck = processor.process(record, workerId);
                    if (shouldAck) {
                        redisTemplate.opsForStream()
                                .acknowledge(TaskStreamConfig.STREAM_KEY, TaskStreamConfig.GROUP_NAME, record.getId());
                        log.debug("[Worker] 已 ack: msgId={}", record.getId());
                    } else {
                        log.warn("[Worker] 未 ack（消息留 PEL 等待重投递）: msgId={}", record.getId());
                    }
                }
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

    @PreDestroy
    public void stop() {
        running = false;
    }
}
