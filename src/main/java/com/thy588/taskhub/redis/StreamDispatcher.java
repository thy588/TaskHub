package com.thy588.taskhub.redis;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 分发器：任务入库后，把任务 ID 写入 Redis Stream。
 *
 * <p>这是双写链路的第二步（先库后流）。消息体只含任务 ID 引用——
 * payload 与状态真相在 MySQL，流只负责"通知有任务可领"。
 *
 * <p>失败策略：写入流失败时抛出异常。任务已入库（WAITING）但未入流，
 * 会滞留——这是本周已知的双写窗口，第 3 周由 Transactional Outbox 关闭。
 * 调用方收到异常后可安全重试（幂等键保证不会重复建任务）。
 */
@Component
public class StreamDispatcher {

    private static final Logger log = LoggerFactory.getLogger(StreamDispatcher.class);

    private final StringRedisTemplate redisTemplate;

    public StreamDispatcher(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /** 任务入库成功后调用，把任务 ID 写入分发流 */
    public void dispatch(Long taskId) {
        try {
            RecordId recordId = redisTemplate.opsForStream().add(
                    StreamRecords.newRecord()
                            .in(TaskStreamConfig.STREAM_KEY)
                            .ofMap(Map.of("taskId", String.valueOf(taskId))));
            log.debug("[Dispatch] 任务 {} 已写入流 {}，消息 ID={}", taskId, TaskStreamConfig.STREAM_KEY, recordId);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "任务已入库但写入分发流失败（任务滞留 WAITING）: " + taskId, e);
        }
    }
}
