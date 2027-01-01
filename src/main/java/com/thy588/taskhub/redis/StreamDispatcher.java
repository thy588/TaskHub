package com.thy588.taskhub.redis;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 分发器：把一条 Outbox 事件的 payload 写入 Redis Stream（XADD）

 * 提交路径不再直接写流，改为在同一个本地事务里写 outbox_event，
 * 由 relay 异步转发；scanner 的补救也只写事件，不直写流。
 *
 * <p>消息体自包含：relay 传进来的是事件行里的 payload 快照（如 {"taskId":23}），
 * 本类不做任何查库——这是"事件行自包含"原则的落地点。
 *
 * <p>失败策略：抛出异常，由 relay 捕获后把事件回退为 PENDING（下轮重试）。
 * 意图已固化在库里，写流失败不会造成任务丢失。
 */
@Component
public class StreamDispatcher {

    private static final Logger log = LoggerFactory.getLogger(StreamDispatcher.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final TaskStreamConfig streamConfig;

    public StreamDispatcher(StringRedisTemplate redisTemplate,
                            ObjectMapper objectMapper,
                            TaskStreamConfig streamConfig) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.streamConfig = streamConfig;
    }

    /**
     * 把事件 payload（JSON 对象字符串）作为流消息体写入分发流。
     *
     * @param payloadJson 事件行的 payload 快照，如 {"taskId":23}
     * @throws IllegalStateException Redis 不可用或 payload 不是 JSON 对象时抛出
     */
    public void dispatchPayload(String payloadJson) {
        Map<String, String> body;
        try {
            body = objectMapper.readValue(payloadJson, new TypeReference<Map<String, String>>() {});
        } catch (Exception e) {
            throw new IllegalStateException("事件 payload 不是合法的 JSON 对象: " + payloadJson, e);
        }
        try {
            RecordId recordId = redisTemplate.opsForStream().add(
                    StreamRecords.newRecord()
                            .in(streamConfig.streamKey())
                            .ofMap(body));
            log.debug("[Dispatch] 事件已写入流 {}，消息 ID={}, body={}",
                    streamConfig.streamKey(), recordId, body);
        } catch (Exception e) {
            throw new IllegalStateException("写入分发流失败: " + payloadJson, e);
        }
    }
}
