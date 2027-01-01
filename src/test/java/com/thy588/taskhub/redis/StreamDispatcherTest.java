package com.thy588.taskhub.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.stream.Record;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.StreamOperations;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * 分发器单元测试：验证写入流的 key 与消息体内容。
 *
 * <p>第 3 周起分发器改为 {@code dispatchPayload(String)}：消息体来自事件行的 payload 快照，
 * 本类不做任何查库。
 *
 * <p>两点说明：
 * 1. 不用 @InjectMocks 构造分发器——它需要真实的 ObjectMapper 才能解析 payload；
 *    这里在 @BeforeEach 里手工构造（redisTemplate 是 @Mock）。
 * 2. 不用 ArgumentCaptor + verify（与 StreamOperations 泛型重载方法存在绑定兼容问题），
 *    改用 doAnswer 捕获真实参数对象后直接断言其字段。
 */
@ExtendWith(MockitoExtension.class)
class StreamDispatcherTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamOperations<String, Object, Object> streamOperations;

    private StreamDispatcher streamDispatcher;

    private TaskStreamConfig streamConfig;

    @BeforeEach
    void setUp() {
        streamConfig = new TaskStreamConfig(redisTemplate, "taskhub:stream", "taskhub-workers");
        streamDispatcher = new StreamDispatcher(redisTemplate, new ObjectMapper(), streamConfig);
    }

    /** 事件 payload 被原样写入配置指定的流，消息体只含 taskId 一个字段 */
    @Test
    @SuppressWarnings("unchecked")
    void dispatchPayloadWritesEventBodyToConfiguredStream() {
        final Record<String, ?>[] captured = new Record[1];
        when(redisTemplate.opsForStream()).thenReturn(streamOperations);
        when(streamOperations.add(any())).thenAnswer(invocation -> {
            captured[0] = invocation.getArgument(0);
            return RecordId.of("1-0");
        });

        streamDispatcher.dispatchPayload("{\"taskId\":42}");

        assertNotNull(captured[0], "add 应被调用");
        assertEquals("taskhub:stream", captured[0].getStream());
        assertEquals(Map.of("taskId", "42"), captured[0].getValue());
    }
}
