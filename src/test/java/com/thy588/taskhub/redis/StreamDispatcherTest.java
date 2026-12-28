package com.thy588.taskhub.redis;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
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
 * <p>两点说明：
 * 1. 必须用 @InjectMocks（而不是字段初始化器 new 对象）——
 *    字段初始化先于 @Mock 注入执行，new 出来的分发器会拿到 null 的 redisTemplate。
 * 2. 不用 ArgumentCaptor + verify（与 StreamOperations 泛型重载方法存在绑定兼容问题），
 *    改用 doAnswer 捕获真实参数对象后直接断言其字段。
 */
@ExtendWith(MockitoExtension.class)
class StreamDispatcherTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamOperations<String, Object, Object> streamOperations;

    @InjectMocks
    private StreamDispatcher streamDispatcher;

    /** 任务 ID 被写入配置指定的流，消息体只含 taskId 一个字段 */
    @Test
    @SuppressWarnings("unchecked")
    void dispatchWritesTaskIdToConfiguredStream() {
        final Record<String, ?>[] captured = new Record[1];
        when(redisTemplate.opsForStream()).thenReturn(streamOperations);
        when(streamOperations.add(any())).thenAnswer(invocation -> {
            captured[0] = invocation.getArgument(0);
            return RecordId.of("1-0");
        });

        streamDispatcher.dispatch(42L);

        assertNotNull(captured[0], "add 应被调用");
        assertEquals(TaskStreamConfig.STREAM_KEY, captured[0].getStream());
        assertEquals(Map.of("taskId", "42"), captured[0].getValue());
    }
}
