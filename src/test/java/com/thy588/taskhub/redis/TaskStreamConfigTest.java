package com.thy588.taskhub.redis;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 流配置单元测试（第 5 周缺口 2、5）：可配置的 stream/group 名称、
 * 建组幂等 + 节流、BUSYGROUP 视为成功、非 BUSYGROUP 异常抛出、NOGROUP 识别。
 */
@ExtendWith(MockitoExtension.class)
class TaskStreamConfigTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamOperations<String, Object, Object> streamOps;

    private TaskStreamConfig config;

    @BeforeEach
    void setUp() {
        config = new TaskStreamConfig(redisTemplate, "my:stream", "my-group");
    }

    @Test
    void ensureConsumerGroupUsesConfiguredNamesAndThrottles() {
        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        when(streamOps.createGroup(eq("my:stream"), any(ReadOffset.class), eq("my-group"))).thenReturn("OK");

        assertTrue(config.ensureConsumerGroup());
        // 节流窗口内的第二次调用：不重复访问 Redis，返回 false
        assertFalse(config.ensureConsumerGroup());

        verify(streamOps, times(1)).createGroup(eq("my:stream"), any(ReadOffset.class), eq("my-group"));
        assertTrue(config.streamKey().equals("my:stream"));
        assertTrue(config.groupName().equals("my-group"));
    }

    @Test
    void busyGroupIsTreatedAsSuccess() {
        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        when(streamOps.createGroup(anyString(), any(ReadOffset.class), anyString()))
                .thenThrow(new RuntimeException("BUSYGROUP Consumer Group name already exists"));

        assertTrue(config.ensureConsumerGroup());
    }

    @Test
    void otherErrorsPropagateForStartupFailFast() {
        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        when(streamOps.createGroup(anyString(), any(ReadOffset.class), anyString()))
                .thenThrow(new RuntimeException("Unable to connect to Redis"));

        IllegalStateException ex = assertThrows(IllegalStateException.class, config::ensureConsumerGroup);
        assertTrue(ex.getMessage().contains("消费者组创建失败"));
    }

    @Test
    void isNoGroupWalksCauseChain() {
        Exception root = new RuntimeException("NOGROUP No such key 'taskhub:stream' or consumer group 'taskhub-workers'");
        assertTrue(TaskStreamConfig.isNoGroup(new IllegalStateException("read failed", root)));
        assertFalse(TaskStreamConfig.isNoGroup(new RuntimeException("some other redis error")));
        assertFalse(TaskStreamConfig.isNoGroup(null));
    }
}
