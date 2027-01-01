package com.thy588.taskhub.redis;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.connection.stream.StreamInfo;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 流维护单元测试（第 5 周缺口 6）：
 * 只清理"pending==0 且心跳键不存在"的死消费者（心存活的空闲 Worker 不删、有 pending 的不删）；
 * 无已投递消息（lastDeliveredId=0-0）时不触发 XTRIM；关闭开关时不触碰 Redis。
 */
@ExtendWith(MockitoExtension.class)
class StreamMaintenanceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamOperations<String, Object, Object> streamOps;

    private TaskStreamConfig streamConfig;
    private StreamMaintenance maintenance;

    @BeforeEach
    void setUp() {
        streamConfig = new TaskStreamConfig(redisTemplate, "s:stream", "s:group");
        maintenance = new StreamMaintenance(redisTemplate, streamConfig, true);
    }

    @Test
    void cleanDeadConsumersOnlyRemovesNoHeartbeatOnes() {
        StreamInfo.XInfoConsumer dead = mock(StreamInfo.XInfoConsumer.class);
        when(dead.consumerName()).thenReturn("ghost");
        when(dead.pendingCount()).thenReturn(0L);

        StreamInfo.XInfoConsumer alive = mock(StreamInfo.XInfoConsumer.class);
        when(alive.consumerName()).thenReturn("live");
        when(alive.pendingCount()).thenReturn(0L);

        StreamInfo.XInfoConsumer holder = mock(StreamInfo.XInfoConsumer.class);
        when(holder.pendingCount()).thenReturn(2L);

        StreamInfo.XInfoConsumers consumers = mock(StreamInfo.XInfoConsumers.class);
        when(consumers.isEmpty()).thenReturn(false);
        when(consumers.iterator()).thenReturn(List.of(dead, alive, holder).iterator());

        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        when(streamOps.consumers("s:stream", "s:group")).thenReturn(consumers);
        when(redisTemplate.hasKey("taskhub:consumer:s:group:ghost")).thenReturn(false);
        when(redisTemplate.hasKey("taskhub:consumer:s:group:live")).thenReturn(true);
        when(streamOps.deleteConsumer("s:stream", Consumer.from("s:group", "ghost"))).thenReturn(true);

        int removed = maintenance.cleanIdleConsumers();

        assertEquals(1, removed);
        verify(streamOps).deleteConsumer("s:stream", Consumer.from("s:group", "ghost"));
        verify(streamOps, never()).deleteConsumer("s:stream", Consumer.from("s:group", "live"));
        verify(streamOps, never()).deleteConsumer("s:stream", Consumer.from("s:group", "holder"));
        // 有 pending 的消费者连心跳键都不查
        verify(redisTemplate, never()).hasKey("taskhub:consumer:s:group:holder");
    }

    @Test
    void trimSkipsWhenNothingDeliveredYet() {
        PendingMessagesSummary pending = mock(PendingMessagesSummary.class);
        when(pending.getTotalPendingMessages()).thenReturn(0L);
        StreamInfo.XInfoGroup group = mock(StreamInfo.XInfoGroup.class);
        when(group.groupName()).thenReturn("s:group");
        when(group.lastDeliveredId()).thenReturn("0-0");
        StreamInfo.XInfoGroups groups = mock(StreamInfo.XInfoGroups.class);
        when(groups.iterator()).thenReturn(List.<StreamInfo.XInfoGroup>of(group).iterator());

        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        when(streamOps.pending("s:stream", "s:group")).thenReturn(pending);
        when(streamOps.groups("s:stream")).thenReturn(groups);

        Long removed = maintenance.trimStream();

        assertEquals(0L, removed);
        verify(redisTemplate, never()).execute(any(RedisCallback.class));
    }

    @Test
    void disabledMaintenanceDoesNothing() {
        StreamMaintenance disabled = new StreamMaintenance(redisTemplate, streamConfig, false);
        disabled.maintainOnce();
        // 未启用时不应触碰 Redis（无 stubbing 也不应报错）
        verify(redisTemplate, never()).opsForStream();
    }
}
