package com.thy588.taskhub.lease;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.mapper.TaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 租约监管者单元测试：验证"可重试回收 / 耗尽转 DEAD / 守卫失败不重复动作"三条路径。
 */
@ExtendWith(MockitoExtension.class)
class LeaseReclaimerTest {

    @Mock
    private TaskMapper taskMapper;

    private LeaseReclaimer reclaimer;

    @BeforeEach
    void setUp() {
        reclaimer = new LeaseReclaimer(taskMapper, 100);
    }

    private Task expiredProcessing(Long id, int retryCount, int maxRetries) {
        Task t = new Task();
        t.setId(id);
        t.setStatus(TaskStatus.PROCESSING);
        t.setOwner("dead-worker");
        t.setRetryCount(retryCount);
        t.setMaxRetries(maxRetries);
        t.setLeaseDeadline(LocalDateTime.now().minusSeconds(5));
        return t;
    }

    /** 租约过期且未耗尽：回 WAITING 重试，retry_count 走 +1，写退避时刻与现场 */
    @Test
    void expiredLeaseIsReclaimedToWaitingWithBackoff() {
        Task t = expiredProcessing(1L, 0, 3);
        when(taskMapper.selectExpiredProcessing(anyInt())).thenReturn(List.of(t));
        when(taskMapper.markReclaimedRetry(eq(1L), eq("dead-worker"), any(LocalDateTime.class), anyString()))
                .thenReturn(1);

        reclaimer.reclaimOnce();

        verify(taskMapper).markReclaimedRetry(eq(1L), eq("dead-worker"), any(LocalDateTime.class),
                contains("租约超时回收"));
        verify(taskMapper, never()).markReclaimedDead(any(), anyString(), anyString());
    }

    /** 租约过期且本次尝试即耗尽：直接转 DEAD */
    @Test
    void exhaustedReclaimGoesDead() {
        Task t = expiredProcessing(2L, 2, 3);
        when(taskMapper.selectExpiredProcessing(anyInt())).thenReturn(List.of(t));
        when(taskMapper.markReclaimedDead(eq(2L), eq("dead-worker"), anyString())).thenReturn(1);

        reclaimer.reclaimOnce();

        verify(taskMapper).markReclaimedDead(eq(2L), eq("dead-worker"), contains("耗尽"));
        verify(taskMapper, never()).markReclaimedRetry(any(), anyString(), any(), anyString());
    }

    /** 守卫未胜出（持有者抢先提交 SUCCEEDED / 租约已被续期）：不做任何额外动作 */
    @Test
    void guardLossIsIgnored() {
        Task t = expiredProcessing(3L, 0, 3);
        when(taskMapper.selectExpiredProcessing(anyInt())).thenReturn(List.of(t));
        when(taskMapper.markReclaimedRetry(eq(3L), eq("dead-worker"), any(LocalDateTime.class), anyString()))
                .thenReturn(0);

        reclaimer.reclaimOnce();

        verify(taskMapper).markReclaimedRetry(eq(3L), eq("dead-worker"), any(LocalDateTime.class), anyString());
        verify(taskMapper, never()).markReclaimedDead(any(), anyString(), anyString());
    }

    /** owner 为空的脏 PROCESSING 行：跳过，不尝试回收 */
    @Test
    void nullOwnerIsSkipped() {
        Task t = expiredProcessing(4L, 0, 3);
        t.setOwner(null);
        when(taskMapper.selectExpiredProcessing(anyInt())).thenReturn(List.of(t));

        reclaimer.reclaimOnce();

        verify(taskMapper, never()).markReclaimedRetry(any(), anyString(), any(), anyString());
        verify(taskMapper, never()).markReclaimedDead(any(), anyString(), anyString());
    }
}
