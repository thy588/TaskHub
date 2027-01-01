package com.thy588.taskhub.outbox;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.mapper.TaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * scanner 单元测试（第 5 周缺口 4）：补投前 CAS 守卫——
 * CAS 成功才写事件；CAS 失败（状态已变/并发抢占）不写事件；冷却未过/已有活跃事件直接跳过；
 * 单条失败不影响其余任务。
 */
@ExtendWith(MockitoExtension.class)
class OutboxScannerTest {

    @Mock
    private TaskMapper taskMapper;

    @Mock
    private OutboxEventMapper outboxEventMapper;

    @Mock
    private TransactionTemplate transactionTemplate;

    private OutboxScanner scanner;

    @BeforeEach
    @SuppressWarnings({"unchecked", "rawtypes"})
    void setUp() {
        scanner = new OutboxScanner(taskMapper, outboxEventMapper, transactionTemplate, 20, 100);
        // TransactionTemplate 假执行：直接运行回调（无真实事务）
        lenient().doAnswer(invocation -> {
            TransactionCallback callback = invocation.getArgument(0);
            return callback.doInTransaction(null);
        }).when(transactionTemplate).execute(any(TransactionCallback.class));
    }

    private Task dueWaiting(Long id, int dispatchCount, LocalDateTime lastDispatchAt) {
        Task t = new Task();
        t.setId(id);
        t.setStatus(com.thy588.taskhub.domain.TaskStatus.WAITING);
        t.setDispatchCount(dispatchCount);
        t.setLastDispatchAt(lastDispatchAt);
        t.setRetryCount(0);
        t.setMaxRetries(3);
        return t;
    }

    /** CAS 成功：同一事务里写 PENDING 事件，payload 自包含 taskId */
    @Test
    void republishWritesEventAfterCasSucceeds() {
        Task t = dueWaiting(10L, 0, null);
        when(taskMapper.selectDueWaiting(100, 20)).thenReturn(List.of(t));
        when(outboxEventMapper.countActiveByTaskId(10L)).thenReturn(0);
        when(taskMapper.tryUpdateDispatchMeta(10L, 0)).thenReturn(1);

        scanner.scanOnce();

        verify(taskMapper).tryUpdateDispatchMeta(10L, 0);
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventMapper).insert(captor.capture());
        OutboxEvent event = captor.getValue();
        assertEquals(Long.valueOf(10L), event.getTaskId());
        assertEquals(OutboxEventStatus.PENDING, event.getStatus());
        assertEquals("{\"taskId\":10}", event.getPayload());
    }

    /** CAS 失败（任务已被领取/完成，或并发 scanner 抢先）：不得写事件（竞态修复核心断言） */
    @Test
    void casLostSkipsEventInsert() {
        Task t = dueWaiting(11L, 2, null);
        when(taskMapper.selectDueWaiting(100, 20)).thenReturn(List.of(t));
        when(outboxEventMapper.countActiveByTaskId(11L)).thenReturn(0);
        when(taskMapper.tryUpdateDispatchMeta(11L, 2)).thenReturn(0);

        scanner.scanOnce();

        verify(taskMapper).tryUpdateDispatchMeta(11L, 2);
        verify(outboxEventMapper, never()).insert(any());
    }

    /** 已有活跃事件：连 CAS 都不尝试 */
    @Test
    void activeEventSkipsBeforeCas() {
        Task t = dueWaiting(12L, 0, null);
        when(taskMapper.selectDueWaiting(100, 20)).thenReturn(List.of(t));
        when(outboxEventMapper.countActiveByTaskId(12L)).thenReturn(1);

        scanner.scanOnce();

        verify(taskMapper, never()).tryUpdateDispatchMeta(any(), anyInt());
        verify(outboxEventMapper, never()).insert(any());
    }

    /** 冷却未过（last_dispatch_at 在未来）：跳过补投 */
    @Test
    void cooldownNotPassedSkips() {
        Task t = dueWaiting(13L, 5, LocalDateTime.now().plusSeconds(60));
        when(taskMapper.selectDueWaiting(100, 20)).thenReturn(List.of(t));

        scanner.scanOnce();

        verify(outboxEventMapper, never()).countActiveByTaskId(any());
        verify(taskMapper, never()).tryUpdateDispatchMeta(any(), anyInt());
        verify(outboxEventMapper, never()).insert(any());
    }

    /** 单条任务补投异常不影响同批其余任务 */
    @Test
    void failureOnOneTaskDoesNotBlockNext() {
        Task a = dueWaiting(14L, 0, null);
        Task b = dueWaiting(15L, 0, null);
        when(taskMapper.selectDueWaiting(100, 20)).thenReturn(List.of(a, b));
        when(outboxEventMapper.countActiveByTaskId(14L)).thenReturn(0);
        when(outboxEventMapper.countActiveByTaskId(15L)).thenReturn(0);
        when(taskMapper.tryUpdateDispatchMeta(14L, 0)).thenThrow(new RuntimeException("db glitch"));
        when(taskMapper.tryUpdateDispatchMeta(15L, 0)).thenReturn(1);

        scanner.scanOnce();

        verify(outboxEventMapper, times(1)).insert(any());
        verify(taskMapper).tryUpdateDispatchMeta(15L, 0);
    }
}
