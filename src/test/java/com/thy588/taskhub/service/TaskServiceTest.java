package com.thy588.taskhub.service;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.mapper.TaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 服务层单元测试：不连数据库，用 Mock 验证编排逻辑。
 *
 * <p>方案 B（2026-12-30 拍板）后重点验证：
 * 幂等保障只来自唯一索引（INSERT + catch 复查），重复提交不写第二条事件，
 * 新提交在同事务里写一条 PENDING 事件。
 */
@ExtendWith(MockitoExtension.class)
class TaskServiceTest {

    @Mock
    private TaskMapper taskMapper;

    @Mock
    private OutboxEventMapper outboxEventMapper;

    private TaskService taskService;

    @BeforeEach
    void setUp() {
        taskService = new TaskService(taskMapper, outboxEventMapper, 3);
    }

    /** 第 5 周配置化：default-max-retries 来自属性，而不是硬编码 3 */
    @Test
    void submitUsesConfiguredDefaultMaxRetries() {
        TaskService serviceWithFive = new TaskService(taskMapper, outboxEventMapper, 5);
        doAnswer(invocation -> {
            Task t = invocation.getArgument(0);
            t.setId(100L);
            return 1;
        }).when(taskMapper).insert(any());

        serviceWithFive.submit("order-max-1", "send-email", "{}");

        ArgumentCaptor<Task> captor = ArgumentCaptor.forClass(Task.class);
        verify(taskMapper).insert(captor.capture());
        assertEquals(5, captor.getValue().getMaxRetries());
    }

    /** 场景：重复提交撞唯一索引 → catch 复查返回已存在任务，不写事件 */
    @Test
    void duplicateSubmitReturnsExistingTaskWithoutEvent() {
        Task existing = new Task();
        existing.setId(1L);
        existing.setIdempotencyKey("order-123");
        existing.setStatus(TaskStatus.WAITING);
        when(taskMapper.insert(any())).thenThrow(new DuplicateKeyException("uk_idempotency"));
        when(taskMapper.selectByIdempotencyKey("order-123")).thenReturn(existing);

        Task returned = taskService.submit("order-123", "send-email", "{}");

        assertSame(existing, returned);
        verify(outboxEventMapper, never()).insert(any());
    }

    /** 场景：撞唯一索引但复查查不到（理论上不会发生）→ 原样抛出，不写事件 */
    @Test
    void duplicateSubmitRethrowsWhenRecheckFindsNothing() {
        when(taskMapper.insert(any())).thenThrow(new DuplicateKeyException("uk_idempotency"));
        when(taskMapper.selectByIdempotencyKey("order-456")).thenReturn(null);

        assertThrows(DuplicateKeyException.class,
                () -> taskService.submit("order-456", "send-email", "{}"));

        verify(outboxEventMapper, never()).insert(any());
    }

    /** 场景：新任务提交成功 → 同事务写一条 PENDING 事件，payload 自包含 taskId（不再直接 XADD） */
    @Test
    void submitInsertsTaskAndOutboxEvent() {
        // 模拟 useGeneratedKeys 回填主键
        doAnswer(invocation -> {
            Task t = invocation.getArgument(0);
            t.setId(99L);
            return 1;
        }).when(taskMapper).insert(any());

        Task returned = taskService.submit("order-789", "send-email", "{}");

        assertNotNull(returned.getId());
        verify(taskMapper).insert(any());
        // 方案 B：提交路径不再先 SELECT
        verify(taskMapper, never()).selectByIdempotencyKey(any());

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventMapper).insert(captor.capture());
        OutboxEvent event = captor.getValue();
        assertEquals(Long.valueOf(99L), event.getTaskId());
        assertEquals(OutboxEventStatus.PENDING, event.getStatus());
        assertEquals("{\"taskId\":99}", event.getPayload());
    }

    /** 场景：状态守卫拒绝非法转换时，transition 返回 false */
    @Test
    void transitionReturnsFalseWhenGuardFails() {
        when(taskMapper.updateStatusWithGuard(1L, TaskStatus.SUCCEEDED, TaskStatus.PROCESSING))
                .thenReturn(0);

        assertFalse(taskService.transition(1L, TaskStatus.SUCCEEDED, TaskStatus.PROCESSING));
    }
}
