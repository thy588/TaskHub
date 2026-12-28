package com.thy588.taskhub.service;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.redis.StreamDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 服务层单元测试：不连数据库，用 Mock 验证编排逻辑。
 * 重点验证：幂等提交、双写第二步（入库后写流）、状态守卫的拒绝语义。
 */
@ExtendWith(MockitoExtension.class)
class TaskServiceTest {

    @Mock
    private TaskMapper taskMapper;

    @Mock
    private StreamDispatcher streamDispatcher;

    @InjectMocks
    private TaskService taskService;

    /** 场景：同一幂等键重复提交，返回原任务，不插入、不写流 */
    @Test
    void submitReturnsExistingTaskOnDuplicate() {
        Task existing = new Task();
        existing.setId(1L);
        existing.setIdempotencyKey("order-123");
        existing.setStatus(TaskStatus.WAITING);
        when(taskMapper.selectByIdempotencyKey("order-123")).thenReturn(existing);

        Task returned = taskService.submit("order-123", "send-email", "{}");

        assertSame(existing, returned);
        verify(taskMapper, never()).insert(any());
        verify(streamDispatcher, never()).dispatch(anyLong());
    }

    /** 场景：查询为空但插入撞唯一索引（并发重复提交），兜底返回对方任务，不写流 */
    @Test
    void submitFallsBackToUniqueConstraintUnderRace() {
        Task createdByOther = new Task();
        createdByOther.setId(2L);
        createdByOther.setIdempotencyKey("order-456");
        when(taskMapper.selectByIdempotencyKey("order-456"))
                .thenReturn(null)          // 第一次查询：不存在
                .thenReturn(createdByOther); // 冲突后复查：对方已插入
        when(taskMapper.insert(any())).thenThrow(new DuplicateKeyException("uk_idempotency"));

        Task returned = taskService.submit("order-456", "send-email", "{}");

        assertSame(createdByOther, returned);
        verify(streamDispatcher, never()).dispatch(anyLong());
    }

    /** 场景：新任务提交成功，入库后写分发流（双写第二步） */
    @Test
    void submitInsertsAndDispatchesToStream() {
        when(taskMapper.selectByIdempotencyKey("order-789")).thenReturn(null);
        // 模拟 useGeneratedKeys 回填主键
        doAnswer(invocation -> {
            Task t = invocation.getArgument(0);
            t.setId(99L);
            return 1;
        }).when(taskMapper).insert(any());

        Task returned = taskService.submit("order-789", "send-email", "{}");

        assertNotNull(returned.getId());
        verify(taskMapper).insert(any());
        verify(streamDispatcher).dispatch(99L);
    }

    /** 场景：状态守卫拒绝非法转换时，transition 返回 false */
    @Test
    void transitionReturnsFalseWhenGuardFails() {
        when(taskMapper.updateStatusWithGuard(1L, TaskStatus.SUCCEEDED, TaskStatus.PROCESSING))
                .thenReturn(0);

        assertFalse(taskService.transition(1L, TaskStatus.SUCCEEDED, TaskStatus.PROCESSING));
    }
}
