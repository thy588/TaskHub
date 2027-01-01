package com.thy588.taskhub.redis;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.handler.TaskHandler;
import com.thy588.taskhub.handler.TaskHandlerRegistry;
import com.thy588.taskhub.lease.LeaseRenewer;
import com.thy588.taskhub.mapper.TaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.StreamRecords;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 分支表单元测试：验证四种状态分支 + 未注册降级 + 失败纪律（不 ack）。
 */
@ExtendWith(MockitoExtension.class)
class StreamMessageProcessorTest {

    private static final String WORKER_ID = "test-worker";

    @Mock
    private TaskMapper taskMapper;

    @Mock
    private TaskHandlerRegistry handlerRegistry;

    @Mock
    private TaskHandler handler;

    @Mock
    private LeaseRenewer leaseRenewer;

    private StreamMessageProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new StreamMessageProcessor(taskMapper, handlerRegistry, leaseRenewer, 30);
    }

    private MapRecord<String, ?, ?> recordOf(Long taskId) {
        return StreamRecords.newRecord()
                .in("taskhub:stream")
                .ofMap(Map.of("taskId", String.valueOf(taskId)));
    }

    private Task waitingTask(Long id, String type) {
        Task t = new Task();
        t.setId(id);
        t.setTaskType(type);
        t.setStatus(TaskStatus.WAITING);
        t.setRetryCount(0);
        t.setMaxRetries(3);
        return t;
    }

    /** 幽灵消息：库无此行 → ack */
    @Test
    void ghostMessageIsAcked() {
        when(taskMapper.selectById(1L)).thenReturn(null);
        assertTrue(processor.process(recordOf(1L), WORKER_ID));
    }

    /** 终态任务：重复投递，ack+跳过，不 claim 不执行 */
    @Test
    void terminalTaskIsAckedWithoutExecution() {
        Task t = waitingTask(2L, "send-email");
        t.setStatus(TaskStatus.SUCCEEDED);
        when(taskMapper.selectById(2L)).thenReturn(t);

        assertTrue(processor.process(recordOf(2L), WORKER_ID));

        verify(taskMapper, never()).claim(any(), anyString(), anyInt());
        verify(handlerRegistry, never()).getHandler(anyString());
    }

    /** PROCESSING（本周简化规则）：ack+跳过 */
    @Test
    void processingTaskIsAckedBySimplifiedRule() {
        Task t = waitingTask(3L, "send-email");
        t.setStatus(TaskStatus.PROCESSING);
        t.setOwner("other-worker");
        when(taskMapper.selectById(3L)).thenReturn(t);

        assertTrue(processor.process(recordOf(3L), WORKER_ID));
        verify(taskMapper, never()).claim(any(), anyString(), anyInt());
    }

    /** WAITING 但 claim 未胜出：ack+跳过，不执行 */
    @Test
    void claimLostIsAckedWithoutExecution() {
        Task t = waitingTask(4L, "send-email");
        when(taskMapper.selectById(4L)).thenReturn(t);
        when(taskMapper.claim(eq(4L), eq(WORKER_ID), anyInt())).thenReturn(0);

        assertTrue(processor.process(recordOf(4L), WORKER_ID));

        verify(taskMapper).claim(eq(4L), eq(WORKER_ID), anyInt());
        verify(handlerRegistry, never()).getHandler(anyString());
        verify(handler, never()).execute(any());
        verify(leaseRenewer, never()).register(anyLong(), anyString());
    }

    /** 未注册类型（降级 c）：claim 成功 → 守卫提交 DEAD → 不执行，ack */
    @Test
    void unregisteredTypeIsMarkedDeadAndAcked() {
        Task t = waitingTask(5L, "sms");
        when(taskMapper.selectById(5L)).thenReturn(t);
        when(taskMapper.claim(eq(5L), eq(WORKER_ID), anyInt())).thenReturn(1);
        when(taskMapper.markDead(eq(5L), eq(WORKER_ID), anyString())).thenReturn(1);
        when(handlerRegistry.getHandler("sms")).thenReturn(null);

        assertTrue(processor.process(recordOf(5L), WORKER_ID));

        verify(handlerRegistry).getHandler("sms");
        verify(taskMapper).markDead(eq(5L), eq(WORKER_ID), anyString());
        verify(taskMapper, never()).releaseClaim(anyLong(), anyString());
        verify(handler, never()).execute(any());
    }

    /** 完整 happy path：claim → 执行 → 守卫提交 → ack */
    @Test
    void waitingTaskIsClaimedExecutedCommittedAndAcked() {
        Task t = waitingTask(6L, "send-email");
        when(taskMapper.selectById(6L)).thenReturn(t);
        when(taskMapper.claim(eq(6L), eq(WORKER_ID), anyInt())).thenReturn(1);
        when(handlerRegistry.getHandler("send-email")).thenReturn(handler);
        when(handler.execute(t)).thenReturn("email sent (demo)");
        when(taskMapper.markSucceeded(eq(6L), eq(WORKER_ID), eq("email sent (demo)"))).thenReturn(1);

        assertTrue(processor.process(recordOf(6L), WORKER_ID));

        verify(handler).execute(t);
        verify(taskMapper).markSucceeded(eq(6L), eq(WORKER_ID), anyString());
        // 第 5 周心跳：claim 成功后登记，结束后（含异常路径）注销
        verify(leaseRenewer).register(eq(6L), eq(WORKER_ID));
        verify(leaseRenewer).unregister(eq(6L));
    }

    /** 第 5 周配置化：claim 使用构造时注入的 leaseSeconds（不再是常量 30） */
    @Test
    void claimUsesConfiguredLeaseSeconds() {
        StreamMessageProcessor processorWith45 = new StreamMessageProcessor(taskMapper, handlerRegistry, leaseRenewer, 45);
        Task t = waitingTask(9L, "send-email");
        when(taskMapper.selectById(9L)).thenReturn(t);
        when(taskMapper.claim(eq(9L), eq(WORKER_ID), eq(45))).thenReturn(1);
        when(handlerRegistry.getHandler("send-email")).thenReturn(handler);
        when(handler.execute(t)).thenReturn("ok");
        when(taskMapper.markSucceeded(eq(9L), eq(WORKER_ID), anyString())).thenReturn(1);

        assertTrue(processorWith45.process(recordOf(9L), WORKER_ID));

        verify(taskMapper).claim(eq(9L), eq(WORKER_ID), eq(45));
    }

    /** 执行抛异常（路 B）：退避三元组回 WAITING + ack，不提交成功状态 */
    @Test
    void executionExceptionBacksOffAndAcks() {
        Task t = waitingTask(7L, "send-email");
        when(taskMapper.selectById(7L)).thenReturn(t);
        when(taskMapper.claim(eq(7L), eq(WORKER_ID), anyInt())).thenReturn(1);
        when(handlerRegistry.getHandler("send-email")).thenReturn(handler);
        when(handler.execute(t)).thenThrow(new RuntimeException("邮件接口挂了"));
        when(taskMapper.markFailedRetry(eq(7L), eq(WORKER_ID), any(), anyString())).thenReturn(1);

        assertTrue(processor.process(recordOf(7L), WORKER_ID));

        verify(taskMapper).markFailedRetry(eq(7L), eq(WORKER_ID), any(), anyString());
        verify(taskMapper, never()).markSucceeded(any(), anyString(), any());
        verify(taskMapper, never()).markDead(anyLong(), anyString(), anyString());
        // 异常路径也必须注销心跳登记
        verify(leaseRenewer).unregister(eq(7L));
    }

    /** 守卫提交失败（所有权丢失）：不 ack */
    @Test
    void commitGuardFailureLeavesMessagePending() {
        Task t = waitingTask(8L, "send-email");
        when(taskMapper.selectById(8L)).thenReturn(t);
        when(taskMapper.claim(eq(8L), eq(WORKER_ID), anyInt())).thenReturn(1);
        when(handlerRegistry.getHandler("send-email")).thenReturn(handler);
        when(handler.execute(t)).thenReturn("ok");
        when(taskMapper.markSucceeded(eq(8L), eq(WORKER_ID), anyString())).thenReturn(0);

        assertFalse(processor.process(recordOf(8L), WORKER_ID));
    }
}
