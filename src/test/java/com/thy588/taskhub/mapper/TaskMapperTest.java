package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Mapper 集成测试：打真实 MySQL，验证 SQL 层的关键可靠性行为。
 *
 * <p>运行前提：本地 MySQL 已建 taskhub 库，环境变量 MYSQL_PASSWORD 已设置。
 * 类上的 @Transactional 保证每个测试结束后回滚，不污染数据。
 */
@SpringBootTest
@ActiveProfiles("test")
@Transactional
class TaskMapperTest {

    @Autowired
    private TaskMapper taskMapper;

    private Task newTask(String idempotencyKey) {
        Task t = new Task();
        t.setIdempotencyKey(idempotencyKey);
        t.setTaskType("send-email");
        t.setPayload("{\"orderId\":\"O-1\"}");
        t.setStatus(TaskStatus.WAITING);
        t.setRetryCount(0);
        t.setMaxRetries(3);
        t.setNextExecuteTime(LocalDateTime.now());
        return t;
    }

    /** 插入后可按幂等键查回，字段完整落库 */
    @Test
    void insertAndSelectRoundTrip() {
        Task t = newTask("uk-test-001");
        assertEquals(1, taskMapper.insert(t));
        assertNotNull(t.getId()); // useGeneratedKeys 回填主键

        Task found = taskMapper.selectByIdempotencyKey("uk-test-001");
        assertNotNull(found);
        assertEquals(TaskStatus.WAITING, found.getStatus());
        assertEquals("send-email", found.getTaskType());
        assertEquals(0, found.getRetryCount());
    }

    /** 幂等键唯一索引拒绝重复插入（DuplicateKeyException 是服务层幂等兜底的信号） */
    @Test
    void duplicateIdempotencyKeyRejected() {
        taskMapper.insert(newTask("uk-test-002"));
        assertThrows(DuplicateKeyException.class,
                () -> taskMapper.insert(newTask("uk-test-002")));
    }

    /** 状态守卫允许合法转换：WAITING -> PROCESSING */
    @Test
    void guardAllowsLegalTransition() {
        Task t = newTask("uk-test-003");
        taskMapper.insert(t);

        assertEquals(1, taskMapper.updateStatusWithGuard(t.getId(), TaskStatus.WAITING, TaskStatus.PROCESSING));
        assertEquals(TaskStatus.PROCESSING, taskMapper.selectById(t.getId()).getStatus());
    }

    /** 状态守卫拒绝非法转换：WAITING 不能直接跳到 SUCCEEDED，影响行数为 0 且数据不变 */
    @Test
    void guardRejectsIllegalTransition() {
        Task t = newTask("uk-test-004");
        taskMapper.insert(t);

        assertEquals(0, taskMapper.updateStatusWithGuard(t.getId(), TaskStatus.PROCESSING, TaskStatus.SUCCEEDED));
        assertEquals(TaskStatus.WAITING, taskMapper.selectById(t.getId()).getStatus());
    }
}
