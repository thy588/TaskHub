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
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
        // next_execute_time 留 NULL = 立即可执行。
        // 不写 LocalDateTime.now()：MySQL DATETIME 会把小数秒四舍五入到下一秒，
        // 导致 claim 的 next_execute_time <= NOW() 闸门偶发不成立（实测复现）。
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

    // ---------- 第 3 周 M1：claim 退避闸门 + 失败分支 + scanner 支撑 ----------

    /** claim 退避闸门：next_execute_time 在未来时领取被拒（影响行数 0，任务保持 WAITING） */
    @Test
    void claimRejectedWhileBackoffNotElapsed() {
        Task t = newTask("uk-test-005");
        t.setNextExecuteTime(LocalDateTime.now().plusMinutes(10));
        taskMapper.insert(t);

        assertEquals(0, taskMapper.claim(t.getId(), "worker-1", 30));
        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.WAITING, found.getStatus());
        assertNull(found.getOwner());
    }

    /** claim 退避闸门：已到执行时间时正常领取 */
    @Test
    void claimAllowedWhenDue() {
        Task t = newTask("uk-test-006");
        t.setNextExecuteTime(LocalDateTime.now().minusSeconds(1));
        taskMapper.insert(t);

        assertEquals(1, taskMapper.claim(t.getId(), "worker-1", 30));
        assertEquals(TaskStatus.PROCESSING, taskMapper.selectById(t.getId()).getStatus());
    }

    /** 失败分支（路 B）：退避三元组一次写齐——计数+1、退避时刻、清租约、回 WAITING */
    @Test
    void markFailedRetryWritesBackoffTriple() {
        Task t = newTask("uk-test-007");
        taskMapper.insert(t);
        taskMapper.claim(t.getId(), "worker-1", 30);

        LocalDateTime backoffAt = LocalDateTime.now().plusSeconds(30);
        assertEquals(1, taskMapper.markFailedRetry(t.getId(), "worker-1", backoffAt, "smtp timeout"));

        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.WAITING, found.getStatus());
        assertEquals(1, found.getRetryCount());
        assertNull(found.getOwner());
        assertNull(found.getLeaseDeadline());
        assertEquals("smtp timeout", found.getLastError());
        assertNotNull(found.getNextExecuteTime());
        // 退避生效：立刻重领会被拒
        assertEquals(0, taskMapper.claim(t.getId(), "worker-2", 30));
    }

    /** 所有权守卫：非持有者不能提交失败分支（影响行数 0，状态不变） */
    @Test
    void markFailedRetryRejectsForeignOwner() {
        Task t = newTask("uk-test-008");
        taskMapper.insert(t);
        taskMapper.claim(t.getId(), "worker-1", 30);

        assertEquals(0, taskMapper.markFailedRetry(t.getId(), "worker-2",
                LocalDateTime.now().plusSeconds(30), "stale"));
        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.PROCESSING, found.getStatus());
        assertEquals(0, found.getRetryCount());
    }

    /** 死信：PROCESSING → DEAD，保留现场 last_error */
    @Test
    void markDeadKeepsLastError() {
        Task t = newTask("uk-test-009");
        taskMapper.insert(t);
        taskMapper.claim(t.getId(), "worker-1", 30);

        assertEquals(1, taskMapper.markDead(t.getId(), "worker-1", "未注册处理器: sms"));
        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.DEAD, found.getStatus());
        assertEquals("未注册处理器: sms", found.getLastError());
    }

    /** 到期扫描：只返回 WAITING 且已到执行时间的任务 */
    @Test
    void selectDueWaitingFiltersByStatusAndTime() {
        Task due = newTask("uk-test-010");
        due.setNextExecuteTime(LocalDateTime.now().minusSeconds(1));
        taskMapper.insert(due);

        Task notYet = newTask("uk-test-011");
        notYet.setNextExecuteTime(LocalDateTime.now().plusMinutes(10));
        taskMapper.insert(notYet);

        Task processing = newTask("uk-test-012");
        taskMapper.insert(processing);
        taskMapper.claim(processing.getId(), "worker-1", 30);

        List<Task> result = taskMapper.selectDueWaiting(100, 20);
        assertTrue(result.stream().anyMatch(x -> x.getId().equals(due.getId())));
        assertTrue(result.stream().noneMatch(x -> x.getId().equals(notYet.getId())));
        assertTrue(result.stream().noneMatch(x -> x.getId().equals(processing.getId())));
    }

    /** 投流元数据：dispatch_count 递增、last_dispatch_at 落值，且不动执行侧字段 */
    @Test
    void updateDispatchMetaIsIndependentOfRetryFields() {
        Task t = newTask("uk-test-013");
        taskMapper.insert(t);
        assertEquals(0, taskMapper.selectById(t.getId()).getDispatchCount());

        assertEquals(1, taskMapper.updateDispatchMeta(t.getId()));
        assertEquals(1, taskMapper.updateDispatchMeta(t.getId()));

        Task found = taskMapper.selectById(t.getId());
        assertEquals(2, found.getDispatchCount());
        assertNotNull(found.getLastDispatchAt());
        assertEquals(0, found.getRetryCount());
        assertEquals(TaskStatus.WAITING, found.getStatus());
    }

    // ---------- 第 4 周：租约回收 + 投流封顶 ----------

    /** claim 用数据库时钟写租约：lease_deadline ≈ NOW()+leaseSeconds（20~40 秒窗口内） */
    @Test
    void claimWritesLeaseDeadlineFromDbClock() {
        Task t = newTask("uk-test-014");
        taskMapper.insert(t);

        assertEquals(1, taskMapper.claim(t.getId(), "worker-1", 30));
        Task found = taskMapper.selectById(t.getId());
        assertNotNull(found.getLeaseDeadline());
        LocalDateTime now = LocalDateTime.now();
        assertTrue(found.getLeaseDeadline().isAfter(now.plusSeconds(20)), "租约应明显晚于当前时间");
        assertTrue(found.getLeaseDeadline().isBefore(now.plusSeconds(40)), "租约不应超过 30+秒的合理窗口");
    }

    /** 租约过期扫描：只返回 PROCESSING 且 lease_deadline < NOW() 的任务 */
    @Test
    void selectExpiredProcessingFiltersByLease() {
        Task expired = newTask("uk-test-015");
        taskMapper.insert(expired);
        // 负租约 = 写入一个已经过期的 lease_deadline（LEASE 秒数为负，DATE_ADD 回到过去）
        taskMapper.claim(expired.getId(), "dead-worker", -1);

        Task alive = newTask("uk-test-016");
        taskMapper.insert(alive);
        taskMapper.claim(alive.getId(), "live-worker", 30);

        Task waiting = newTask("uk-test-017");
        taskMapper.insert(waiting);

        List<Task> result = taskMapper.selectExpiredProcessing(100);
        assertTrue(result.stream().anyMatch(x -> x.getId().equals(expired.getId())));
        assertTrue(result.stream().noneMatch(x -> x.getId().equals(alive.getId())));
        assertTrue(result.stream().noneMatch(x -> x.getId().equals(waiting.getId())));
    }

    /** 租约过期回收——可重试：回 WAITING、retry_count+1、写退避时刻与现场、清所有权与租约 */
    @Test
    void markReclaimedRetryResetsOwnershipAndCountsAttempt() {
        Task t = newTask("uk-test-018");
        taskMapper.insert(t);
        taskMapper.claim(t.getId(), "dead-worker", -1);

        LocalDateTime backoffAt = LocalDateTime.now().plusSeconds(30);
        assertEquals(1, taskMapper.markReclaimedRetry(t.getId(), "dead-worker", backoffAt, "租约超时回收"));

        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.WAITING, found.getStatus());
        assertEquals(1, found.getRetryCount());
        assertEquals("租约超时回收", found.getLastError());
        assertNull(found.getOwner());
        assertNull(found.getLeaseDeadline());
        assertNotNull(found.getNextExecuteTime());
    }

    /** 回收守卫：租约未过期 / 非持有者 / 已 SUCCEEDED 的任务都拒绝回收（影响行数 0） */
    @Test
    void reclaimGuardsRejectUnexpiredForeignOrFinished() {
        // 1) 租约未过期：不回收
        Task alive = newTask("uk-test-019");
        taskMapper.insert(alive);
        taskMapper.claim(alive.getId(), "worker-1", 30);
        assertEquals(0, taskMapper.markReclaimedRetry(alive.getId(), "worker-1",
                LocalDateTime.now().plusSeconds(30), "not expired"));
        assertEquals(0, taskMapper.markReclaimedDead(alive.getId(), "worker-1", "not expired"));

        // 2) 租约已过期但 owner 不匹配：不回收
        Task foreign = newTask("uk-test-020");
        taskMapper.insert(foreign);
        taskMapper.claim(foreign.getId(), "dead-worker", -1);
        assertEquals(0, taskMapper.markReclaimedRetry(foreign.getId(), "other-worker",
                LocalDateTime.now().plusSeconds(30), "foreign"));

        // 3) 持有者在回收前抢先提交 SUCCEEDED：状态已变，回收失败（结果优先）
        Task finished = newTask("uk-test-021");
        taskMapper.insert(finished);
        taskMapper.claim(finished.getId(), "dead-worker", -1);
        assertEquals(1, taskMapper.markSucceeded(finished.getId(), "dead-worker", "ok"));
        assertEquals(0, taskMapper.markReclaimedRetry(finished.getId(), "dead-worker",
                LocalDateTime.now().plusSeconds(30), "too late"));
        assertEquals(TaskStatus.SUCCEEDED, taskMapper.selectById(finished.getId()).getStatus());
    }

    /** 租约过期回收——耗尽：转 DEAD 并保留现场（retry_count 不再增加，owner/租约留作排查） */
    @Test
    void markReclaimedDeadKeepsScene() {
        Task t = newTask("uk-test-022");
        t.setRetryCount(2); // max_retries=3，本次是第 3 次尝试 → 耗尽
        taskMapper.insert(t);
        taskMapper.claim(t.getId(), "dead-worker", -1);

        assertEquals(1, taskMapper.markReclaimedDead(t.getId(), "dead-worker", "租约超时回收，重试耗尽"));
        Task found = taskMapper.selectById(t.getId());
        assertEquals(TaskStatus.DEAD, found.getStatus());
        assertEquals("租约超时回收，重试耗尽", found.getLastError());
        assertEquals("dead-worker", found.getOwner());
        assertEquals(2, found.getRetryCount());
    }

    /** 投流封顶：dispatch_count >= maxDispatch 的任务不再被 scanner 扫到 */
    @Test
    void selectDueWaitingRespectsDispatchCap() {
        Task t = newTask("uk-test-023");
        taskMapper.insert(t);
        taskMapper.updateDispatchMeta(t.getId()); // dispatch_count = 1

        assertTrue(taskMapper.selectDueWaiting(100, 1).stream().noneMatch(x -> x.getId().equals(t.getId())));
        assertTrue(taskMapper.selectDueWaiting(100, 2).stream().anyMatch(x -> x.getId().equals(t.getId())));
    }
}
