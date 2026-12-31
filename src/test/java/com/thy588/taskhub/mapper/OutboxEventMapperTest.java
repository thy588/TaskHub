package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Outbox Mapper 集成测试：打真实 MySQL，验证三态机、CAS 抢占与第 4 周多实例租约语义。
 *
 * <p>运行前提：本地 MySQL 已建 taskhub 库并已执行 sql/V3、sql/V4 迁移，
 * 环境变量 MYSQL_PASSWORD 已设置。类上的 @Transactional 保证每个测试结束后回滚。
 */
@SpringBootTest
@ActiveProfiles("test")
@Transactional
class OutboxEventMapperTest {

    private static final String RELAY_A = "relay-A";
    private static final String RELAY_B = "relay-B";

    @Autowired
    private OutboxEventMapper outboxEventMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private OutboxEvent newEvent(Long taskId) {
        OutboxEvent e = new OutboxEvent();
        e.setTaskId(taskId);
        e.setStatus(OutboxEventStatus.PENDING);
        e.setPayload("{\"taskId\":" + taskId + "}");
        return e;
    }

    /** 插入后主键回填，出生状态 PENDING，payload 自包含，owner/claimed_at 为空 */
    @Test
    void insertRoundTrip() {
        OutboxEvent e = newEvent(9001L);
        assertEquals(1, outboxEventMapper.insert(e));
        assertNotNull(e.getId());

        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.PENDING, found.getStatus());
        assertEquals("{\"taskId\":9001}", found.getPayload());
        assertEquals(9001L, found.getTaskId());
        assertNull(found.getOwner());
        assertNull(found.getClaimedAt());
    }

    /** 正常转发链路：PENDING →（CAS 抢占，写 owner+claimed_at）SENDING → SENT */
    @Test
    void claimThenMarkSent() {
        OutboxEvent e = newEvent(9002L);
        outboxEventMapper.insert(e);

        assertEquals(1, outboxEventMapper.claimPending(RELAY_A, 10));
        List<OutboxEvent> claimed = outboxEventMapper.selectSending(RELAY_A, 10);
        assertEquals(1, claimed.size());
        assertEquals(e.getId(), claimed.get(0).getId());
        assertEquals(RELAY_A, claimed.get(0).getOwner());
        assertNotNull(claimed.get(0).getClaimedAt());

        assertEquals(1, outboxEventMapper.markSent(e.getId(), RELAY_A));
        assertEquals(OutboxEventStatus.SENT, outboxEventMapper.selectById(e.getId()).getStatus());
    }

    /** CAS 抢占：limit 决定抢到几条，已抢走的事件不会被二次抢占 */
    @Test
    void claimIsCasAndRespectsLimit() {
        outboxEventMapper.insert(newEvent(9003L));
        outboxEventMapper.insert(newEvent(9004L));

        assertEquals(1, outboxEventMapper.claimPending(RELAY_A, 1));
        assertEquals(1, outboxEventMapper.claimPending(RELAY_A, 1));
        // 两条都已是 SENDING，再抢无可抢
        assertEquals(0, outboxEventMapper.claimPending(RELAY_A, 10));
        assertEquals(2, outboxEventMapper.selectSending(RELAY_A, 10).size());
    }

    /** 多实例隔离：A 抢到的事件不出现在 B 的批次里；B 的确认/回退因 owner 守卫全部无效 */
    @Test
    void foreignOwnerCannotSeeConfirmOrRevert() {
        OutboxEvent e = newEvent(9010L);
        outboxEventMapper.insert(e);

        assertEquals(1, outboxEventMapper.claimPending(RELAY_A, 10));
        assertEquals(0, outboxEventMapper.selectSending(RELAY_B, 10).size());

        assertEquals(0, outboxEventMapper.markSent(e.getId(), RELAY_B));
        assertEquals(0, outboxEventMapper.revertToPending(e.getId(), RELAY_B, "stolen"));
        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.SENDING, found.getStatus());
        assertEquals(RELAY_A, found.getOwner());
        assertNull(found.getLastError());
    }

    /** 转发失败回退：SENDING → PENDING 且保留失败原因、释放所有权，回退后可被重新抢占 */
    @Test
    void revertToPendingKeepsErrorAndIsReclaimable() {
        OutboxEvent e = newEvent(9005L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(RELAY_A, 10);

        assertEquals(1, outboxEventMapper.revertToPending(e.getId(), RELAY_A, "Redis unavailable"));
        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.PENDING, found.getStatus());
        assertEquals("Redis unavailable", found.getLastError());
        assertNull(found.getOwner());
        assertNull(found.getClaimedAt());

        assertEquals(1, outboxEventMapper.claimPending(RELAY_B, 10));
        assertEquals(RELAY_B, outboxEventMapper.selectById(e.getId()).getOwner());
    }

    /** 刚抢到的事件未超租约：resetStaleSending 不应动它 */
    @Test
    void freshSendingIsNotReset() {
        OutboxEvent e = newEvent(9006L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(RELAY_A, 10);

        assertEquals(0, outboxEventMapper.resetStaleSending(60));
        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.SENDING, found.getStatus());
        assertEquals(RELAY_A, found.getOwner());
    }

    /** 租约过期的 SENDING：视为持有者已死，重置为 PENDING 并清所有权，可被其他实例接管 */
    @Test
    void staleSendingIsResetAndReclaimable() {
        OutboxEvent e = newEvent(9006L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(RELAY_A, 10);
        // 模拟 A 抢占后崩溃、且早已超过租约：直接把 claimed_at 拨到 120 秒前
        jdbcTemplate.update("UPDATE outbox_event SET claimed_at = DATE_SUB(NOW(), INTERVAL 120 SECOND) WHERE id = ?",
                e.getId());

        assertEquals(1, outboxEventMapper.resetStaleSending(60));
        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.PENDING, found.getStatus());
        assertNull(found.getOwner());
        assertNull(found.getClaimedAt());

        // 接管后原持有者的确认作废
        assertEquals(1, outboxEventMapper.claimPending(RELAY_B, 10));
        assertEquals(0, outboxEventMapper.markSent(e.getId(), RELAY_A));
        assertEquals(1, outboxEventMapper.markSent(e.getId(), RELAY_B));
    }

    /** 迁移遗留：status='SENDING' 但 owner/claimed_at 为 NULL 的历史行，也应被 resetStaleSending 回收 */
    @Test
    void legacySendingWithoutClaimedAtIsReset() {
        OutboxEvent e = newEvent(9006L);
        outboxEventMapper.insert(e);
        jdbcTemplate.update("UPDATE outbox_event SET status = 'SENDING', owner = NULL, claimed_at = NULL WHERE id = ?",
                e.getId());

        assertEquals(1, outboxEventMapper.resetStaleSending(60));
        assertEquals(OutboxEventStatus.PENDING, outboxEventMapper.selectById(e.getId()).getStatus());
    }

    /** 防风暴计数：只算 PENDING/SENDING，SENT 不算（已转发的不阻塞补投） */
    @Test
    void countActiveByTaskId() {
        OutboxEvent e = newEvent(9007L);
        outboxEventMapper.insert(e);
        assertEquals(1, outboxEventMapper.countActiveByTaskId(9007L));

        outboxEventMapper.claimPending(RELAY_A, 10);
        assertEquals(1, outboxEventMapper.countActiveByTaskId(9007L));

        outboxEventMapper.markSent(e.getId(), RELAY_A);
        assertEquals(0, outboxEventMapper.countActiveByTaskId(9007L));
        assertEquals(0, outboxEventMapper.countActiveByTaskId(9999L));
    }

    /** SENT 是终态：不能被再次抢占，也不能回退 */
    @Test
    void sentIsTerminal() {
        OutboxEvent e = newEvent(9008L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(RELAY_A, 10);
        outboxEventMapper.markSent(e.getId(), RELAY_A);

        assertEquals(0, outboxEventMapper.revertToPending(e.getId(), RELAY_A, "late failure"));
        assertNull(outboxEventMapper.selectById(e.getId()).getLastError());
        assertTrue(outboxEventMapper.selectSending(RELAY_A, 10).stream()
                .noneMatch(x -> x.getId().equals(e.getId())));
    }
}
