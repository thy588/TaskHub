package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.domain.OutboxEventStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Outbox Mapper 集成测试：打真实 MySQL，验证三态机与 CAS 抢占的 SQL 层行为。
 *
 * <p>运行前提：本地 MySQL 已建 taskhub 库并已执行 sql/V3__week3_outbox.sql 迁移，
 * 环境变量 MYSQL_PASSWORD 已设置。类上的 @Transactional 保证每个测试结束后回滚。
 */
@SpringBootTest
@ActiveProfiles("test")
@Transactional
class OutboxEventMapperTest {

    @Autowired
    private OutboxEventMapper outboxEventMapper;

    private OutboxEvent newEvent(Long taskId) {
        OutboxEvent e = new OutboxEvent();
        e.setTaskId(taskId);
        e.setStatus(OutboxEventStatus.PENDING);
        e.setPayload("{\"taskId\":" + taskId + "}");
        return e;
    }

    /** 插入后主键回填，出生状态 PENDING，payload 自包含 */
    @Test
    void insertRoundTrip() {
        OutboxEvent e = newEvent(9001L);
        assertEquals(1, outboxEventMapper.insert(e));
        assertNotNull(e.getId());

        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.PENDING, found.getStatus());
        assertEquals("{\"taskId\":9001}", found.getPayload());
        assertEquals(9001L, found.getTaskId());
    }

    /** 正常转发链路：PENDING →（CAS 抢占）SENDING → SENT */
    @Test
    void claimThenMarkSent() {
        OutboxEvent e = newEvent(9002L);
        outboxEventMapper.insert(e);

        assertEquals(1, outboxEventMapper.claimPending(10));
        List<OutboxEvent> claimed = outboxEventMapper.selectSending(10);
        assertEquals(1, claimed.size());
        assertEquals(e.getId(), claimed.get(0).getId());

        assertEquals(1, outboxEventMapper.markSent(e.getId()));
        assertEquals(OutboxEventStatus.SENT, outboxEventMapper.selectById(e.getId()).getStatus());
    }

    /** CAS 抢占：limit 决定抢到几条，已抢走的事件不会被二次抢占 */
    @Test
    void claimIsCasAndRespectsLimit() {
        outboxEventMapper.insert(newEvent(9003L));
        outboxEventMapper.insert(newEvent(9004L));

        assertEquals(1, outboxEventMapper.claimPending(1));
        assertEquals(1, outboxEventMapper.claimPending(1));
        // 两条都已是 SENDING，再抢无可抢
        assertEquals(0, outboxEventMapper.claimPending(10));
        assertEquals(2, outboxEventMapper.selectSending(10).size());
    }

    /** 转发失败回退：SENDING → PENDING 且保留失败原因，回退后可被重新抢占 */
    @Test
    void revertToPendingKeepsErrorAndIsReclaimable() {
        OutboxEvent e = newEvent(9005L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(10);

        assertEquals(1, outboxEventMapper.revertToPending(e.getId(), "Redis unavailable"));
        OutboxEvent found = outboxEventMapper.selectById(e.getId());
        assertEquals(OutboxEventStatus.PENDING, found.getStatus());
        assertEquals("Redis unavailable", found.getLastError());

        assertEquals(1, outboxEventMapper.claimPending(10));
    }

    /** 启动恢复：孤儿 SENDING 一律重置为 PENDING（按"结局未知、重新转发"处理） */
    @Test
    void resetOrphanSending() {
        OutboxEvent e = newEvent(9006L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(10);
        assertEquals(OutboxEventStatus.SENDING, outboxEventMapper.selectById(e.getId()).getStatus());

        assertEquals(1, outboxEventMapper.resetOrphanSending());
        assertEquals(OutboxEventStatus.PENDING, outboxEventMapper.selectById(e.getId()).getStatus());
    }

    /** 防风暴计数：只算 PENDING/SENDING，SENT 不算（已转发的不阻塞补投） */
    @Test
    void countActiveByTaskId() {
        OutboxEvent e = newEvent(9007L);
        outboxEventMapper.insert(e);
        assertEquals(1, outboxEventMapper.countActiveByTaskId(9007L));

        outboxEventMapper.claimPending(10);
        assertEquals(1, outboxEventMapper.countActiveByTaskId(9007L));

        outboxEventMapper.markSent(e.getId());
        assertEquals(0, outboxEventMapper.countActiveByTaskId(9007L));
        assertEquals(0, outboxEventMapper.countActiveByTaskId(9999L));
    }

    /** SENT 是终态：不能被再次抢占，也不能回退 */
    @Test
    void sentIsTerminal() {
        OutboxEvent e = newEvent(9008L);
        outboxEventMapper.insert(e);
        outboxEventMapper.claimPending(10);
        outboxEventMapper.markSent(e.getId());

        assertEquals(0, outboxEventMapper.revertToPending(e.getId(), "late failure"));
        assertNull(outboxEventMapper.selectById(e.getId()).getLastError());
        assertTrue(outboxEventMapper.selectSending(10).stream().noneMatch(x -> x.getId().equals(e.getId())));
    }
}
