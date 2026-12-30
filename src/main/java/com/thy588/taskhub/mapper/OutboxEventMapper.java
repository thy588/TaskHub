package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.OutboxEvent;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * Outbox 事件持久层（第 3 周 M1）。
 *
 * <p>语义边界（docs/04 第 4.3 节）：
 * <ul>
 *   <li>事件行只在"任务行提交的同一个本地事务"里诞生——事件存在 ⇒ 任务存在；</li>
 *   <li>relay 是流（XADD）的唯一作者，本 Mapper 只管事件的状态流转；</li>
 *   <li>抢占用 CAS（WHERE status='PENDING'），防并发；崩溃窗口靠启动重置 + 下游幂等兜底。</li>
 * </ul>
 *
 * <p>本周假设 relay 单实例：{@link #claimPending(int)} 之后用 {@link #selectSending(int)}
 * 取回本轮抢到的事件是安全的（启动时的孤儿重置保证 SENDING 里没有上一程的尸体）。
 * 多实例化需要 owner 列——第 4 周。
 */
@Mapper
public interface OutboxEventMapper {

    /**
     * 插入事件（出生状态必须为 PENDING）。
     * useGeneratedKeys 把自增主键回填到 event.id。
     */
    int insert(OutboxEvent event);

    /** 按主键查询（验证与排查用） */
    OutboxEvent selectById(@Param("id") Long id);

    /**
     * 抢占一批待转发事件：PENDING → SENDING（CAS）。
     *
     * <p>影响行数 = 本轮抢到的条数。并发 relay 同时抢占时，status 守卫保证同一条事件
     * 只被一个人抢到（先查后写是非原子的，第 1 周已纠正过同类错误）。
     */
    int claimPending(@Param("limit") int limit);

    /** 取回当前处于 SENDING 的事件（本轮抢到的批次），按创建时间升序 */
    List<OutboxEvent> selectSending(@Param("limit") int limit);

    /** 转发成功：SENDING → SENT */
    int markSent(@Param("id") Long id);

    /**
     * 转发失败（如 Redis 不可用）：SENDING → PENDING，并记录失败原因。
     * 意图已固化，回退到待转发即可，下轮重试。
     */
    int revertToPending(@Param("id") Long id, @Param("lastError") String lastError);

    /**
     * 启动恢复：把上一程 relay 死在半路的 SENDING 事件一律重置为 PENDING。
     * 合法性前提：单实例，SENDING 只可能是自己人的尸体；重转发产生的重复消息由下游幂等消化。
     */
    int resetOrphanSending();

    /** 某任务是否已有活跃事件（PENDING/SENDING）——scanner 的防风暴过滤 */
    int countActiveByTaskId(@Param("taskId") Long taskId);
}
