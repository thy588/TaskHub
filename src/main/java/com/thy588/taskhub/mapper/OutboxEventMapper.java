package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.OutboxEvent;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * Outbox 事件持久层（第 3 周 M1，第 4 周多实例化）。
 *
 * <p>语义边界（docs/04 第 4.3 节、docs/06 第 4 节）：
 * <ul>
 *   <li>事件行只在"任务行提交的同一个本地事务"里诞生——事件存在 ⇒ 任务存在；</li>
 *   <li>relay 是流（XADD）的唯一作者，本 Mapper 只管事件的状态流转；</li>
 *   <li>抢占用 CAS（WHERE status='PENDING'），并写入 owner + claimed_at 作为 SENDING 的租约起点；</li>
 *   <li>第 4 周多实例：所有状态迁移都带 owner 守卫——每个 relay 只处理自己抢到的事件；
 *       relay 实例崩溃留下的 SENDING（owner 已死、claimed_at 超时）由 {@link #resetStaleSending(int)}
 *       重置为 PENDING，被其他实例重新抢占转发。重复转发由下游幂等消化。</li>
 * </ul>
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
     * 抢占一批待转发事件：PENDING → SENDING（CAS），并写入 owner 与 claimed_at。
     *
     * <p>影响行数 = 本轮抢到的条数。并发 relay 同时抢占时，status 守卫保证同一条事件
     * 只被一个人抢到（先查后写是非原子的，第 1 周已纠正过同类错误）。
     */
    int claimPending(@Param("owner") String owner, @Param("limit") int limit);

    /** 取回当前实例抢到的这批 SENDING 事件，按创建时间升序 */
    List<OutboxEvent> selectSending(@Param("owner") String owner, @Param("limit") int limit);

    /** 转发成功：SENDING → SENT（带 owner 守卫：所有权被接管后，旧实例的确认作废） */
    int markSent(@Param("id") Long id, @Param("owner") String owner);

    /**
     * 转发失败（如 Redis 不可用）：SENDING → PENDING，释放所有权，并记录失败原因。
     * 意图已固化，回退到待转发即可，下轮重试。带 owner 守卫。
     */
    int revertToPending(@Param("id") Long id,
                        @Param("owner") String owner,
                        @Param("lastError") String lastError);

    /**
     * 回收过期 SENDING（relay 多实例的崩溃恢复）：claimed_at 早于 NOW()-leaseSeconds
     * 或 claimed_at 为 NULL（历史遗留/迁移前的旧行）的 SENDING 一律重置为 PENDING，清 owner。
     *
     * <p>为什么是租约而不是启动全量重置：多实例下启动全量重置会把其他存活实例正在转发的事件抢走。
     * 租约到期才回收，代价是崩溃实例遗留的事件最多滞留 leaseSeconds 才被接管（重复转发由下游幂等消化）。
     */
    int resetStaleSending(@Param("leaseSeconds") int leaseSeconds);

    /** 某任务是否已有活跃事件（PENDING/SENDING）——scanner 的防风暴过滤 */
    int countActiveByTaskId(@Param("taskId") Long taskId);
}
