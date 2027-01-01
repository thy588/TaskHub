package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 任务持久层。
 *
 * <p>本周只放三个最关键的方法：插入、按幂等键查询、带守卫的状态转换。
 * 领取（claim）、验权写入等方法在第二、四周引入 Redis Streams 与并发控制时补充。
 */
@Mapper
public interface TaskMapper {

    /**
     * 插入新任务。
     * 幂等键撞上唯一索引时抛出 DuplicateKeyException，由服务层兜底处理。
     */
    int insert(Task task);

    /** 按主键查询 */
    Task selectById(@Param("id") Long id);

    /** 按幂等键查询（重复提交识别） */
    Task selectByIdempotencyKey(@Param("idempotencyKey") String idempotencyKey);

    /**
     * 带旧状态守卫的状态转换。
     *
     * <p>只有当前状态严格等于 fromStatus 时才更新——状态机的非法转换
     * 在 SQL 层直接被拒绝。返回影响行数：
     * 1 = 转换成功；0 = 被拒绝（状态已变化或任务不存在）。
     *
     * <p>这是"原子抢占"与"写入前验权"两种模式的通用地基。
     */
    int updateStatusWithGuard(@Param("id") Long id,
                              @Param("fromStatus") TaskStatus fromStatus,
                              @Param("toStatus") TaskStatus toStatus);

    /**
     * claim：Worker 领取任务（原子抢占）。
     *
     * <p>WAITING → PROCESSING，同时写入持有者 owner 与租约截止时间 lease_deadline。
     * WHERE 带 status='WAITING' 守卫：并发领取时只有一人胜出（影响行数 1）。
     *
     * <p>第 3 周追加退避条件 next_execute_time &lt;= NOW()：即使消息早到了，
     * 未到执行退避时间的任务也抢不到（影响行数 0）——退避的兜底闸门。
     *
     * <p>第 4 周：租约截止时间由数据库时钟计算（DATE_ADD(NOW(), INTERVAL leaseSeconds SECOND)），
     * 与租约监管者的回收条件 NOW() 同源，不依赖应用与数据库的时钟一致。
     */
    int claim(@Param("id") Long id,
              @Param("owner") String owner,
              @Param("leaseSeconds") int leaseSeconds);

    /**
     * 守卫提交执行成功：PROCESSING → SUCCEEDED，写入执行结果。
     *
     * <p>WHERE 同时验证 id、owner（执行者必须是当前持有者）与 status——
     * 防止"执行中途所有权被回收"的 Worker 写入过期结果（重复执行的最后防线）。
     */
    int markSucceeded(@Param("id") Long id,
                      @Param("owner") String owner,
                      @Param("result") String result);

    /**
     * 释放 claim：PROCESSING → WAITING，清 owner 与租约。
     * 用于降级场景（未注册类型等）——任务回到可被重新领取的状态，
     * 待后续版本部署了新处理器后可被正常消费。
     */
    int releaseClaim(@Param("id") Long id, @Param("owner") String owner);

    /**
     * 守卫提交"执行失败、可重试"：PROCESSING → WAITING（路 B，见 docs/04 第 4.5 节）。
     *
     * <p>退避三元组一次写齐：retry_count+1、next_execute_time=退避后的时刻、
     * 清 owner 与租约（放弃持有，回到可领取池）。缺任何一项任务都会变成"僵尸"。
     *
     * @param nextExecuteTime 退避后的下次可执行时间（执行侧退避只写这里）
     * @param lastError       本次失败原因（可观测）
     * @return 1=提交成功；0=所有权已丢失（调用方不得 ack）
     */
    int markFailedRetry(@Param("id") Long id,
                        @Param("owner") String owner,
                        @Param("nextExecuteTime") LocalDateTime nextExecuteTime,
                        @Param("lastError") String lastError);

    /**
     * 守卫提交死信：PROCESSING → DEAD，写入现场 last_error。
     * 用于重试耗尽与降级 (c)（未注册处理器类型）。
     *
     * @return 1=提交成功；0=所有权已丢失
     */
    int markDead(@Param("id") Long id,
                 @Param("owner") String owner,
                 @Param("lastError") String lastError);

    /**
     * scanner 的到期扫描：WAITING 且已到执行时间的任务。
     * 冷却（last_dispatch_at + dispatch_count）与防风暴（活跃事件）在 Java 侧过滤，
     * 因为退避带随机抖动，不适合下推到 SQL。
     *
     * <p>第 4 周封顶：dispatch_count &lt; maxDispatch 才返回——达到封顶的任务停止自动补投，
     * 防止"无消费者"场景下事件表与流被无限灌入。
     */
    List<Task> selectDueWaiting(@Param("limit") int limit, @Param("maxDispatch") int maxDispatch);

    /**
     * scanner 补投时 CAS 更新投流元数据：dispatch_count+1、last_dispatch_at=NOW()。
     * 守卫 status='WAITING' AND dispatch_count=#{expectedDispatchCount}：
     * 状态已变或并发 scanner 已抢先补投时返回 0 行，调用方必须放弃本次补投（不写事件）。
     * 与执行侧 retry_count/next_execute_time 严格分工（docs/04 第 5 节定稿修正）。
     */
    int tryUpdateDispatchMeta(@Param("id") Long id,
                              @Param("expectedDispatchCount") int expectedDispatchCount);

    /**
     * 租约续期（心跳）：持有者在执行期间周期性延长 lease_deadline 到 NOW()+leaseSeconds。
     * 守卫 owner + status='PROCESSING'：所有权丢失后续租返回 0 行。
     */
    int renewLease(@Param("id") Long id,
                   @Param("owner") String owner,
                   @Param("leaseSeconds") int leaseSeconds);

    // ---------- 第 4 周：租约回收（LeaseReclaimer） ----------

    /**
     * 租约监管者的到期扫描：PROCESSING 且 lease_deadline &lt; NOW() 的任务。
     * lease_deadline 为 NULL 的 PROCESSING 行不回收（claim 必写租约，NULL 只可能是脏数据）。
     */
    List<Task> selectExpiredProcessing(@Param("limit") int limit);

    /**
     * 租约过期回收——可重试：清所有权 + retry_count+1 + 执行侧退避 + 回 WAITING，等 scanner 重投。
     * 崩溃型失败同样消耗重试预算，避免"反复崩溃却 retry_count 不涨"的循环。
     *
     * <p>守卫：id + owner + status='PROCESSING' + lease_deadline &lt; NOW()。
     * 若持有者在扫描与回收之间抢先提交了 SUCCEEDED，影响行数 0，回收失败（结果优先）。
     *
     * @param nextExecuteTime 回收后的执行侧退避时刻
     * @param lastError       回收现场（原持有者、第几次尝试）
     * @return 1=回收成功；0=守卫失败（状态已变/所有权已变/租约已续期）
     */
    int markReclaimedRetry(@Param("id") Long id,
                           @Param("owner") String owner,
                           @Param("nextExecuteTime") LocalDateTime nextExecuteTime,
                           @Param("lastError") String lastError);

    /**
     * 租约过期回收——重试耗尽：PROCESSING → DEAD，保留现场（owner/lease_deadline 不清，last_error 记原因）。
     * 守卫同 {@link #markReclaimedRetry}。
     */
    int markReclaimedDead(@Param("id") Long id,
                          @Param("owner") String owner,
                          @Param("lastError") String lastError);
}
