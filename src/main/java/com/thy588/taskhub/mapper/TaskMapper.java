package com.thy588.taskhub.mapper;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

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
}
