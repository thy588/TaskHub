package com.thy588.taskhub.handler;

import com.thy588.taskhub.domain.Task;

/**
 * 任务处理器契约（第 2 周模块 3a）。
 *
 * <p>一个 taskType 对应一个处理器实现。处理器只负责业务动作本身；
 * 状态流转（claim / 守卫提交 / 重试 / 死信）全部由 Worker 循环负责——
 * 处理器不需要知道任务系统的存在。
 *
 * <p>可靠性边界（重要）：在"至少一次投递"下，处理器可能被执行多次。
 * 业务动作本身的幂等由处理器的实现者保证（例如发送接口按订单号去重）。
 * 任务系统只保证"状态与结果记录恰好一次"。
 */
public interface TaskHandler {

    /** 本处理器负责的任务类型，与 task 表的 task_type 字段对应 */
    String getType();

    /**
     * 执行业务动作。
     *
     * @param task 任务全量数据（从 MySQL 读取的最新状态，payload 不会陈旧）
     * @return 执行结果描述（由 Worker 写入 task.result）
     */
    String execute(Task task);
}
