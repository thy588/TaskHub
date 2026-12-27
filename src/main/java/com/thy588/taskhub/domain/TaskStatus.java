package com.thy588.taskhub.domain;

/**
 * 任务状态机的四种状态。
 *
 * <p>任意时刻任务只处于其中一种状态。状态之间的转换只能通过 Mapper 中
 * "带旧状态守卫的条件 UPDATE"完成，非法转换在 SQL 层直接被拒绝
 * （影响行数为 0），这就是状态机受控流转的地基。
 */
public enum TaskStatus {

    /** 等待领取：可领取条件为 next_execute_time <= 当前时间 */
    WAITING,

    /** 执行中：已被某个 worker 领取，租约（owner + lease_deadline）生效 */
    PROCESSING,

    /** 终态：执行成功，结果已落库 */
    SUCCEEDED,

    /** 终态：重试耗尽，保留最后错误信息供排查（死信雏形） */
    DEAD
}
