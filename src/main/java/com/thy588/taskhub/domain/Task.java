package com.thy588.taskhub.domain;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 任务实体，字段与 task 表一一对应。
 *
 * <p>每个字段服务的可靠性目标（不丢 / 去重 / 可恢复 / 可排查）
 * 见 docs/01-task-model-and-state-machine.md 的字段映射表。
 */
@Data
public class Task {

    /** 主键 */
    private Long id;

    /** 幂等键：重复提交时用于识别，唯一索引兜底 */
    private String idempotencyKey;

    /** 任务类型：决定任务由哪个处理器执行 */
    private String taskType;

    /** 任务内容（JSON 字符串） */
    private String payload;

    /** 当前状态（见 TaskStatus） */
    private TaskStatus status;

    /** 当前持有者（worker 标识），构成租约的一部分 */
    private String owner;

    /** 租约截止时间，超时后任务可被监管者回收 */
    private LocalDateTime leaseDeadline;

    /** 已重试次数 */
    private Integer retryCount;

    /** 重试阈值，达到后进入 DEAD */
    private Integer maxRetries;

    /** 下次可执行时间（执行侧退避调度靠它） */
    private LocalDateTime nextExecuteTime;

    /** 投流次数：scanner 每次重投 +1，驱动投流侧退避（第 3 周） */
    private Integer dispatchCount;

    /** 上次投流时间：scanner 的冷却闸（第 3 周） */
    private LocalDateTime lastDispatchAt;

    /** 最后一次错误信息（死信排查用） */
    private String lastError;

    /** 执行结果 */
    private String result;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
