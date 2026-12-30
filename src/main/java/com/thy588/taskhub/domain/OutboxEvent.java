package com.thy588.taskhub.domain;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * Outbox 事件实体，字段与 outbox_event 表一一对应。
 *
 * <p>核心语义：事件行是"提交那一刻的分发意图"的固化快照，与任务行在同一个
 * 本地事务里落库。relay 转发时只读这一行即可 XADD，不查 task 表
 * （自包含原则，见 docs/04 第 4.1 节）。
 */
@Data
public class OutboxEvent {

    /** 主键 */
    private Long id;

    /** 关联任务（运维排查用；转发逻辑不依赖它） */
    private Long taskId;

    /** 事件状态（见 OutboxEventStatus） */
    private OutboxEventStatus status;

    /** 转发所需的全部内容，即流消息体，如 {"taskId":23} */
    private String payload;

    /** 转发失败原因（可观测） */
    private String lastError;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
