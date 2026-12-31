package com.thy588.taskhub.domain;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * Outbox 事件实体，字段与 outbox_event 表一一对应。
 *
 * <p>核心语义：事件行是"提交那一刻的分发意图"的固化快照，与任务行在同一个
 * 本地事务里落库。relay 转发时只读这一行即可 XADD，不查 task 表，payload里面存的就是taskId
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

    /** 当前持有该事件的 relay 实例标识（第 4 周多实例化：区分"谁抢到的"） */
    private String owner;

    /** 抢占时刻：SENDING 租约起点，超时未标 SENT 的事件可被其他 relay 实例接管（第 4 周） */
    private LocalDateTime claimedAt;

    /** 转发失败原因（可观测） */
    private String lastError;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
