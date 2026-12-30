package com.thy588.taskhub.domain;

/**
 * Outbox 事件的三种状态（见 docs/04 第 4.1 节）。
 *
 * <p>为什么不是布尔"是否已转发"：布尔表达不了第三种真相——
 * "我发了，但不知道发没发成功"（relay 崩溃在 XADD 之后、标 SENT 之前）。
 */
public enum OutboxEventStatus {

    /** 待转发：新事件出生状态 */
    PENDING,

    /** 转发中：已被某个 relay 抢到，结局未知（崩溃可见性） */
    SENDING,

    /** 已确认转发成功 */
    SENT
}
