package com.thy588.taskhub.controller.dto;

/**
 * 任务提交请求体。
 *
 * <p>idempotencyKey 由调用方提供（例如订单号），是幂等提交的依据：
 * 同一个幂等键无论提交多少次，系统只保留一个任务。
 * taskType 决定任务由哪个处理器执行（第 2 周起接入）。
 * payload 是任务内容（JSON 字符串）。
 */
public record SubmitTaskRequest(String idempotencyKey, String taskType, String payload) {
}
