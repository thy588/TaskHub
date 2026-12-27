-- TaskHub 任务表（第 1 周定稿）
-- 设计依据：docs/01-task-model-and-state-machine.md
-- 可靠性要点：
--   uk_idempotency  唯一索引，重复提交的最后兜底
--   idx_dispatch    服务领取查询 WHERE status='WAITING' AND next_execute_time<=NOW()

CREATE TABLE IF NOT EXISTS task (
    id                BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    idempotency_key   VARCHAR(64)     NOT NULL COMMENT '幂等键，重复提交直接拒绝',
    task_type         VARCHAR(64)     NOT NULL COMMENT '任务类型，路由到对应处理器',
    payload           TEXT            NOT NULL COMMENT '任务内容（JSON）',
    status            VARCHAR(16)     NOT NULL COMMENT 'WAITING/PROCESSING/SUCCEEDED/DEAD',
    owner             VARCHAR(64)          NULL COMMENT '当前持有者（worker 标识）',
    lease_deadline    DATETIME             NULL COMMENT '租约截止时间',
    retry_count       INT           NOT NULL DEFAULT 0 COMMENT '已重试次数',
    max_retries       INT           NOT NULL DEFAULT 3 COMMENT '重试阈值',
    next_execute_time DATETIME          NULL COMMENT '下次可执行时间（退避）',
    last_error        VARCHAR(1024)      NULL COMMENT '最后错误信息（死信排查）',
    result            TEXT               NULL COMMENT '执行结果',
    created_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_idempotency (idempotency_key),
    KEY idx_dispatch (status, next_execute_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='异步任务表';
