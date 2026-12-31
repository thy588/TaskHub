-- TaskHub 任务表（第 1 周定稿，第 3 周扩展）
-- 设计依据：docs/01-task-model-and-state-machine.md、docs/04-week3-outbox-retry-deadletter.md
-- 可靠性要点：
--   uk_idempotency  唯一索引，重复提交的最后兜底
--   idx_dispatch    服务领取查询 WHERE status='WAITING' AND next_execute_time<=NOW()
--   dispatch_count / last_dispatch_at  第 3 周新增：scanner 投流退避与冷却（与执行侧 retry_count 分工）
--   idx_lease       第 4 周新增：租约监管者扫描 PROCESSING 且 lease_deadline < NOW()

CREATE TABLE IF NOT EXISTS task (
    id                BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    idempotency_key   VARCHAR(64)     NOT NULL COMMENT '幂等键，重复提交直接拒绝',
    task_type         VARCHAR(64)     NOT NULL COMMENT '任务类型，路由到对应处理器',
    payload           TEXT            NOT NULL COMMENT '任务内容（JSON）',
    status            VARCHAR(16)     NOT NULL COMMENT 'WAITING/PROCESSING/SUCCEEDED/DEAD',
    owner             VARCHAR(64)          NULL COMMENT '当前持有者（worker 标识）',
    lease_deadline    DATETIME             NULL COMMENT '租约截止时间',
    retry_count       INT           NOT NULL DEFAULT 0 COMMENT '已重试次数（执行侧）',
    max_retries       INT           NOT NULL DEFAULT 3 COMMENT '重试阈值，达到后进入 DEAD',
    next_execute_time DATETIME          NULL COMMENT '下次可执行时间（执行侧退避）',
    dispatch_count    INT           NOT NULL DEFAULT 0 COMMENT '投流次数（scanner 侧退避计数）',
    last_dispatch_at  DATETIME          NULL COMMENT '上次投流时间（scanner 冷却）',
    last_error        VARCHAR(1024)      NULL COMMENT '最后错误信息（死信排查）',
    result            TEXT               NULL COMMENT '执行结果',
    created_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_idempotency (idempotency_key),
    KEY idx_dispatch (status, next_execute_time),
    KEY idx_lease (status, lease_deadline)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='异步任务表';

-- Outbox 事件表（第 3 周新增）
-- 设计依据：docs/04-week3-outbox-retry-deadletter.md 第 4.1 节
-- 可靠性要点：
--   事件行与任务行在同一个本地事务里落库 —— "该被分发"的意图永不丢失
--   status 三态机 PENDING/SENDING/SENT：SENDING 表示"已抢到、结局未知"，让崩溃可见
--   payload 自包含：relay 转发时零额外查询（快照语义）
--   idx_outbox_scan 覆盖 relay 的扫描查询 WHERE status='PENDING' ORDER BY created_at
--   第 4 周新增 owner / claimed_at：relay 多实例化——owner 区分"谁抢到的"，
--   claimed_at 是 SENDING 的租约起点，超时未确认的 SENDING 可被其他 relay 实例接管

CREATE TABLE IF NOT EXISTS outbox_event (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    task_id     BIGINT UNSIGNED NOT NULL COMMENT '关联任务（排查用，转发逻辑不依赖它）',
    status      VARCHAR(16)     NOT NULL COMMENT 'PENDING/SENDING/SENT',
    payload     TEXT            NOT NULL COMMENT '转发所需全部内容（提交时刻快照，如 {"taskId":23}）',
    owner       VARCHAR(64)         NULL COMMENT '当前持有该事件的 relay 实例标识（第 4 周）',
    claimed_at  DATETIME            NULL COMMENT '抢占时刻：SENDING 租约起点（第 4 周）',
    created_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    last_error  VARCHAR(1024)      NULL COMMENT '转发失败原因',
    PRIMARY KEY (id),
    KEY idx_outbox_scan (status, created_at),
    KEY idx_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Outbox 事件表：提交与分发的原子桥梁';
