-- 第 4 周迁移脚本：对**已存在**的 taskhub 库执行一次
-- 新库无需执行（schema.sql 的 CREATE TABLE 已含新列与索引）
-- 用法：mysql -uroot -p taskhub < sql/V4__week4_lease_and_relay_owner.sql
-- 说明：MySQL 不支持 ADD COLUMN IF NOT EXISTS，重复执行会报 1060 Duplicate column name，
--       属预期；执行前可用下面的检查语句确认是否已迁移。

-- 迁移前检查（应返回 0 行）：
-- SELECT COLUMN_NAME FROM information_schema.COLUMNS
--  WHERE TABLE_SCHEMA='taskhub' AND TABLE_NAME='outbox_event'
--    AND COLUMN_NAME IN ('owner','claimed_at');

-- 1) relay 多实例化：owner 区分持有者，claimed_at 是 SENDING 租约起点
--    历史 SENDING 行的 owner/claimed_at 为 NULL —— 会被 resetStaleSending 的 IS NULL 分支视为过期并重新转发
ALTER TABLE outbox_event
    ADD COLUMN owner      VARCHAR(64) NULL COMMENT '当前持有该事件的 relay 实例标识（第 4 周）' AFTER payload,
    ADD COLUMN claimed_at DATETIME    NULL COMMENT '抢占时刻：SENDING 租约起点（第 4 周）' AFTER owner;

-- 2) 租约监管者扫描：WHERE status='PROCESSING' AND lease_deadline < NOW()
--    MySQL 不支持 ADD INDEX IF NOT EXISTS；重复执行会报 1061 Duplicate key name，属预期
ALTER TABLE task
    ADD KEY idx_lease (status, lease_deadline);
