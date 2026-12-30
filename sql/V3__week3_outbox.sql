-- 第 3 周 M1 迁移脚本：对**已存在**的 taskhub 库执行一次
-- 新库无需执行（schema.sql 的 CREATE TABLE 已含新列）
-- 用法：mysql -uroot -p taskhub < sql/V3__week3_outbox.sql
-- 说明：MySQL 不支持 ADD COLUMN IF NOT EXISTS，重复执行会报 1060 Duplicate column name，
--       属预期；执行前可用下面的检查语句确认是否已迁移。

-- 迁移前检查（应返回 0 行）：
-- SELECT COLUMN_NAME FROM information_schema.COLUMNS
--  WHERE TABLE_SCHEMA='taskhub' AND TABLE_NAME='task'
--    AND COLUMN_NAME IN ('dispatch_count','last_dispatch_at');

ALTER TABLE task
    ADD COLUMN dispatch_count   INT      NOT NULL DEFAULT 0 COMMENT '投流次数（scanner 侧退避计数）' AFTER next_execute_time,
    ADD COLUMN last_dispatch_at DATETIME          NULL COMMENT '上次投流时间（scanner 冷却）' AFTER dispatch_count;

-- outbox_event 表由 schema.sql 的 CREATE TABLE IF NOT EXISTS 负责，可重复执行
