# 数据迁移记录：本地 MySQL 8.0 → 虚拟机 MySQL 5.7

> 日期：2027-01-01
> 目标：把 TaskHub 项目数据（`taskhub` 库）从本机 MySQL 全量迁移到虚拟机 `192.168.47.132` 的 MySQL，并把应用数据源默认切到虚拟机。
> 结果：**全量数据（2 表 / 378 + 379 行）迁移完成，逐行内容哈希与 CHECKSUM 完全一致**；66/66 测试在「虚拟机 MySQL 5.7.44 + 虚拟机 Redis」组合下通过；应用默认连接切换成功并用冒烟任务验证。本地旧库未改动。

---

## 1. 迁移前勘察（两边差异）

| 项 | 本地（源） | 虚拟机（目标） | 处理 |
|---|---|---|---|
| 版本 | MySQL 8.0.42 | **MySQL 5.7.44** | 需处理 8.0 特性兼容 |
| 时区 | SYSTEM = 中国标准时间（UTC+8） | **SYSTEM = UTC** | 迁移后服务端 `SET GLOBAL time_zone='+08:00'` + 应用连接固定会话时区（见 §3） |
| 服务端默认字符集 | — | latin1 / latin1_swedish_ci | 建库显式 `utf8mb4`，导入会话 `--default-character-set=utf8mb4` |
| `taskhub` 库 | 存在（2 表） | 不存在（已有库均为无关遗留数据，未触碰） | 新建 `taskhub` 库 |
| 账号 | root | root@`%`（mysql_native_password） | 直接使用，凭据不入仓库 |
| max_allowed_packet | — | 4 MB | dump 仅 146 KB，无需调整 |
| 数据范围 | `task` 378 行（372 SUCCEEDED / 5 DEAD / 1 WAITING，max id 648，AUTO_INCREMENT=649）；`outbox_event` 379 行（全 SENT，max id 523，AUTO_INCREMENT=524） | — | 全量结构与数据 |

## 2. 兼容处理与执行步骤

1. **导出本地全量**（mysqldump 8.0.42）：
   `mysqldump --single-transaction --set-gtid-purged=OFF --skip-tz-utc --default-character-set=utf8mb4 --result-file=target/taskhub-full-dump.sql taskhub`
   - 产物：`target/taskhub-full-dump.sql`（146 KB，git 忽略，保留作备份/中间产物，可随时删除）。
2. **8.0 → 5.7 语法兼容转换**：dump 中唯一 8.0 专有语法是表排序规则 `utf8mb4_0900_ai_ci`（5.7 不存在）→ 替换为 5.7 支持的 `utf8mb4_general_ci`：
   `sed 's/utf8mb4_0900_ai_ci/utf8mb4_general_ci/g'` → `target/taskhub-full-dump-57.sql`（替换后无残留 0900 引用；其余 `/*!50503 …*/` 等版本化注释 5.7 可执行）。
   - 说明：仅排序规则差异（大小写不敏感排序细微差别）；`uk_idempotency` 为唯一键语义不受影响；表结构、索引（`uk_idempotency` / `idx_dispatch` / `idx_lease`）、`AUTO_INCREMENT`、注释与数据原样保留。
3. **虚拟机建库**：
   `CREATE DATABASE taskhub CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;`
4. **导入**：
   `mysql -h192.168.47.132 --default-character-set=utf8mb4 taskhub < target/taskhub-full-dump-57.sql`（退出码 0）。
5. **时区**：
   - 执行 `SET GLOBAL time_zone='+08:00'`；新连接会话 `@@session.time_zone=+08:00`，`NOW()` 与本地同一时刻（实测两边 `NOW()` 均为 `15:31:21`）。
   - 注意：MySQL 5.7 **不支持 `SET PERSIST`**，GLOBAL 设置在 MySQL 服务重启后会回到 SYSTEM(UTC)。因此应用侧在 Hikari 连接上固定会话时区（见 §3），保证重启后应用仍正确；建议后续在虚拟机 MySQL 的 `my.cnf` / 容器启动参数加 `default-time-zone='+08:00'` 做服务端持久化（当前无 VM 系统登录凭据，未改配置文件）。

## 3. 应用配置切换

`src/main/resources/application.yml`：

- 数据源 URL 改为 `jdbc:mysql://${MYSQL_HOST:192.168.47.132}:${MYSQL_PORT:3306}/taskhub?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=UTF-8`
  - **默认连接虚拟机 MySQL**；需要回连本地旧库时设 `MYSQL_HOST=127.0.0.1`。
  - 追加 `characterEncoding=UTF-8`（5.7 连接明确 UTF-8）。
- Hikari 增加：`connection-init-sql: SET time_zone = '+08:00'` —— 每条连接建立时固定会话时区，租约到期/退避/冷却依赖的数据库 `NOW()` 始终为东八区，不受 VM MySQL 默认时区或重启影响。
- `README.md` 运行说明同步更新（MYSQL_HOST 默认虚拟机、迁移文档链接）。

## 4. 迁移校验

| 校验项 | 本地（迁移前） | 虚拟机（迁移后） | 结果 |
|---|---|---|---|
| `task` 行数 / 状态分布 | 378（372/5/1） | 378（372/5/1） | ✅ 一致 |
| `outbox_event` 行数 / 状态 | 379（全 SENT） | 379（全 SENT） | ✅ 一致 |
| `task` 全字段逐行 MD5（含中文/HEX，按 id 排序） | `92af413c92cead66bf5c8d4417f4dc3c` | 同左 | ✅ 一致 |
| `outbox_event` 全字段逐行 MD5 | `408977c54dd6d9bdff8f505de0ac8d8b` | 同左 | ✅ 一致 |
| `CHECKSUM TABLE task` | `3249589984` | `3249589984` | ✅ 一致 |
| `CHECKSUM TABLE outbox_event` | `3293725829` | `3293725829` | ✅ 一致 |
| AUTO_INCREMENT | task=649 / outbox=524 | task=649 / outbox=524 | ✅ 一致 |

**应用验证**：
- 全量测试在「虚拟机 MySQL 5.7.44 + 虚拟机 Redis 6.2.14」下运行：**66/66 通过**（测试事务回滚，跑完数据仍 378/379 行）。
- 启动应用（只设 `MYSQL_PASSWORD` 与 `REDIS_HOST=192.168.47.132`，不设 `MYSQL_HOST` 走默认）→ 提交冒烟任务 `uk-migration-smoke-001` → 返回 id=677；虚拟机库中为 SUCCEEDED、对应事件 SENT；本地库无此记录（确认写入的是虚拟机库）。
- 冒烟结束后清理了该测试任务/事件，并恢复两张表 AUTO_INCREMENT 为 649/524；最终两库 MD5 与 CHECKSUM 再次核对一致（虚拟机库回到与本地完全同构同内容的快照）。
  - 备注：Redis 流 `taskhub:stream` 中保留了这条冒烟任务的消息（已 ack，taskId=677 已删除）；后续重放时 Worker 会按"幽灵消息"ack+跳过，无害。

## 5. 回滚与注意事项

- **回滚**：把 `MYSQL_HOST` 设为 `127.0.0.1` 即可回连本地旧库（本地库未做任何修改）；或直接丢弃虚拟机 `taskhub` 库。
- 迁移 dump 在 `target/taskhub-full-dump.sql` 与 `target/taskhub-full-dump-57.sql`（未提交仓库）；需要重新迁移可直接复用。
- 两库字符集排序规则不同（本地 `utf8mb4_0900_ai_ci` vs 虚拟机 `utf8mb4_general_ci`），因业务键为 ASCII/latin，行为无实质影响；如未来做中文排序查询需注意。
- MySQL 5.7.44 为 5.7 末版（已结束官方维护）；后续如升级到 8.0 可改回 `utf8mb4_0900_ai_ci` / 8.0 特性（如恢复 `SET PERSIST`）。
- 凭据只通过环境变量/命令参数使用，未写入仓库或文档。

## 6. 二次复检（2027-01-01，逐行逐列全量比对，只读复核）

> 说明：§4 中基于 `GROUP_CONCAT` 的 MD5 校验受会话 `group_concat_max_len=1024` 默认值截断，只能证明前缀一致。本次复检改用不依赖截断的逐行逐列导出比对，结果如下（复核过程只读，未改动任何数据）。

**① 迁移范围确认**
- 本地 MySQL 还有多个其他库（`cardeal`、`damai_*`、`employees`、`test` 等），均非 TaskHub 项目数据；在本地所有库中检索 `task` / `outbox_event` / `taskhub%` 表名及 `idempotency_key` / `dispatch_count` / `claimed_at` 列名，**仅命中 `taskhub` 库的两张表**，无遗漏在其他库的项目表。
- Redis 数据本来就在虚拟机（192.168.47.132），本地无 Redis 数据需要迁移。

**② 行级全字段比对**（对每个表按主键导出全部列，字符串列用 HEX、时间列格式化为秒、NULL 显式标记，逐行逐列字符串精确比较）

| 表 | 本地行数 / 去重主键 | 虚拟机行数 / 去重主键 | 虚拟机缺失 | 虚拟机多余 | 字段差异 |
|---|---|---|---|---|---|
| `task` | 378 / 378 | 378 / 378 | **0** | **0** | **0**（16 列） |
| `outbox_event` | 379 / 379 | 379 / 379 | **0** | **0** | **0**（9 列） |

**③ 结构比对**（忽略版本显示宽度 `int(11)` 与排序规则名差异）
- `task`：列 16/16 一致（名称、类型、可空、默认值、EXTRA、字符集/排序规则映射后、注释 HEX）；索引 6/6 一致（主键、`uk_idempotency`、`idx_dispatch`、`idx_lease`）。
- `outbox_event`：列 9/9 一致；索引 4/4 一致。
- 表选项：引擎 InnoDB、行格式 Dynamic、AUTO_INCREMENT（task=649 / outbox_event=524）、表注释 HEX 均一致；无视图、无存储过程、无触发器、无事件（两边均为 0）。

**结论：无遗漏数据、无多余数据、结构一致。**
