-- =========================
-- 1) 创建数据库
-- =========================
CREATE DATABASE IF NOT EXISTS twitch_chat
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE twitch_chat;

-- =========================
-- 2) 静态回放主表：聊天消息
--    关键：主键顺序 = 回放顺序
-- =========================
CREATE TABLE IF NOT EXISTS chat_message_static (
  stream_hash CHAR(64) CHARACTER SET ascii NOT NULL,
  segment_no  TINYINT UNSIGNED NOT NULL,
  offset_ms   BIGINT UNSIGNED NOT NULL,     -- Time * 1000
  msg_seq     INT UNSIGNED NOT NULL,        -- 同一 offset_ms 下的稳定顺序（导入时用行号即可）
  user_hash   CHAR(64) CHARACTER SET ascii NOT NULL,
  message     TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL,

  -- 回放最优：聚簇按 (hash, segment, time, seq) 排列
  PRIMARY KEY (stream_hash, segment_no, offset_ms, msg_seq),

  -- 可选：如果你会做“按用户抽样/统计/回放某用户”，打开这个索引会更快
  INDEX idx_user (user_hash),

  -- 可选：知道你数据就是 0-9 的话可以留着（MySQL 8.0+ 才真正强制）
  CONSTRAINT chk_segment_no CHECK (segment_no BETWEEN 0 AND 9)
) ENGINE=InnoDB;

-- =========================
-- 3) 元数据表：每个 (hash, segment) 一条
-- =========================
CREATE TABLE IF NOT EXISTS segment_meta_static (
  stream_hash CHAR(64) CHARACTER SET ascii NOT NULL,
  segment_no  TINYINT UNSIGNED NOT NULL,

  -- 常用字段（按你给的示例拆出来）
  stream_start_date_utc DATETIME NULL,
  stream_language       VARCHAR(16) NULL,
  stream_game_id        VARCHAR(32) NULL,
  stream_type           VARCHAR(16) NULL,
  stream_viewer_count   INT NULL,

  user_view_count       INT NULL,
  user_broadcaster_type VARCHAR(32) NULL,

  -- 原始 JSON 保留，便于未来补字段
  meta_json JSON NOT NULL,

  PRIMARY KEY (stream_hash, segment_no),

  -- 可选：如果你会按这些字段筛选“回放哪些段”，可保留；否则可以删掉省空间
  INDEX idx_start_date (stream_start_date_utc),
  INDEX idx_game_id (stream_game_id),
  INDEX idx_language (stream_language),

  CONSTRAINT chk_segment_no_meta CHECK (segment_no BETWEEN 0 AND 9)
) ENGINE=InnoDB;
