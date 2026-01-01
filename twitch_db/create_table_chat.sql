USE twitch_chat;

-- =========================
-- 1) 静态回放主表：聊天消息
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
-- 2) 元数据表：每个 (hash, segment) 一条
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

-- 3 毒性表
CREATE TABLE IF NOT EXISTS toxic_text_static (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,

  -- 原始文本：导入时需要把 CSV 单元格里的换行符删除/替换为空格（你说“删除这些回车”）
  text LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL,

  -- 标签：0~1 的小数（建议用 DECIMAL 避免浮点误差）
  y DECIMAL(6,5) NOT NULL,

  -- 可选：用于后续回放/对齐/去重（不强制）
  source_file VARCHAR(255) NULL,
  source_row  INT UNSIGNED NULL,

  PRIMARY KEY (id),

  -- 可选：如果你可能会按 y 范围筛选（比如 y>0.8）
  INDEX idx_y (y),

  -- 基本数据约束（MySQL 8.0+ 才会真正强制）
  CONSTRAINT chk_y_range CHECK (y >= 0 AND y <= 1)
) ENGINE=InnoDB;
