USE twitch_chat;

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
