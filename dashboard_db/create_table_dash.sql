USE twitch_dashboard;

-- 测试元数据（由容器在开始时写入一行）
CREATE TABLE IF NOT EXISTS dashboard_meta (
  id              TINYINT UNSIGNED NOT NULL PRIMARY KEY,
  real_start_time DATETIME NOT NULL,
  speedup         DOUBLE NOT NULL,
  updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 消息计数
CREATE TABLE IF NOT EXISTS room_msg_cnt_10m (
  window_start DATETIME NOT NULL,
  window_end   DATETIME NOT NULL,
  room_id      VARCHAR(64) NOT NULL,
  msg_cnt_10m  INT NOT NULL,

  PRIMARY KEY (window_start, room_id),
  KEY idx_room_time (room_id, window_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 每十分钟的毒性文本
CREATE TABLE IF NOT EXISTS room_toxic_10m (
  window_start DATETIME NOT NULL,
  window_end   DATETIME NOT NULL,
  room_id      VARCHAR(64) NOT NULL,

  msg_cnt_10m      INT NOT NULL,
  toxic_cnt_10m    INT NOT NULL,
  toxic_ratio_10m  DOUBLE NOT NULL,
  toxicity_avg_10m DOUBLE NOT NULL,

  PRIMARY KEY (window_start, room_id),
  KEY idx_room_time (room_id, window_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 毒性文本 topN
CREATE TABLE IF NOT EXISTS room_toxic_topn_10m (
  window_start   DATETIME NOT NULL,
  window_end     DATETIME NOT NULL,
  room_id        VARCHAR(64) NOT NULL,

  rank_in_window TINYINT UNSIGNED NOT NULL,   -- 1..N
  event_time     DATETIME NOT NULL,           -- 弹幕原始时间
  user_id        VARCHAR(64) NULL,            -- 可空
  msg_id         BIGINT NULL,                 -- 如果你有弹幕主键/自增id就填，没有就留空
  toxicity_score DOUBLE NOT NULL,
  text           TEXT NOT NULL,

  PRIMARY KEY (window_start, room_id, rank_in_window),
  KEY idx_room_time (room_id, window_start),
  KEY idx_time_score (window_start, toxicity_score)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
