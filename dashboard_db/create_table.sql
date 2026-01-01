USE twitch_dashboard;

CREATE TABLE IF NOT EXISTS room_msg_cnt_10m (
  window_start DATETIME NOT NULL,
  window_end   DATETIME NOT NULL,
  room_id      VARCHAR(64) NOT NULL,
  msg_cnt_10m  INT NOT NULL,

  PRIMARY KEY (window_start, room_id),
  KEY idx_room_time (room_id, window_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
