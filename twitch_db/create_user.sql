-- 进入你要操作的库
USE twitch_chat;

-- 1) 导入专用用户：仅用于一次性导入（INSERT + SELECT）
CREATE USER IF NOT EXISTS 'twitch_ingest'@'localhost'
IDENTIFIED BY '123456!';

GRANT SELECT, INSERT,UPDATE ON twitch_chat.chat_message_static TO 'twitch_ingest'@'localhost';
GRANT SELECT, INSERT,UPDATE ON twitch_chat.segment_meta_static TO 'twitch_ingest'@'localhost';

FLUSH PRIVILEGES;

-- 2) 只读用户：后续模拟实时回放时只用这个（SELECT）
CREATE USER IF NOT EXISTS 'twitch_reader'@'localhost'
IDENTIFIED BY '123456!';

GRANT SELECT ON twitch_chat.* TO 'twitch_reader'@'localhost';

FLUSH PRIVILEGES;
