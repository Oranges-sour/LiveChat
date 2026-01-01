USE twitch_dashboard;

-- 如果你已有 dashboard 用户可跳过；如果没有，可以创建并授权（开发环境常用）
CREATE USER IF NOT EXISTS 'dashboard'@'%' IDENTIFIED BY 'dashboard';

GRANT ALL PRIVILEGES ON twitch_dashboard.* TO 'dashboard'@'%';

FLUSH PRIVILEGES;
