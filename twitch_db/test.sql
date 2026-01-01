-- SELECT
--   CASE
--     WHEN CHAR_LENGTH(text) > 20 THEN CONCAT(LEFT(text, 20), '...')
--     ELSE text
--   END AS col_short,y
-- FROM toxic_text_static
-- WHERE y > 0.1
-- LIMIT 10;

-- SELECT COUNT(*) AS count
-- FROM toxic_text_static
-- GROUP BY y < 0.1;

SELECT *
FROM chat_message_static
WHERE message LIKE '%lol%'
LIMIT 10;