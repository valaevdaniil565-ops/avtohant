-- 1. Активные Telegram-источники, которые бот сейчас использует
SELECT
  telegram_id,
  title,
  username,
  source_kind,
  is_active,
  is_strategic,
  ttl_months,
  last_message_id,
  added_at,
  updated_at
FROM channels
WHERE is_active = TRUE
ORDER BY added_at ASC, telegram_id ASC;

-- 2. Все Telegram-источники, включая неактивные
SELECT
  telegram_id,
  title,
  username,
  source_kind,
  is_active,
  is_strategic,
  ttl_months,
  last_message_id,
  added_at,
  updated_at
FROM channels
ORDER BY is_active DESC, added_at ASC, telegram_id ASC;

-- 3. Только каналы/вакансионные источники
SELECT
  telegram_id,
  title,
  username,
  source_kind,
  is_active,
  last_message_id,
  added_at,
  updated_at
FROM channels
WHERE is_active = TRUE
  AND COALESCE(source_kind, 'chat') IN ('channel', 'vacancy')
ORDER BY added_at ASC, telegram_id ASC;

-- 4. Сводка по источникам с количеством уже загруженных сообщений
SELECT
  ch.telegram_id,
  ch.title,
  ch.username,
  ch.source_kind,
  ch.is_active,
  COUNT(src.id) AS messages_loaded,
  MAX(src.created_at) AS last_source_at
FROM channels ch
LEFT JOIN sources src
  ON src.channel_id = ch.telegram_id
GROUP BY
  ch.telegram_id,
  ch.title,
  ch.username,
  ch.source_kind,
  ch.is_active
ORDER BY messages_loaded DESC, ch.title ASC;

-- 5. Выгрузка активных источников в CSV на ноут
\copy (
  SELECT
    telegram_id,
    title,
    username,
    source_kind,
    is_active,
    is_strategic,
    ttl_months,
    last_message_id,
    added_at,
    updated_at
  FROM channels
  WHERE is_active = TRUE
  ORDER BY added_at ASC, telegram_id ASC
) TO 'C:/5-elm/channels_export.csv' CSV HEADER;

-- 6. Выгрузка сводки по источникам в CSV на ноут
\copy (
  SELECT
    ch.telegram_id,
    ch.title,
    ch.username,
    ch.source_kind,
    ch.is_active,
    COUNT(src.id) AS messages_loaded,
    MAX(src.created_at) AS last_source_at
  FROM channels ch
  LEFT JOIN sources src
    ON src.channel_id = ch.telegram_id
  GROUP BY
    ch.telegram_id,
    ch.title,
    ch.username,
    ch.source_kind,
    ch.is_active
  ORDER BY messages_loaded DESC, ch.title ASC
) TO 'C:/5-elm/channels_usage_export.csv' CSV HEADER;
