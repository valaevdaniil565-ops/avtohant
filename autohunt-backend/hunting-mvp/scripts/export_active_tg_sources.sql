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
