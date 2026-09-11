from __future__ import annotations

import json
import re
<<<<<<< HEAD
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from sqlalchemy import text

from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
from app.services.match_catalog import detect_primary_catalog_profile

MATCH_THRESHOLD = 0.55
VACANCY_MAX_AGE_DAYS = 14

_MOJIBAKE_RE = re.compile(r"[ÐÑ]|Р[А-яA-Za-zЁё]|С[А-яA-Za-zЁё]|вЂ|Ѓ|�")
=======
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import bindparam, text

from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
from app.services.app_settings import PARTNER_RATE_MARGIN_PERCENT_KEY, get_effective_setting
from app.services.grade_catalog import GRADE_LEVELS, normalize_grade_key
from app.services.match_catalog import detect_primary_catalog_profile
from app.services.role_catalog import UNMAPPED_SPECIALIST_ROLE_LABEL, apply_dictionary_role, get_default_role_dictionary
from app.services.specialist_quality import looks_like_garbage_person_name
from app.services.text_safety import repair_mojibake_text
from app.services.vacancy_lifecycle import VACANCY_TTL_CALENDAR_DAYS

MIN_MATCH_SCORE = 0.70
MATCH_THRESHOLD = MIN_MATCH_SCORE
OWN_BENCH_MATCH_THRESHOLD = MIN_MATCH_SCORE

_VACANCY_NOISE_SQL_MARKERS = (
    "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b",
    "\u043a\u043b\u044e\u0447\u0435\u0432\u044b\u043c \u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0430\u043c",
    "\u043d\u0435 \u0441\u043c\u043e\u0442\u0440\u0438\u043c \u043f\u0435\u0440\u0435\u043a\u0443\u043f",
    "\u0441 \u043a\u0435\u043c \u0432\u044b \u043d\u0435 \u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442",
    "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e",
    "\u0437\u0430\u0431\u044b\u043b \u0441\u043f\u0440\u043e\u0441\u0438\u0442\u044c",
    "\u0438\u043b\u0438 \u0442\u0430\u043a \u043b\u0443\u0447\u0448\u0435",
    "\u0430 \u0432\u044b \u0432\u043e\u043e\u0431\u0449\u0435 \u0437\u0430\u043c\u0435\u0442\u0438\u043b\u0438",
    "\u0438\u0442\u043e\u0433\u043e\u0432\u043e\u0435 \u0441\u0430\u043c\u043c\u0435\u0440\u0438",
    "\u0441\u0430\u043c\u043c\u0435\u0440\u0438 \u0432\u0441\u0442\u0440\u0435\u0447\u0438",
    "\u0447\u0435\u043a-\u043b\u0438\u0441\u0442 \u043f\u0440\u0430\u0432\u043e\u043a",
    "\u0441\u043b\u0435\u0434\u0443\u044e\u0449\u0430\u044f \u0432\u0441\u0442\u0440\u0435\u0447\u0430",
    "\u043a\u0430\u043a \u0431\u0443\u0434\u0435\u0442 \u0440\u0430\u0441\u0441\u0447\u0438\u0442\u044b\u0432\u0430\u0442\u044c\u0441\u044f",
    "\u0434\u0432\u0443\u0445\u0444\u0430\u0437\u043d\u044b\u0439 \u0430\u043b\u0433\u043e\u0440\u0438\u0442\u043c",
    "\u0441\u0446\u0435\u043d\u0430\u0440\u0438\u0435\u0432 \u0438\u0441\u043f\u043e\u043b\u044c\u0437\u043e\u0432\u0430\u043d\u0438\u044f",
    "\u0442\u043e\u043f \u0441\u043e\u0432\u043f\u0430\u0434\u0435\u043d\u0438\u0439",
)

_VACANCY_NOISE_SQL_ROLES = (
    "",
    "-",
    "/",
    "\\",
    "s",
    "unknown",
    "\u2014",
    "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438 \u0432 \u043f\u043e\u0441\u0442\u0435",
)


def _sql_string_literal(value: str) -> str:
    text_value = str(value)
    escaped = text_value.replace("'", "''")
    if "\\" in escaped:
        escaped = escaped.replace("\\", "\\\\")
        return f"E'{escaped}'"
    return f"'{escaped}'"


def _vacancy_noise_filter_sql(vacancy_alias: str = "v") -> str:
    haystack = (
        f"LOWER(CONCAT_WS(' ', "
        f"COALESCE({vacancy_alias}.role, ''), "
        f"COALESCE({vacancy_alias}.description, ''), "
        f"COALESCE({vacancy_alias}.original_text, '')"
        f"))"
    )
    role = f"LOWER(BTRIM(COALESCE({vacancy_alias}.role, '')))"
    conditions = " OR ".join(f"{haystack} LIKE {_sql_string_literal(f'%{marker}%')}" for marker in _VACANCY_NOISE_SQL_MARKERS)
    role_conditions = " OR ".join(f"{role} = {_sql_string_literal(value)}" for value in _VACANCY_NOISE_SQL_ROLES)
    all_conditions = " OR ".join(part for part in (conditions, role_conditions) if part)
    return f"NOT ({all_conditions})" if all_conditions else "TRUE"


def _vacancy_positive_signal_sql(vacancy_alias: str = "v") -> str:
    haystack = (
        f"LOWER(CONCAT_WS(' ', "
        f"COALESCE({vacancy_alias}.role, ''), "
        f"COALESCE({vacancy_alias}.description, ''), "
        f"COALESCE({vacancy_alias}.original_text, '')"
        f"))"
    )
    role = f"LOWER(BTRIM(COALESCE({vacancy_alias}.role, '')))"
    valid_role = (
        f"({role} <> '' AND {role} NOT IN ("
        + ", ".join(_sql_string_literal(value) for value in _VACANCY_NOISE_SQL_ROLES)
        + "))"
    )
    has_rate = f"(COALESCE({vacancy_alias}.rate_min, 0) > 0 OR COALESCE({vacancy_alias}.rate_max, 0) > 0)"
    has_grade = f"NULLIF(BTRIM(COALESCE({vacancy_alias}.grade, '')), '') IS NOT NULL"
    intent_pattern = (
        "vacanc|position|opening|hiring|looking[[:space:]]+for|we[[:space:]]+need|need|required|"
        "requirements?|responsibilities|budget|rate|salary|role|project|client|customer|deadline|"
        "\u0432\u0430\u043a\u0430\u043d\u0441|\u043f\u043e\u0437\u0438\u0446\u0438|\u0438\u0449\u0435\u043c|\u043d\u0443\u0436\u0435\u043d|\u043d\u0443\u0436\u043d\u0430|"
        "\u043d\u0443\u0436\u043d\u044b|\u0442\u0440\u0435\u0431\u0443\u0435\u0442\u0441\u044f|\u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d|\u043e\u0431\u044f\u0437\u0430\u043d|"
        "\u0437\u0430\u0434\u0430\u0447|\u0441\u0442\u0430\u0432\u043a|\u0431\u044e\u0434\u0436\u0435\u0442|\u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a|"
        "\u043f\u0440\u043e\u0435\u043a\u0442|\u0434\u0435\u0434\u043b\u0430\u0439\u043d|\u043f\u0440\u0438[\u0435\u0451]\u043c[[:space:]]+\u0437\u0430\u044f\u0432\u043e\u043a"
    )
    role_pattern = (
        "developer|engineer|architect|analyst|designer|manager|devops|qa|backend|frontend|fullstack|"
        "python|java|javascript|typescript|react|angular|vue|golang|php|sql|manual|automation|"
        "\u0440\u0430\u0437\u0440\u0430\u0431\u043e\u0442|\u0438\u043d\u0436\u0435\u043d\u0435\u0440|\u0430\u0440\u0445\u0438\u0442\u0435\u043a\u0442|"
        "\u0430\u043d\u0430\u043b\u0438\u0442|\u0434\u0438\u0437\u0430\u0439\u043d|\u043c\u0435\u043d\u0435\u0434\u0436|\u0442\u0435\u0441\u0442\u0438\u0440\u043e\u0432|"
        "\u0431\u044d\u043a|\u0444\u0440\u043e\u043d\u0442|\u0434\u0435\u0432\u043e\u043f\u0441"
    )
    structure_pattern = (
        "requirements?|responsibilities|stack|grade|rate|budget|salary|location|format|experience|"
        "\u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d|\u043e\u0431\u044f\u0437\u0430\u043d|\u0441\u0442\u0435\u043a|\u0433\u0440\u0435\u0439\u0434|"
        "\u0441\u0442\u0430\u0432\u043a|\u0431\u044e\u0434\u0436\u0435\u0442|\u043b\u043e\u043a\u0430\u0446|\u0444\u043e\u0440\u043c\u0430\u0442|\u043e\u043f\u044b\u0442|\u0443\u0440\u043e\u0432\u0435\u043d\u044c"
    )
    rate_pattern = "[0-9][0-9[:space:].,]{2,}[[:space:]]*(\u0440|\u0440\u0443\u0431|rub|k|\u043a)|rate|salary|budget|\u0441\u0442\u0430\u0432\u043a|\u0431\u044e\u0434\u0436\u0435\u0442"
    return f"""
          (
            (
              {haystack} ~* {_sql_string_literal(intent_pattern)}
              AND (
                {haystack} ~* {_sql_string_literal(role_pattern)}
                OR {role} ~* {_sql_string_literal(role_pattern)}
                OR {haystack} ~* {_sql_string_literal(structure_pattern)}
              )
            )
            OR (
              ({haystack} ~* {_sql_string_literal(role_pattern)} OR {role} ~* {_sql_string_literal(role_pattern)} OR {valid_role})
              AND ({haystack} ~* {_sql_string_literal(structure_pattern)} OR {has_grade})
              AND ({haystack} ~* {_sql_string_literal(rate_pattern)} OR {has_rate})
            )
          )
    """


def _safe_source_meta_timestamptz_sql(json_text_expr: str) -> str:
    return (
        f"CASE WHEN {json_text_expr} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' "
        f"THEN CAST({json_text_expr} AS timestamptz) ELSE NULL END"
    )


def _vacancy_channel_published_at_sql(vacancy_alias: str) -> str:
    """Publication time in the source channel, never DB insert/update/now."""
    meta_message_date = _safe_source_meta_timestamptz_sql("src.source_meta ->> 'message_date'")
    meta_published_at = _safe_source_meta_timestamptz_sql("src.source_meta ->> 'published_at'")
    channel_published_at = f"""
        (
          SELECT COALESCE(
            raw.message_date,
            {meta_message_date},
            {meta_published_at}
          )
          FROM sources src
          LEFT JOIN tg_messages_raw raw
            ON raw.message_url = src.message_url
            OR (
              raw.channel_id = src.channel_id
              AND (src.source_meta ->> 'raw_message_id') = CAST(raw.message_id AS text)
            )
          WHERE src.entity_type='vacancy'
            AND src.entity_id={vacancy_alias}.id
          ORDER BY
            COALESCE(
              raw.message_date,
              {meta_message_date},
              {meta_published_at}
            ) DESC NULLS LAST,
            src.created_at DESC
          LIMIT 1
        )
    """
    return f"""
      COALESCE(
        {channel_published_at},
        CASE
          WHEN EXISTS (
            SELECT 1
            FROM sources {vacancy_alias}_pub_funnel
            WHERE {vacancy_alias}_pub_funnel.entity_type='vacancy'
              AND {vacancy_alias}_pub_funnel.entity_id={vacancy_alias}.id
              AND {_funnel_vacancy_source_sql(vacancy_alias, vacancy_alias + "_pub_funnel")}
          )
          THEN {vacancy_alias}.created_at
          ELSE NULL
        END
      )
    """


def _own_bench_registry_has_cv_sql(registry_alias: str = "reg") -> str:
    payload = f"{registry_alias}.parsed_payload"
    return f"""
          (
            COALESCE({payload} ->> 'resume_url', '') ~* '^https?://'
            OR COALESCE({payload} ->> 'cv_url', '') ~* '^https?://'
            OR COALESCE({payload} ->> 'portfolio_url', '') ~* '^https?://'
            OR COALESCE(({payload} -> 'source_urls')::text, '') ~* 'https?://'
          )
    """


def _specialist_has_cv_sql(specialist_alias: str = "s") -> str:
    """Ссылка на резюме обязательна для любой карточки: таблицы, наш бенч, партнёры."""
    blob = (
        f"CONCAT_WS(E'\\n', "
        f"COALESCE({specialist_alias}.description, ''), "
        f"COALESCE({specialist_alias}.original_text, '')"
        f")"
    )
    return f"""
          (
            {blob} ~* '(резюме|ссылка на резюме|\\mcv\\M|портфолио|portfolio)\\s*:\\s*https?://'
            OR EXISTS (
              SELECT 1
              FROM own_specialists_registry cv_reg
              WHERE cv_reg.specialist_id = {specialist_alias}.id
                AND {_own_bench_registry_has_cv_sql("cv_reg")}
            )
            OR EXISTS (
              SELECT 1
              FROM sources cv_src
              WHERE cv_src.entity_type = 'specialist'
                AND cv_src.entity_id = {specialist_alias}.id
                AND (
                  COALESCE(cv_src.source_meta ->> 'resume_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta ->> 'cv_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta ->> 'portfolio_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta ->> 'resume', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta ->> 'cv', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'structured_fields' ->> 'resume_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'structured_fields' ->> 'cv_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'structured_fields' ->> 'portfolio_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'row_map' ->> 'resume_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'row_map' ->> 'cv_url', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'row_map' ->> 'resume', '') ~* '^https?://'
                  OR COALESCE(cv_src.source_meta -> 'row_map' ->> 'cv', '') ~* '^https?://'
                )
            )
          )
    """


def _own_bench_registry_available_sql(registry_alias: str = "reg") -> str:
    haystack = (
        f"CONCAT_WS(' ', "
        f"COALESCE({registry_alias}.raw_text, ''), "
        f"COALESCE({registry_alias}.parsed_payload::text, '')"
        f")"
    )
    unavailable_pattern = (
        "(\u043d\u0430[[:space:]]+\u043f\u0440\u043e\u0435\u043a\u0442\u0435|"
        "\u0437\u0430\u043d\u044f\u0442|"
        "\u043d\u0435[[:space:]]+\u043d\u0430[[:space:]]+\u0431\u0435\u043d\u0447\u0435|"
        "\u043d\u0435[[:space:]]+\u0438\u0449\u0435\u0442|"
        "\u043d\u0435\u0430\u043a\u0442\u0443\u0430\u043b|"
        "on[[:space:]]+project|unavailable|engaged|allocated|billable|inactive|hidden)"
    )
    return f"NOT ({haystack} ~* '{unavailable_pattern}')"


def _valid_own_bench_registry_condition_sql(specialist_alias: str = "s") -> str:
    return f"""
          EXISTS (
            SELECT 1
            FROM own_specialists_registry reg
            WHERE reg.specialist_id = {specialist_alias}.id
              AND reg.is_active = TRUE
              AND COALESCE(reg.parse_status, '') = 'ok'
              AND {_own_bench_registry_has_cv_sql("reg")}
              AND {_own_bench_registry_available_sql("reg")}
          )
          AND NOT EXISTS (
            SELECT 1
            FROM own_specialists_registry blocked_reg
            WHERE blocked_reg.specialist_id = {specialist_alias}.id
              AND blocked_reg.is_active = FALSE
              AND COALESCE(blocked_reg.last_error, '') = 'hidden_registry_row'
              AND NOT EXISTS (
                SELECT 1
                FROM own_specialists_registry live_reg
                WHERE live_reg.specialist_id = {specialist_alias}.id
                  AND live_reg.is_active = TRUE
                  AND COALESCE(live_reg.parse_status, '') = 'ok'
              )
          )
    """


def _own_bench_specialist_condition_sql(*, include_own_url: bool = True, specialist_alias: str = "s") -> str:
    return f"""
          (
            {_valid_own_bench_registry_condition_sql(specialist_alias)}
          )
    """


def _listed_specialist_filter_sql(specialist_alias: str = "s") -> str:
    return f"""
          COALESCE({specialist_alias}.status, 'active') <> 'hidden'
          AND NULLIF(BTRIM(COALESCE({specialist_alias}.role, '')), '') IS NOT NULL
          AND {_specialist_has_cv_sql(specialist_alias)}
    """


def _visible_specialist_filter_sql(specialist_alias: str = "s") -> str:
    valid_own_bench_condition = _valid_own_bench_registry_condition_sql(specialist_alias)
    role = f"LOWER(BTRIM(COALESCE({specialist_alias}.role, '')))"
    table_specialist = f"""
            (
              COALESCE({specialist_alias}.is_internal, FALSE)
              OR EXISTS (
                SELECT 1
                FROM own_specialists_registry own_visible_reg
                WHERE own_visible_reg.specialist_id = {specialist_alias}.id
              )
              OR EXISTS (
                SELECT 1
                FROM sources table_src
                WHERE table_src.entity_type='specialist'
                  AND table_src.entity_id = {specialist_alias}.id
                  AND (
                    COALESCE(table_src.source_meta ->> 'bench_origin', '') IN ('own', 'partner', 'talentix')
                    OR table_src.source_meta -> 'row_map' IS NOT NULL
                    OR table_src.source_meta -> 'structured_fields' IS NOT NULL
                    OR COALESCE(table_src.external_kind, '') IN ('google_sheet', 'own_registry', 'partner_sheet')
                  )
              )
            )
    """
    return f"""
          COALESCE({specialist_alias}.status, 'active') <> 'hidden'
          AND {_specialist_has_cv_sql(specialist_alias)}
          AND (
            NOT EXISTS (
              SELECT 1
              FROM own_specialists_registry any_own_reg
              WHERE any_own_reg.specialist_id = {specialist_alias}.id
            )
            OR ({valid_own_bench_condition})
          )
          AND (
            COALESCE(CAST(:own_url AS text), '') = ''
            OR NOT EXISTS (
              SELECT 1
              FROM sources hidden_own_src
              WHERE hidden_own_src.entity_type='specialist'
                AND hidden_own_src.entity_id = {specialist_alias}.id
                AND COALESCE(
                  hidden_own_src.external_url,
                  hidden_own_src.message_url,
                  hidden_own_src.source_meta ->> 'source_url',
                  hidden_own_src.source_meta ->> 'external_url'
                ) = CAST(:own_url AS text)
                AND NOT ({valid_own_bench_condition})
            )
          )
          AND (
            {table_specialist}
            OR (
              NULLIF(BTRIM(COALESCE({specialist_alias}.role, '')), '') IS NOT NULL
              AND {role} NOT IN ('unknown', 'none', 'null', 'n/a', '-', '—', 'вЂ”', 'РІР‚вЂќ')
              AND {role} NOT LIKE 'external source kind:%'
              AND NOT ({role} LIKE '%external source%' AND {role} LIKE '%google_sheet%')
              AND NULLIF(BTRIM(COALESCE({specialist_alias}.grade, '')), '') IS NOT NULL
              AND (COALESCE({specialist_alias}.rate_min, 0) > 0 OR COALESCE({specialist_alias}.rate_max, 0) > 0)
            )
          )
    """


def _funnel_vacancy_source_sql(vacancy_alias: str, source_alias: str) -> str:
    partner = _sql_string_literal("наша воронка")
    return f"""
      (
        LOWER(COALESCE({source_alias}.source_meta ->> 'manual_run', '')) IN ('true', '1', 't', 'yes')
        OR LOWER(COALESCE({source_alias}.source_meta ->> 'partner_company', '')) = {partner}
        OR LOWER(COALESCE({source_alias}.source_meta ->> 'partner_name', '')) = {partner}
        OR LOWER(COALESCE({vacancy_alias}.company, '')) = {partner}
      )
    """


def _funnel_pipeline_filter_sql(vacancy_alias: str = "v") -> str:
    return f"COALESCE({vacancy_alias}.pipeline_stage, 'funnel') <> 'inbox'"


def _vacancy_ttl_open_sql(vacancy_alias: str) -> str:
    """A vacancy stays visible until its text deadline, else 14 days after channel publish."""
    published_at_sql = _vacancy_channel_published_at_sql(vacancy_alias)
    return f"""
      COALESCE(
        {vacancy_alias}.expires_at,
        {published_at_sql} + INTERVAL '{VACANCY_TTL_CALENDAR_DAYS} days',
        {vacancy_alias}.created_at + INTERVAL '{VACANCY_TTL_CALENDAR_DAYS} days'
      ) > NOW()
    """


def _vacancy_source_exists_sql(vacancy_alias: str) -> str:
    source_alias = f"{vacancy_alias}_src"
    funnel_source = _funnel_vacancy_source_sql(vacancy_alias, source_alias)
    return f"""
          EXISTS (
            SELECT 1
            FROM sources {source_alias}
            WHERE {source_alias}.entity_type='vacancy'
              AND {source_alias}.entity_id={vacancy_alias}.id
              AND (
                COALESCE(
                  {source_alias}.message_url,
                  {source_alias}.external_url,
                  {source_alias}.source_meta ->> 'source_url',
                  {source_alias}.source_meta ->> 'external_url'
                ) ~* '^https?://'
                OR {funnel_source}
              )
          )
    """


def _frontend_vacancy_visible_filter_sql(vacancy_alias: str = "v") -> str:
    """Vacancies stay on the frontend until expires_at / 14 calendar days."""
    return f"""
          COALESCE({vacancy_alias}.status, 'active') <> 'hidden'
          AND COALESCE({vacancy_alias}.status, 'active') = 'active'
          AND {_vacancy_ttl_open_sql(vacancy_alias)}
          AND {_vacancy_source_exists_sql(vacancy_alias)}
    """


def _active_vacancy_filter_sql(vacancy_alias: str = "v") -> str:
    source_alias = f"{vacancy_alias}_src"
    funnel_exists = f"""
            EXISTS (
              SELECT 1
              FROM sources {source_alias}_funnel
              WHERE {source_alias}_funnel.entity_type='vacancy'
                AND {source_alias}_funnel.entity_id={vacancy_alias}.id
                AND {_funnel_vacancy_source_sql(vacancy_alias, source_alias + "_funnel")}
            )
    """
    return f"""
          COALESCE({vacancy_alias}.status, 'active') <> 'hidden'
          AND {vacancy_alias}.status='active'
          AND (
            {vacancy_alias}.specialty_number IS NOT NULL
            OR {funnel_exists}
          )
          AND {_vacancy_ttl_open_sql(vacancy_alias)}
          AND (
            {_vacancy_noise_filter_sql(vacancy_alias)}
            OR {funnel_exists}
          )
          AND (
            {_vacancy_positive_signal_sql(vacancy_alias)}
            OR {funnel_exists}
          )
          AND {_vacancy_source_exists_sql(vacancy_alias)}
    """


def _source_scope_filter_sql(source_scope: Optional[str], own_condition: str) -> str:
    if source_scope == "own":
        return f"AND {own_condition}"
    if source_scope == "partner":
        return f"AND NOT {own_condition}"
    return ""


def _own_bench_first_order_sql(own_condition: str) -> str:
    return f"CASE WHEN ({own_condition}) THEN 0 ELSE 1 END"


def _specialist_source_order_sql(source_alias: str = "src") -> str:
    prefix = f"{source_alias}." if source_alias else ""
    return f"""
            ORDER BY
              CASE
                WHEN COALESCE({prefix}external_kind, '') = 'own_registry'
                  OR COALESCE({prefix}source_type, '') = 'own_registry_sync'
                  OR COALESCE({prefix}chat_title, '') = 'own_specialists_registry'
                THEN 0
                ELSE 1
              END,
              CASE
                WHEN NULLIF(BTRIM(COALESCE({prefix}source_meta ->> 'source_person_name', '')), '') IS NOT NULL
                  AND BTRIM(COALESCE({prefix}source_meta ->> 'source_person_name', '')) NOT IN ('-', '—')
                THEN 0
                ELSE 1
              END,
              {prefix}created_at DESC
    """


def is_own_bench_hit(hit: dict[str, Any]) -> bool:
    return _truthy(hit.get("is_own_bench_source"))


def match_threshold_for_hit(hit: dict[str, Any]) -> float:
    return OWN_BENCH_MATCH_THRESHOLD if is_own_bench_hit(hit) else MATCH_THRESHOLD


def passes_match_threshold(hit: dict[str, Any]) -> bool:
    return float(hit.get("sim") or 0.0) >= match_threshold_for_hit(hit)


def _match_min_score_sql(match_alias: str = "m") -> str:
    return f"COALESCE({match_alias}.similarity_score, 0) >= {MIN_MATCH_SCORE}"
>>>>>>> gitlab-backend/master

_MATCH_PRIMARY_EXACT_ALIASES = {
    "reactnative": "reactnative",
    "flutter": "flutter",
    "ios": "ios",
    "android": "android",
    "swift": "swift",
    "kotlin": "kotlin",
    "dotnet": "dotnet",
    "csharp": "dotnet",
    "vbnet": "dotnet",
    "aspnet": "dotnet",
    "cpp": "cplusplus",
    "cplusplus": "cplusplus",
    "c": "c",
    "java": "java",
    "python": "python",
    "py": "python",
    "питон": "python",
    "питонист": "python",
    "php": "php",
    "go": "go",
    "golang": "go",
    "ruby": "ruby",
    "scala": "scala",
    "javascript": "javascript",
    "js": "javascript",
    "typescript": "typescript",
    "ts": "typescript",
    "nodejs": "nodejs",
    "react": "react",
    "reactjs": "react",
    "angular": "angular",
    "angularjs": "angular",
    "vue": "vue",
    "vuejs": "vue",
    "qa": "qa",
    "aqa": "qa",
    "devops": "devops",
    "девопс": "devops",
    "девоп": "devops",
    "sre": "devops",
    "systemanalyst": "systemanalyst",
    "системныйаналитик": "systemanalyst",
    "sa": "systemanalyst",
    "ca": "systemanalyst",
    "businessanalyst": "businessanalyst",
    "бизнесаналитик": "businessanalyst",
    "ba": "businessanalyst",
    "dataanalyst": "dataanalyst",
<<<<<<< HEAD
    "data": "dataanalyst",
    "dwh": "dataanalyst",
    "bi": "dataanalyst",
=======
>>>>>>> gitlab-backend/master
    "designer": "designer",
    "uxui": "designer",
    "uidesigner": "designer",
    "uxdesigner": "designer",
    "projectmanager": "projectmanager",
    "pm": "projectmanager",
    "productowner": "productowner",
    "po": "productowner",
    "productmanager": "productmanager",
    "salesforce": "salesforce",
    "1c": "1c",
    "sap": "sap",
}
_MATCH_PRIMARY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("reactnative", re.compile(r"(?i)\breact\s*native\b")),
    ("systemanalyst", re.compile(r"(?i)\b(system\s*analyst|системн\w*\s+аналит\w*)\b")),
    ("businessanalyst", re.compile(r"(?i)\b(business\s*analyst|бизнес\w*[- ]?аналит\w*)\b")),
<<<<<<< HEAD
    ("dataanalyst", re.compile(r"(?i)\b(data\s*[-_/]?\s*(?:analyst|аналит\w*)|dwh|bi\s*[-_/]?\s*(?:analyst|аналит\w*)|аналит\w*\s+данн\w*)\b")),
=======
    ("dataanalyst", re.compile(r"(?i)\b(data\s*analyst|аналит\w*\s+данн\w*)\b")),
>>>>>>> gitlab-backend/master
    ("productowner", re.compile(r"(?i)\b(product\s*owner)\b")),
    ("productmanager", re.compile(r"(?i)\b(product\s*manager)\b")),
    ("projectmanager", re.compile(r"(?i)\b(project\s*manager|delivery\s*manager|scrum\s*master)\b")),
    ("designer", re.compile(r"(?i)\b(designer|ux/ui|ui/ux|ux\s*designer|ui\s*designer|дизайнер)\b")),
    ("devops", re.compile(r"(?i)\b(devops|platform\s*engineer|sre|девопс\w*|девоп\w*)\b")),
    ("qa", re.compile(r"(?i)\b(aqa|qa|quality\s*assurance|tester|тестиров\w*)\b")),
    ("flutter", re.compile(r"(?i)\bflutter\b")),
    ("ios", re.compile(r"(?i)\b(ios|objective[- ]?c)\b")),
    ("android", re.compile(r"(?i)\bandroid\b")),
    ("swift", re.compile(r"(?i)\bswift\b")),
    ("kotlin", re.compile(r"(?i)\bkotlin\b")),
    ("dotnet", re.compile(r"(?i)(?:^|[^a-z0-9])(?:\.net|dotnet|c#|csharp|vb\.?net|asp\.?net)(?:[^a-z0-9]|$)")),
    ("cplusplus", re.compile(r"(?i)\b(c\+\+|cplusplus)\b")),
    ("c", re.compile(r"(?i)(?:^|[^a-z0-9])c(?:[^a-z0-9]|$)")),
    ("java", re.compile(r"(?i)\bjava\b(?!\s*script)")),
    ("python", re.compile(r"(?i)\b(python|py|питон\w*|питонист\w*)\b")),
    ("php", re.compile(r"(?i)\bphp\b")),
    ("go", re.compile(r"(?i)\bgo(lang)?\b")),
    ("ruby", re.compile(r"(?i)\bruby\b")),
    ("scala", re.compile(r"(?i)\bscala\b")),
    ("nodejs", re.compile(r"(?i)\bnode\.?\s*js\b")),
    ("react", re.compile(r"(?i)\breact(?:\.js)?\b")),
    ("angular", re.compile(r"(?i)\bangular(?:\.js)?\b")),
    ("vue", re.compile(r"(?i)\b(vue(?:\.js)?|nuxt(?:\.js)?)\b")),
    ("typescript", re.compile(r"(?i)\btypescript\b")),
    ("javascript", re.compile(r"(?i)\bjavascript\b")),
    ("salesforce", re.compile(r"(?i)\bsalesforce\b")),
    ("1c", re.compile(r"(?i)(?:^|[^a-z0-9])(1c|1с)(?:[^a-z0-9]|$)")),
    ("sap", re.compile(r"(?i)\bsap\b")),
)
<<<<<<< HEAD
_ROLE_FAMILY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("developer", re.compile(r"(?i)\b(backend|frontend|fullstack|mobile|software\s*engineer|software\s*developer|разработ\w*)\b")),
    ("qa", re.compile(r"(?i)\b(aqa|qa|quality\s*assurance|tester|тестиров\w*)\b")),
    ("devops", re.compile(r"(?i)\b(devops|sre|platform\s*engineer|инженер\s+эксплуатац\w*|девопс\w*)\b")),
    ("analyst", re.compile(r"(?i)\b(analyst|аналит\w*|bi\b|dwh\b)\b")),
    ("designer", re.compile(r"(?i)\b(designer|ux/ui|ui/ux|ux\s*designer|ui\s*designer|дизайнер)\b")),
    ("manager", re.compile(r"(?i)\b(project\s*manager|product\s*owner|product\s*manager|delivery\s*manager|scrum\s*master|менеджер|владелец\s+продукта)\b")),
)
_PRIMARY_ROLE_FAMILY: dict[str, str] = {
    "java": "developer",
    "python": "developer",
    "php": "developer",
    "go": "developer",
    "nodejs": "developer",
    "react": "developer",
    "angular": "developer",
    "vue": "developer",
    "flutter": "developer",
    "reactnative": "developer",
    "android": "developer",
    "ios": "developer",
    "swift": "developer",
    "kotlin": "developer",
    "dotnet": "developer",
    "cplusplus": "developer",
    "c": "developer",
    "salesforce": "developer",
    "1c": "developer",
    "sap": "developer",
    "qa": "qa",
    "devops": "devops",
    "systemanalyst": "analyst",
    "businessanalyst": "analyst",
    "dataanalyst": "analyst",
    "profile_15": "analyst",
    "profile_17": "analyst",
    "profile_18": "analyst",
    "profile_20": "analyst",
    "profile_21": "analyst",
    "designer": "designer",
    "projectmanager": "manager",
    "productowner": "manager",
    "productmanager": "manager",
}
=======
>>>>>>> gitlab-backend/master
_MATCH_TOOLING_EXACT_ALIASES = {
    "docker": "docker",
    "git": "git",
    "jira": "jira",
    "confluence": "confluence",
    "figma": "figma",
    "postman": "postman",
    "jenkins": "jenkins",
    "nginx": "nginx",
    "webpack": "webpack",
    "vite": "vite",
    "storybook": "storybook",
    "pvsstudio": "pvsstudio",
    "html": "html",
    "css": "css",
    "scss": "scss",
    "sass": "sass",
    "styledcomponents": "styledcomponents",
    "mui": "mui",
    "antd": "antd",
    "recharts": "recharts",
    "axios": "axios",
    "ajax": "ajax",
    "websocket": "websocket",
    "protobuf": "protobuf",
}
_MATCH_TOOLING_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("pvsstudio", re.compile(r"(?i)\bpvs[- ]?studio\b")),
    ("docker", re.compile(r"(?i)\bdocker\b")),
    ("git", re.compile(r"(?i)\bgit\b")),
    ("jira", re.compile(r"(?i)\bjira\b")),
    ("confluence", re.compile(r"(?i)\bconfluence\b")),
    ("figma", re.compile(r"(?i)\bfigma\b")),
    ("postman", re.compile(r"(?i)\bpostman\b")),
    ("jenkins", re.compile(r"(?i)\bjenkins\b")),
    ("nginx", re.compile(r"(?i)\bnginx\b")),
    ("webpack", re.compile(r"(?i)\bwebpack\b")),
    ("vite", re.compile(r"(?i)\bvite\b")),
    ("storybook", re.compile(r"(?i)\bstorybook\b")),
    ("styledcomponents", re.compile(r"(?i)\bstyled[- ]?components\b")),
)
_SECONDARY_CANONICAL_ALIASES = {
    "python": "python",
    "py": "python",
    "питон": "python",
    "питонист": "python",
    "pythondeveloper": "python",
    "django": "django",
    "fastapi": "fastapi",
    "flask": "flask",
    "java": "java",
    "kotlin": "kotlin",
    "spring": "spring",
    "springboot": "springboot",
    "golang": "go",
    "go": "go",
    "php": "php",
    "laravel": "laravel",
    "symfony": "symfony",
    "nodejs": "nodejs",
    "node": "nodejs",
    "nestjs": "nestjs",
    "react": "react",
    "reactjs": "react",
    "vue": "vue",
    "vuejs": "vue",
    "angular": "angular",
    "angularjs": "angular",
    "typescript": "typescript",
    "ts": "typescript",
    "javascript": "javascript",
    "js": "javascript",
    "qa": "qa",
    "aqa": "aqa",
    "manualqa": "qa",
    "sdet": "aqa",
    "devops": "devops",
    "девопс": "devops",
    "девоп": "devops",
    "sre": "devops",
    "platformengineer": "devops",
    "linux": "linux",
    "docker": "docker",
    "kubernetes": "kubernetes",
    "k8s": "kubernetes",
    "terraform": "terraform",
    "ansible": "ansible",
    "helm": "helm",
    "postgres": "postgresql",
    "postgresql": "postgresql",
    "pg": "postgresql",
    "oracle": "oracle",
    "mysql": "mysql",
    "mssql": "mssql",
    "sqlserver": "mssql",
    "sql": "sql",
    "nosql": "nosql",
    "redis": "redis",
    "mongodb": "mongodb",
    "mongo": "mongodb",
    "clickhouse": "clickhouse",
    "airflow": "airflow",
    "spark": "spark",
    "pyspark": "spark",
    "kafka": "kafka",
    "rabbitmq": "rabbitmq",
    "rest": "rest",
    "restapi": "rest",
    "api": "api",
    "soap": "soap",
    "graphql": "graphql",
    "jira": "jira",
    "confluence": "confluence",
    "bpmn": "bpmn",
    "uml": "uml",
    "figma": "figma",
    "ux": "uxui",
    "ui": "uxui",
    "uxui": "uxui",
    "дизайнер": "uxui",
    "analytics": "analyst",
    "analyst": "analyst",
    "systemanalyst": "systemanalyst",
    "businessanalyst": "businessanalyst",
    "dataanalyst": "dataanalyst",
    "1c": "1c",
    "sap": "sap",
}
_MANUAL_PROFILE_LABELS = {
    "python": "Python",
    "java": "Java",
    "php": "PHP",
    "go": "Go",
    "nodejs": "Node.js",
    "react": "React",
    "vue": "Vue",
    "angular": "Angular",
    "qa": "QA",
    "devops": "DevOps",
    "designer": "Дизайнер",
    "systemanalyst": "Системный аналитик",
    "businessanalyst": "Бизнес аналитик",
    "dataanalyst": "Data Analyst",
    "salesforce": "Salesforce",
    "sap": "SAP",
    "1c": "1C",
}
_MATCH_SECONDARY_STOPWORDS = {"unknown", "developer", "engineer", "specialist", "candidate", "vacancy", "роль", "stack"}
_GENERIC_BENCH_BUCKET_MARKERS = {
    "backend",
    "frontend",
    "fullstack",
    "mobile",
    "qa",
    "testing",
    "devops",
    "sre",
    "data",
    "bi",
    "ml",
    "analyst",
    "product",
    "project",
    "management",
}
_NON_SPECIFIC_TECH_TOKENS = {
    "api",
    "rest",
    "soap",
    "sql",
    "jira",
    "confluence",
    "git",
    "html",
    "css",
    "json",
    "xml",
    "postgresql",
}
<<<<<<< HEAD
_GRADE_LEVELS = {
    "intern": 0,
    "junior": 1,
    "middle-": 2,
    "middle": 3,
    "middle+": 4,
    "senior": 5,
    "lead": 6,
    "architect": 7,
    "head": 8,
    "staff": 9,
    "principal": 10,
}
=======
_GRADE_LEVELS = GRADE_LEVELS
>>>>>>> gitlab-backend/master
_REMOTE_LOCATION_TOKENS = {"remote", "удаленка", "удаленно", "удалённо", "remotely"}
_RUSSIA_LOCATION_TOKENS = {"rf", "russia", "россия", "ru"}
_WORK_FORMAT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("remote", re.compile(r"(?i)\b(remote|remotely|home\s*office|wfh|удален\w*)\b")),
    ("hybrid", re.compile(r"(?i)\b(hybrid|гибрид\w*)\b")),
    ("office", re.compile(r"(?i)\b(office|onsite|on-site|on site|офис\w*|на месте)\b")),
)
_URLISH_RE = re.compile(r"(?i)(https?://|docs\.google\.com/|t\.me/)")
<<<<<<< HEAD
=======
_FAMILY_ROLE_SPLIT_RE = re.compile(r"(?i)\s+(?:требования|обязанности|задачи|условия|описание|детальнее)\s*:")
_FAMILY_ROLE_PREFIX_RE = re.compile(r"(?i)^(?:запрос\s+\d{4,8}|вакансия|ищем|нужен|нужна|требуется)\s*[:\-–—]?\s*")
_FAMILY_MATCHABLE = {
    "java",
    "go",
    "python",
    "php",
    "react",
    "qa_manual",
    "aqa",
    "uxui",
    "devops",
    "pm",
    "dotnet",
    "sap",
    "1c",
    "mobile",
    "cpp",
    "fullstack",
    "frontend_other",
    "data_engineer",
    "data_science",
    "analyst",
}
_STRICT_FAMILY_CORE_TOKENS = {
    "data_engineer": {"clickhouse", "airflow", "spark", "kafka", "hadoop", "hdfs", "dwh", "etl", "greenplum"},
    "data_science": {"nlp", "llm", "pytorch", "tensorflow", "machinelearning", "datascience", "langchain", "rag", "huggingface"},
    "dotnet": {"dotnet", "csharp", "aspnet"},
    "frontend_other": {"angular", "vue"},
    "aqa": {"aqa", "selenium", "playwright", "cypress", "autotests", "junit"},
}
_VACANCY_DIGEST_MARKERS = (
    "актуальные запросы",
    "делюсь нашим бенч",
    "нашим бенч",
    "наш бенч",
    "не смотрим перекуп",
)
>>>>>>> gitlab-backend/master
_MATCH_REF_NAME_RE = re.compile(r"(?im)^(?:Имя|Name|Column 1)\s*:\s*(.+?)\s*$")
_MATCH_REF_ROW_RE = re.compile(r"(?im)^Row:\s*(\d+)\s*$")
_MATCH_REF_URL_RE = re.compile(r"(?im)^External source URL:\s*(.+?)\s*$")
_MATCH_REF_RESUME_RE = re.compile(r"(?im)^(?:Резюме|Resume|CV|Ссылки на резюме)\s*:\s*(.+?)\s*$")
_MATCH_REF_ROLE_RE = re.compile(r"(?im)^(?:Роль|Role)\s*:\s*(.+?)\s*$")
_MATCH_REF_LOCATION_RE = re.compile(r"(?im)^(?:Локация|Location|Город|City)\s*:\s*(.+?)\s*$")


_MATCH_PRIMARY_EXACT_ALIASES.update(
    {
        "системныйаналитик": "systemanalyst",
        "бизнесаналитик": "businessanalyst",
        "дизайнер": "designer",
        "тестировщик": "qa",
        "тестировщики": "qa",
        "1с": "1c",
    }
)
_MATCH_PRIMARY_PATTERNS = _MATCH_PRIMARY_PATTERNS + (
    ("systemanalyst", re.compile(r"(?i)\b(system\s*analyst|системн\w*\s+аналит\w*)\b")),
    ("businessanalyst", re.compile(r"(?i)\b(business\s*analyst|бизнес\w*[- ]?аналит\w*)\b")),
    ("dataanalyst", re.compile(r"(?i)\b(data\s*analyst|аналит\w*\s+данн\w*)\b")),
    ("designer", re.compile(r"(?i)\b(designer|ux/ui|ui/ux|ux\s*designer|ui\s*designer|дизайнер)\b")),
    ("qa", re.compile(r"(?i)\b(aqa|qa|quality\s*assurance|tester|тестиров\w*)\b")),
    ("1c", re.compile(r"(?i)(?:^|[^a-z0-9а-я])(1c|1с)(?:[^a-z0-9а-я]|$)")),
)
_MATCH_SECONDARY_STOPWORDS.add("роль")
_REMOTE_LOCATION_TOKENS.update({"удаленка", "удаленно", "удалённо"})
_RUSSIA_LOCATION_TOKENS.update({"россия"})
_WORK_FORMAT_PATTERNS = _WORK_FORMAT_PATTERNS + (
    ("remote", re.compile(r"(?i)\b(удален\w*)\b")),
    ("hybrid", re.compile(r"(?i)\b(гибрид\w*)\b")),
    ("office", re.compile(r"(?i)\b(офис\w*|на\s+месте)\b")),
)
_MATCH_REF_NAME_RE = re.compile(r"(?im)^(?:Имя|Name|Column 1)\s*:\s*(.+?)\s*$")
_MATCH_REF_RESUME_RE = re.compile(r"(?im)^(?:Резюме|Resume|CV|Ссылки на резюме)\s*:\s*(.+?)\s*$")
_MATCH_REF_ROLE_RE = re.compile(r"(?im)^(?:Роль|Role)\s*:\s*(.+?)\s*$")
_MATCH_REF_LOCATION_RE = re.compile(r"(?im)^(?:Локация|Location|Город|City)\s*:\s*(.+?)\s*$")


_MATCH_REF_NAME_RE = re.compile(r"(?im)^(?:Имя|Name|Column 1)\s*:\s*(.+?)\s*$")
_MATCH_REF_RESUME_RE = re.compile(r"(?im)^(?:Резюме|Resume|CV|Ссылки на резюме)\s*:\s*(.+?)\s*$")
_MATCH_REF_ROLE_RE = re.compile(r"(?im)^(?:Роль|Role)\s*:\s*(.+?)\s*$")
_MATCH_REF_LOCATION_RE = re.compile(r"(?im)^(?:Локация|Location|Город|City)\s*:\s*(.+?)\s*$")
_MATCH_REF_STACK_RE = re.compile(r"(?im)^(?:Стек|Stack|Технологии|Skills?)\s*:\s*(.+?)\s*$")


def _looks_like_urlish(value: str) -> bool:
    return bool(_URLISH_RE.search(str(value or "").strip()))


<<<<<<< HEAD
def _looks_broken_text(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    return bool(_MOJIBAKE_RE.search(text))


def _repair_text_value(value: Any) -> str:
    text = str(value or "").strip()
    if not text or _looks_like_urlish(text):
        return text

    candidates = [text]
    for encoding in ("cp1251", "latin1"):
        try:
            repaired = text.encode(encoding, errors="ignore").decode("utf-8", errors="ignore").strip()
        except Exception:
            repaired = ""
        if repaired:
            candidates.append(repaired)

    def _score(candidate: str) -> tuple[int, int, int]:
        cyr = len(re.findall(r"[А-Яа-яЁё]", candidate))
        lat = len(re.findall(r"[A-Za-z]", candidate))
        penalty = 1000 if _looks_broken_text(candidate) else 0
        return (cyr + lat - penalty, cyr, lat)

    best = max(candidates, key=_score)
    if _looks_broken_text(best):
        return ""
    return best


=======
>>>>>>> gitlab-backend/master
def _sanitize_match_payload(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _sanitize_match_payload(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_sanitize_match_payload(item) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_match_payload(item) for item in value]
    if isinstance(value, str):
<<<<<<< HEAD
        return _repair_text_value(value)
=======
        return repair_mojibake_text(value)
>>>>>>> gitlab-backend/master
    return value


def _parse_json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    raw = str(value or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


<<<<<<< HEAD
=======
def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "t", "yes", "y", "on"}


>>>>>>> gitlab-backend/master
def _parse_json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        return []
    return parsed if isinstance(parsed, list) else []


def _clean_text(value: Any) -> str:
<<<<<<< HEAD
    return _repair_text_value(value)
=======
    return repair_mojibake_text(value)
>>>>>>> gitlab-backend/master


def _clean_list(value: Any) -> list[str]:
    raw_items = value if isinstance(value, list) else [value]
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        text = _clean_text(item)
        if not text:
            continue
        key = text.lower()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(text)
    return cleaned


<<<<<<< HEAD
=======
_ROLE_LIKE_PERSON_NAME_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|designer|manager|architect|analyst|consultant|specialist|candidate|"
    r"разработчик|дизайнер|менеджер|архитектор|аналитик|консультант|специалист|кандидат|"
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead|sap|abap|1c|1с"
    r")\b"
)
_INVALID_PERSON_NAME_VALUES = {"-", "—", "null", "none", "unknown", "n/a"}


def _person_name_tokens(value: Any) -> list[str]:
    return [token.casefold() for token in re.findall(r"[A-Za-zА-Яа-яЁё]+", str(value or "").strip()) if len(token) >= 2]


def _is_grounded_person_name(value: Any, *sources: Any) -> bool:
    candidate = str(value or "").strip()
    if not candidate or candidate.casefold() in _INVALID_PERSON_NAME_VALUES:
        return False
    if any(ch.isdigit() for ch in candidate):
        return False
    if _ROLE_LIKE_PERSON_NAME_RE.search(candidate):
        return False
    tokens = _person_name_tokens(candidate)
    if not tokens:
        return False
    haystack = " ".join(str(source or "").strip() for source in sources if str(source or "").strip()).casefold()
    if not haystack:
        return False
    return all(token in haystack for token in tokens)


def _strip_ungrounded_person_from_source_display(source_display: Any, *, original_text: Any, description: Any) -> str:
    display = str(source_display or "").strip()
    if not display:
        return ""
    display_as_lines = display.replace("; ", "\n").replace(";", "\n")
    display_name = _extract_text_label(display_as_lines, _MATCH_REF_NAME_RE)
    if not display_name:
        display_name = _extract_text_label(display_as_lines, re.compile(r"(?im)^(?:Специалист|Кандидат)\s*:\s*(.+?)\s*$"))
    if not display_name or _is_grounded_person_name(display_name, original_text, description):
        return display
    kept_parts: list[str] = []
    for part in display.split(";"):
        label = part.split(":", 1)[0].strip().casefold() if ":" in part else ""
        if label in {"специалист", "кандидат", "имя", "name", "candidate", "specialist"}:
            continue
        kept = part.strip()
        if kept:
            kept_parts.append(kept)
    return "; ".join(kept_parts)


def _source_meta_candidate_name(source_meta: dict[str, Any], *, original_text: Any, description: Any, source_display: Any) -> str:
    if not isinstance(source_meta, dict):
        source_meta = {}
    views: list[dict[str, Any]] = [source_meta]
    for key in ("structured_fields", "row_map", "external_metadata"):
        view = source_meta.get(key) or {}
        if isinstance(view, dict):
            views.append(view)
            nested_structured = view.get("structured_fields") or {}
            nested_row_map = view.get("row_map") or {}
            if isinstance(nested_structured, dict):
                views.append(nested_structured)
            if isinstance(nested_row_map, dict):
                views.append(nested_row_map)

    candidate_keys = (
        "source_person_name",
        "name",
        "full_name",
        "candidate",
        "specialist",
        "contact",
        "Column 1",
        "column 1",
        "Имя",
        "ФИО",
    )
    haystack = "\n".join(
        str(value or "")
        for value in (original_text, description, source_display, json.dumps(source_meta, ensure_ascii=False))
        if str(value or "").strip()
    )
    for view in views:
        for key in candidate_keys:
            candidate = str(view.get(key) or "").strip()
            if candidate and _is_grounded_person_name(candidate, haystack):
                return candidate

    for value in (
        _extract_text_label(str(original_text or ""), _MATCH_REF_NAME_RE),
        _extract_text_label(str(source_display or "").replace("; ", "\n").replace(";", "\n"), _MATCH_REF_NAME_RE),
        _extract_text_label(
            str(source_display or "").replace("; ", "\n").replace(";", "\n"),
            re.compile(r"(?im)^(?:Специалист|Кандидат)\s*:\s*(.+?)\s*$"),
        ),
    ):
        candidate = str(value or "").strip()
        if candidate and _is_grounded_person_name(candidate, haystack):
            return candidate
    return ""


>>>>>>> gitlab-backend/master
def _first_nonempty(*values: Any) -> str:
    for value in values:
        text = _clean_text(value)
        if text:
            return text
    return ""


def _sanitize_role_hint(value: Any) -> str:
    text_value = _clean_text(value)
    if not text_value:
        return ""
    first_line = text_value.splitlines()[0].strip()
    lowered = first_line.lower()
    if lowered.startswith(("external source kind:", "external source url:", "row:", "entity type hint:", "cv:", "resume:")):
        return ""
    markers = [
        "требования:",
        "обязанности:",
        "ставка:",
        "грейд:",
        "локация:",
        "клиент:",
        "проект:",
        "условия:",
        "формат:",
    ]
    cut_positions = [lowered.find(marker) for marker in markers if lowered.find(marker) > 0]
    if cut_positions:
        first_line = first_line[: min(cut_positions)].strip(" -:|")
    first_line = re.sub(r"(?i)^\s*id\s*[:#-]?\s*\d+\s*", "", first_line).strip()
    first_line = re.sub(r"\s{2,}", " ", first_line)
    if len(first_line) <= 1:
        return ""
    return first_line[:160].strip()


def _structured_stack_values(structured: dict[str, Any], row_map: dict[str, Any]) -> list[str]:
    stack_value = (
        structured.get("stack")
        or structured.get("tech_stack")
        or structured.get("skills")
        or row_map.get("stack")
        or row_map.get("tech_stack")
        or row_map.get("skills")
        or []
    )
    if isinstance(stack_value, str):
        parts = [part.strip() for part in re.split(r"[\n,;/|]+", stack_value) if str(part or "").strip()]
        return _clean_list(parts)
    return _clean_list(stack_value)


def _source_meta_views(source_meta: dict[str, Any]) -> list[dict[str, Any]]:
    views: list[dict[str, Any]] = [source_meta]
    nested_meta = source_meta.get("external_metadata") or {}
    if isinstance(nested_meta, dict):
        views.append(nested_meta)
        nested_structured = nested_meta.get("structured_fields") or {}
        nested_row_map = nested_meta.get("row_map") or {}
        if isinstance(nested_structured, dict):
            views.append(nested_structured)
        if isinstance(nested_row_map, dict):
            views.append(nested_row_map)
    structured = source_meta.get("structured_fields") or {}
    row_map = source_meta.get("row_map") or {}
    if isinstance(structured, dict):
        views.append(structured)
    if isinstance(row_map, dict):
        views.append(row_map)
    return views


def _hydrate_match_entity(item: dict[str, Any], *, entity_type: str) -> dict[str, Any]:
    source_meta = _parse_json_object(item.get("source_meta"))
    if not source_meta:
        raw_source_meta = item.get(f"{entity_type}_source_meta")
        source_meta = _parse_json_object(raw_source_meta)
    meta_views = _source_meta_views(source_meta)
    row_map = source_meta.get("row_map") or {}
    if not isinstance(row_map, dict):
        row_map = {}
    structured = source_meta.get("structured_fields") or {}
    if not isinstance(structured, dict):
        structured = {}

    prefix = f"{entity_type}_"
<<<<<<< HEAD
    original_text = _first_nonempty(item.get(f"{prefix}original_text"), item.get("original_text"))
=======
    original_text = str(item.get(f"{prefix}original_text") or item.get("original_text") or "").strip()
    if not original_text:
        original_text = _first_nonempty(item.get(f"{prefix}original_text"), item.get("original_text"))
>>>>>>> gitlab-backend/master
    extracted_role = _extract_text_label(original_text, _MATCH_REF_ROLE_RE)
    extracted_location = _extract_text_label(original_text, _MATCH_REF_LOCATION_RE)
    extracted_stack = _extract_text_label(original_text, _MATCH_REF_STACK_RE)
    role = _sanitize_role_hint(
        _first_nonempty(
            item.get(f"{prefix}role"),
            item.get("role"),
            extracted_role,
            *[view.get("role") for view in meta_views if isinstance(view, dict)],
            *[view.get("specialization") for view in meta_views if isinstance(view, dict)],
        )
    )
    description = _first_nonempty(
        item.get(f"{prefix}description"),
        item.get("description"),
        *[view.get("description") for view in meta_views if isinstance(view, dict)],
    )
    location = _first_nonempty(
        item.get(f"{prefix}location"),
        item.get("location"),
        extracted_location,
        *[view.get("location") for view in meta_views if isinstance(view, dict)],
        *[view.get("city") for view in meta_views if isinstance(view, dict)],
    )
    grade = _first_nonempty(
        item.get(f"{prefix}grade"),
        item.get("grade"),
        *[view.get("grade") for view in meta_views if isinstance(view, dict)],
        *[view.get("level") for view in meta_views if isinstance(view, dict)],
    )
    stack = _clean_list(_parse_json_list(item.get(f"{prefix}stack") or item.get("stack")) or item.get(f"{prefix}stack") or item.get("stack"))
    if not stack:
        stack = _structured_stack_values(structured, row_map)
    if not stack and extracted_stack:
        stack = _clean_list([part.strip() for part in re.split(r"[\n,;/|]+", extracted_stack) if str(part or "").strip()])
    if not role and stack:
        role = _sanitize_role_hint(stack[0])
<<<<<<< HEAD
    source_display = _first_nonempty(item.get(f"{prefix}source_display"), item.get("source_display"), source_meta.get("source_display"))
=======
    source_display = str(item.get(f"{prefix}source_display") or item.get("source_display") or source_meta.get("source_display") or "").strip()
    if not source_display:
        source_display = _first_nonempty(item.get(f"{prefix}source_display"), item.get("source_display"), source_meta.get("source_display"))
    if entity_type == "specialist":
        source_display = _strip_ungrounded_person_from_source_display(
            source_display,
            original_text=original_text,
            description=description,
        )
        source_person_name = _source_meta_candidate_name(
            source_meta,
            original_text=original_text,
            description=description,
            source_display=source_display,
        )
        if source_person_name:
            source_meta = dict(source_meta)
            source_meta["source_person_name"] = source_person_name
>>>>>>> gitlab-backend/master
    hydrated = dict(item)
    hydrated["source_meta"] = source_meta
    hydrated["role"] = role
    hydrated["description"] = description
    hydrated["original_text"] = original_text
    hydrated["location"] = location
    hydrated["grade"] = grade
    hydrated["stack"] = stack
    hydrated["source_display"] = source_display
    if entity_type == "specialist":
        hydrated["specialist_source_meta"] = source_meta
<<<<<<< HEAD
    if entity_type == "vacancy":
        hydrated["vacancy_source_meta"] = source_meta
    return hydrated


=======
        hydrated["is_internal"] = _truthy(hydrated.get("is_internal"))
        hydrated["is_own_bench_source"] = _truthy(hydrated.get("is_own_bench_source"))
    if entity_type == "vacancy":
        hydrated["vacancy_source_meta"] = source_meta
    # Сначала мапим только сохранённую роль. Описание вакансии часто содержит
    # чужой стек («интеграция с Java»), и полный remap уводил питониста в Java.
    applied_role = apply_dictionary_role(
        get_default_role_dictionary(),
        role=role,
        description=None,
        stack=None,
    )
    if not applied_role.get("role_mapped"):
        applied_role = apply_dictionary_role(
            get_default_role_dictionary(),
            role=role,
            description=description or original_text,
            stack=stack,
        )
    hydrated["role"] = (
        UNMAPPED_SPECIALIST_ROLE_LABEL
        if entity_type == "specialist" and not applied_role.get("role_mapped")
        else applied_role["role"]
    )
    hydrated["canonical_role"] = applied_role.get("canonical_role")
    hydrated["role_mapped"] = applied_role.get("role_mapped")
    hydrated["role_dictionary_id"] = applied_role.get("role_dictionary_id")
    hydrated["specialty_number"] = applied_role.get("specialty_number") or hydrated.get("specialty_number")
    return hydrated


def _has_own_bench_display_name(item: dict[str, Any]) -> bool:
    if not _truthy(item.get("is_own_bench_source")):
        return True
    source_meta = item.get("source_meta") or item.get("specialist_source_meta") or {}
    if not isinstance(source_meta, dict):
        source_meta = {}
    row_map = source_meta.get("row_map") if isinstance(source_meta.get("row_map"), dict) else {}
    structured = source_meta.get("structured_fields") if isinstance(source_meta.get("structured_fields"), dict) else {}
    for value in (
        source_meta.get("source_person_name"),
        structured.get("name"),
        structured.get("contact"),
        structured.get("full_name"),
        row_map.get("name"),
        row_map.get("Имя"),
        row_map.get("ФИО"),
        row_map.get("Name"),
        item.get("name"),
        item.get("original_text") and _extract_text_label(str(item.get("original_text") or ""), _MATCH_REF_NAME_RE),
    ):
        name = str(value or "").strip()
        if not name or name in {"-", "—", ".", "/"}:
            continue
        if looks_like_garbage_person_name(name):
            continue
        if name.casefold().replace("ё", "е") in {"бенч", "наш бенч", "bench", "own bench", "own"}:
            continue
        return True
    return False


>>>>>>> gitlab-backend/master
def _normalize_ref_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def _extract_text_label(text_value: str, pattern: re.Pattern[str]) -> str:
    match = pattern.search(str(text_value or ""))
    if not match:
        return ""
    return str(match.group(1) or "").strip()


def _extract_match_reference_identity(item: dict[str, Any]) -> dict[str, str]:
    source_meta = item.get("specialist_source_meta") or {}
    if not isinstance(source_meta, dict):
        source_meta = {}
    row_map = source_meta.get("row_map") or {}
    if not isinstance(row_map, dict):
        row_map = {}
    structured = source_meta.get("structured_fields") or {}
    if not isinstance(structured, dict):
        structured = {}

    raw_text = str(item.get("specialist_original_text") or "")
    original_source_url = _extract_text_label(raw_text, _MATCH_REF_URL_RE)
    resume_url = (
        _extract_text_label(raw_text, _MATCH_REF_RESUME_RE)
        or str(structured.get("resume_url") or row_map.get("resume_url") or "").strip()
    )
<<<<<<< HEAD
    name = (
        _extract_text_label(raw_text, _MATCH_REF_NAME_RE)
        or str(structured.get("name") or row_map.get("name") or "").strip()
    )
=======
    name_candidate = (
        _extract_text_label(raw_text, _MATCH_REF_NAME_RE)
        or str(structured.get("name") or row_map.get("name") or "").strip()
    )
    name = name_candidate if _is_grounded_person_name(name_candidate, raw_text, item.get("specialist_description")) else ""
>>>>>>> gitlab-backend/master
    role = (
        _extract_text_label(raw_text, _MATCH_REF_ROLE_RE)
        or str(structured.get("role") or row_map.get("role") or item.get("specialist_role") or "").strip()
    )
    location = (
        _extract_text_label(raw_text, _MATCH_REF_LOCATION_RE)
        or str(structured.get("location") or row_map.get("location") or item.get("specialist_location") or "").strip()
    )
    manager_name = str(source_meta.get("manager_name") or "").strip() or "-"
    source_kind = str(source_meta.get("source_kind") or "file").strip() or "file"
    return {
        "source_url": original_source_url,
        "resume_url": resume_url,
        "name": name,
        "role": role,
        "location": location,
        "manager_name": manager_name,
        "source_kind": source_kind,
    }


def _score_sheet_candidate(identity: dict[str, str], row_map: dict[str, Any], structured: dict[str, Any]) -> int:
    row_resume = str(structured.get("resume_url") or row_map.get("resume_url") or "").strip()
    row_name = str(structured.get("name") or row_map.get("name") or "").strip()
    row_role = str(structured.get("role") or row_map.get("role") or "").strip()
    row_location = str(structured.get("location") or row_map.get("location") or "").strip()

    score = 0
    if identity["resume_url"] and row_resume and _normalize_ref_text(identity["resume_url"]) == _normalize_ref_text(row_resume):
        score += 100
    if identity["name"] and row_name and _normalize_ref_text(identity["name"]) == _normalize_ref_text(row_name):
        score += 40
    if identity["role"] and row_role and _normalize_ref_text(identity["role"]) == _normalize_ref_text(row_role):
        score += 20
    if identity["location"] and row_location and _normalize_ref_text(identity["location"]) == _normalize_ref_text(row_location):
        score += 10
    return score


def _resolve_live_sheet_reference(
    item: dict[str, Any],
    *,
    source_fetcher: MCPSourceFetcherClient | None,
    cache: dict[str, Any],
) -> dict[str, Any]:
    identity = _extract_match_reference_identity(item)
    source_url = str(identity.get("source_url") or item.get("specialist_source_url") or "").strip()
    if not source_fetcher or "docs.google.com/spreadsheets" not in source_url:
        return item

    fetch_result = cache.get(source_url)
    if fetch_result is None:
        try:
            fetch_result = source_fetcher.fetch_url(source_url)
        except Exception:
            fetch_result = None
        cache[source_url] = fetch_result

    if not fetch_result or not getattr(fetch_result, "ok", False) or getattr(fetch_result, "source_type", "") != "google_sheet":
        return item

    best_match = None
    best_score = 0
    for candidate in getattr(fetch_result, "items", []) or []:
        metadata = getattr(candidate, "metadata", {}) or {}
        row_map = metadata.get("row_map") or {}
        structured = metadata.get("structured_fields") or {}
        if not isinstance(row_map, dict):
            row_map = {}
        if not isinstance(structured, dict):
            structured = {}
        score = _score_sheet_candidate(identity, row_map, structured)
        if score > best_score:
            best_score = score
            best_match = candidate

    if best_score < 60 or best_match is None:
        item["specialist_live_sheet_name"] = None
        item["specialist_live_row_index"] = None
        item["specialist_live_source_display"] = None
        item["specialist_live_name"] = None
        item["specialist_live_location"] = None
        return item

    metadata = getattr(best_match, "metadata", {}) or {}
    row_map = metadata.get("row_map") or {}
    structured = metadata.get("structured_fields") or {}
    if not isinstance(row_map, dict):
        row_map = {}
    if not isinstance(structured, dict):
        structured = {}
    sheet_name = str(metadata.get("sheet_name") or metadata.get("table_name") or "").strip() or None
    row_index = getattr(best_match, "row_index", None)
    live_name = str(structured.get("name") or row_map.get("name") or "").strip() or None
    live_location = str(structured.get("location") or row_map.get("location") or "").strip() or None
    live_resume_url = str(structured.get("resume_url") or row_map.get("resume_url") or identity.get("resume_url") or "").strip() or None
    source_display_parts = [
        f"Менеджер: {identity['manager_name']}",
        f"Ссылка на файл: {source_url}",
    ]
    if sheet_name:
        source_display_parts.append(f"Лист: {sheet_name}")
    if row_index is not None:
        source_display_parts.append(f"Строка: {row_index}")
    if live_name:
        source_display_parts.append(f"Имя: {live_name}")
    if live_location:
        source_display_parts.append(f"Локация: {live_location}")
    source_display = "; ".join(source_display_parts)
    item["specialist_live_sheet_name"] = sheet_name
    item["specialist_live_row_index"] = row_index
    item["specialist_live_source_display"] = source_display
    item["specialist_live_source_url"] = source_url
    item["specialist_live_name"] = live_name
    item["specialist_live_location"] = live_location
    item["specialist_live_resume_url"] = live_resume_url
    return item


def _normalize_match_token(value: str) -> str:
    s = (value or "").strip().lower()
    s = s.replace("1с", "1c")
    s = s.replace(".net", " dotnet ")
    s = s.replace("c#", " csharp ")
    s = s.replace("c++", " cpp ")
    s = s.replace("react native", " reactnative ")
    s = s.replace("node.js", " nodejs ")
    s = s.replace("react.js", " reactjs ")
    s = s.replace("vue.js", " vuejs ")
    s = s.replace("angular.js", " angularjs ")
    s = re.sub(r"[^a-z0-9а-я]+", "", s)
    return s


def _canonical_match_token(value: str) -> str:
    normalized = _normalize_match_token(value)
    return _SECONDARY_CANONICAL_ALIASES.get(normalized, normalized)


def _unique_keep_order(values: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for value in values:
        key = _canonical_match_token(value)
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(value)
    return out


def _iter_match_texts(value: Any) -> list[str]:
    if not value:
        return []
    raw_values = value if isinstance(value, list) else [value]
    texts: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        text = str(raw or "").strip()
        if not text:
            continue
        for candidate in [text, *re.split(r"[\n,;/|]|(?:\s{2,})", text)]:
            cleaned = str(candidate or "").strip()
            if not cleaned or _looks_like_urlish(cleaned):
                continue
            key = cleaned.lower()
            if key in seen:
                continue
            seen.add(key)
            texts.append(cleaned)
    return texts


def _primary_labels_for_text(text: str) -> list[str]:
    candidate = str(text or "").strip()
    if not candidate:
        return []
    norm = _canonical_match_token(candidate)
    exact = _MATCH_PRIMARY_EXACT_ALIASES.get(norm)
    if exact:
        return [exact]
    labels: list[str] = []
    for label, pattern in _MATCH_PRIMARY_PATTERNS:
        if pattern.search(candidate):
            labels.append(label)
    return _unique_keep_order(labels)


def _tooling_labels_for_text(text: str) -> list[str]:
    candidate = str(text or "").strip()
    if not candidate:
        return []
    norm = _canonical_match_token(candidate)
    exact = _MATCH_TOOLING_EXACT_ALIASES.get(norm)
    if exact:
        return [exact]
    labels: list[str] = []
    for label, pattern in _MATCH_TOOLING_PATTERNS:
        if pattern.search(candidate):
            labels.append(label)
    return _unique_keep_order(labels)


def _secondary_tokens_for_text(text: str) -> list[str]:
    candidate = str(text or "").strip()
    if not candidate or _looks_like_urlish(candidate):
        return []
    norm = _canonical_match_token(candidate)
    if not norm or norm.isdigit() or len(norm) < 2 or norm in _MATCH_SECONDARY_STOPWORDS:
        return []
    return [norm]


def _is_matchable_specialist_entity(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    role_text = str(entity.get("role") or "").strip()
    role_lower = role_text.lower()
    if not role_text or role_text == "-":
        return False
    if role_lower.startswith("external source kind:"):
        return False
    if "google_sheet" in role_lower and "external source" in role_lower:
        return False
    role_parts = [part.strip() for part in re.split(r"[,/|]+", role_lower) if part.strip()]
    generic_parts = 0
    for part in role_parts:
        token = _canonical_match_token(part)
        if token in _GENERIC_BENCH_BUCKET_MARKERS:
            generic_parts += 1
    if len(role_parts) >= 3 and generic_parts >= 2:
        return False
    stack_values = _iter_match_texts(entity.get("stack"))
    if any("ответы на форму" in str(value).lower() for value in stack_values):
        return False
<<<<<<< HEAD
=======
    family = (
        _business_family_from_plain_role(role_text)
        or _business_family_from_role(role_text)
        or _business_family_from_plain_stack(" ".join([role_text, " ".join(stack_values), str(entity.get("description") or "")]))
    )
    if not family:
        return False
>>>>>>> gitlab-backend/master
    return True


def _coerce_match_entity(entity_or_stack: Any) -> dict[str, Any]:
    if isinstance(entity_or_stack, dict):
        entity = _sanitize_match_payload(dict(entity_or_stack))
<<<<<<< HEAD
=======
        if entity.get("canonical_role"):
            entity["role"] = entity.get("canonical_role")
>>>>>>> gitlab-backend/master
        return entity
    return _sanitize_match_payload({"stack": entity_or_stack})


def _looks_specific_match_text(text: str) -> bool:
    candidate = str(text or "").strip()
    if not candidate or _looks_like_urlish(candidate):
        return False
    if _primary_labels_for_text(candidate):
        return True
    if _tooling_labels_for_text(candidate):
        return True
    secondary = _secondary_tokens_for_text(candidate)
    return any(token not in _GENERIC_BENCH_BUCKET_MARKERS for token in secondary)


def _build_stack_profile(entity_or_stack: Any, *, entity_kind: str = "GENERIC") -> dict[str, list[str]]:
    entity = _coerce_match_entity(entity_or_stack)
    role_text = str(entity.get("role") or "").strip()
    stack_texts = _iter_match_texts(entity.get("stack"))
    has_specific_stack = any(_looks_specific_match_text(text) for text in stack_texts)
    if not has_specific_stack:
        stack_texts.extend(_iter_match_texts(entity.get("description")))
        stack_texts.extend(_iter_match_texts(entity.get("original_text")))
    stack_texts = _unique_keep_order(stack_texts)
    role_texts = _iter_match_texts(role_text)
    role_profile_hit = detect_primary_catalog_profile(role_text) if role_text else None
    stack_profile_hit = detect_primary_catalog_profile(" ".join(stack_texts)) if stack_texts else None
    primary_from_stack: list[str] = []
    secondary: list[str] = []
    tooling: list[str] = []
    for text in stack_texts:
        primary = _primary_labels_for_text(text)
        if primary:
            primary_from_stack.extend(primary)
            continue
        tool = _tooling_labels_for_text(text)
        if tool:
            tooling.extend(tool)
            continue
        secondary.extend(_secondary_tokens_for_text(text))
    primary_from_role: list[str] = []
    for text in role_texts:
        primary_from_role.extend(_primary_labels_for_text(text))
<<<<<<< HEAD
    if primary_from_role:
        primary = _unique_keep_order(primary_from_role)
    elif role_profile_hit:
        primary = [str(role_profile_hit.get("id") or "").strip()]
    elif primary_from_stack:
        primary = _unique_keep_order(primary_from_stack)
=======
    if role_profile_hit:
        primary = [str(role_profile_hit.get("id") or "").strip()]
    elif primary_from_role:
        primary = _unique_keep_order(primary_from_role)
>>>>>>> gitlab-backend/master
    elif stack_profile_hit:
        primary = [str(stack_profile_hit.get("id") or "").strip()]
    else:
        primary = []
    if entity_kind == "VACANCY":
        primary = _unique_keep_order(primary)[:1] or _unique_keep_order(primary_from_stack)[:1]
    else:
        primary = _unique_keep_order(primary) or _unique_keep_order(primary_from_stack)
    return {
        "primary": primary,
        "secondary": _unique_keep_order(secondary),
        "tooling": _unique_keep_order(tooling),
    }


<<<<<<< HEAD
=======
def _family_normalize_text(value: Any) -> str:
    text_value = _family_readable_text(value)
    text_value = str(text_value or value or "").strip().lower().replace("ё", "е").replace("1с", "1c")
    text_value = text_value.replace("qа", "qa").replace("qА", "qa")
    text_value = re.sub(r"[^a-z0-9а-я+#.]+", " ", text_value, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", text_value).strip()


def _family_readable_text(value: Any) -> str:
    text_value = str(value or "").strip()
    if not text_value:
        return ""
    candidates = [text_value]
    for encoding in ("cp1251", "latin1"):
        try:
            repaired = text_value.encode(encoding, errors="ignore").decode("utf-8", errors="ignore").strip()
        except Exception:
            repaired = ""
        if repaired:
            candidates.append(repaired)

    bad_markers = ("Ð", "Ñ", "�", "вЂ", "ðŸ", "â€¢")

    def _score(candidate: str) -> int:
        cyr = len(re.findall(r"[А-Яа-яЁё]", candidate))
        lat = len(re.findall(r"[A-Za-z]", candidate))
        penalty = 1000 if any(marker in candidate for marker in bad_markers) else 0
        return cyr + lat - penalty

    return max(candidates, key=_score)


def _family_iter_texts(value: Any) -> list[str]:
    if not value:
        return []
    if isinstance(value, list):
        raw_values = value
    elif isinstance(value, tuple):
        raw_values = list(value)
    else:
        raw_values = [value]
    out: list[str] = []
    for raw in raw_values:
        text_value = _family_readable_text(raw)
        if not text_value:
            continue
        for part in re.split(r"[\n,;/|]+", text_value):
            cleaned = part.strip()
            if cleaned:
                out.append(cleaned)
    return out


def _plain_family_normalize(value: Any) -> str:
    text_value = _family_readable_text(value)
    text_value = str(text_value or value or "").strip().casefold().replace("ё", "е")
    text_value = text_value.replace("1с", "1c").replace(".net", " dotnet ").replace("c#", " csharp ")
    text_value = re.sub(r"[^a-zа-я0-9+#.]+", " ", text_value, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", text_value).strip()


def _business_family_from_plain_role(role_text: Any) -> Optional[str]:
    normalized = f" {_plain_family_normalize(_family_role_head(role_text))} "
    if not normalized.strip():
        return None
    if re.search(r"\b(1c|1с)\b", normalized):
        return "1c"
    if re.search(r"\b(sap|abap)\b", normalized):
        return "sap"
    if "++" in normalized:
        return "cpp"
    if (
        re.search(r"\b(data|bi|dwh)\s+analyst\b", normalized)
        or " data аналитик " in normalized
        or " аналитик данных " in normalized
        or " дата аналитик " in normalized
        or " системный аналитик " in normalized
        or " бизнес аналитик " in normalized
        or " ba " in normalized
    ):
        return "analyst"
    if " аналитик " in normalized and not any(marker in normalized for marker in (" java ", " python ", " php ", " devops ")):
        return "analyst"
    if re.search(r"\b(data engineer|dwh engineer|etl engineer)\b", normalized) or " инженер данных " in normalized:
        return "data_engineer"
    if (
        re.search(r"\b(data scientist|ml engineer|ai engineer|nlp|llm|prompt engineer|rag engineer)\b", normalized)
        or " ai инженер " in normalized
        or " ии инженер " in normalized
        or " ml инженер " in normalized
        or " llm инженер " in normalized
    ):
        return "data_science"
    if (
        re.search(r"\b(aqa|sdet|test automation|automation qa|auto qa|qa auto|automation engineer)\b", normalized)
        or " автотест" in normalized
        or " авто qa" in normalized
        or " автоматиз" in normalized
    ):
        return "aqa"
    if re.search(r"\b(manual qa|qa manual)\b", normalized) or (" ручн" in normalized and " тест" in normalized):
        return "qa_manual"
    if re.search(r"\bqa\b", normalized) or " тестировщик " in normalized:
        return "qa_manual"
    if re.search(r"\b(fullstack|full stack|full-stack|bitrix)\b", normalized):
        return "fullstack"
    if re.search(r"\b(ios|android|mobile|flutter|react native|swift|kotlin mobile)\b", normalized):
        return "mobile"
    if re.search(r"\b(cpp|c\+\+|cplusplus|qt)\b", normalized):
        return "cpp"
    if re.search(r"\b(dotnet|net developer|csharp|aspnet)\b", normalized):
        return "dotnet"
    if re.search(r"\b(angular|vue)\b", normalized):
        return "frontend_other"
    if re.search(r"\b(react|frontend|front end|front)\b", normalized) or " фронт" in normalized:
        return "react"
    if re.search(r"\bjava\b(?!\s*script)", normalized) or " джава " in normalized:
        return "java"
    if re.search(r"\b(go|golang)\b", normalized):
        return "go"
    if re.search(r"\bpython\b", normalized) or " питон" in normalized:
        return "python"
    if re.search(r"\bphp\b", normalized):
        return "php"
    if re.search(r"\b(devops|sre|platform engineer|site reliability)\b", normalized) or " девопс" in normalized:
        return "devops"
    if re.search(r"\b(project manager|product owner|product manager|scrum master|pm|po)\b", normalized):
        return "pm"
    if " руководитель проект" in normalized:
        return "pm"
    if re.search(r"\b(ux\s*ui|ui\s*ux|designer|product designer)\b", normalized) or " дизайнер" in normalized:
        return "uxui"
    return None


_PLAIN_STACK_FAMILY_CHECKS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("aqa", (" aqa ", " sdet ", " test automation ", " automation qa ", " auto qa ", " qa auto ", " selenium ", " playwright ", " cypress ", " автотест", " авто qa", " автоматиз")),
    ("qa_manual", (" manual qa ", " qa manual ", " ручн", " тестировщик")),
    ("data_engineer", (" data engineer ", " dwh ", " etl ", " spark ", " airflow ", " clickhouse ", " hadoop ", " greenplum ")),
    ("data_science", (" data scientist ", " ml engineer ", " ai engineer ", " nlp ", " llm ", " pytorch ", " tensorflow ", " langchain ", " rag ")),
    ("mobile", (" ios ", " android ", " mobile ", " flutter ", " react native ", " swift ")),
    ("cpp", (" c++ ", " cpp ", " cplusplus ", " qt ")),
    ("dotnet", (" dotnet ", " csharp ", " aspnet ")),
    ("frontend_other", (" angular ", " vue ")),
    ("react", (" react ", " reactjs ")),
    ("java", (" java ", " spring ", " camunda ")),
    ("go", (" golang ", " go ")),
    ("python", (" python ", " django ", " fastapi ", " flask ", " питон")),
    ("php", (" php ", " laravel ", " symfony ")),
    ("devops", (" devops ", " sre ", " kubernetes ", " k8s ", " terraform ", " ansible ", " ci cd ")),
    ("sap", (" sap ", " abap ")),
    ("1c", (" 1c ", " 1с ")),
)


def _all_plain_stack_families(text_value: Any) -> set[str]:
    normalized = f" {_plain_family_normalize(text_value)} "
    if not normalized.strip():
        return set()
    families: set[str] = set()
    if "++" in normalized:
        families.add("cpp")
    for family, markers in _PLAIN_STACK_FAMILY_CHECKS:
        if any(marker in normalized for marker in markers):
            families.add(family)
    return families


def _business_family_from_plain_stack(text_value: Any) -> Optional[str]:
    normalized = f" {_plain_family_normalize(text_value)} "
    if not normalized.strip():
        return None
    if "++" in normalized:
        return "cpp"
    for family, markers in _PLAIN_STACK_FAMILY_CHECKS:
        if any(marker in normalized for marker in markers):
            return family
    return None


def _family_role_head(value: Any) -> str:
    candidate = _family_readable_text(value)
    candidate = re.sub(r"^[=\~\-\—\•\*🟡🟢🔴⚪️\s]+", "", candidate)
    candidate = _FAMILY_ROLE_PREFIX_RE.sub("", candidate).strip()
    candidate = _FAMILY_ROLE_SPLIT_RE.split(candidate, maxsplit=1)[0].strip()
    candidate = re.split(r"(?i)\s+(?:заказчик|клиент|компания)\s*[:\-–—]", candidate, maxsplit=1)[0].strip()
    return candidate.strip(" \t\r\n-–—:;,.")[:255]


def _business_family_from_role(role_text: Any) -> Optional[str]:
    normalized = f" {_family_normalize_text(_family_role_head(role_text))} "
    if not normalized.strip():
        return None
    if re.search(r"\b(1c|1с)\b", normalized):
        return "1c"
    if re.search(r"\b(sap|abap)\b", normalized):
        return "sap"
    if re.search(r"\b(?:data\s*/\s*bi|data|bi)\s+analyst\b", normalized):
        return "analyst"
    if "аналитик" in normalized or "system analyst" in normalized or "business analyst" in normalized:
        return "analyst"
    if re.search(r"\b(data engineer|dwh|etl)\b", normalized) or "инженер data" in normalized:
        return "data_engineer"
    if (
        re.search(r"\b(data scientist|ai|ml|nlp|r&d|llm)\b", normalized)
        or "ии инженер" in normalized
        or "ai инженер" in normalized
    ):
        return "data_science"
    if re.search(r"\b(aqa|sdet|test automation)\b", normalized) or re.search(r"авто(?:тест|матиз)", normalized):
        return "aqa"
    if re.search(r"\b(manual qa|qa manual)\b", normalized) or ("ручн" in normalized and "тест" in normalized):
        return "qa_manual"
    if re.search(r"\bqa\b", normalized) or "тестиров" in normalized:
        return "qa_manual"
    if re.search(r"\b(fullstack|full stack|full-stack|bitrix)\b", normalized):
        return "fullstack"
    if re.search(r"\b(dotnet|\.net|c#|csharp)\b", normalized):
        return "dotnet"
    if re.search(r"\b(angular|vue)\b", normalized):
        return "frontend_other"
    if re.search(r"\b(react|frontend|front end|front)\b", normalized) or "фронт" in normalized:
        return "react"
    if re.search(r"\bjava\b(?!\s*script)", normalized):
        return "java"
    if re.search(r"\b(go|golang)\b", normalized):
        return "go"
    if re.search(r"\bpython\b", normalized) or "питон" in normalized:
        return "python"
    if re.search(r"\bphp\b", normalized):
        return "php"
    if re.search(r"\b(devops|sre)\b", normalized) or "сист админ" in normalized or "системн админ" in normalized:
        return "devops"
    if re.search(r"\b(project manager|product owner|product manager|pm|po|scrum master)\b", normalized):
        return "pm"
    if "руководител" in normalized and "проект" in normalized:
        return "pm"
    if re.search(r"\bux\s*ui\b|\bui\s*ux\b", normalized) or "дизайн" in normalized or "designer" in normalized:
        return "uxui"
    return None


def _business_family_from_text(text_value: Any, *, compact_only: bool = False) -> Optional[str]:
    text = f" {_family_normalize_text(text_value)} "
    if not text.strip():
        return None
    if compact_only and len(text.split()) > 8:
        return None
    checks: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("aqa", (" aqa ", "автотест", "автоматизатор", "sdet")),
        ("qa_manual", ("manual qa", "qa manual", "ручн", "тестиров")),
        ("data_engineer", ("data engineer", " dwh ", " etl ", " spark ", " airflow ", " clickhouse ", " greenplum ", " hdfs ")),
        ("data_science", ("data scientist", " nlp ", " ml ", " llm ", "pytorch", "tensorflow", "langchain", " rag ", "ai инженер", "ии инженер")),
        ("dotnet", (" dotnet ", " .net ", " c# ", " csharp ")),
        ("java", (" java ", " spring ", " camunda ")),
        ("go", (" go ", " golang ")),
        ("react", (" react ",)),
        ("frontend_other", (" angular ", " vue ")),
        ("uxui", (" ux ", " ui ", " ux ui ", " ui ux ", " figma ", "дизайн", "прототип")),
        ("devops", (" devops ", " sre ", " linux ", " docker ", " kubernetes ", " k8s ", " terraform ", " ansible ")),
        ("pm", (" рп ", "project manager", "scrum", "kanban", "agile")),
        ("python", (" python ", "питон")),
        ("php", (" php ",)),
        ("sap", (" sap ", " abap ")),
        ("1c", (" 1c ",)),
    )
    for family, markers in checks:
        if any(marker in text for marker in markers):
            return family
    return None


def _is_vacancy_digest_noise(entity: dict[str, Any]) -> bool:
    text = _family_normalize_text(
        " ".join(
            [
                _family_readable_text(entity.get("role")),
                _family_readable_text(entity.get("description")),
                _family_readable_text(entity.get("original_text")),
            ]
        )
    )
    return any(marker in text for marker in _VACANCY_DIGEST_MARKERS)


_QA_FAMILIES = {"qa_manual", "aqa"}


def _refine_vacancy_frontend_family(
    family: Optional[str],
    *,
    role: Any,
    stack_text: str,
    original: str,
    description: str,
) -> Optional[str]:
    if family != "react":
        return family
    combined = f" {_family_normalize_text(' '.join([str(role or ''), stack_text, original, description]))} "
    has_react = " react " in combined or " reactjs " in combined
    has_other_frontend = " vue " in combined or " angular " in combined
    if has_other_frontend and not has_react:
        return "frontend_other"
    return family


def _business_family_for_entity(entity_or_hit: Any, *, entity_kind: str) -> Optional[str]:
    entity = dict(entity_or_hit) if isinstance(entity_or_hit, dict) else {"stack": entity_or_hit}
    if entity_kind == "VACANCY" and _is_vacancy_digest_noise(entity):
        return "noise"

    role = entity.get("role")
    stack_text = " ".join(_family_iter_texts(entity.get("stack")))
    original = _family_readable_text(entity.get("original_text"))
    description = _family_readable_text(entity.get("description"))
    plain_role_family = _business_family_from_plain_role(role)
    role_guess = plain_role_family or _business_family_from_role(role)
    # Python/Java JD that mentions pytest must stay a developer vacancy.
    # QA detection is allowed only when the role itself is QA or unknown.
    if entity_kind == "VACANCY":
        qa_track = _qa_track_for_entity(entity, include_stack=False)
        if qa_track and (not role_guess or role_guess in _QA_FAMILIES):
            return qa_track

    if plain_role_family:
        if entity_kind == "VACANCY":
            return _refine_vacancy_frontend_family(
                plain_role_family, role=role, stack_text=stack_text, original=original, description=description
            )
        return plain_role_family

    role_family = _business_family_from_role(role)
    if original:
        first_lines = "\n".join(line for line in original.splitlines()[:6] if line.strip())
        plain_role_family = _business_family_from_plain_role(first_lines)
        if plain_role_family:
            if entity_kind == "VACANCY":
                return _refine_vacancy_frontend_family(
                    plain_role_family, role=role, stack_text=stack_text, original=original, description=description
                )
            return plain_role_family

    if entity_kind == "VACANCY" and role_family == "qa_manual":
        combined = f" {_family_normalize_text(' '.join([str(role or ''), stack_text, original, description]))} "
        role_norm = f" {_family_normalize_text(_family_role_head(role))} "
        has_manual_role = " ручн" in role_norm or " manual " in role_norm
        has_automation = any(
            marker in combined
            for marker in (
                " автоматизац",
                " автоматиз",
                " автотест",
                " автоест",
                " test automation ",
                " selenium ",
                " playwright ",
                " cypress ",
                " sdet ",
            )
        )
        if has_automation and not has_manual_role:
            return "aqa"
    if entity_kind == "VACANCY" and role_family == "react":
        return _refine_vacancy_frontend_family(
            role_family, role=role, stack_text=stack_text, original=original, description=description
        )
    if role_family:
        return role_family

    if original:
        first_lines = "\n".join(line for line in original.splitlines()[:6] if line.strip())
        role_family = _business_family_from_role(first_lines)
        if role_family:
            return role_family

    if entity_kind == "BENCH":
        family = _business_family_from_plain_stack(" ".join([str(role or ""), stack_text]))
        if family:
            return family
        family = _business_family_from_text(" ".join([str(role or ""), stack_text]), compact_only=True)
        if family:
            return family
    if entity_kind == "VACANCY":
        # Language in the stack (Python for AQA, JS for frontend) must not
        # override the actual vacancy family from the body text.
        body_family = _business_family_from_role(" ".join([str(role or ""), original, description]))
        if body_family:
            return body_family
    family = _business_family_from_plain_stack(" ".join([stack_text, original, description]))
    if family:
        return family
    return _business_family_from_text(" ".join([stack_text, original]), compact_only=False)


def _qa_track_for_entity(entity_or_hit: Any, *, include_stack: bool = False) -> Optional[str]:
    entity = _coerce_match_entity(entity_or_hit)
    role_guess = _business_family_from_plain_role(entity.get("role")) or _business_family_from_role(entity.get("role"))
    if role_guess and role_guess not in _QA_FAMILIES:
        return None
    values = [
        entity.get("role"),
        entity.get("description"),
        entity.get("original_text"),
        entity.get("source_display"),
    ]
    if include_stack:
        values.insert(1, " ".join(_family_iter_texts(entity.get("stack"))))
    role_text = f" {_family_normalize_text(entity.get('role'))} "
    role_plain = f" {_plain_family_normalize(entity.get('role'))} "
    combined_text = f" {_family_normalize_text(' '.join(str(value or '') for value in values))} "
    combined_plain = f" {_plain_family_normalize(' '.join(str(value or '') for value in values))} "

    def has_auto(text_value: str, plain_value: str) -> bool:
        return bool(
            re.search(r"\b(aqa|sdet|test automation|automation qa|auto qa|qa auto|automation engineer)\b", plain_value)
            or re.search(r"\b(selenium|playwright|cypress)\b", plain_value)
            or re.search(r"авто\s*qa", text_value)
            or "\u0430\u0432\u0442\u043e\u0442\u0435\u0441\u0442" in text_value
            or "\u0430\u0432\u0442\u043e\u043c\u0430\u0442\u0438\u0437" in text_value
        )

    def has_manual(text_value: str, plain_value: str) -> bool:
        return bool(
            re.search(r"\b(manual qa|qa manual|manual testing|manual tester)\b", plain_value)
            or ("\u0440\u0443\u0447\u043d" in text_value and "\u0442\u0435\u0441\u0442" in text_value)
        )

    if has_auto(role_text, role_plain):
        return "aqa"
    if has_manual(role_text, role_plain):
        return "qa_manual"
    auto = has_auto(combined_text, combined_plain)
    manual = has_manual(combined_text, combined_plain)
    if auto and not manual:
        return "aqa"
    if manual and not auto:
        return "qa_manual"
    if auto and manual:
        return "qa_manual"
    if re.search(r"\b(qa|tester)\b", combined_plain) or "\u0442\u0435\u0441\u0442\u0438\u0440\u043e\u0432" in combined_text:
        return "qa_manual"
    return None


def _business_family_gate(required_entity: Any, candidate_entity: Any, *, required_kind: str, candidate_kind: str) -> dict[str, Any]:
    required_qa_track = _qa_track_for_entity(required_entity)
    candidate_qa_track = _qa_track_for_entity(candidate_entity)
    if required_qa_track and candidate_qa_track and required_qa_track != candidate_qa_track:
        return {
            "passes": False,
            "required_family": required_qa_track,
            "candidate_family": candidate_qa_track,
            "reason": "qa_track_mismatch",
        }
    required_family = _business_family_for_entity(required_entity, entity_kind=required_kind)
    candidate_family = _business_family_for_entity(candidate_entity, entity_kind=candidate_kind)
    if not required_family or not candidate_family:
        return {
            "passes": False,
            "required_family": required_family,
            "candidate_family": candidate_family,
            "reason": "family_unknown",
        }
    if required_family not in _FAMILY_MATCHABLE:
        return {"passes": False, "required_family": required_family, "candidate_family": candidate_family}
    return {
        "passes": required_family == candidate_family,
        "required_family": required_family,
        "candidate_family": candidate_family,
    }


>>>>>>> gitlab-backend/master
def _catalog_primary_label(profile: dict[str, list[str]]) -> Optional[str]:
    for value in profile.get("primary") or []:
        candidate = str(value or "").strip()
        if candidate.startswith("profile_"):
            return candidate
    return None


<<<<<<< HEAD
def _role_family_from_text(text_value: Any) -> Optional[str]:
    text = _repair_text_value(text_value)
    if not text:
        return None
    profile = detect_primary_catalog_profile(text)
    if profile:
        family = _PRIMARY_ROLE_FAMILY.get(str(profile.get("id") or "").strip())
        if family:
            return family
    primary_labels = _primary_labels_for_text(text)
    for label in primary_labels:
        family = _PRIMARY_ROLE_FAMILY.get(label)
        if family:
            return family
    for family, pattern in _ROLE_FAMILY_PATTERNS:
        if pattern.search(text):
            return family
    return None


def _entity_role_family(entity_or_stack: Any, profile: Optional[dict[str, list[str]]] = None) -> Optional[str]:
    entity = _coerce_match_entity(entity_or_stack)
    if profile:
        primary_values = profile.get("primary") or []
        for value in primary_values:
            family = _PRIMARY_ROLE_FAMILY.get(str(value or "").strip())
            if family:
                return family
    for value in (
        entity.get("role"),
        entity.get("canonical_role"),
        entity.get("description"),
        entity.get("original_text"),
    ):
        family = _role_family_from_text(value)
        if family:
            return family
    return None


def _passes_profession_family_guard(required_entity: Any, candidate_entity: Any, details: dict[str, Any]) -> bool:
    required_family = _entity_role_family(required_entity, details.get("required_profile"))
    candidate_family = _entity_role_family(candidate_entity, details.get("candidate_profile"))
    if not required_family or not candidate_family:
        return True
    return required_family == candidate_family


def _passes_primary_role_guard(details: dict[str, Any]) -> bool:
    required_primary = {
        str(value or "").strip()
        for value in (details.get("required_profile", {}).get("primary") or [])
        if str(value or "").strip()
    }
    candidate_primary = {
        str(value or "").strip()
        for value in (details.get("candidate_profile", {}).get("primary") or [])
        if str(value or "").strip()
    }
    if not required_primary or not candidate_primary:
        return True
    if required_primary & candidate_primary:
        return True

    required_families = {_PRIMARY_ROLE_FAMILY.get(value) for value in required_primary}
    candidate_families = {_PRIMARY_ROLE_FAMILY.get(value) for value in candidate_primary}
    required_families.discard(None)
    candidate_families.discard(None)
    if required_families and candidate_families and required_families != candidate_families:
        return False

    strict_analyst_roles = {
        "dataanalyst",
        "systemanalyst",
        "businessanalyst",
        "profile_15",  # Data Analyst / BI Analyst
        "profile_17",  # Data Engineer / DWH Engineer
        "profile_18",  # System analyst
        "profile_20",  # Business analyst
        "profile_21",  # DWH analyst
    }
    developer_roles = {
        "java", "python", "php", "go", "nodejs", "react", "angular", "vue",
        "flutter", "reactnative", "android", "ios", "swift", "kotlin",
        "dotnet", "cplusplus", "c", "salesforce", "1c", "sap",
    }
    if required_primary & strict_analyst_roles and candidate_primary & developer_roles:
        return False
    if required_primary & developer_roles and candidate_primary & strict_analyst_roles:
        return False
    if required_primary & strict_analyst_roles and candidate_primary & strict_analyst_roles:
        return bool(required_primary & candidate_primary)
    return True


=======
>>>>>>> gitlab-backend/master
def _meaningful_stack_tokens(profile: dict[str, list[str]]) -> set[str]:
    tokens: set[str] = set()
    for value in profile.get("primary") or []:
        candidate = str(value or "").strip()
        if candidate and not candidate.startswith("profile_"):
            tokens.add(candidate)
    for bucket in ("secondary", "tooling"):
        for value in profile.get(bucket) or []:
            candidate = str(value or "").strip()
            if candidate:
                tokens.add(candidate)
    return tokens


def _stack_match_details(required_entity: Any, candidate_entity: Any, *, required_kind: str = "GENERIC", candidate_kind: str = "GENERIC") -> dict[str, Any]:
    required_profile = _build_stack_profile(required_entity, entity_kind=required_kind)
    candidate_profile = _build_stack_profile(candidate_entity, entity_kind=candidate_kind)
    required_catalog = _catalog_primary_label(required_profile)
    candidate_catalog = _catalog_primary_label(candidate_profile)
    required_meaningful = _meaningful_stack_tokens(required_profile)
    candidate_meaningful = _meaningful_stack_tokens(candidate_profile)
    meaningful_overlap = sorted(required_meaningful & candidate_meaningful)
    has_explicit_stack = bool(required_meaningful and candidate_meaningful)
    if required_catalog and candidate_catalog:
        overlap = sorted({required_catalog} & {candidate_catalog} - {None})
<<<<<<< HEAD
        return {
            "passes": bool(required_catalog and candidate_catalog and overlap),
=======
        catalog_passes = bool(required_catalog and candidate_catalog and overlap)
        if has_explicit_stack and not meaningful_overlap:
            catalog_passes = False
        return {
            "passes": catalog_passes,
>>>>>>> gitlab-backend/master
            "required_profile": required_profile,
            "candidate_profile": candidate_profile,
            "overlap": meaningful_overlap or overlap,
            "required_catalog": required_catalog,
            "candidate_catalog": candidate_catalog,
            "meaningful_overlap": meaningful_overlap,
<<<<<<< HEAD
=======
            "required_meaningful": sorted(required_meaningful),
            "candidate_meaningful": sorted(candidate_meaningful),
>>>>>>> gitlab-backend/master
            "required_meaningful_count": len(required_meaningful),
            "candidate_meaningful_count": len(candidate_meaningful),
        }
    required_primary = set(required_profile["primary"])
    candidate_primary = set(candidate_profile["primary"])
    overlap = required_primary & candidate_primary
    return {
        "passes": bool(required_primary and candidate_primary and overlap),
        "required_profile": required_profile,
        "candidate_profile": candidate_profile,
        "overlap": meaningful_overlap or sorted(overlap),
        "required_catalog": None,
        "candidate_catalog": None,
        "meaningful_overlap": meaningful_overlap,
<<<<<<< HEAD
=======
        "required_meaningful": sorted(required_meaningful),
        "candidate_meaningful": sorted(candidate_meaningful),
>>>>>>> gitlab-backend/master
        "required_meaningful_count": len(required_meaningful),
        "candidate_meaningful_count": len(candidate_meaningful),
    }


<<<<<<< HEAD
def _normalize_grade(value: Any) -> Optional[str]:
    candidate = str(value or "").strip().lower()
    if not candidate:
        return None
    if "middle+" in candidate or "middle +" in candidate or "mid+" in candidate or "мидл+" in candidate:
        return "middle+"
    if "middle-" in candidate or "middle -" in candidate or "mid-" in candidate or "мидл-" in candidate:
        return "middle-"
    if "middle" in candidate or "mid" in candidate or "мидл" in candidate:
        return "middle"
    if "senior" in candidate or "sen" in candidate or "сеньор" in candidate:
        return "senior"
    if "junior" in candidate or "jun" in candidate or "джун" in candidate:
        return "junior"
    if "lead" in candidate or "лид" in candidate:
        return "lead"
    if "architect" in candidate or "архитект" in candidate:
        return "architect"
    if "head" in candidate:
        return "head"
    if "staff" in candidate:
        return "staff"
    if "principal" in candidate:
        return "principal"
    if "intern" in candidate or "стаж" in candidate:
        return "intern"
    return None


def _entity_text_values(entity_or_hit: Any) -> list[str]:
    entity = _coerce_match_entity(entity_or_hit)
    values: list[Any] = [
        entity.get("role"),
        entity.get("canonical_role"),
        entity.get("stack"),
        entity.get("grade"),
        entity.get("description"),
        entity.get("original_text"),
        entity.get("source_display"),
    ]
    source_meta = entity.get("source_meta")
    if isinstance(source_meta, dict):
        values.extend([source_meta.get("normalized_text"), source_meta.get("source_display")])
        structured = source_meta.get("structured_fields")
        row_map = source_meta.get("row_map")
        if isinstance(structured, dict):
            values.extend(structured.values())
        if isinstance(row_map, dict):
            values.extend(row_map.values())
    texts: list[str] = []
    for value in values:
        for text in _iter_match_texts(value):
            texts.append(text)
            repaired = _repair_text_value(text)
            if repaired and repaired != text:
                texts.append(repaired)
    return texts


def _grade_level_from_entity(entity_or_hit: Any) -> Optional[int]:
    entity = _coerce_match_entity(entity_or_hit)
    candidates: list[Any] = [entity.get("grade")]
    candidates.extend(_entity_text_values(entity))
    levels: list[int] = []
    for value in candidates:
        grade = _normalize_grade(value)
        if grade:
            levels.append(_GRADE_LEVELS[grade])
    return max(levels) if levels else None


def _minimum_required_grade_from_full_text(entity_or_hit: Any) -> Optional[int]:
    text_value = " ".join(_entity_text_values(entity_or_hit)).lower()
    if not text_value:
        return None
    strict_lead = (
        r"\b(?:strictly|only|exactly)\s+lead\b",
        r"\blead\s+only\b",
        r"\bnot\s+below\s+lead\b",
        r"\bno\s+lower\s+than\s+lead\b",
        r"\bне\s+ниже\s+lead\b",
        r"\bстрого\s+lead\b",
        r"\bтолько\s+lead\b",
    )
    strict_senior = (
        r"\b(?:strictly|only|exactly)\s+senior\b",
        r"\bsenior\s+only\b",
        r"\bsenior\+\b",
        r"\bnot\s+below\s+senior\b",
        r"\bno\s+lower\s+than\s+senior\b",
        r"\bне\s+ниже\s+senior\b",
        r"\bстрого\s+senior\b",
        r"\bтолько\s+senior\b",
        r"\bстрого\s+сеньор\w*\b",
        r"\bтолько\s+сеньор\w*\b",
        r"\bне\s+ниже\s+сеньор\w*\b",
    )
    if any(re.search(pattern, text_value, flags=re.IGNORECASE) for pattern in strict_lead):
        return _GRADE_LEVELS["lead"]
    if any(re.search(pattern, text_value, flags=re.IGNORECASE) for pattern in strict_senior):
        return _GRADE_LEVELS["senior"]
    return None


def _passes_strict_grade_requirement(required_entity: Any, candidate_entity: Any) -> bool:
    minimum_grade = _minimum_required_grade_from_full_text(required_entity)
    if minimum_grade is None:
        return True
    candidate_grade = _grade_level_from_entity(candidate_entity)
    if candidate_grade is None:
        return False
    return candidate_grade >= minimum_grade
=======
def _apply_business_family_overlap(details: dict[str, Any], family_gate: dict[str, Any]) -> dict[str, Any]:
    required_family = str(family_gate.get("required_family") or "").strip()
    candidate_family = str(family_gate.get("candidate_family") or "").strip()
    if not required_family or required_family != candidate_family:
        return details

    strict_core = _STRICT_FAMILY_CORE_TOKENS.get(required_family) or set()
    required_core = {token for token in (details.get("required_meaningful") or []) if token in strict_core}
    overlap_core = {token for token in (details.get("meaningful_overlap") or []) if token in strict_core}
    if required_core and not overlap_core:
        return details

    family_token = f"family:{required_family}"
    updated = dict(details)
    required_profile = {**(updated.get("required_profile") or {})}
    candidate_profile = {**(updated.get("candidate_profile") or {})}
    required_profile["primary"] = _unique_keep_order([*(required_profile.get("primary") or []), family_token])
    candidate_profile["primary"] = _unique_keep_order([*(candidate_profile.get("primary") or []), family_token])
    updated["required_profile"] = required_profile
    updated["candidate_profile"] = candidate_profile

    # Ярлыки направления у вакансии и кандидата почти никогда не совпадают буквально
    # (в вакансии «javascript», у кандидата «react»), хотя это одно и то же направление.
    # Совпадение роли уже оценено primary_score, поэтому такие ярлыки сворачиваем
    # в один family-токен: иначе они висят непокрытым требованием и рушат оценку стека.
    family_labels = {
        str(token).strip()
        for profile in (details.get("required_profile") or {}, details.get("candidate_profile") or {})
        for token in (profile.get("primary") or [])
        if str(token).strip() and not str(token).strip().startswith("profile_")
    }

    def _collapse_family_tokens(tokens: Any) -> list[str]:
        kept: list[str] = []
        for token in tokens or []:
            raw = str(token).strip()
            if not raw or raw.startswith("family:") or raw.startswith("profile_"):
                continue
            if raw in family_labels or raw in _NON_SPECIFIC_TECH_TOKENS or raw in _GENERIC_BENCH_BUCKET_MARKERS:
                continue
            token_families = _all_plain_stack_families(raw)
            if token_families and required_family not in token_families:
                continue
            if not token_families:
                continue
            kept.append(token)
        return _unique_keep_order([*kept, family_token])

    overlap = _collapse_family_tokens(updated.get("overlap"))
    meaningful_overlap = _collapse_family_tokens(updated.get("meaningful_overlap"))
    required_meaningful = _collapse_family_tokens(updated.get("required_meaningful"))
    candidate_meaningful = _collapse_family_tokens(updated.get("candidate_meaningful"))
    updated["passes"] = True
    updated["overlap"] = overlap
    updated["meaningful_overlap"] = meaningful_overlap
    updated["required_meaningful"] = required_meaningful
    updated["candidate_meaningful"] = candidate_meaningful
    updated["required_meaningful_count"] = len(required_meaningful)
    updated["candidate_meaningful_count"] = len(candidate_meaningful)
    return updated


def _normalize_grade(value: Any) -> Optional[str]:
    return normalize_grade_key(value)
>>>>>>> gitlab-backend/master


def _grade_match_score(left_grade: Any, right_grade: Any) -> float:
    left = _normalize_grade(left_grade)
    right = _normalize_grade(right_grade)
    if not left:
<<<<<<< HEAD
        return 0.45
    if not right:
        return 0.45
=======
        return 0.2
    if not right:
        return 0.2
    # _GRADE_LEVELS считает полушаги (Middle -> Middle+ -> Senior- -> Senior),
    # поэтому соседние «полные» грейды отличаются на 2, а не на 1.
>>>>>>> gitlab-backend/master
    diff = abs(_GRADE_LEVELS[left] - _GRADE_LEVELS[right])
    if diff == 0:
        return 1.0
    if diff == 1:
<<<<<<< HEAD
        return 0.55
    if diff == 2:
        return 0.25
    return 0.1


def _passes_seniority_guard(required_entity: Any, candidate_entity: Any) -> bool:
    required_level = _grade_level_from_entity(required_entity)
    candidate_level = _grade_level_from_entity(candidate_entity)
    if required_level is None or candidate_level is None:
        return True
    return candidate_level >= required_level
=======
        return 0.7
    if diff == 2:
        return 0.45
    return 0.0
>>>>>>> gitlab-backend/master


def _rate_anchor(entity_or_hit: Any) -> Optional[float]:
    entity = _coerce_match_entity(entity_or_hit)
    for key in ("rate_max", "rate_min"):
        value = entity.get(key)
        if isinstance(value, (int, float)) and value > 0:
            return float(value)
        if isinstance(value, str):
            digits = re.sub(r"[^\d.]+", "", value)
            if digits:
                try:
                    parsed = float(digits)
                except ValueError:
                    continue
                if parsed > 0:
                    return parsed
    return None


<<<<<<< HEAD
=======
def _partner_rate_margin_percent(entity_or_hit: Any) -> float:
    entity = _coerce_match_entity(entity_or_hit)
    if _truthy(entity.get("is_own_bench_source")) or _truthy(entity.get("is_internal")):
        return 0.0
    raw_value = entity.get("_partner_rate_margin_percent") or entity.get("partner_rate_margin_percent")
    try:
        margin = float(str(raw_value or "0").replace(",", "."))
    except (TypeError, ValueError):
        return 0.0
    return max(0.0, min(margin, 100.0))


def _specialist_budget_rate_anchor(specialist: Any) -> Optional[float]:
    ask = _rate_anchor(specialist)
    if not ask:
        return ask
    margin = _partner_rate_margin_percent(specialist)
    return ask * (1.0 + margin / 100.0) if margin > 0 else ask


def _is_own_bench_source(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    return _truthy(entity.get("is_own_bench_source")) or _truthy(entity.get("is_internal"))


def _is_talentix_reserve_source(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    source_meta = entity.get("source_meta") if isinstance(entity.get("source_meta"), dict) else {}
    values = [
        entity.get("source_display"),
        entity.get("description"),
        entity.get("original_text"),
        entity.get("source_url"),
        source_meta.get("source_display") if isinstance(source_meta, dict) else None,
        source_meta.get("external_url") if isinstance(source_meta, dict) else None,
        source_meta.get("source_url") if isinstance(source_meta, dict) else None,
    ]
    haystack = " ".join(str(value or "") for value in values).lower()
    return bool(re.search(r"talentix|talantix|талантикс", haystack))


def _rate_limit_for_specialist(vacancy: Any, specialist: Any) -> Optional[float]:
    budget = _rate_anchor(vacancy)
    if not budget:
        return None
    if _is_own_bench_source(specialist):
        return budget + 200.0
    if _is_talentix_reserve_source(specialist):
        return budget
    return max(0.0, budget - 300.0)


def _read_partner_rate_margin_percent(engine) -> float:
    try:
        raw_value = get_effective_setting(engine, PARTNER_RATE_MARGIN_PERCENT_KEY, "PARTNER_RATE_MARGIN_PERCENT", "0")
        margin = float(str(raw_value or "0").replace(",", "."))
    except Exception:
        return 0.0
    return max(0.0, min(margin, 100.0))


def _attach_partner_rate_margin(engine, specialists: list[dict[str, Any]]) -> list[dict[str, Any]]:
    margin = _read_partner_rate_margin_percent(engine)
    return _attach_partner_rate_margin_value(specialists, margin)


def _attach_partner_rate_margin_value(specialists: list[dict[str, Any]], margin: float) -> list[dict[str, Any]]:
    if margin <= 0:
        return specialists
    enriched: list[dict[str, Any]] = []
    for item in specialists:
        next_item = dict(item)
        if not _truthy(next_item.get("is_own_bench_source")) and not _truthy(next_item.get("is_internal")):
            next_item["_partner_rate_margin_percent"] = margin
        enriched.append(next_item)
    return enriched


>>>>>>> gitlab-backend/master
def _budget_alignment_score(budget: Optional[float], ask: Optional[float]) -> float:
    if not budget or not ask:
        return 0.0
    if ask <= budget:
        return 1.0
    overflow = (ask - budget) / max(budget, 1.0)
    if overflow <= 0.10:
        return 0.6
    if overflow <= 0.25:
        return 0.25
    return 0.0


<<<<<<< HEAD
def _rates_are_comparable(left: Optional[float], right: Optional[float]) -> bool:
    if not left or not right:
        return False
    smaller = min(left, right)
    larger = max(left, right)
    return smaller > 0 and (larger / smaller) <= 10


def _passes_rate_guard(budget: Optional[float], ask: Optional[float]) -> bool:
    if not _rates_are_comparable(budget, ask):
        return True
    if ask <= budget:
        return True
    return (ask - budget) / max(budget, 1.0) <= 0.25


def _parse_datetime_value(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _vacancy_activity_datetime(entity_or_hit: Any) -> Optional[datetime]:
    entity = _coerce_match_entity(entity_or_hit)
    for key in ("published_at", "message_date", "created_at", "updated_at"):
        parsed = _parse_datetime_value(entity.get(key))
        if parsed:
            return parsed
    source_meta = entity.get("source_meta")
    if isinstance(source_meta, dict):
        for key in ("message_date", "published_at", "created_at"):
            parsed = _parse_datetime_value(source_meta.get(key))
            if parsed:
                return parsed
    return None


def _is_recent_vacancy(entity_or_hit: Any, *, max_age_days: int = VACANCY_MAX_AGE_DAYS) -> bool:
    activity_at = _vacancy_activity_datetime(entity_or_hit)
    if activity_at is None:
        return True
    now = datetime.now(activity_at.tzinfo or timezone.utc)
    return activity_at >= now - timedelta(days=max_age_days)
=======
def _rate_fits_budget(vacancy: Any, specialist: Any) -> bool:
    ask = _rate_anchor(specialist)
    limit = _rate_limit_for_specialist(vacancy, specialist)
    if not limit or not ask:
        return True
    return ask <= limit


def _rate_fits_budget_strict(vacancy: Any, specialist: Any) -> bool:
    ask = _rate_anchor(specialist)
    limit = _rate_limit_for_specialist(vacancy, specialist)
    return bool(limit and ask and ask <= limit)


def _has_required_role(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    role = str(entity.get("role") or "").strip().lower()
    return bool(role and role not in {"unknown", "none", "null", "n/a", "-", "вЂ”"})


def _strict_grade_required(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    text_value = " ".join(
        str(entity.get(key) or "")
        for key in ("role", "description", "original_text", "source_display")
    ).lower()
    return bool(re.search(r"\bstrict(?:ly)?\b|строго|только\s+senior|именно\s+senior", text_value))


def _stage_one_gate(required: Any, candidate: Any, details: dict[str, Any], *, vacancy: Any, specialist: Any) -> dict[str, Any]:
    primary_score = _primary_role_score(details)
    if primary_score <= 0.0:
        return {"passes": False, "reason": "role_mismatch", "primary_score": primary_score, "grade_score": 0.0, "rate_score": 0.0}

    required_grade = _normalize_grade(_coerce_match_entity(required).get("grade"))
    candidate_grade = _normalize_grade(_coerce_match_entity(candidate).get("grade"))
    # Неуказанный грейд — это неизвестность, а не несовпадение: такой кандидат
    # идёт со штрафом, но остаётся в выдаче.
    grade_unknown = not required_grade or not candidate_grade
    grade_score = 0.5 if grade_unknown else _grade_match_score(required_grade, candidate_grade)
    if grade_score <= 0.0:
        return {"passes": False, "reason": "grade_mismatch", "primary_score": primary_score, "grade_score": grade_score, "rate_score": 0.0}
    if _strict_grade_required(required) and grade_score < 1.0 and not grade_unknown:
        return {"passes": False, "reason": "strict_grade_mismatch", "primary_score": primary_score, "grade_score": grade_score, "rate_score": 0.0}

    budget = _rate_anchor(vacancy)
    ask = _specialist_budget_rate_anchor(specialist)
    if budget and ask and not _rate_fits_budget_strict(vacancy, specialist):
        return {"passes": False, "reason": "rate_mismatch", "primary_score": primary_score, "grade_score": grade_score, "rate_score": 0.0}

    rate_score = _budget_alignment_score(budget, ask)

    return {"passes": True, "reason": "ok", "primary_score": primary_score, "grade_score": grade_score, "rate_score": rate_score}
>>>>>>> gitlab-backend/master


def _ascending_rate_tiebreak(value: Any) -> float:
    rate = _rate_anchor(value)
    return float("-inf") if not rate else -rate


<<<<<<< HEAD
=======
def _source_priority(entity_or_hit: Any) -> int:
    if _is_own_bench_source(entity_or_hit):
        return 3
    if _is_talentix_reserve_source(entity_or_hit):
        return 2
    return 1


def prefer_own_bench_hits(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Сначала наш бенч, затем партнёры; порядок внутри группы не меняем."""
    own_hits: list[dict[str, Any]] = []
    partner_hits: list[dict[str, Any]] = []
    for hit in hits or []:
        if _is_own_bench_source(hit):
            own_hits.append(hit)
        else:
            partner_hits.append(hit)
    return [*own_hits, *partner_hits]


>>>>>>> gitlab-backend/master
def _location_tokens(value: Any) -> set[str]:
    text_value = str(value or "").strip().lower()
    if not text_value:
        return set()
    tokens: set[str] = set()
    for part in re.split(r"[\s,;/|]+", text_value):
        norm = _normalize_match_token(part)
<<<<<<< HEAD
        if norm:
=======
        # Числа в поле локации — это мусор из таблиц (чаще всего ставка), а не место.
        if norm and re.search(r"[a-zа-яё]", norm):
>>>>>>> gitlab-backend/master
            tokens.add(norm)
    return tokens


def _location_match_score(left_value: Any, right_value: Any) -> float:
    left_tokens = _location_tokens(left_value)
    right_tokens = _location_tokens(right_value)
    if not left_tokens or not right_tokens:
        return 0.0
    if left_tokens & right_tokens:
        return 1.0
    if (_REMOTE_LOCATION_TOKENS & left_tokens) and (_REMOTE_LOCATION_TOKENS & right_tokens):
        return 1.0
    if (_RUSSIA_LOCATION_TOKENS & left_tokens) and (_RUSSIA_LOCATION_TOKENS & right_tokens):
        return 0.5
    return 0.0


<<<<<<< HEAD
=======
def _strict_location_required(entity_or_hit: Any) -> bool:
    entity = _coerce_match_entity(entity_or_hit)
    text_value = " ".join(
        str(entity.get(key) or "")
        for key in ("location", "description", "original_text", "source_display")
    ).lower()
    if not text_value.strip():
        return False
    if not _location_tokens(entity.get("location")):
        return False
    # Слова «обязательно/строго/только» встречаются почти в каждом описании требований,
    # поэтому жёсткий гейт включаем только при явном требовании присутствия на месте.
    return bool(re.search(r"\b(onsite|on-site|on site|must\s+be\s+in|relocation\s+required)\b|офис|на месте|переезд", text_value))


def _mandatory_location_compatible(vacancy: Any, specialist: Any) -> bool:
    if not _strict_location_required(vacancy):
        return True
    # Неизвестная локация кандидата — это неизвестность, а не конфликт: такой кандидат
    # остаётся в выдаче со штрафом по location_score.
    if not _location_tokens(_coerce_match_entity(specialist).get("location")):
        return True
    return _location_match_score(_coerce_match_entity(vacancy).get("location"), _coerce_match_entity(specialist).get("location")) > 0.0


>>>>>>> gitlab-backend/master
def _extract_work_format_tokens(entity_or_hit: Any) -> set[str]:
    entity = _coerce_match_entity(entity_or_hit)
    values = (
        entity.get("location"),
        entity.get("description"),
        entity.get("original_text"),
        entity.get("source_display"),
    )
    tokens: set[str] = set()
    for value in values:
        text_value = str(value or "").strip()
        if not text_value:
            continue
        for label, pattern in _WORK_FORMAT_PATTERNS:
            if pattern.search(text_value):
                tokens.add(label)
    return tokens


def _work_format_compatible(left_entity: Any, right_entity: Any) -> bool:
    left_formats = _extract_work_format_tokens(left_entity)
    right_formats = _extract_work_format_tokens(right_entity)
    if not left_formats or not right_formats:
        return True
    return bool(left_formats & right_formats)


def _secondary_overlap_score(required_profile: dict[str, list[str]], candidate_profile: dict[str, list[str]]) -> float:
    required = set(required_profile.get("secondary") or [])
    candidate = set(candidate_profile.get("secondary") or [])
    if not required or not candidate:
        return 0.0
    overlap = required & candidate
    if not overlap:
        return 0.0
    return min(1.0, len(overlap) / max(1, min(len(required), 3)))


<<<<<<< HEAD
def _full_text_tokens(entity_or_hit: Any) -> set[str]:
    entity = _coerce_match_entity(entity_or_hit)
    texts: list[str] = []
    for value in (
        entity.get("role"),
        entity.get("canonical_role"),
        entity.get("stack"),
        entity.get("description"),
        entity.get("original_text"),
        entity.get("source_display"),
    ):
        texts.extend(_iter_match_texts(value))
    tokens: set[str] = set()
    for text in texts:
        for primary in _primary_labels_for_text(text):
            if primary:
                tokens.add(primary)
        for tool in _tooling_labels_for_text(text):
            if tool:
                tokens.add(tool)
        for secondary in _secondary_tokens_for_text(text):
            if secondary and secondary not in _MATCH_SECONDARY_STOPWORDS:
                tokens.add(secondary)
    return {
        token
        for token in tokens
        if token
        and token not in _GENERIC_BENCH_BUCKET_MARKERS
        and token not in _MATCH_SECONDARY_STOPWORDS
    }


def _full_text_overlap_score(required_entity: Any, candidate_entity: Any) -> float:
    required_tokens = _full_text_tokens(required_entity)
    candidate_tokens = _full_text_tokens(candidate_entity)
    if not required_tokens or not candidate_tokens:
        return 0.0
    overlap = required_tokens & candidate_tokens
    if not overlap:
        return 0.0
    specific_overlap = {
        token
        for token in overlap
        if token not in _NON_SPECIFIC_TECH_TOKENS and token not in _GENERIC_BENCH_BUCKET_MARKERS
    }
    weighted_overlap = len(specific_overlap) + 0.35 * (len(overlap) - len(specific_overlap))
    coverage = weighted_overlap / max(1.0, min(float(len(required_tokens)), 10.0))
    precision = weighted_overlap / max(1.0, min(float(len(candidate_tokens)), 14.0))
    return max(0.0, min(1.0, 0.65 * coverage + 0.35 * precision))


=======
>>>>>>> gitlab-backend/master
def _semantic_similarity(hit: dict[str, Any]) -> float:
    value = hit.get("semantic_sim", hit.get("sim"))
    try:
        sim = float(value or 0.0)
    except (TypeError, ValueError):
        sim = 0.0
    return max(0.0, min(1.0, sim))


def _primary_role_score(details: dict[str, Any]) -> float:
<<<<<<< HEAD
    if details.get("required_catalog") and details.get("candidate_catalog"):
        return 1.0 if details["required_catalog"] == details["candidate_catalog"] else 0.0
    required_primary = set(details.get("required_profile", {}).get("primary") or [])
    candidate_primary = set(details.get("candidate_profile", {}).get("primary") or [])
=======
    required_primary = set(details.get("required_profile", {}).get("primary") or [])
    candidate_primary = set(details.get("candidate_profile", {}).get("primary") or [])
    if any(str(token).startswith("family:") for token in required_primary & candidate_primary):
        return 0.9
    if details.get("required_catalog") and details.get("candidate_catalog"):
        return 1.0 if details["required_catalog"] == details["candidate_catalog"] else 0.0
>>>>>>> gitlab-backend/master
    return 0.9 if required_primary and candidate_primary and required_primary.intersection(candidate_primary) else 0.0


def _specific_overlap_tokens(details: dict[str, Any]) -> list[str]:
    overlap = details.get("meaningful_overlap") or []
    return [
        token
        for token in overlap
        if token not in _NON_SPECIFIC_TECH_TOKENS and token not in _GENERIC_BENCH_BUCKET_MARKERS
    ]


<<<<<<< HEAD
=======
def _specific_required_tokens(details: dict[str, Any]) -> list[str]:
    required = details.get("required_meaningful") or []
    return [
        token
        for token in required
        if token not in _NON_SPECIFIC_TECH_TOKENS and token not in _GENERIC_BENCH_BUCKET_MARKERS
    ]


>>>>>>> gitlab-backend/master
def _stack_coverage_score(details: dict[str, Any]) -> float:
    overlap_count = len(details.get("meaningful_overlap") or [])
    required_count = int(details.get("required_meaningful_count") or 0)
    candidate_count = int(details.get("candidate_meaningful_count") or 0)
    specific_overlap_count = len(_specific_overlap_tokens(details))
    if required_count <= 0:
        return 0.25 if _primary_role_score(details) > 0 else 0.0
    if specific_overlap_count <= 0:
<<<<<<< HEAD
        if _primary_role_score(details) >= 0.9 and overlap_count > 0:
=======
        if _primary_role_score(details) >= 0.9 and overlap_count > 0 and not _specific_required_tokens(details):
>>>>>>> gitlab-backend/master
            return 0.18
        return 0.0
    coverage = specific_overlap_count / max(1, min(required_count, 4))
    precision = specific_overlap_count / max(1, min(candidate_count, 6))
    score = 0.7 * coverage + 0.3 * precision
    if _primary_role_score(details) >= 0.9:
        score += 0.08
    return max(0.0, min(1.0, score))


def _passes_stack_specificity(details: dict[str, Any]) -> bool:
    if not details.get("passes"):
        return False
    required_primary = set(details.get("required_profile", {}).get("primary") or [])
    candidate_primary = set(details.get("candidate_profile", {}).get("primary") or [])
    if required_primary and not candidate_primary:
        return False
    required_count = int(details.get("required_meaningful_count") or 0)
    overlap_count = len(details.get("meaningful_overlap") or [])
    specific_overlap_count = len(_specific_overlap_tokens(details))
<<<<<<< HEAD
    primary_score = _primary_role_score(details)
    if specific_overlap_count <= 0 and primary_score < 0.9:
        return False
    if required_count >= 4 and overlap_count < 2:
=======
    required_specific_count = len(_specific_required_tokens(details))
    primary_score = _primary_role_score(details)
    has_family_overlap = any(str(token).startswith("family:") for token in details.get("meaningful_overlap") or [])
    if required_specific_count > 0 and specific_overlap_count <= 0:
        return False
    if specific_overlap_count <= 0 and primary_score < 0.9:
        return False
    if required_count >= 4 and overlap_count < 2 and not (has_family_overlap and primary_score >= 0.9):
>>>>>>> gitlab-backend/master
        return False
    if required_count >= 3 and overlap_count < 1:
        return False
    if required_count >= 3 and specific_overlap_count < 2 and primary_score < 0.9:
        return False
    if required_count >= 2 and primary_score <= 0.0:
        return False
    if primary_score <= 0.0 and specific_overlap_count < 2:
        return False
    return True


def _final_business_score(
    *,
    primary_score: float,
    stack_score: float,
    secondary_score: float,
<<<<<<< HEAD
    full_text_score: float,
=======
>>>>>>> gitlab-backend/master
    grade_score: float,
    rate_score: float,
    location_score: float,
    semantic_score: float,
) -> float:
<<<<<<< HEAD
    score = 0.46 * max(0.0, min(1.0, primary_score))
    score += 0.30 * max(0.0, min(1.0, stack_score))
    score += 0.14 * max(0.0, min(1.0, full_text_score))
    score += 0.06 * max(0.0, min(1.0, secondary_score))
    score += 0.02 * max(0.0, min(1.0, grade_score))
    score += 0.01 * max(0.0, min(1.0, rate_score))
    score += 0.01 * max(0.0, min(1.0, location_score))
    score += 0.01 * max(0.0, min(1.0, semantic_score))
    return round(max(0.0, min(1.0, score)), 4)


=======
    score = MATCH_SCORE_WEIGHTS["primary_score"] * max(0.0, min(1.0, primary_score))
    score += MATCH_SCORE_WEIGHTS["stack_score"] * max(0.0, min(1.0, stack_score))
    score += MATCH_SCORE_WEIGHTS["secondary_score"] * max(0.0, min(1.0, secondary_score))
    score += MATCH_SCORE_WEIGHTS["grade_score"] * max(0.0, min(1.0, grade_score))
    score += MATCH_SCORE_WEIGHTS["rate_score"] * max(0.0, min(1.0, rate_score))
    score += MATCH_SCORE_WEIGHTS["location_score"] * max(0.0, min(1.0, location_score))
    score += MATCH_SCORE_WEIGHTS["semantic_score"] * max(0.0, min(1.0, semantic_score))
    return round(max(0.0, min(1.0, score)), 4)


MATCH_SCORE_WEIGHTS = {
    "primary_score": 0.46,
    "stack_score": 0.38,
    "secondary_score": 0.06,
    "grade_score": 0.05,
    "rate_score": 0.03,
    "location_score": 0.01,
    "semantic_score": 0.01,
}

MATCH_SCORE_LABELS = {
    "primary_score": "роль/направление",
    "stack_score": "стек и ключевые навыки",
    "secondary_score": "дополнительные признаки",
    "grade_score": "грейд",
    "rate_score": "ставка",
    "location_score": "локация/формат",
    "semantic_score": "семантическая близость текста",
}


def _bounded_score(value: Any) -> float:
    try:
        score = float(value or 0.0)
    except (TypeError, ValueError):
        score = 0.0
    return max(0.0, min(1.0, score))


def _score_breakdown(**scores: float) -> dict[str, Any]:
    contributions = {
        key: round(MATCH_SCORE_WEIGHTS[key] * _bounded_score(scores.get(key)), 4)
        for key in MATCH_SCORE_WEIGHTS
    }
    return {
        "weights": dict(MATCH_SCORE_WEIGHTS),
        "labels": dict(MATCH_SCORE_LABELS),
        "contributions": contributions,
        "formula": "46% роль + 38% стек + 6% доп. признаки + 5% грейд + 3% ставка + 1% локация + 1% семантика",
        "calculation": "Процент складывается из проверяемых факторов: роль, стек, дополнительные признаки, грейд, ставка, формат и семантическая близость текста.",
    }


def _stored_score_breakdown(stored_score: float, *, rate_score: float = 0.0) -> dict[str, Any]:
    return {
        "weights": {},
        "labels": {
            "stored_match_score": "сохранённая оценка совпадения",
            "rate_score": "ставка",
        },
        "contributions": {
            "stored_match_score": _bounded_score(stored_score),
            "rate_score": _bounded_score(rate_score),
        },
        "formula": "Сохранённое совпадение из БД: пара оставлена в выдаче, потому что была рассчитана ранее и не отклонена вручную.",
        "calculation": "Для этой пары нет полной разбивки факторов в сохранённой строке. Показываем сохранённый процент и доступные пересчитанные признаки.",
    }
    return {
        "weights": dict(MATCH_SCORE_WEIGHTS),
        "labels": dict(MATCH_SCORE_LABELS),
        "contributions": contributions,
        "formula": "46% роль + 38% стек + 6% доп. признаки + 5% грейд + 3% ставка + 1% локация + 1% семантика",
        "calculation": "Процент не задаёт ИИ вручную: он складывается из проверяемых факторов. Самый большой вклад даёт совпадение роли/направления, затем стек, затем грейд, ставка, формат и семантическая близость текста.",
    }


>>>>>>> gitlab-backend/master
def _passes_role_stack_priority(primary_score: float, stack_score: float, secondary_score: float) -> bool:
    primary = max(0.0, min(1.0, primary_score))
    stack = max(0.0, min(1.0, stack_score))
    secondary = max(0.0, min(1.0, secondary_score))
    if primary >= 0.9 and stack >= 0.15:
        return True
    if primary >= 0.75 and stack >= 0.35:
        return True
    if primary >= 0.55 and stack >= 0.5:
        return True
    return primary >= 0.45 and stack >= 0.65 and secondary >= 0.45


def _merge_specialist_hits(*groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for group in groups:
        for hit in group or []:
<<<<<<< HEAD
=======
            if not _has_own_bench_display_name(hit):
                continue
>>>>>>> gitlab-backend/master
            sid = str(hit.get("id") or "").strip()
            if not sid:
                continue
            existing = merged.get(sid)
            if existing is None:
                merged[sid] = dict(hit)
                continue
            candidate = dict(existing)
            existing_sim = float(existing.get("sim") or 0.0)
            hit_sim = float(hit.get("sim") or 0.0)
            if hit_sim > existing_sim:
                candidate.update(hit)
            candidate["sim"] = max(existing_sim, hit_sim)
            candidate["is_internal"] = bool(existing.get("is_internal")) or bool(hit.get("is_internal"))
            candidate["is_own_bench_source"] = bool(existing.get("is_own_bench_source")) or bool(hit.get("is_own_bench_source"))
            if not candidate.get("url"):
                candidate["url"] = hit.get("url") or existing.get("url")
            if not candidate.get("source_display"):
                candidate["source_display"] = hit.get("source_display") or existing.get("source_display")
            merged[sid] = candidate
    return list(merged.values())


def search_specialists(engine, query_emb: Optional[list[float]], query_text: str, limit: int, *, own_bench_url: Optional[str] = None, vector_dim: int = 768, vector_str_fn=None) -> list[dict[str, Any]]:
    own_url = (own_bench_url or "").strip()
<<<<<<< HEAD

    def _search_active_own_bench_specialists(local_limit: int) -> list[dict[str, Any]]:
        if not own_url:
            return []
        sql = text(
            """
=======
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)

    def _search_active_own_bench_specialists(local_limit: int) -> list[dict[str, Any]]:
        sql = text(
            f"""
>>>>>>> gitlab-backend/master
            SELECT
              s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
              0.0 AS sim,
              (
                SELECT COALESCE(external_url, message_url) FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
=======
                {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
                LIMIT 1
              ) AS url,
              (
                SELECT COALESCE(source_meta ->> 'source_display', message_url)
                FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
=======
                {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
                LIMIT 1
              ) AS source_display,
              (
                SELECT source_meta::text
                FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
=======
                {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
                LIMIT 1
              ) AS source_meta,
              TRUE AS is_own_bench_source
            FROM specialists s
<<<<<<< HEAD
            WHERE s.status='active'
              AND (s.expires_at IS NULL OR s.expires_at > NOW())
              AND EXISTS(
                SELECT 1 FROM own_specialists_registry reg
                WHERE reg.specialist_id = s.id
                  AND reg.is_active = TRUE
                  AND COALESCE(reg.source_url, '') = :own_url
              )
=======
            WHERE {_visible_specialist_filter_sql("s")}
              AND {own_bench_condition}
>>>>>>> gitlab-backend/master
            ORDER BY s.updated_at DESC
            LIMIT :limit
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(sql, {"own_url": own_url, "limit": local_limit}).mappings().all()
<<<<<<< HEAD
        return [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows]

    if query_emb and len(query_emb) == vector_dim and vector_str_fn is not None:
        sql = text(
            """
=======
        return _attach_partner_rate_margin(
            engine,
            [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows],
        )

    if query_emb and len(query_emb) == vector_dim and vector_str_fn is not None:
        sql = text(
            f"""
>>>>>>> gitlab-backend/master
            SELECT
              s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
              GREATEST(0.0, LEAST(1.0, 1 - (s.embedding <=> CAST(:q AS vector)))) AS sim,
              (
                SELECT COALESCE(external_url, message_url) FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
=======
                {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
                LIMIT 1
              ) AS url,
              (
                SELECT COALESCE(source_meta ->> 'source_display', message_url)
                FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
=======
                {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
                LIMIT 1
              ) AS source_display,
              (
                SELECT source_meta::text
                FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
                ORDER BY created_at DESC
                LIMIT 1
              ) AS source_meta,
              CASE
                WHEN :own_url = '' THEN FALSE
                ELSE EXISTS(
                  SELECT 1 FROM own_specialists_registry reg
                  WHERE reg.specialist_id = s.id
                    AND reg.is_active = TRUE
                    AND COALESCE(reg.source_url, '') = :own_url
                )
              END AS is_own_bench_source
            FROM specialists s
            WHERE s.status='active'
              AND (s.expires_at IS NULL OR s.expires_at > NOW())
              AND s.embedding IS NOT NULL
            ORDER BY s.embedding <=> CAST(:q AS vector)
=======
                {_specialist_source_order_sql("")}
                LIMIT 1
              ) AS source_meta,
              {own_bench_condition} AS is_own_bench_source
            FROM specialists s
            WHERE {_visible_specialist_filter_sql("s")}
              AND s.embedding IS NOT NULL
            ORDER BY {_own_bench_first_order_sql(own_bench_condition)}, s.embedding <=> CAST(:q AS vector)
>>>>>>> gitlab-backend/master
            LIMIT :limit
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(sql, {"q": vector_str_fn(query_emb), "limit": limit, "own_url": own_url}).mappings().all()
<<<<<<< HEAD
        return _merge_specialist_hits(
            [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows],
            _search_active_own_bench_specialists(max(limit, 100)),
=======
        return _attach_partner_rate_margin(
            engine,
            prefer_own_bench_hits(
                _merge_specialist_hits(
                    _search_active_own_bench_specialists(max(limit, 100)),
                    [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows],
                )
            ),
>>>>>>> gitlab-backend/master
        )

    candidate_limit = max(limit * 50, 1000)
    sql = text(
<<<<<<< HEAD
        """
=======
        f"""
>>>>>>> gitlab-backend/master
        SELECT
          s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
          0.0 AS sim,
          (
            SELECT message_url FROM sources
            WHERE entity_type='specialist' AND entity_id=s.id AND message_url IS NOT NULL
<<<<<<< HEAD
            ORDER BY created_at DESC
=======
            {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(source_meta ->> 'source_display', message_url)
            FROM sources
            WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
            ORDER BY created_at DESC
=======
            {_specialist_source_order_sql("")}
>>>>>>> gitlab-backend/master
            LIMIT 1
          ) AS source_display,
          (
            SELECT source_meta::text
            FROM sources
            WHERE entity_type='specialist' AND entity_id=s.id
<<<<<<< HEAD
            ORDER BY created_at DESC
            LIMIT 1
          ) AS source_meta,
          CASE
            WHEN :own_url = '' THEN FALSE
            ELSE EXISTS(
              SELECT 1 FROM own_specialists_registry reg
              WHERE reg.specialist_id = s.id
                AND reg.is_active = TRUE
                AND COALESCE(reg.source_url, '') = :own_url
            )
          END AS is_own_bench_source
        FROM specialists s
        WHERE s.status='active'
          AND (s.expires_at IS NULL OR s.expires_at > NOW())
        ORDER BY s.updated_at DESC
=======
            {_specialist_source_order_sql("")}
            LIMIT 1
          ) AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM specialists s
        WHERE {_visible_specialist_filter_sql("s")}
        ORDER BY {_own_bench_first_order_sql(own_bench_condition)}, s.updated_at DESC
>>>>>>> gitlab-backend/master
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"limit": candidate_limit, "own_url": own_url}).mappings().all()
<<<<<<< HEAD
    return _merge_specialist_hits(
        [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows],
        _search_active_own_bench_specialists(max(limit, 100)),
=======
    return _attach_partner_rate_margin(
        engine,
        prefer_own_bench_hits(
            _merge_specialist_hits(
                _search_active_own_bench_specialists(max(limit, 100)),
                [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows],
            )
        ),
>>>>>>> gitlab-backend/master
    )


def search_vacancies(engine, query_emb: Optional[list[float]], query_text: str, limit: int, *, vector_dim: int = 768, vector_str_fn=None) -> list[dict[str, Any]]:
    if query_emb and len(query_emb) == vector_dim and vector_str_fn is not None:
        sql = text(
<<<<<<< HEAD
            """
            SELECT
              v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
              v.created_at, v.updated_at,
              GREATEST(0.0, LEAST(1.0, 1 - (v.embedding <=> CAST(:q AS vector)))) AS sim,
              (
                SELECT COALESCE(message_url, external_url) FROM sources
=======
            f"""
            SELECT
              v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
              GREATEST(0.0, LEAST(1.0, 1 - (v.embedding <=> CAST(:q AS vector)))) AS sim,
              (
                SELECT COALESCE(external_url, message_url) FROM sources
>>>>>>> gitlab-backend/master
                WHERE entity_type='vacancy' AND entity_id=v.id
                ORDER BY created_at DESC
                LIMIT 1
              ) AS url,
              (
                SELECT COALESCE(source_meta ->> 'source_display', message_url)
                FROM sources
                WHERE entity_type='vacancy' AND entity_id=v.id
                ORDER BY created_at DESC
                LIMIT 1
              ) AS source_display,
              (
                SELECT source_meta::text
                FROM sources
                WHERE entity_type='vacancy' AND entity_id=v.id
                ORDER BY created_at DESC
                LIMIT 1
              ) AS source_meta
            FROM vacancies v
<<<<<<< HEAD
            WHERE v.status='active'
              AND (v.expires_at IS NULL OR v.expires_at > NOW())
=======
            WHERE {_active_vacancy_filter_sql("v")}
              AND {_funnel_pipeline_filter_sql("v")}
>>>>>>> gitlab-backend/master
              AND v.embedding IS NOT NULL
            ORDER BY v.embedding <=> CAST(:q AS vector)
            LIMIT :limit
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(sql, {"q": vector_str_fn(query_emb), "limit": limit}).mappings().all()
        return [_hydrate_match_entity(dict(row), entity_type="vacancy") for row in rows]

    sql = text(
<<<<<<< HEAD
        """
        SELECT
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          v.created_at, v.updated_at,
          v.created_at, v.updated_at,
          v.created_at, v.updated_at,
          0.0 AS sim,
              (
                SELECT COALESCE(message_url, external_url) FROM sources
=======
        f"""
        SELECT
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          0.0 AS sim,
              (
                SELECT COALESCE(external_url, message_url) FROM sources
>>>>>>> gitlab-backend/master
                WHERE entity_type='vacancy' AND entity_id=v.id
                ORDER BY created_at DESC
                LIMIT 1
              ) AS url,
          (
            SELECT COALESCE(source_meta ->> 'source_display', message_url)
            FROM sources
            WHERE entity_type='vacancy' AND entity_id=v.id
            ORDER BY created_at DESC
            LIMIT 1
          ) AS source_display,
          (
            SELECT source_meta::text
            FROM sources
            WHERE entity_type='vacancy' AND entity_id=v.id
            ORDER BY created_at DESC
            LIMIT 1
          ) AS source_meta
        FROM vacancies v
<<<<<<< HEAD
        WHERE v.status='active'
          AND (v.expires_at IS NULL OR v.expires_at > NOW())
=======
        WHERE {_active_vacancy_filter_sql("v")}
          AND {_funnel_pipeline_filter_sql("v")}
>>>>>>> gitlab-backend/master
          AND (
            LOWER(v.role) LIKE LOWER(:q)
            OR LOWER(COALESCE(v.description,'')) LIKE LOWER(:q)
            OR LOWER(v.original_text) LIKE LOWER(:q)
          )
        ORDER BY v.updated_at DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"q": f"%{query_text[:80]}%", "limit": limit}).mappings().all()
<<<<<<< HEAD
        return [item for item in (_hydrate_match_entity(dict(row), entity_type="vacancy") for row in rows) if _is_recent_vacancy(item)]
=======
    return [_hydrate_match_entity(dict(row), entity_type="vacancy") for row in rows]
>>>>>>> gitlab-backend/master


def rank_specialist_hit(vacancy: Any, hit: dict[str, Any]) -> Optional[dict[str, Any]]:
    if not _is_matchable_specialist_entity(hit):
        return None
<<<<<<< HEAD
    details = _stack_match_details(vacancy, hit, required_kind="VACANCY", candidate_kind="BENCH")
    if not _passes_profession_family_guard(vacancy, hit, details):
        return None
    if not _passes_primary_role_guard(details):
        return None
    if not _passes_strict_grade_requirement(vacancy, hit):
        return None
    if not _passes_seniority_guard(vacancy, hit):
        return None
    if not _passes_stack_specificity(details):
        return None
    if not _work_format_compatible(vacancy, hit):
        return None
    if not _passes_rate_guard(_rate_anchor(vacancy), _rate_anchor(hit)):
        return None
    semantic_score = _semantic_similarity(hit)
    primary_score = _primary_role_score(details)
    stack_score = _stack_coverage_score(details)
    secondary_score = _secondary_overlap_score(details["required_profile"], details["candidate_profile"])
    full_text_score = _full_text_overlap_score(vacancy, hit)
    if not _passes_role_stack_priority(primary_score, stack_score, secondary_score):
        return None
    grade_score = _grade_match_score(_coerce_match_entity(vacancy).get("grade"), hit.get("grade"))
    rate_score = _budget_alignment_score(_rate_anchor(vacancy), _rate_anchor(hit))
=======
    family_gate = _business_family_gate(vacancy, hit, required_kind="VACANCY", candidate_kind="BENCH")
    if not family_gate["passes"]:
        return None
    details = _apply_business_family_overlap(
        _stack_match_details(vacancy, hit, required_kind="VACANCY", candidate_kind="BENCH"),
        family_gate,
    )
    if not _passes_stack_specificity(details):
        return None
    stage_one = _stage_one_gate(vacancy, hit, details, vacancy=vacancy, specialist=hit)
    if not stage_one["passes"]:
        return None
    primary_score = float(stage_one["primary_score"])
    rate_score = float(stage_one["rate_score"])
    grade_score = float(stage_one["grade_score"])
    if not _work_format_compatible(vacancy, hit):
        return None
    if not _mandatory_location_compatible(vacancy, hit):
        return None
    semantic_score = _semantic_similarity(hit)
    stack_score = _stack_coverage_score(details)
    secondary_score = _secondary_overlap_score(details["required_profile"], details["candidate_profile"])
    if not _passes_role_stack_priority(primary_score, stack_score, secondary_score):
        return None
>>>>>>> gitlab-backend/master
    location_score = _location_match_score(_coerce_match_entity(vacancy).get("location"), hit.get("location"))
    final_score = _final_business_score(
        primary_score=primary_score,
        stack_score=stack_score,
        secondary_score=secondary_score,
<<<<<<< HEAD
        full_text_score=full_text_score,
=======
>>>>>>> gitlab-backend/master
        grade_score=grade_score,
        rate_score=rate_score,
        location_score=location_score,
        semantic_score=semantic_score,
    )
    ranked_hit = dict(hit)
    ranked_hit["semantic_sim"] = semantic_score
    ranked_hit["sim"] = final_score
    ranked_hit["score_components"] = {
        "primary_score": primary_score,
        "stack_score": stack_score,
<<<<<<< HEAD
        "full_text_score": full_text_score,
=======
>>>>>>> gitlab-backend/master
        "semantic_score": semantic_score,
        "secondary_score": secondary_score,
        "grade_score": grade_score,
        "rate_score": rate_score,
        "location_score": location_score,
        "final_score": final_score,
        "stack_overlap": details["overlap"],
        "catalog_profile": details["overlap"][0] if details["overlap"] else None,
<<<<<<< HEAD
    }
    ranked_hit["_match_sort_key"] = (
        final_score,
        primary_score,
        stack_score,
        full_text_score,
=======
        "required_family": family_gate.get("required_family"),
        "candidate_family": family_gate.get("candidate_family"),
        "stage_one": {"status": "passed", "reason": stage_one["reason"]},
        "breakdown": _score_breakdown(
            primary_score=primary_score,
            stack_score=stack_score,
            secondary_score=secondary_score,
            grade_score=grade_score,
            rate_score=rate_score,
            location_score=location_score,
            semantic_score=semantic_score,
        ),
    }
    ranked_hit["_match_sort_key"] = (
        _source_priority(hit),
        final_score,
        primary_score,
        stack_score,
>>>>>>> gitlab-backend/master
        _ascending_rate_tiebreak(hit),
        grade_score,
        rate_score,
        location_score,
        secondary_score,
        semantic_score,
<<<<<<< HEAD
        1 if bool(hit.get("is_internal")) else 0,
=======
>>>>>>> gitlab-backend/master
    )
    return ranked_hit


def rank_specialist_hits(vacancy: Any, hits: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], bool]:
    eligible = [ranked for ranked in (rank_specialist_hit(vacancy, hit) for hit in hits) if ranked]
    out = sorted(eligible, key=lambda hit: tuple(hit.get("_match_sort_key") or (0, 0, 0, 0, 0, 0, 0)), reverse=True)
    for hit in out:
        hit.pop("_match_sort_key", None)
<<<<<<< HEAD
    return out, any(bool(hit.get("is_internal")) for hit in out)


def rank_vacancy_hit(bench: Any, hit: dict[str, Any]) -> Optional[dict[str, Any]]:
    details = _stack_match_details(bench, hit, required_kind="BENCH", candidate_kind="VACANCY")
    if not _passes_profession_family_guard(bench, hit, details):
        return None
    if not _passes_primary_role_guard(details):
        return None
    if not _passes_strict_grade_requirement(hit, bench):
        return None
    if not _passes_seniority_guard(hit, bench):
        return None
    if not _passes_stack_specificity(details):
        return None
    if not _work_format_compatible(bench, hit):
        return None
    if not _passes_rate_guard(_rate_anchor(hit), _rate_anchor(bench)):
        return None
    semantic_score = _semantic_similarity(hit)
    primary_score = _primary_role_score(details)
    stack_score = _stack_coverage_score(details)
    secondary_score = _secondary_overlap_score(details["required_profile"], details["candidate_profile"])
    full_text_score = _full_text_overlap_score(bench, hit)
    if not _passes_role_stack_priority(primary_score, stack_score, secondary_score):
        return None
    grade_score = _grade_match_score(_coerce_match_entity(bench).get("grade"), hit.get("grade"))
    rate_score = _budget_alignment_score(_rate_anchor(hit), _rate_anchor(bench))
=======
    out = prefer_own_bench_hits(out)
    return out, any(is_own_bench_hit(hit) for hit in out)


def rank_vacancy_hit(bench: Any, hit: dict[str, Any]) -> Optional[dict[str, Any]]:
    family_gate = _business_family_gate(bench, hit, required_kind="BENCH", candidate_kind="VACANCY")
    if not family_gate["passes"]:
        return None
    details = _apply_business_family_overlap(
        _stack_match_details(bench, hit, required_kind="BENCH", candidate_kind="VACANCY"),
        family_gate,
    )
    if not _passes_stack_specificity(details):
        return None
    stage_one = _stage_one_gate(bench, hit, details, vacancy=hit, specialist=bench)
    if not stage_one["passes"]:
        return None
    primary_score = float(stage_one["primary_score"])
    rate_score = float(stage_one["rate_score"])
    grade_score = float(stage_one["grade_score"])
    if not _work_format_compatible(bench, hit):
        return None
    if not _mandatory_location_compatible(hit, bench):
        return None
    semantic_score = _semantic_similarity(hit)
    stack_score = _stack_coverage_score(details)
    secondary_score = _secondary_overlap_score(details["required_profile"], details["candidate_profile"])
    if not _passes_role_stack_priority(primary_score, stack_score, secondary_score):
        return None
>>>>>>> gitlab-backend/master
    location_score = _location_match_score(_coerce_match_entity(bench).get("location"), hit.get("location"))
    final_score = _final_business_score(
        primary_score=primary_score,
        stack_score=stack_score,
        secondary_score=secondary_score,
<<<<<<< HEAD
        full_text_score=full_text_score,
=======
>>>>>>> gitlab-backend/master
        grade_score=grade_score,
        rate_score=rate_score,
        location_score=location_score,
        semantic_score=semantic_score,
    )
    ranked_hit = dict(hit)
    ranked_hit["semantic_sim"] = semantic_score
    ranked_hit["sim"] = final_score
    ranked_hit["score_components"] = {
        "primary_score": primary_score,
        "stack_score": stack_score,
<<<<<<< HEAD
        "full_text_score": full_text_score,
=======
>>>>>>> gitlab-backend/master
        "semantic_score": semantic_score,
        "secondary_score": secondary_score,
        "grade_score": grade_score,
        "rate_score": rate_score,
        "location_score": location_score,
        "final_score": final_score,
        "stack_overlap": details["overlap"],
        "catalog_profile": details["overlap"][0] if details["overlap"] else None,
<<<<<<< HEAD
    }
    ranked_hit["_match_sort_key"] = (final_score, primary_score, stack_score, full_text_score, grade_score, rate_score, location_score, secondary_score, semantic_score)
=======
        "required_family": family_gate.get("required_family"),
        "candidate_family": family_gate.get("candidate_family"),
        "stage_one": {"status": "passed", "reason": stage_one["reason"]},
        "breakdown": _score_breakdown(
            primary_score=primary_score,
            stack_score=stack_score,
            secondary_score=secondary_score,
            grade_score=grade_score,
            rate_score=rate_score,
            location_score=location_score,
            semantic_score=semantic_score,
        ),
    }
    ranked_hit["_match_sort_key"] = (final_score, primary_score, stack_score, grade_score, rate_score, location_score, secondary_score, semantic_score)
>>>>>>> gitlab-backend/master
    return ranked_hit


def rank_vacancy_hits(bench: Any, hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    eligible = [ranked for ranked in (rank_vacancy_hit(bench, hit) for hit in hits) if ranked]
    out = sorted(eligible, key=lambda hit: tuple(hit.get("_match_sort_key") or (0, 0, 0, 0, 0, 0)), reverse=True)
    for hit in out:
        hit.pop("_match_sort_key", None)
    return out


def extract_own_bench_hits(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
<<<<<<< HEAD
    return [hit for hit in hits if bool(hit.get("is_own_bench_source"))]


def upsert_matches(engine, vacancy_id: str, specialist_hits: list[dict[str, Any]]) -> None:
    delete_sql = text("DELETE FROM matches WHERE vacancy_id = CAST(:vid AS uuid)")
=======
    return [hit for hit in hits if _truthy(hit.get("is_own_bench_source"))]


def upsert_matches(engine, vacancy_id: str, specialist_hits: list[dict[str, Any]]) -> None:
    eligible_hits = [hit for hit in specialist_hits if passes_match_threshold(hit)]
>>>>>>> gitlab-backend/master
    sql = text(
        """
        INSERT INTO matches(vacancy_id, specialist_id, similarity_score, rank)
        VALUES (:vid, :sid, :score, :rank)
        ON CONFLICT(vacancy_id, specialist_id) DO UPDATE
          SET similarity_score=EXCLUDED.similarity_score,
              rank=EXCLUDED.rank,
              updated_at=NOW()
        """
    )
    with engine.begin() as connection:
<<<<<<< HEAD
        connection.execute(delete_sql, {"vid": vacancy_id})
        for rank, hit in enumerate(specialist_hits, start=1):
=======
        for rank, hit in enumerate(eligible_hits, start=1):
>>>>>>> gitlab-backend/master
            connection.execute(sql, {"vid": vacancy_id, "sid": hit["id"], "score": float(hit.get("sim") or 0.0), "rank": rank})


def upsert_matches_reverse(engine, specialist_id: str, vacancy_hits: list[dict[str, Any]]) -> None:
<<<<<<< HEAD
    delete_sql = text("DELETE FROM matches WHERE specialist_id = CAST(:sid AS uuid)")
=======
    eligible_hits = [hit for hit in vacancy_hits if passes_match_threshold(hit)]
>>>>>>> gitlab-backend/master
    sql = text(
        """
        INSERT INTO matches(vacancy_id, specialist_id, similarity_score, rank)
        VALUES (:vid, :sid, :score, :rank)
        ON CONFLICT(vacancy_id, specialist_id) DO UPDATE
          SET similarity_score=EXCLUDED.similarity_score,
              rank=EXCLUDED.rank,
              updated_at=NOW()
        """
    )
    with engine.begin() as connection:
<<<<<<< HEAD
        connection.execute(delete_sql, {"sid": specialist_id})
        for rank, hit in enumerate(vacancy_hits, start=1):
            connection.execute(sql, {"vid": hit["id"], "sid": specialist_id, "score": float(hit.get("sim") or 0.0), "rank": rank})


=======
        for rank, hit in enumerate(eligible_hits, start=1):
            connection.execute(sql, {"vid": hit["id"], "sid": specialist_id, "score": float(hit.get("sim") or 0.0), "rank": rank})


def _ensure_match_rebuild_columns(engine) -> None:
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback VARCHAR(20)"))
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_reason VARCHAR(80)"))
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_comment TEXT"))
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_at TIMESTAMPTZ"))


def replace_matches_for_rebuild(
    engine,
    *,
    vacancy_ids: list[str],
    match_rows: list[dict[str, object]],
) -> dict[str, int]:
    unique_vacancy_ids = list(dict.fromkeys(str(value) for value in vacancy_ids if str(value or "").strip()))
    _ensure_match_rebuild_columns(engine)
    select_existing_sql = text(
        """
        SELECT
          CAST(vacancy_id AS text) AS vacancy_id,
          CAST(specialist_id AS text) AS specialist_id,
          hr_feedback,
          hr_feedback_reason,
          hr_feedback_comment,
          hr_feedback_at
        FROM matches
        """
    )
    delete_sql = text("DELETE FROM matches")
    params: dict[str, object] = {}
    if unique_vacancy_ids:
        select_existing_sql = text(
            """
            SELECT
              CAST(vacancy_id AS text) AS vacancy_id,
              CAST(specialist_id AS text) AS specialist_id,
              hr_feedback,
              hr_feedback_reason,
              hr_feedback_comment,
              hr_feedback_at
            FROM matches
            WHERE vacancy_id IN :vacancy_ids
            """
        ).bindparams(bindparam("vacancy_ids", expanding=True))
        delete_sql = text("DELETE FROM matches WHERE vacancy_id IN :vacancy_ids").bindparams(
            bindparam("vacancy_ids", expanding=True)
        )
        params["vacancy_ids"] = unique_vacancy_ids

    insert_sql = text(
        """
        INSERT INTO matches(
          vacancy_id,
          specialist_id,
          similarity_score,
          rank,
          hr_feedback,
          hr_feedback_reason,
          hr_feedback_comment,
          hr_feedback_at
        )
        VALUES (
          CAST(:vacancy_id AS uuid),
          CAST(:specialist_id AS uuid),
          :score,
          :rank,
          NULLIF(:hr_feedback, ''),
          NULLIF(:hr_feedback_reason, ''),
          NULLIF(:hr_feedback_comment, ''),
          :hr_feedback_at
        )
        """
    )

    with engine.begin() as connection:
        existing_rows = connection.execute(select_existing_sql, params).mappings().all()
        feedback_by_pair = {
            (str(row["vacancy_id"]), str(row["specialist_id"])): dict(row)
            for row in existing_rows
        }
        existing_pairs = set(feedback_by_pair)
        next_pairs = {
            (str(row["vacancy_id"]), str(row["specialist_id"]))
            for row in match_rows
        }
        delete_result = connection.execute(delete_sql, params)
        insert_params: list[dict[str, object]] = []
        for row in match_rows:
            pair = (str(row["vacancy_id"]), str(row["specialist_id"]))
            feedback = feedback_by_pair.get(pair) or {}
            insert_params.append(
                {
                    "vacancy_id": pair[0],
                    "specialist_id": pair[1],
                    "score": float(row.get("score") or 0.0),
                    "rank": int(row.get("rank") or 9999),
                    "hr_feedback": str(feedback.get("hr_feedback") or ""),
                    "hr_feedback_reason": str(feedback.get("hr_feedback_reason") or ""),
                    "hr_feedback_comment": str(feedback.get("hr_feedback_comment") or ""),
                    "hr_feedback_at": feedback.get("hr_feedback_at"),
                }
            )
        if insert_params:
            connection.execute(insert_sql, insert_params)

    return {
        "replaced_matches": int(delete_result.rowcount or 0),
        "removed_matches": len(existing_pairs - next_pairs),
        "updated_matches": len(insert_params),
    }


_MANUAL_LOOKUP_STOPWORDS = {
    "для",
    "или",
    "как",
    "что",
    "это",
    "над",
    "под",
    "при",
    "без",
    "опыт",
    "работы",
    "требования",
    "обязанности",
    "участвовать",
    "работать",
    "знание",
    "знания",
    "нужно",
    "нужен",
    "ищем",
    "the",
    "and",
    "for",
    "with",
    "from",
    "that",
    "this",
    "requirements",
    "responsibilities",
}


def _manual_lookup_normalize(value: Any) -> str:
    text_value = repair_mojibake_text(value) or str(value or "").strip()
    text_value = text_value.casefold().replace("ё", "е").replace("1с", "1c")
    text_value = re.sub(r"[^0-9a-zа-я]+", " ", text_value)
    return re.sub(r"\s+", " ", text_value).strip()


def _manual_lookup_tokens(value: Any) -> set[str]:
    normalized = _manual_lookup_normalize(value)
    return {
        token
        for token in normalized.split()
        if len(token) >= 3 and token not in _MANUAL_LOOKUP_STOPWORDS
    }


def _manual_lookup_similarity(query_text: Any, candidate_text: Any) -> tuple[float, int]:
    query_norm = _manual_lookup_normalize(query_text)
    candidate_norm = _manual_lookup_normalize(candidate_text)
    if not query_norm or not candidate_norm:
        return 0.0, 0
    if len(query_norm) >= 80 and query_norm in candidate_norm:
        return 1.0, len(_manual_lookup_tokens(query_norm))
    if len(candidate_norm) >= 80 and candidate_norm in query_norm:
        return 0.95, len(_manual_lookup_tokens(candidate_norm))
    query_tokens = _manual_lookup_tokens(query_norm)
    candidate_tokens = _manual_lookup_tokens(candidate_norm)
    if not query_tokens or not candidate_tokens:
        return 0.0, 0
    overlap = query_tokens & candidate_tokens
    overlap_count = len(overlap)
    coverage = overlap_count / max(1, len(query_tokens))
    precision = overlap_count / max(1, min(len(candidate_tokens), len(query_tokens) + 20))
    jaccard = overlap_count / max(1, len(query_tokens | candidate_tokens))
    return round(0.62 * coverage + 0.28 * precision + 0.10 * jaccard, 4), overlap_count


def _manual_lookup_is_confident(score: float, overlap_count: int, query_text: Any) -> bool:
    query_tokens_count = len(_manual_lookup_tokens(query_text))
    if 2 <= query_tokens_count <= 8 and score >= 0.92 and overlap_count >= 2:
        return True
    if score >= 0.82 and overlap_count >= 5:
        return True
    if score >= 0.60 and overlap_count >= 8:
        return True
    if score >= 0.45 and overlap_count >= 14 and query_tokens_count >= 18:
        return True
    return False


def _manual_lookup_best_score(query_text: Any, candidate_texts: list[Any]) -> tuple[float, int]:
    non_empty_texts = [str(value or "").strip() for value in candidate_texts if str(value or "").strip()]
    if not non_empty_texts:
        return 0.0, 0
    score, overlap_count = max(
        (_manual_lookup_similarity(query_text, candidate_text) for candidate_text in non_empty_texts),
        default=(0.0, 0),
        key=lambda item: (item[0], item[1]),
    )
    combined_score, combined_overlap = _manual_lookup_similarity(query_text, "\n".join(non_empty_texts))
    if (combined_score, combined_overlap) > (score, overlap_count):
        score, overlap_count = combined_score, combined_overlap
    return score, overlap_count


def find_active_vacancy_for_manual_text(engine, text_value: str, *, candidate_limit: int = 2000) -> Optional[dict[str, Any]]:
    query_text = str(text_value or "").strip()
    if not query_text:
        return None
    sql = text(
        f"""
        SELECT
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          0.0 AS sim,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_meta
        FROM vacancies v
        WHERE {_active_vacancy_filter_sql("v")}
        ORDER BY v.updated_at DESC
        LIMIT :candidate_limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"candidate_limit": max(100, min(int(candidate_limit), 10000))}).mappings().all()

    best: dict[str, Any] | None = None
    best_score = 0.0
    best_overlap = 0
    for row in rows:
        candidate = _hydrate_match_entity(dict(row), entity_type="vacancy")
        candidate_texts = [
            candidate.get("original_text"),
            candidate.get("description"),
            " ".join(_iter_match_texts(candidate.get("stack"))),
            candidate.get("role"),
            candidate.get("source_display"),
        ]
        score, overlap_count = _manual_lookup_best_score(query_text, candidate_texts)
        if (score, overlap_count) > (best_score, best_overlap):
            best = candidate
            best_score = score
            best_overlap = overlap_count

    if not best or not _manual_lookup_is_confident(best_score, best_overlap, query_text):
        return None
    best["manual_lookup_score"] = best_score
    best["manual_lookup_overlap"] = best_overlap
    return best


def find_active_specialist_for_manual_text(
    engine,
    text_value: str,
    *,
    candidate_limit: int = 3000,
    own_bench_url: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    query_text = str(text_value or "").strip()
    if not query_text:
        return None
    own_url = (own_bench_url or "").strip()
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)
    sql = text(
        f"""
        SELECT
          s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
          0.0 AS sim,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM specialists s
        WHERE {_visible_specialist_filter_sql("s")}
        ORDER BY s.updated_at DESC
        LIMIT :candidate_limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(
            sql,
            {"candidate_limit": max(100, min(int(candidate_limit), 10000)), "own_url": own_url},
        ).mappings().all()

    best: dict[str, Any] | None = None
    best_score = 0.0
    best_overlap = 0
    for row in rows:
        candidate = _hydrate_match_entity(dict(row), entity_type="specialist")
        if not _has_own_bench_display_name(candidate):
            continue
        candidate_texts = [
            candidate.get("original_text"),
            candidate.get("description"),
            " ".join(_iter_match_texts(candidate.get("stack"))),
            candidate.get("role"),
            candidate.get("source_display"),
        ]
        score, overlap_count = _manual_lookup_best_score(query_text, candidate_texts)
        if (score, overlap_count) > (best_score, best_overlap):
            best = candidate
            best_score = score
            best_overlap = overlap_count

    if not best or not _manual_lookup_is_confident(best_score, best_overlap, query_text):
        return None
    best["manual_lookup_score"] = best_score
    best["manual_lookup_overlap"] = best_overlap
    return best


def list_stored_specialist_matches_for_vacancy(
    engine,
    vacancy: dict[str, Any],
    *,
    limit: int = 50,
    own_bench_url: Optional[str] = None,
    source_scope: Optional[str] = None,
) -> list[dict[str, Any]]:
    vacancy_id = str((vacancy or {}).get("id") or "").strip()
    if not vacancy_id:
        return []
    own_url = (own_bench_url or "").strip()
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)
    scope_filter = _source_scope_filter_sql(source_scope, own_bench_condition)
    sql = text(
        f"""
        SELECT
          m.similarity_score,
          m.rank,
          s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM matches m
        JOIN specialists s ON s.id = m.specialist_id
        WHERE m.vacancy_id = CAST(:vacancy_id AS uuid)
          AND {_match_min_score_sql("m")}
          AND {_visible_specialist_filter_sql("s")}
          {scope_filter}
        ORDER BY {_own_bench_first_order_sql(own_bench_condition)}, m.rank ASC, m.similarity_score DESC, m.created_at DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"vacancy_id": vacancy_id, "own_url": own_url, "limit": max(1, min(int(limit), 100))}).mappings().all()

    out: list[dict[str, Any]] = []
    for row in rows:
        stored_score = max(0.0, min(1.0, float(row.get("similarity_score") or 0.0)))
        hit = _hydrate_match_entity(dict(row), entity_type="specialist")
        hit = _attach_partner_rate_margin(engine, [hit])[0]
        if not _has_own_bench_display_name(hit):
            continue
        stored_rate_score = _budget_alignment_score(_rate_anchor(vacancy), _specialist_budget_rate_anchor(hit))
        ranked = rank_specialist_hit(vacancy, hit)
        if ranked:
            components = dict(ranked.get("score_components") or {})
            components["stored_match_score"] = stored_score
            if components.get("rate_score") is None:
                components["rate_score"] = stored_rate_score
            ranked["score_components"] = components
            ranked["sim"] = stored_score or float(ranked.get("sim") or 0.0)
            ranked["stored_match_rank"] = row.get("rank")
            out.append(ranked)
            continue
    return prefer_own_bench_hits(out)


def list_stored_vacancy_matches_for_specialist(
    engine,
    specialist: dict[str, Any],
    *,
    limit: int = 50,
) -> list[dict[str, Any]]:
    specialist_id = str((specialist or {}).get("id") or "").strip()
    if not specialist_id:
        return []
    sql = text(
        f"""
        SELECT
          m.similarity_score,
          m.rank,
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_meta
        FROM matches m
        JOIN vacancies v ON v.id = m.vacancy_id
        WHERE m.specialist_id = CAST(:specialist_id AS uuid)
          AND {_active_vacancy_filter_sql("v")}
        ORDER BY m.rank ASC, m.similarity_score DESC, m.created_at DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(
            sql,
            {"specialist_id": specialist_id, "limit": max(1, min(int(limit), 100))},
        ).mappings().all()

    out: list[dict[str, Any]] = []
    for row in rows:
        stored_score = max(0.0, min(1.0, float(row.get("similarity_score") or 0.0)))
        hit = _hydrate_match_entity(dict(row), entity_type="vacancy")
        specialist_with_margin = _attach_partner_rate_margin(engine, [specialist])[0]
        stored_rate_score = _budget_alignment_score(_rate_anchor(hit), _specialist_budget_rate_anchor(specialist_with_margin))
        ranked = rank_vacancy_hit(specialist_with_margin, hit)
        if ranked:
            components = dict(ranked.get("score_components") or {})
            components["stored_match_score"] = stored_score
            if components.get("rate_score") is None:
                components["rate_score"] = stored_rate_score
            ranked["score_components"] = components
            ranked["sim"] = stored_score or float(ranked.get("sim") or 0.0)
            ranked["stored_match_rank"] = row.get("rank")
            out.append(ranked)
            continue
    return out


>>>>>>> gitlab-backend/master
def _revalidate_recent_match(item: dict[str, Any]) -> Optional[dict[str, Any]]:
    vacancy_status = str(item.get("vacancy_status") or "active").strip().lower()
    specialist_status = str(item.get("specialist_status") or "active").strip().lower()
    if vacancy_status != "active" or specialist_status != "active":
        return None

    vacancy_entity = _hydrate_match_entity({
        "role": item.get("vacancy_role"),
        "company": item.get("vacancy_company"),
        "stack": item.get("vacancy_stack"),
        "grade": item.get("vacancy_grade"),
        "rate_min": item.get("vacancy_rate_min"),
        "rate_max": item.get("vacancy_rate_max"),
        "currency": item.get("vacancy_currency"),
        "location": item.get("vacancy_location"),
        "description": item.get("vacancy_description"),
        "original_text": item.get("vacancy_original_text"),
        "source_meta": item.get("vacancy_source_meta"),
        "source_display": item.get("vacancy_source_display"),
<<<<<<< HEAD
        "created_at": item.get("vacancy_created_at"),
        "updated_at": item.get("vacancy_updated_at"),
    }, entity_type="vacancy")
    if not _is_recent_vacancy(vacancy_entity):
        return None
=======
    }, entity_type="vacancy")
>>>>>>> gitlab-backend/master
    specialist_hit = _hydrate_match_entity({
        "id": item.get("specialist_id"),
        "role": item.get("specialist_role"),
        "stack": item.get("specialist_stack"),
        "grade": item.get("specialist_grade"),
        "rate_min": item.get("specialist_rate_min"),
        "rate_max": item.get("specialist_rate_max"),
        "currency": item.get("specialist_currency"),
        "location": item.get("specialist_location"),
        "description": item.get("specialist_description"),
        "original_text": item.get("specialist_original_text"),
        "source_display": item.get("specialist_source_display"),
        "is_internal": item.get("is_internal"),
        "is_own_bench_source": item.get("is_own_bench_source"),
        "semantic_sim": item.get("similarity_score"),
        "sim": item.get("similarity_score"),
        "source_meta": item.get("specialist_source_meta"),
    }, entity_type="specialist")
    ranked = rank_specialist_hit(vacancy_entity, specialist_hit)
    if not ranked:
<<<<<<< HEAD
        details = _stack_match_details(vacancy_entity, specialist_hit, required_kind="VACANCY", candidate_kind="BENCH")
        if not _passes_profession_family_guard(vacancy_entity, specialist_hit, details):
            return None
        if not _passes_primary_role_guard(details):
            return None
        raw_score = float(item.get("similarity_score") or 0.0)
        required_primary = set(details.get("required_profile", {}).get("primary") or [])
        candidate_primary = set(details.get("candidate_profile", {}).get("primary") or [])
        has_primary_overlap = bool(required_primary & candidate_primary)
        meaningful_overlap = details.get("meaningful_overlap") or []
        has_meaningful_overlap = len(meaningful_overlap) >= 2
        has_vacancy_hint = bool(
            vacancy_entity.get("role")
            or vacancy_entity.get("stack")
            or vacancy_entity.get("description")
            or vacancy_entity.get("original_text")
        )
        has_specialist_hint = bool(
            specialist_hit.get("role")
            or specialist_hit.get("stack")
            or specialist_hit.get("description")
            or specialist_hit.get("original_text")
        )
        fallback_threshold = 0.68
        if not (
            raw_score >= fallback_threshold
            and has_vacancy_hint
            and has_specialist_hint
            and (has_primary_overlap or has_meaningful_overlap)
        ):
            return None
        ranked = dict(specialist_hit)
        ranked["sim"] = raw_score
    validated = dict(item)
    validated["similarity_score"] = float(ranked.get("sim") or 0.0)
    validated["score_components"] = ranked.get("score_components") or {}
=======
        return None
    validated = dict(item)
    validated["similarity_score"] = float(ranked.get("sim") or 0.0)
>>>>>>> gitlab-backend/master
    validated["vacancy_role"] = vacancy_entity.get("role")
    validated["vacancy_stack"] = vacancy_entity.get("stack")
    validated["vacancy_grade"] = vacancy_entity.get("grade")
    validated["vacancy_location"] = vacancy_entity.get("location")
    validated["vacancy_description"] = vacancy_entity.get("description")
    validated["specialist_role"] = specialist_hit.get("role")
    validated["specialist_stack"] = specialist_hit.get("stack")
    validated["specialist_grade"] = specialist_hit.get("grade")
    validated["specialist_location"] = specialist_hit.get("location")
    validated["specialist_description"] = specialist_hit.get("description")
    validated["specialist_source_display"] = specialist_hit.get("source_display")
    validated["specialist_source_meta"] = specialist_hit.get("source_meta")
    return validated


<<<<<<< HEAD
def list_recent_matches(engine, limit: int = 20, *, source_fetcher: MCPSourceFetcherClient | None = None) -> list[dict[str, Any]]:
    raw_limit = max(limit * 10, limit)
    query = text(
        """
        SELECT
          m.vacancy_id,
          m.specialist_id,
          m.similarity_score,
          m.rank,
          m.created_at,
          v.role AS vacancy_role,
          v.company AS vacancy_company,
          v.stack::text AS vacancy_stack,
          v.grade AS vacancy_grade,
          v.status AS vacancy_status,
          v.rate_min AS vacancy_rate_min,
          v.rate_max AS vacancy_rate_max,
          v.currency AS vacancy_currency,
          v.location AS vacancy_location,
          v.description AS vacancy_description,
          v.original_text AS vacancy_original_text,
          v.created_at AS vacancy_created_at,
          v.updated_at AS vacancy_updated_at,
          (
            SELECT COALESCE(src.message_url, src.external_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS vacancy_source_url,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS vacancy_source_meta,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS vacancy_source_display,
          s.role AS specialist_role,
          s.stack::text AS specialist_stack,
          s.grade AS specialist_grade,
          s.status AS specialist_status,
          s.rate_min AS specialist_rate_min,
          s.rate_max AS specialist_rate_max,
          s.currency AS specialist_currency,
          s.location AS specialist_location,
          s.description AS specialist_description,
          s.original_text AS specialist_original_text,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS specialist_source_url,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS specialist_source_meta,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS specialist_source_display,
          s.is_internal,
          EXISTS(
            SELECT 1
            FROM own_specialists_registry reg
            WHERE reg.specialist_id = s.id
              AND reg.is_active = TRUE
          ) AS is_own_bench_source
        FROM matches m
        LEFT JOIN vacancies v ON v.id = m.vacancy_id
        LEFT JOIN specialists s ON s.id = m.specialist_id
        ORDER BY m.similarity_score DESC, m.created_at DESC, m.rank ASC
        LIMIT :raw_limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"raw_limit": raw_limit}).mappings().all()
    items = [dict(row) for row in rows]
    filtered: list[dict[str, Any]] = []
    for item in items:
        if str(item.get("vacancy_status") or "active").strip().lower() != "active":
            continue
        if str(item.get("specialist_status") or "active").strip().lower() != "active":
            continue
        validated = _revalidate_recent_match(item)
        if not validated:
            continue
        filtered.append(_sanitize_match_payload(validated))
        if len(filtered) >= limit:
            break
        continue
=======
def _display_stack_labels(entity: Any) -> list[str]:
    labels: list[str] = []
    seen: set[str] = set()
    for text in _iter_match_texts(_coerce_match_entity(entity).get("stack")):
        label = str(text or "").strip()
        key = _canonical_match_token(label)
        if not label or not key or key in seen:
            continue
        seen.add(key)
        labels.append(label)
    return labels


def _display_stack_overlap_labels(vacancy: Any, specialist: Any) -> list[str]:
    specialist_keys = {_canonical_match_token(label) for label in _display_stack_labels(specialist)}
    overlap: list[str] = []
    for label in _display_stack_labels(vacancy):
        key = _canonical_match_token(label)
        if not key:
            continue
        if any(key == other or key in other or other in key for other in specialist_keys if other):
            overlap.append(label)
    return overlap


def _display_family_gate(vacancy: Any, specialist: Any) -> dict[str, Any]:
    family_gate = dict(_business_family_gate(vacancy, specialist, required_kind="VACANCY", candidate_kind="BENCH"))
    required_family = str(family_gate.get("required_family") or "").strip()
    if family_gate.get("passes") or not required_family:
        return family_gate
    specialist_entity = _coerce_match_entity(specialist)
    specialist_blob = " ".join(
        [
            str(specialist_entity.get("role") or ""),
            " ".join(_display_stack_labels(specialist)),
        ]
    )
    if required_family in _all_plain_stack_families(specialist_blob):
        family_gate["passes"] = True
        family_gate["candidate_family"] = required_family
    return family_gate


def _lite_match_score_components(stored_score: float) -> dict[str, Any]:
    stored = _bounded_score(stored_score)
    return {
        "primary_score": stored,
        "stack_score": 0.0,
        "semantic_score": stored,
        "secondary_score": 0.0,
        "grade_score": 0.0,
        "rate_score": 0.0,
        "location_score": 0.0,
        "final_score": stored,
        "stack_overlap": [],
        "stored_match_score": stored,
        "breakdown": {},
    }


def _match_display_score_components(vacancy: Any, specialist: Any, *, stored_score: float) -> dict[str, Any]:
    family_gate = _display_family_gate(vacancy, specialist)
    details = _apply_business_family_overlap(
        _stack_match_details(vacancy, specialist, required_kind="VACANCY", candidate_kind="BENCH"),
        family_gate,
    )
    visible_overlap = _display_stack_overlap_labels(vacancy, specialist)
    overlap = [
        token
        for token in (visible_overlap or list(details.get("overlap") or []))
        if token and not str(token).startswith("family:")
    ]
    primary_score = _primary_role_score(details)
    if primary_score <= 0 and family_gate.get("passes"):
        primary_score = 0.9
    stack_score = _stack_coverage_score(details)
    vacancy_labels = _display_stack_labels(vacancy)
    if stack_score <= 0 and overlap and vacancy_labels:
        stack_score = min(1.0, len(overlap) / max(1, len(vacancy_labels)))
    grade_score = _grade_match_score(
        _coerce_match_entity(vacancy).get("grade"),
        _coerce_match_entity(specialist).get("grade"),
    )
    rate_score = _budget_alignment_score(_rate_anchor(vacancy), _specialist_budget_rate_anchor(specialist))
    location_score = _location_match_score(
        _coerce_match_entity(vacancy).get("location"),
        _coerce_match_entity(specialist).get("location"),
    )
    secondary_score = _secondary_overlap_score(details.get("required_profile") or {}, details.get("candidate_profile") or {})
    semantic_score = _semantic_similarity(specialist if isinstance(specialist, dict) else {})
    stored = _bounded_score(stored_score)
    return {
        "primary_score": primary_score,
        "stack_score": stack_score,
        "semantic_score": semantic_score,
        "secondary_score": secondary_score,
        "grade_score": grade_score,
        "rate_score": rate_score,
        "location_score": location_score,
        "final_score": stored,
        "stack_overlap": overlap,
        "required_family": family_gate.get("required_family"),
        "candidate_family": family_gate.get("candidate_family"),
        "stored_match_score": stored,
        "breakdown": _score_breakdown(
            primary_score=primary_score,
            stack_score=stack_score,
            secondary_score=secondary_score,
            grade_score=grade_score,
            rate_score=rate_score,
            location_score=location_score,
            semantic_score=semantic_score,
        ),
    }


def count_recent_matches(
    engine,
    *,
    source_scope: Optional[str] = None,
    own_bench_url: Optional[str] = None,
    specialist_id: Optional[str] = None,
    vacancies_today: bool = False,
    matches_today: bool = False,
) -> int:
    from app.db.repo import ensure_specialist_extra_columns

    if hasattr(engine, "begin"):
        ensure_specialist_extra_columns(engine)
    own_url = (own_bench_url or "").strip()
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)
    scope_filter = _source_scope_filter_sql(source_scope, own_bench_condition)
    vacancy_filter = f"""
          COALESCE(v.status, 'active') <> 'hidden'
          AND (v.expires_at IS NULL OR v.expires_at > NOW())
          AND (
            v.specialty_number IS NOT NULL
            OR LOWER(BTRIM(COALESCE(v.company, ''))) = {_sql_string_literal("наша воронка")}
            OR EXISTS (
              SELECT 1
              FROM sources funnel_match_src
              WHERE funnel_match_src.entity_type = 'vacancy'
                AND funnel_match_src.entity_id = v.id
                AND {_funnel_vacancy_source_sql("v", "funnel_match_src")}
            )
          )
    """
    specialist_filter = _listed_specialist_filter_sql("s")
    specialist_match_filter = "AND m.specialist_id = CAST(:specialist_id AS uuid)" if specialist_id else ""
    vacancies_today_filter = (
        """
          AND COALESCE(v.published_at, v.created_at) >= (
            date_trunc('day', timezone('Europe/Moscow', NOW())) AT TIME ZONE 'Europe/Moscow'
          )
        """
        if vacancies_today
        else ""
    )
    matches_today_filter = (
        """
          AND m.created_at >= (
            date_trunc('day', timezone('Europe/Moscow', NOW())) AT TIME ZONE 'Europe/Moscow'
          )
        """
        if matches_today
        else ""
    )
    query = text(
        f"""
        SELECT COUNT(*)
        FROM matches m
        JOIN vacancies v ON v.id = m.vacancy_id
        JOIN specialists s ON s.id = m.specialist_id
        WHERE {vacancy_filter}
          AND {specialist_filter}
          AND {_match_min_score_sql("m")}
          {specialist_match_filter}
          {vacancies_today_filter}
          {matches_today_filter}
          {scope_filter}
        """
    )
    if not hasattr(engine, "begin"):
        return 0
    with engine.begin() as connection:
        params = {"own_url": own_url}
        if specialist_id:
            params["specialist_id"] = specialist_id
        value = connection.execute(query, params).scalar()
    return int(value or 0)


def list_recent_matches(
    engine,
    limit: int = 20,
    *,
    offset: int = 0,
    source_fetcher: MCPSourceFetcherClient | None = None,
    source_scope: Optional[str] = None,
    own_bench_url: Optional[str] = None,
    revalidate: bool = False,
    lite: bool = True,
    specialist_id: Optional[str] = None,
    vacancies_today: bool = False,
    matches_today: bool = False,
) -> list[dict[str, Any]]:
    from app.db.repo import ensure_specialist_extra_columns

    if hasattr(engine, "begin"):
        ensure_specialist_extra_columns(engine)
    page_limit = max(1, min(int(limit), 20000))
    page_offset = max(0, int(offset or 0))
    raw_limit = page_limit if not revalidate else max(page_limit, min(page_limit * 4, 20000))
    own_url = (own_bench_url or "").strip()
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)
    scope_filter = _source_scope_filter_sql(source_scope, own_bench_condition)
    vacancy_filter = _active_vacancy_filter_sql("v") if revalidate else f"""
          COALESCE(v.status, 'active') <> 'hidden'
          AND (v.expires_at IS NULL OR v.expires_at > NOW())
          AND (
            v.specialty_number IS NOT NULL
            OR LOWER(BTRIM(COALESCE(v.company, ''))) = {_sql_string_literal("наша воронка")}
            OR EXISTS (
              SELECT 1
              FROM sources funnel_match_src
              WHERE funnel_match_src.entity_type = 'vacancy'
                AND funnel_match_src.entity_id = v.id
                AND {_funnel_vacancy_source_sql("v", "funnel_match_src")}
            )
          )
    """
    specialist_filter = _visible_specialist_filter_sql("s") if revalidate else _listed_specialist_filter_sql("s")
    specialist_match_filter = "AND m.specialist_id = CAST(:specialist_id AS uuid)" if specialist_id else ""
    vacancies_today_filter = (
        """
          AND COALESCE(v.published_at, v.created_at) >= (
            date_trunc('day', timezone('Europe/Moscow', NOW())) AT TIME ZONE 'Europe/Moscow'
          )
        """
        if vacancies_today
        else ""
    )
    matches_today_filter = (
        """
          AND m.created_at >= (
            date_trunc('day', timezone('Europe/Moscow', NOW())) AT TIME ZONE 'Europe/Moscow'
          )
        """
        if matches_today
        else ""
    )
    vacancy_text_sql = (
        "NULL AS vacancy_description,\n            NULL AS vacancy_original_text,"
        if lite
        else "LEFT(v.description, 1500) AS vacancy_description,\n            LEFT(v.original_text, 1500) AS vacancy_original_text,"
    )
    specialist_text_sql = (
        "NULL AS specialist_description,\n            NULL AS specialist_original_text,"
        if lite
        else "LEFT(s.description, 1500) AS specialist_description,\n            LEFT(s.original_text, 1500) AS specialist_original_text,"
    )
    query = text(
        f"""
        WITH page AS (
          SELECT
            m.id AS match_id,
            m.vacancy_id,
            m.specialist_id,
            m.similarity_score,
            m.rank,
            m.hr_feedback,
            m.hr_feedback_reason,
            m.hr_feedback_comment,
            m.hr_feedback_at,
            m.created_at,
            m.created_at AS match_created_at,
            v.role AS vacancy_role,
            v.company AS vacancy_company,
            v.stack::text AS vacancy_stack,
            v.grade AS vacancy_grade,
            v.status AS vacancy_status,
            v.rate_min AS vacancy_rate_min,
            v.rate_max AS vacancy_rate_max,
            v.currency AS vacancy_currency,
            v.location AS vacancy_location,
            {vacancy_text_sql}
            s.role AS specialist_role,
            s.stack::text AS specialist_stack,
            s.grade AS specialist_grade,
            s.status AS specialist_status,
            s.rate_min AS specialist_rate_min,
            s.rate_max AS specialist_rate_max,
            s.currency AS specialist_currency,
            s.location AS specialist_location,
            {specialist_text_sql}
            s.is_internal,
            s.public_id AS specialist_public_id
          FROM matches m
          JOIN vacancies v ON v.id = m.vacancy_id
          JOIN specialists s ON s.id = m.specialist_id
          WHERE {vacancy_filter}
            AND {specialist_filter}
            AND {_match_min_score_sql("m")}
            {specialist_match_filter}
            {vacancies_today_filter}
            {matches_today_filter}
            {scope_filter}
          ORDER BY {_own_bench_first_order_sql(own_bench_condition)}, m.created_at DESC, m.similarity_score DESC, m.rank ASC
          LIMIT :raw_limit OFFSET :page_offset
        )
        SELECT
          e.*,
          vac_src.vacancy_source_url,
          vac_src.vacancy_source_meta,
          vac_src.vacancy_source_display,
          vac_src.vacancy_partner_name,
          vac_src.vacancy_channel_title,
          vac_src.vacancy_channel_username,
          spec_src.specialist_source_url,
          spec_src.specialist_source_meta,
          spec_src.specialist_source_display,
          (
            COALESCE(e.is_internal, FALSE)
            OR EXISTS (
              SELECT 1
              FROM own_specialists_registry own_list_reg
              WHERE own_list_reg.specialist_id = e.specialist_id
                AND NOT (
                  COALESCE(own_list_reg.is_active, TRUE) = FALSE
                  AND COALESCE(own_list_reg.last_error, '') = 'hidden_registry_row'
                )
            )
          ) AS is_own_bench_source
        FROM page e
        LEFT JOIN LATERAL (
          SELECT
            COALESCE(
              src.message_url,
              src.external_url,
              src.source_meta ->> 'source_url',
              src.source_meta ->> 'external_url'
            ) AS vacancy_source_url,
            jsonb_strip_nulls(jsonb_build_object(
              'partner_company', src.source_meta ->> 'partner_company',
              'partner_name', src.source_meta ->> 'partner_name',
              'partner', src.source_meta ->> 'partner',
              'company_name', src.source_meta ->> 'company_name',
              'company', src.source_meta ->> 'company',
              'source_display', src.source_meta ->> 'source_display',
              'manual_run', src.source_meta ->> 'manual_run'
            ))::text AS vacancy_source_meta,
            COALESCE(src.source_meta ->> 'source_display', src.message_url, src.external_url) AS vacancy_source_display,
            COALESCE(
              NULLIF(src.source_meta ->> 'partner_company', ''),
              NULLIF(src.source_meta ->> 'partner_name', ''),
              NULLIF(src.source_meta ->> 'partner', ''),
              NULLIF(src.source_meta ->> 'company_name', ''),
              NULLIF(src.source_meta ->> 'company', ''),
              NULLIF(ch.title, ''),
              NULLIF(src.chat_title, '')
            ) AS vacancy_partner_name,
            COALESCE(NULLIF(ch.title, ''), NULLIF(src.chat_title, '')) AS vacancy_channel_title,
            NULLIF(ch.username, '') AS vacancy_channel_username
          FROM sources src
          LEFT JOIN channels ch ON ch.telegram_id = src.channel_id
          WHERE src.entity_type='vacancy'
            AND src.entity_id = e.vacancy_id
            AND COALESCE(
              src.message_url,
              src.external_url,
              src.source_meta ->> 'source_url',
              src.source_meta ->> 'external_url'
            ) ~* '^https?://'
          ORDER BY
            CASE
              WHEN COALESCE(
                src.message_url,
                src.external_url,
                src.source_meta ->> 'source_url',
                src.source_meta ->> 'external_url'
              ) = COALESCE(src.message_url, '')
              THEN 0
              ELSE 1
            END,
            src.created_at DESC
          LIMIT 1
        ) vac_src ON TRUE
        LEFT JOIN LATERAL (
          SELECT
            COALESCE(src.external_url, src.message_url) AS specialist_source_url,
            jsonb_strip_nulls(jsonb_build_object(
              'partner_company', src.source_meta ->> 'partner_company',
              'partner_name', src.source_meta ->> 'partner_name',
              'source_person_name', src.source_meta ->> 'source_person_name',
              'source_display', src.source_meta ->> 'source_display',
              'bench_origin', src.source_meta ->> 'bench_origin',
              'resume_url', src.source_meta ->> 'resume_url',
              'cv_url', src.source_meta ->> 'cv_url',
              'row_map', src.source_meta -> 'row_map',
              'structured_fields', src.source_meta -> 'structured_fields'
            ))::text AS specialist_source_meta,
            COALESCE(src.source_meta ->> 'source_display', src.message_url) AS specialist_source_display
          FROM sources src
          WHERE src.entity_type='specialist'
            AND src.entity_id = e.specialist_id
          {_specialist_source_order_sql("src")}
          LIMIT 1
        ) spec_src ON TRUE
        ORDER BY e.created_at DESC, e.similarity_score DESC, e.rank ASC
        """
    )
    with engine.begin() as connection:
        params = {"raw_limit": raw_limit, "page_offset": page_offset, "own_url": own_url}
        if specialist_id:
            params["specialist_id"] = specialist_id
        rows = connection.execute(query, params).mappings().all()
    items = [dict(row) for row in rows]
    filtered: list[dict[str, Any]] = []
    partner_rate_margin = _read_partner_rate_margin_percent(engine)
    for item in items:
>>>>>>> gitlab-backend/master
        vacancy_entity = _hydrate_match_entity(
            {
                "role": item.get("vacancy_role"),
                "company": item.get("vacancy_company"),
                "stack": item.get("vacancy_stack"),
                "grade": item.get("vacancy_grade"),
                "rate_min": item.get("vacancy_rate_min"),
                "rate_max": item.get("vacancy_rate_max"),
                "currency": item.get("vacancy_currency"),
                "location": item.get("vacancy_location"),
                "description": item.get("vacancy_description"),
                "original_text": item.get("vacancy_original_text"),
                "source_meta": item.get("vacancy_source_meta"),
                "source_display": item.get("vacancy_source_display"),
<<<<<<< HEAD
                "created_at": item.get("vacancy_created_at"),
                "updated_at": item.get("vacancy_updated_at"),
=======
                "partner_name": item.get("vacancy_partner_name"),
                "channel_title": item.get("vacancy_channel_title"),
                "channel_username": item.get("vacancy_channel_username"),
>>>>>>> gitlab-backend/master
            },
            entity_type="vacancy",
        )
        specialist_entity = _hydrate_match_entity(
            {
                "id": item.get("specialist_id"),
<<<<<<< HEAD
=======
                "public_id": item.get("specialist_public_id"),
>>>>>>> gitlab-backend/master
                "role": item.get("specialist_role"),
                "stack": item.get("specialist_stack"),
                "grade": item.get("specialist_grade"),
                "rate_min": item.get("specialist_rate_min"),
                "rate_max": item.get("specialist_rate_max"),
                "currency": item.get("specialist_currency"),
                "location": item.get("specialist_location"),
                "description": item.get("specialist_description"),
                "original_text": item.get("specialist_original_text"),
                "source_display": item.get("specialist_source_display"),
                "source_meta": item.get("specialist_source_meta"),
                "is_internal": item.get("is_internal"),
                "is_own_bench_source": item.get("is_own_bench_source"),
            },
            entity_type="specialist",
        )
<<<<<<< HEAD
=======
        specialist_entity = _attach_partner_rate_margin_value([specialist_entity], partner_rate_margin)[0]
>>>>>>> gitlab-backend/master
        hydrated = dict(item)
        hydrated["vacancy_role"] = vacancy_entity.get("role")
        hydrated["vacancy_stack"] = vacancy_entity.get("stack")
        hydrated["vacancy_grade"] = vacancy_entity.get("grade")
        hydrated["vacancy_location"] = vacancy_entity.get("location")
        hydrated["vacancy_description"] = vacancy_entity.get("description")
<<<<<<< HEAD
=======
        hydrated["vacancy_partner_name"] = vacancy_entity.get("partner_name") or item.get("vacancy_partner_name")
        hydrated["vacancy_channel_title"] = vacancy_entity.get("channel_title") or item.get("vacancy_channel_title")
        hydrated["vacancy_channel_username"] = vacancy_entity.get("channel_username") or item.get("vacancy_channel_username")
>>>>>>> gitlab-backend/master
        hydrated["specialist_role"] = specialist_entity.get("role")
        hydrated["specialist_stack"] = specialist_entity.get("stack")
        hydrated["specialist_grade"] = specialist_entity.get("grade")
        hydrated["specialist_location"] = specialist_entity.get("location")
        hydrated["specialist_description"] = specialist_entity.get("description")
        hydrated["specialist_source_display"] = specialist_entity.get("source_display")
        hydrated["specialist_source_meta"] = specialist_entity.get("source_meta")
<<<<<<< HEAD
        filtered.append(_sanitize_match_payload(hydrated))
        if len(filtered) >= limit:
            break
=======
        if not revalidate:
            family_gate = _business_family_gate(
                vacancy_entity,
                specialist_entity,
                required_kind="VACANCY",
                candidate_kind="BENCH",
            )
            if not family_gate.get("passes"):
                continue
            if lite:
                components = _lite_match_score_components(float(item.get("similarity_score") or 0.0))
            else:
                components = _match_display_score_components(
                    vacancy_entity,
                    specialist_entity,
                    stored_score=float(item.get("similarity_score") or 0.0),
                )
            hydrated["score_components"] = components
            hydrated["stack_overlap"] = list(components.get("stack_overlap") or [])
            filtered.append(_sanitize_match_payload(hydrated))
            if len(filtered) >= limit:
                break
            continue
        ranked = rank_specialist_hit(
            vacancy_entity,
            {
                **specialist_entity,
                "semantic_sim": item.get("similarity_score"),
                "sim": item.get("similarity_score"),
            },
        )
        if ranked:
            components = dict(ranked.get("score_components") or {})
            components["stored_match_score"] = float(item.get("similarity_score") or 0.0)
            hydrated["score_components"] = components
            hydrated["stack_overlap"] = components.get("stack_overlap") or []
        else:
            continue
        filtered.append(_sanitize_match_payload(hydrated))
        if len(filtered) >= limit:
            break
    filtered = prefer_own_bench_hits(filtered)
>>>>>>> gitlab-backend/master
    if not source_fetcher:
        return filtered

    fetch_cache: dict[str, Any] = {}
    return [
        _sanitize_match_payload(_resolve_live_sheet_reference(item, source_fetcher=source_fetcher, cache=fetch_cache))
        for item in filtered
    ]


<<<<<<< HEAD
def list_active_specialists_for_matching(engine, *, own_bench_url: Optional[str] = None) -> list[dict[str, Any]]:
    own_url = (own_bench_url or "").strip()
    sql = text(
        """
=======
def list_active_specialists_for_matching(
    engine,
    *,
    own_bench_url: Optional[str] = None,
    source_scope: Optional[str] = None,
    limit: Optional[int] = None,
) -> list[dict[str, Any]]:
    own_url = (own_bench_url or "").strip()
    own_bench_condition = _own_bench_specialist_condition_sql(include_own_url=True)
    scope_filter = _source_scope_filter_sql(source_scope, own_bench_condition)
    limit_sql = "LIMIT :limit" if limit is not None else ""
    sql = text(
        f"""
>>>>>>> gitlab-backend/master
        SELECT
          s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
          0.0 AS sim,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
<<<<<<< HEAD
            ORDER BY src.created_at DESC
=======
            {_specialist_source_order_sql("src")}
>>>>>>> gitlab-backend/master
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
<<<<<<< HEAD
            ORDER BY src.created_at DESC
=======
            {_specialist_source_order_sql("src")}
>>>>>>> gitlab-backend/master
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
<<<<<<< HEAD
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_meta,
          CASE
            WHEN :own_url = '' THEN FALSE
            ELSE EXISTS(
              SELECT 1 FROM own_specialists_registry reg
              WHERE reg.specialist_id = s.id
                AND reg.is_active = TRUE
                AND COALESCE(reg.source_url, '') = :own_url
            )
          END AS is_own_bench_source
        FROM specialists s
        WHERE s.status='active'
          AND (s.expires_at IS NULL OR s.expires_at > NOW())
        ORDER BY s.updated_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"own_url": own_url}).mappings().all()
    return [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows]
=======
            {_specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM specialists s
        WHERE {_visible_specialist_filter_sql("s")}
          {scope_filter}
        ORDER BY {_own_bench_first_order_sql(own_bench_condition)}, s.updated_at DESC
        {limit_sql}
        """
    )
    params: dict[str, object] = {"own_url": own_url}
    if limit is not None:
        params["limit"] = max(1, min(int(limit), 2000))
    with engine.begin() as connection:
        rows = connection.execute(sql, params).mappings().all()
    specialists = [_hydrate_match_entity(dict(row), entity_type="specialist") for row in rows]
    return prefer_own_bench_hits(
        _attach_partner_rate_margin(engine, [item for item in specialists if _has_own_bench_display_name(item)])
    )
>>>>>>> gitlab-backend/master


def list_active_vacancies_for_matching(engine) -> list[dict[str, Any]]:
    sql = text(
<<<<<<< HEAD
        """
        SELECT
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          v.created_at, v.updated_at,
          0.0 AS sim,
          (
            SELECT COALESCE(src.message_url, src.external_url)
=======
        f"""
        SELECT
          v.id, v.role, v.stack::text AS stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location, v.description, v.original_text,
          0.0 AS sim,
          (
            SELECT COALESCE(src.external_url, src.message_url)
>>>>>>> gitlab-backend/master
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='vacancy' AND src.entity_id=v.id
            ORDER BY src.created_at DESC
            LIMIT 1
          ) AS source_meta
        FROM vacancies v
<<<<<<< HEAD
        WHERE v.status='active'
          AND (v.expires_at IS NULL OR v.expires_at > NOW())
=======
        WHERE {_active_vacancy_filter_sql("v")}
>>>>>>> gitlab-backend/master
        ORDER BY v.updated_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql).mappings().all()
<<<<<<< HEAD
    return [item for item in (_hydrate_match_entity(dict(row), entity_type="vacancy") for row in rows) if _is_recent_vacancy(item)]
=======
    return [_hydrate_match_entity(dict(row), entity_type="vacancy") for row in rows]


def _live_match_item_from_ranked(vacancy: dict[str, Any], specialist: dict[str, Any], rank: int) -> dict[str, Any]:
    created_at = datetime.now(timezone.utc)
    return _sanitize_match_payload(
        {
            "vacancy_id": vacancy.get("id"),
            "specialist_id": specialist.get("id"),
            "similarity_score": specialist.get("sim"),
            "rank": rank,
            "created_at": created_at,
            "match_created_at": created_at,
            "vacancy_role": vacancy.get("role"),
            "vacancy_company": vacancy.get("company"),
            "vacancy_stack": vacancy.get("stack"),
            "vacancy_grade": vacancy.get("grade"),
            "vacancy_status": "active",
            "vacancy_rate_min": vacancy.get("rate_min"),
            "vacancy_rate_max": vacancy.get("rate_max"),
            "vacancy_currency": vacancy.get("currency"),
            "vacancy_location": vacancy.get("location"),
            "vacancy_description": vacancy.get("description"),
            "vacancy_original_text": vacancy.get("original_text"),
            "vacancy_source_url": vacancy.get("url"),
            "vacancy_source_display": vacancy.get("source_display"),
            "vacancy_source_meta": vacancy.get("source_meta"),
            "specialist_role": specialist.get("role"),
            "specialist_stack": specialist.get("stack"),
            "specialist_grade": specialist.get("grade"),
            "specialist_status": "active",
            "specialist_rate_min": specialist.get("rate_min"),
            "specialist_rate_max": specialist.get("rate_max"),
            "specialist_currency": specialist.get("currency"),
            "specialist_location": specialist.get("location"),
            "specialist_description": specialist.get("description"),
            "specialist_original_text": specialist.get("original_text"),
            "specialist_source_url": specialist.get("url"),
            "specialist_source_display": specialist.get("source_display"),
            "specialist_source_meta": specialist.get("source_meta"),
            "is_internal": specialist.get("is_internal"),
            "is_own_bench_source": specialist.get("is_own_bench_source"),
            "score_components": specialist.get("score_components"),
        }
    )


def _feedback_pair_keys(engine) -> set[tuple[str, str]]:
    sql = text(
        """
        SELECT vacancy_id, specialist_id
        FROM matches
        WHERE COALESCE(hr_feedback, '') IN ('approved', 'rejected')
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql).mappings().all()
    return {
        (str(row["vacancy_id"]), str(row["specialist_id"]))
        for row in rows
        if row.get("vacancy_id") and row.get("specialist_id")
    }


def list_live_own_bench_matches(engine, *, limit: int = 20, own_bench_url: Optional[str] = None) -> list[dict[str, Any]]:
    own_specialists = list_active_specialists_for_matching(
        engine,
        own_bench_url=own_bench_url,
        source_scope="own",
    )
    if not own_specialists:
        return []

    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    feedback_pairs = _feedback_pair_keys(engine)
    for vacancy in list_active_vacancies_for_matching(engine):
        ranked_hits, _ = rank_specialist_hits(vacancy, own_specialists)
        for hit in ranked_hits[:5]:
            if not passes_match_threshold(hit):
                continue
            key = (str(vacancy.get("id") or ""), str(hit.get("id") or ""))
            if not key[0] or not key[1] or key in seen or key in feedback_pairs:
                continue
            seen.add(key)
            out.append(_live_match_item_from_ranked(vacancy, hit, len(out) + 1))
    out.sort(key=lambda item: float(item.get("similarity_score") or 0.0), reverse=True)
    return out[: max(1, min(int(limit), 1000))]
>>>>>>> gitlab-backend/master


def build_manual_query_entity(text_value: str, *, mode: str, rate_value: int | None = None) -> tuple[dict[str, Any], dict[str, Any] | None]:
    profile = detect_primary_catalog_profile(text_value)
    role = str(profile.get("role") or "").strip() if profile else ""
    stack_terms = [str(term or "").strip() for term in (profile.get("matched_terms") or [])] if profile else []
    stack_terms = [term for term in dict.fromkeys(stack_terms) if term]
    entity_kind = "VACANCY" if mode == "vacancy" else "BENCH"
    manual_role = ""
    if stack_terms:
        manual_primary = next(
            (
                primary
                for term in stack_terms
                for primary in _primary_labels_for_text(term)
                if primary and not str(primary).startswith("profile_")
            ),
            "",
        )
        if manual_primary:
            manual_role = _MANUAL_PROFILE_LABELS.get(manual_primary, manual_primary)
    if not role:
        fallback_profile = _build_stack_profile({"role": text_value.strip(), "stack": [text_value]}, entity_kind="VACANCY" if mode == "vacancy" else "BENCH")
        fallback_primary = next((item for item in (fallback_profile.get("primary") or []) if item and not str(item).startswith("profile_")), "")
        if fallback_primary:
            role = _MANUAL_PROFILE_LABELS.get(fallback_primary, fallback_primary)
            profile = {"id": fallback_primary, "role": role}
            stack_terms = [fallback_primary]
    manual_grade = next(
        (
            grade
            for grade in ("junior", "middle", "senior", "lead")
            if re.search(rf"\b{grade}\b", text_value, flags=re.IGNORECASE)
        ),
        None,
    )
    entity = {
        "role": manual_role or role or text_value.strip(),
        "stack": stack_terms or [text_value],
        "grade": manual_grade.title() if manual_grade else None,
        "location": None,
        "rate_min": int(rate_value) if rate_value is not None else None,
        "rate_max": int(rate_value) if rate_value is not None else None,
        "description": text_value.strip(),
        "entity_kind": entity_kind,
    }
    return entity, profile
