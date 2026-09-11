import { benchItems, inboxItems, logs, matches, vacancies } from "./data";

const DEFAULT_API_BASE_URL = "/api";
const EMPTY_INFO_TEXT = "нет информации в посте";
const UNMAPPED_SPECIALIST_ROLE_LABEL = "Роль не определена";
const GRADE_LABELS = ["Junior", "Junior+", "Middle-", "Middle", "Middle+", "Senior-", "Senior", "Senior+", "Lead"];
const INVALID_SPECIALIST_TEXT_VALUES = new Set([
  "",
  "-",
  ".",
  "/",
  "\\",
  "s",
  "unknown",
  "none",
  "null",
  "n/a",
  "нет",
  "нету",
  "нет информации",
  "—",
  "бенч",
  "наш бенч",
  "bench",
  "own bench",
  "own",
  EMPTY_INFO_TEXT
]);

function normalizeDisplayGrade(value) {
  const raw = String(value ?? "").trim();
  if (!raw || raw === "—" || raw === EMPTY_INFO_TEXT) {
    return "";
  }
  if (GRADE_LABELS.includes(raw)) {
    return raw;
  }
  const compact = raw.toLowerCase().replace(/\s+/g, "");
  if (/junior\+|jun\+|jr\+/.test(compact)) return "Junior+";
  if (/junior|jun|jr|джун/.test(compact)) return "Junior";
  if (/middle\+|mid\+|мидл\+/.test(compact)) return "Middle+";
  if (/middle-|mid-|мидл-/.test(compact)) return "Middle-";
  if (/middle|mid|мидл/.test(compact)) return "Middle";
  if (/senior\+|sen\+|sr\+|сеньор\+/.test(compact)) return "Senior+";
  if (/senior-|sen-|sr-|сеньор-/.test(compact)) return "Senior-";
  if (/senior|sen|sr|сеньор|сеньёр/.test(compact)) return "Senior";
  if (/lead|лид|тимлид|техлид/.test(compact)) return "Lead";
  return "";
}

function resolveApiBaseUrl() {
  const explicitBaseUrl = String(import.meta.env.VITE_API_BASE_URL ?? "").trim();
  if (explicitBaseUrl) {
    return explicitBaseUrl.replace(/\/+$/, "");
  }

  return DEFAULT_API_BASE_URL;
}

const API_BASE_URL = resolveApiBaseUrl();
const USE_MOCKS_ON_ERROR = import.meta.env.VITE_API_FALLBACK_TO_MOCKS === "true";

export function getApiBaseUrl() {
  return API_BASE_URL;
}

function buildUrl(path, params, baseUrl = API_BASE_URL) {
  const base = path.startsWith("http") ? path : joinApiBaseUrlAndPath(baseUrl, path);
  const url = new URL(base, window.location.origin);

  if (params) {
    Object.entries(params).forEach(([key, value]) => {
      if (value === undefined || value === null || value === "") {
        return;
      }

      if (Array.isArray(value)) {
        value.forEach((item) => url.searchParams.append(key, item));
        return;
      }

      url.searchParams.set(key, value);
    });
  }

  return url.toString();
}

function joinApiBaseUrlAndPath(baseUrl, path) {
  const normalizedBaseUrl = String(baseUrl ?? "").trim().replace(/\/+$/, "");
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;

  if (!normalizedBaseUrl) {
    return normalizedPath;
  }

  const baseUsesApiPrefix = normalizedBaseUrl === "/api" || normalizedBaseUrl.endsWith("/api");
  const pathUsesApiPrefix = normalizedPath === "/api" || normalizedPath.startsWith("/api/");

  if (baseUsesApiPrefix && pathUsesApiPrefix) {
    return `${normalizedBaseUrl}${normalizedPath.slice(4)}`;
  }

  return `${normalizedBaseUrl}${normalizedPath}`;
}

async function request(path, options = {}) {
  const { params, timeoutMs, ...fetchOptions } = options;
  const candidateBaseUrls = path.startsWith("http") ? [""] : [API_BASE_URL];
  let lastError = null;

  for (const candidateBaseUrl of candidateBaseUrls) {
    const controller = !fetchOptions.signal && timeoutMs ? new AbortController() : null;
    const timeoutId = controller
      ? window.setTimeout(() => controller.abort(), timeoutMs)
      : null;
    try {
      const response = await fetch(buildUrl(path, params, candidateBaseUrl || API_BASE_URL), {
        headers: {
          Accept: "application/json",
          ...fetchOptions.headers
        },
        signal: controller?.signal ?? fetchOptions.signal,
        ...fetchOptions
      });

      if (!response.ok) {
        const errorText = await response.text();
        let errorMessage = errorText;
        try {
          const payload = JSON.parse(errorText);
          errorMessage = payload?.detail || payload?.message || errorText;
        } catch {
          errorMessage = errorText;
        }
        throw new Error(errorMessage || `Request failed with status ${response.status}`);
      }

      if (response.status === 204) {
        return null;
      }

      const contentType = response.headers.get("content-type") ?? "";
      if (!contentType.includes("application/json")) {
        return null;
      }

      return response.json();
    } catch (error) {
      lastError = error;
    } finally {
      if (timeoutId) {
        window.clearTimeout(timeoutId);
      }
    }
  }

  throw lastError ?? new Error("Request failed");
}

function extractItems(payload) {
  if (Array.isArray(payload)) {
    return payload;
  }

  if (Array.isArray(payload?.items)) {
    return payload.items;
  }

  if (Array.isArray(payload?.results)) {
    return payload.results;
  }

  if (Array.isArray(payload?.data)) {
    return payload.data;
  }

  return [];
}

function normalizeListPayload(payload) {
  const items = extractItems(payload);
  const total = Number(payload?.total);
  const limit = Number(payload?.limit);
  const offset = Number(payload?.offset);
  return {
    items,
    total: Number.isFinite(total) ? total : items.length,
    limit: Number.isFinite(limit) ? limit : items.length,
    offset: Number.isFinite(offset) ? offset : 0
  };
}

function repairMojibake(value) {
  const text = String(value ?? "");
  if (!text) {
    return "";
  }

  try {
    const originalCyrillic = (text.match(/[А-Яа-яЁё]/g) ?? []).length;
    const candidates = [text];

    if (/[ÐÑ]/.test(text)) {
      const utf8FromLatin1 = new TextDecoder("utf-8", { fatal: false }).decode(
        Uint8Array.from(Array.from(text, (char) => char.charCodeAt(0) & 0xff))
      );
      candidates.push(utf8FromLatin1);
    }

    return candidates.reduce((best, candidate) => {
      const score = (candidate.match(/[А-Яа-яЁё]/g) ?? []).length;
      const penalty = /[ÐÑ]|Р[А-я]|С[А-я]|Ѓ|�/.test(candidate) ? 1000 : 0;
      const bestScore = (best.match(/[А-Яа-яЁё]/g) ?? []).length;
      const bestPenalty = /[ÐÑ]|Р[А-я]|С[А-я]|Ѓ|�/.test(best) ? 1000 : 0;
      return score - penalty > bestScore - bestPenalty ? candidate : best;
    }, originalCyrillic ? text : candidates[0]);
  } catch {
    return text;
  }
}

function looksBrokenText(value) {
  const text = String(value ?? "").trim();
  if (!text) {
    return false;
  }

  if (/[ÐÑ]|Р[А-яЁё]|С[А-яЁё]|Ѓ|�/.test(text)) {
    return true;
  }

  const punctuationMatches = text.match(/[=;:<>{}\[\]\\]/g) ?? [];
  const cyrillicMatches = text.match(/[А-Яа-яЁё]/g) ?? [];
  const wordMatches = text.match(/[A-Za-zА-Яа-яЁё]{2,}/g) ?? [];

  if (punctuationMatches.length >= 3 && cyrillicMatches.length === 0) {
    return true;
  }

  if (wordMatches.length === 0 && punctuationMatches.length >= 2) {
    return true;
  }

  return false;
}

function toReadableText(value) {
  const repaired = repairMojibake(value).trim();
  if (!repaired || looksBrokenText(repaired)) {
    return "";
  }
  return repaired;
}

function toSafeSpecialistText(value) {
  const text = toReadableText(value).trim();
  const normalized = text.toLowerCase();
  if (
    !text
    || INVALID_SPECIALIST_TEXT_VALUES.has(normalized)
    || /^[.\-_/\\]+$/.test(normalized)
    || /^\d+(?:[.,]\d+)?$/.test(normalized)
    || (/\d/.test(normalized) && /(руб|₽|час|hour|\/h)/i.test(normalized))
  ) {
    return "";
  }
  return text;
}

function toArray(value) {
  if (Array.isArray(value)) {
    return value.filter(Boolean).map((item) => toReadableText(item)).filter(Boolean);
  }

  if (typeof value === "string") {
    return toReadableText(value)
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean);
  }

  return [];
}

function parseObjectLike(value) {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return value;
  }

  const raw = String(value ?? "").trim();
  if (!raw) {
    return {};
  }

  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

function toDisplayDate(value) {
  const raw = String(value ?? "").trim();
  if (!raw) {
    return EMPTY_INFO_TEXT;
  }

  const formatDate = (dateValue) => {
    try {
      return new Intl.DateTimeFormat("ru-RU", {
        day: "2-digit",
        month: "2-digit",
        year: "numeric",
        hour: "2-digit",
        minute: "2-digit"
      }).format(dateValue);
    } catch {
      return "";
    }
  };

  const parsedRawDate = new Date(raw);
  if (!Number.isNaN(parsedRawDate.getTime())) {
    return formatDate(parsedRawDate) || raw;
  }

  const readable = toReadableText(value);
  if (!readable) {
    return EMPTY_INFO_TEXT;
  }

  const parsedReadableDate = new Date(readable);
  if (!Number.isNaN(parsedReadableDate.getTime())) {
    return formatDate(parsedReadableDate) || readable;
  }

  return readable;
}

function toDisplayStatus(value, fallback = "Активно") {
  const normalized = String(value ?? "").trim().toLowerCase();
  if (!normalized) {
    return fallback;
  }
  if (normalized === "active") {
    return "Активно";
  }
  if (normalized === "closed") {
    return "Закрыто";
  }
  if (normalized === "hidden") {
    return "Скрыто";
  }
  return toReadableText(value) || fallback;
}

function extractUrls(value) {
  return Array.from(String(value ?? "").matchAll(/https?:\/\/\S+/gi)).map((match) => match[0]);
}

function isSpreadsheetUrl(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return normalized.includes("docs.google.com/spreadsheets/")
    || normalized.includes("disk.yandex.ru/i/")
    || normalized.includes("disk.360.yandex.ru/i/")
    || normalized.includes("/edit?gid=");
}

function isTelegramUrl(value) {
  return /https?:\/\/t\.me\//i.test(String(value ?? "").trim());
}

function pickActualSpecialistUrl(...values) {
  const urls = values.flatMap((value) => extractUrls(value));
  const nonTelegram = urls.find((url) => !isTelegramUrl(url));
  if (nonTelegram) {
    return nonTelegram;
  }
  const explicit = values
    .map((value) => String(value ?? "").trim())
    .find((value) => value && /^https?:\/\//i.test(value) && !isTelegramUrl(value));
  return explicit ?? "";
}

function extractResumeUrlFromText(value) {
  const text = repairMojibake(value);
  if (!text) {
    return "";
  }

  const labeledMatch = text.match(/(?:Резюме|Resume|CV)\s*:\s*(https?:\/\/\S+)/i);
  if (labeledMatch?.[1]) {
    return labeledMatch[1].trim();
  }

  const urls = extractUrls(text).filter((url) => !isTelegramUrl(url));
  return urls[0] ?? "";
}

function pickResumeUrl(...values) {
  const urls = values.flatMap((value) => extractUrls(value));
  const resumeUrl = urls.find((url) => !isTelegramUrl(url) && !isSpreadsheetUrl(url));
  if (resumeUrl) {
    return resumeUrl;
  }

  const explicit = values
    .map((value) => String(value ?? "").trim())
    .find((value) => value && /^https?:\/\//i.test(value) && !isTelegramUrl(value) && !isSpreadsheetUrl(value));

  return explicit ?? "";
}

function pickResumeUrlFromObject(value) {
  const source = parseObjectLike(value);
  for (const [key, fieldValue] of Object.entries(source)) {
    if (!/(cv|resume|резюме|ссылка)/i.test(String(key))) {
      continue;
    }
    const url = pickResumeUrl(fieldValue);
    if (url) {
      return url;
    }
  }
  return "";
}

function pickSpreadsheetUrl(...values) {
  const urls = values.flatMap((value) => extractUrls(value));
  const sheetUrl = urls.find((url) => isSpreadsheetUrl(url) && !isTelegramUrl(url));
  if (sheetUrl) {
    return sheetUrl;
  }

  const explicit = values
    .map((value) => String(value ?? "").trim())
    .find((value) => value && /^https?:\/\//i.test(value) && isSpreadsheetUrl(value) && !isTelegramUrl(value));

  return explicit ?? "";
}

function extractSpecialistCvUrl(sourceMeta, ...fallbackValues) {
  const meta = parseObjectLike(sourceMeta);
  return pickResumeUrl(
    meta?.structured_fields?.resume_url,
    meta?.structured_fields?.cv_url,
    pickResumeUrlFromObject(meta?.structured_fields),
    meta?.row_map?.resume_url,
    meta?.row_map?.cv_url,
    pickResumeUrlFromObject(meta?.row_map),
    meta?.resume_url,
    meta?.cv_url,
    extractResumeUrlFromText(meta?.description),
    extractResumeUrlFromText(meta?.normalized_text),
    ...fallbackValues
  );
}

function extractSpecialistTableUrl(sourceMeta, ...fallbackValues) {
  const meta = parseObjectLike(sourceMeta);
  return pickSpreadsheetUrl(
    meta?.external_url,
    meta?.source_url,
    meta?.external_metadata?.source_url,
    meta?.table_url,
    meta?.sheet_url,
    ...fallbackValues
  );
}

function attachMetadata(row, item) {
  if (Array.isArray(row) && item && typeof item === "object") {
    row.meta = item;
  }
  return row;
}

function normalizeMatchScore(value) {
  const rawScore = Number(value ?? 0);
  if (!Number.isFinite(rawScore) || rawScore <= 0) {
    return 0;
  }

  const percentScore = rawScore <= 1 ? rawScore * 100 : rawScore;
  return Math.max(1, Math.min(100, Math.round(percentScore * 10) / 10));
}

function formatPercentScore(value) {
  const numeric = Number(value ?? 0);
  if (!Number.isFinite(numeric) || numeric <= 0) {
    return "0.0%";
  }
  return `${numeric.toFixed(1)}%`;
}

function formatMoneyRange(min, max, currency = "RUB") {
  const symbol = currency === "RUB" ? "₽" : currency ?? "";
  if (min && max) {
    return `${min}–${max} ${symbol}`.trim();
  }
  if (max) {
    return `до ${max} ${symbol}`.trim();
  }
  if (min) {
    return `от ${min} ${symbol}`.trim();
  }
  return null;
}

function firstNonEmptyString(...values) {
  for (const value of values) {
    const text = toReadableText(value);
    if (text && text !== "—") {
      return text;
    }
  }
  return EMPTY_INFO_TEXT;
}

function deriveVacancyOwner(item) {
  return firstNonEmptyString(
    item.source_meta?.manager_name,
    item.source_meta?.source_sender_name,
    item.sender_name,
    item.chat_title,
    item.author,
    "—"
  );
}

function deriveSpecialistName(item) {
  const candidates = [
    item.source_meta?.structured_fields?.contact,
    item.source_meta?.row_map?.contact,
    item.name,
    item.candidate,
    item.specialist,
    item.source_meta?.structured_fields?.name,
    item.source_meta?.row_map?.name,
    item.source_meta?.source_person_name,
    extractLabeledValue(item.description, ["Column 1", "Имя", "Name"])
  ];
  return candidates.map((value) => toSafeSpecialistText(value)).find(Boolean) || "—";
}

function deriveSpecialistRole(item) {
  const canonicalRole = toSafeSpecialistText(item.canonical_role);
  const hasDictionaryMatch = Boolean(item.role_mapped || item.role_dictionary_id || item.role_alias);
  if (hasDictionaryMatch && canonicalRole) {
    return canonicalRole;
  }
  const backendRole = toSafeSpecialistText(item.role);
  if (backendRole && backendRole !== UNMAPPED_SPECIALIST_ROLE_LABEL && backendRole !== "Unknown") {
    return backendRole;
  }
  if (canonicalRole && canonicalRole !== UNMAPPED_SPECIALIST_ROLE_LABEL && canonicalRole !== "Unknown") {
    return canonicalRole;
  }
  const fallbackRole = toSafeSpecialistText(
    firstNonEmptyString(
      item.title,
      item.source_meta?.structured_fields?.specialization,
      item.source_meta?.row_map?.specialization,
      item.source_meta?.structured_fields?.role,
      item.source_meta?.row_map?.role,
      extractLabeledValue(item.original_text, ["Специализация", "Specialization", "Роль", "Role"]),
      toArray(item.stack ?? item.skills ?? item.tech_stack)[0]
    )
  );
  if (fallbackRole) {
    return fallbackRole;
  }
  return UNMAPPED_SPECIALIST_ROLE_LABEL;
}

function deriveSpecialistGrade(item) {
  const explicitGrade = firstNonEmptyString(
    item.grade,
    item.level,
    item.source_meta?.structured_fields?.grade,
    item.source_meta?.row_map?.grade
  );
  if (explicitGrade) {
    return explicitGrade;
  }

  const structuredFields = item.source_meta?.structured_fields ?? {};
  const rateFields = [
    structuredFields.developer_middle_rate,
    structuredFields.analyst_middle_rate,
    structuredFields.tester_middle_rate,
    structuredFields.middle_rate,
    structuredFields.rate
  ].map((value) => toReadableText(value)).join(" ");

  return /middle/i.test(rateFields) || rateFields.trim() ? "Middle" : "—";
}

function deriveSpecialistRate(item) {
  const structuredFields = item.source_meta?.structured_fields ?? {};
  const rowMap = item.source_meta?.row_map ?? {};
  const rate = item.rate
    ?? item.salary
    ?? item.compensation
    ?? item.hourly_rate
    ?? structuredFields.rate
    ?? structuredFields.salary
    ?? structuredFields.compensation
    ?? rowMap.rate
    ?? rowMap.salary
    ?? rowMap.compensation
    ?? formatMoneyRange(item.rate_min, item.rate_max, item.currency);

  return firstNonEmptyString(rate, "—");
}

function extractLabeledValue(text, labels) {
  const source = repairMojibake(text);
  if (!source) {
    return "";
  }

  for (const label of labels) {
    const pattern = new RegExp(`${label}\\s*[:\\-]\\s*([^\\n;]+)`, "i");
    const match = source.match(pattern);
    if (match?.[1]) {
      const candidate = toReadableText(match[1]);
      if (candidate) {
        return candidate;
      }
    }
  }

  return "";
}

function parseSpecialistName(item, fallbackName) {
  const sourceMeta = item.specialist_source_meta && typeof item.specialist_source_meta === "object" ? item.specialist_source_meta : {};
  const explicitName = firstNonEmptyString(
    item.candidate?.displayName,
    item.candidate?.name,
    item.specialist?.displayName,
    item.specialist?.name,
    item.candidate_name,
    sourceMeta.source_person_name,
    sourceMeta.structured_fields?.name,
    sourceMeta.row_map?.name
  );
  if (explicitName) {
    return explicitName;
  }

  const sourceName = extractLabeledValue(item.specialist_source_display, ["Специалист", "Кандидат", "Имя", "Name"]);
  if (sourceName) {
    return sourceName;
  }

  const rawName = extractLabeledValue(item.specialist_original_text, ["Имя", "Name"]);
  if (rawName) {
    return rawName;
  }

  return fallbackName;
}

function buildReadableLiveBenchReference(item) {
  const sheet = toReadableText(item.specialist_live_sheet_name);
  const row = Number(item.specialist_live_row_index ?? 0);
  const parts = [];
  if (sheet) {
    parts.push(`Вкладка: ${sheet}`);
  }
  if (Number.isFinite(row) && row > 0) {
    parts.push(`Строка: ${row}`);
  }
  return parts.join(" · ");
}

function extractSourceIndex(sourceMeta, sourceDisplay) {
  const directValue = toReadableText(sourceMeta?.source_index);
  if (directValue) {
    return directValue;
  }

  const displayValue = String(sourceDisplay ?? "");
  const match = displayValue.match(/(?:Индекс|Index)\s*:\s*([^\s;]+)/i);
  return match?.[1]?.trim() ?? "";
}

function buildCandidateReference(item, candidateName, candidateLocation) {
  const sourceMeta = parseObjectLike(item.specialist_source_meta);
  const metaSheet = toReadableText(sourceMeta.sheet_name) || toReadableText(sourceMeta.table_name);
  const metaRow = Number(sourceMeta.external_row_index ?? sourceMeta.row_index ?? 0);
  const sourceIndex = extractSourceIndex(sourceMeta, sourceMeta.source_display);
  const liveName = firstNonEmptyString(
    item.specialist_live_name,
    sourceMeta.source_person_name,
    sourceMeta.structured_fields?.name,
    sourceMeta.row_map?.name,
    candidateName
  );
  const liveLocation = firstNonEmptyString(
    item.specialist_live_location,
    sourceMeta.structured_fields?.location,
    sourceMeta.row_map?.location,
    candidateLocation
  );
  const identityParts = [];
  const referenceParts = [];
  const liveReference = buildReadableLiveBenchReference(item);
  const sourceKind = String(sourceMeta?.source_kind ?? "").trim().toLowerCase();
  const isSheetLike = Boolean(
    metaSheet
    || metaRow > 0
    || sourceKind === "google_sheet"
    || sourceKind === "sheet"
    || sourceKind === "spreadsheet"
    || sourceKind === "file"
  );

  if (liveName && liveName !== "—") {
    identityParts.push(liveName);
  }
  if (liveLocation && liveLocation !== "—") {
    identityParts.push(liveLocation);
  }

  if (liveReference) {
    referenceParts.push(liveReference);
  } else if (isSheetLike) {
    if (metaSheet) {
      referenceParts.push(`Вкладка: ${metaSheet}`);
    }
    if (Number.isFinite(metaRow) && metaRow > 0) {
      referenceParts.push(`Строка: ${metaRow}`);
    } else if (sourceIndex) {
      referenceParts.push(`Строка: ${sourceIndex}`);
    }
  }

  return {
    identity: identityParts.join(" · "),
    reference: referenceParts.join(" · ")
  };
}

function formatLiveBenchReference(item) {
  const sheet = toReadableText(item.specialist_live_sheet_name);
  const row = Number(item.specialist_live_row_index ?? 0);
  const parts = [];
  if (sheet) {
    parts.push(`Вкладка: ${sheet}`);
  }
  if (Number.isFinite(row) && row > 0) {
    parts.push(`Строка: ${row}`);
  }
  return parts.join(" · ");
}

function extractSourceDisplayField(sourceDisplay, labels) {
  const text = repairMojibake(sourceDisplay);
  if (!text) {
    return "";
  }

  for (const label of labels) {
    const pattern = new RegExp(`${label}\\s*:\\s*([^;\\n]+)`, "i");
    const match = text.match(pattern);
    if (match?.[1]) {
      const value = toReadableText(match[1]);
      if (value) {
        return value;
      }
    }
  }

  return "";
}

function deriveBenchOriginLabel(item, sourceMeta, sourceDisplay) {
  if (item?.is_own_bench_source || item?.specialist?.is_own_bench_source) {
    return "Наш бенч";
  }

  const explicit = firstNonEmptyString(
    sourceMeta?.partner_name,
    sourceMeta?.partner,
    sourceMeta?.company_name,
    sourceMeta?.company,
    extractSourceDisplayField(sourceDisplay, ["Партнер", "Партнёр", "Компания", "Источник", "Менеджер"])
  );
  if (explicit && !/^web_api$/i.test(explicit)) {
    return explicit;
  }

  const externalUrl = firstNonEmptyString(sourceMeta?.external_url, sourceMeta?.source_url);
  if (/docs\.google\.com\/spreadsheets/i.test(externalUrl)) {
    return "Партнёрский Google Sheet";
  }
  if (/yandex\.(ru|com)/i.test(externalUrl)) {
    return "Партнёрский Yandex Disk";
  }

  return "Партнёрский бенч";
}

function buildSpecialistTableReference(item) {
  const sourceMeta = item?.source_meta && typeof item.source_meta === "object" ? item.source_meta : {};
  const sheet = firstNonEmptyString(
    sourceMeta.sheet_name,
    sourceMeta.table_name,
    extractSourceDisplayField(item?.source_display, ["Лист", "Sheet", "Таблица", "Table"])
  );
  const rowCandidates = [
    sourceMeta.external_row_index,
    sourceMeta.row_index,
    sourceMeta.source_index,
    extractSourceDisplayField(item?.source_display, ["Строка", "Row", "Индекс", "Index"])
  ];
  const rowValue = rowCandidates
    .map((value) => String(value ?? "").trim())
    .find((value) => value && value !== "0");
  const parts = [];

  if (sheet && sheet !== EMPTY_INFO_TEXT) {
    parts.push(`Вкладка: ${sheet}`);
  }
  if (rowValue) {
    parts.push(`Строка: ${rowValue}`);
  }

  return parts.join(" · ") || EMPTY_INFO_TEXT;
}

function normalizeVacancy(item) {
  if (Array.isArray(item)) {
    return attachMetadata([
      "—",
      firstNonEmptyString(item[0], "—"),
      firstNonEmptyString(Array.isArray(item[1]) ? item[1][0] : item[1], item[0], "—"),
      firstNonEmptyString(item[2], "—"),
      firstNonEmptyString(item[3], "—"),
      firstNonEmptyString(item[5], "—"),
      EMPTY_INFO_TEXT
    ], { legacy: true });
  }

  const rate = item.rate
    ?? item.salary
    ?? item.compensation
    ?? formatMoneyRange(item.rate_min, item.rate_max, item.currency);

  return attachMetadata([
    deriveVacancyOwner(item),
    firstNonEmptyString(item.title, item.canonical_role, item.role, item.company, item.client, item.customer, "—"),
    firstNonEmptyString(item.canonical_role, item.role, item.title, toArray(item.stack ?? item.skills ?? item.tech_stack)[0], "—"),
    normalizeDisplayGrade(firstNonEmptyString(item.grade, item.level)) || "—",
    firstNonEmptyString(rate, "—"),
    toDisplayDate(item.published_at ?? item.date ?? item.created_at ?? item.updated_at),
    toDisplayDate(item.created_at)
  ], item);
}

function normalizeBench(item) {
  if (Array.isArray(item)) {
    return attachMetadata([
      firstNonEmptyString(item[0], "—"),
      firstNonEmptyString(Array.isArray(item[1]) ? item[1][0] : item[1], "—"),
      firstNonEmptyString(item[2], "—"),
      firstNonEmptyString(item[3], "—"),
      EMPTY_INFO_TEXT,
      EMPTY_INFO_TEXT,
      EMPTY_INFO_TEXT
    ], { legacy: true });
  }

  const benchReference = buildSpecialistTableReference(item);
  const cvUrl = extractSpecialistCvUrl(
    item?.source_meta,
    item?.original_text,
    extractResumeUrlFromText(item?.description)
  );
  const tableUrl = extractSpecialistTableUrl(
    item?.source_meta,
    item?.source_url,
    item?.source_display
  );
  return attachMetadata([
    deriveSpecialistName(item),
    deriveSpecialistRole(item),
    normalizeDisplayGrade(deriveSpecialistGrade(item)) || "—",
    deriveSpecialistRate(item),
    benchReference,
    toDisplayDate(item.updated_at ?? item.created_at ?? item.source_meta?.message_date),
    toDisplayDate(item.created_at)
  ], { ...item, benchReference, cv_url: cvUrl || "", table_url: tableUrl || "" });
}

function normalizeInbox(item) {
  if (Array.isArray(item)) {
    return item;
  }

  return attachMetadata([
    firstNonEmptyString(item.type, item.kind, "Другое"),
    firstNonEmptyString(item.source, item.chat, item.channel, "—"),
    firstNonEmptyString(item.author, item.username, item.sender, "—"),
    firstNonEmptyString(item.preview, item.text, item.summary, "—"),
    toDisplayStatus(item.status, "Активно"),
    toDisplayDate(item.date ?? item.created_at ?? item.received_at),
    toDisplayDate(item.created_at)
  ], item);
}

function normalizeLog(item) {
  if (Array.isArray(item)) {
    return item;
  }

  return [
    firstNonEmptyString(item.status, item.result, EMPTY_INFO_TEXT),
    firstNonEmptyString(item.model, item.provider, EMPTY_INFO_TEXT),
    firstNonEmptyString(repairMojibake(item.message_id ?? item.messageId ?? item.id ?? EMPTY_INFO_TEXT)),
    firstNonEmptyString(repairMojibake(item.duration_ms ?? item.duration ?? item.latency_ms ?? EMPTY_INFO_TEXT)),
    toDisplayDate(item.date ?? item.created_at ?? item.timestamp),
    toDisplayDate(item.created_at)
  ];
}

function normalizeMatch(item) {
  if (item && !Array.isArray(item)) {
    const specialistSourceMeta = parseObjectLike(item.specialist_source_meta);
    const isOwnBenchMatch = Boolean(item.is_own_bench_source || item.specialist?.is_own_bench_source);
    const source =
      item.source === "own_bench" || item.source === "partner_bench"
        ? item.source
        : item.origin === "own_bench" || item.origin === "partner_bench"
          ? item.origin
          : isOwnBenchMatch
            ? "own_bench"
            : "partner_bench";
    const vacancyRole = firstNonEmptyString(item.vacancy?.role, item.vacancy_role, item.role, item.title, item.canonical_role, EMPTY_INFO_TEXT);
    const vacancyCompanyName = firstNonEmptyString(item.vacancy?.company, item.company, item.vacancy_company, item.client, item.customer, EMPTY_INFO_TEXT);
    const vacancyTitle = firstNonEmptyString(
      item.vacancy?.role,
      item.vacancy_role,
      item.role,
      item.title,
      item.canonical_role,
      item.vacancy?.company,
      item.company,
      item.vacancy_company,
      EMPTY_INFO_TEXT
    );
    const specialistRole = firstNonEmptyString(
      item.candidate?.role,
      item.specialist_role,
      item.specialist?.role,
      item.candidate_stack?.[0],
      item.specialist_stack?.[0],
        EMPTY_INFO_TEXT
      );
      const specialistName = parseSpecialistName(item, specialistRole);
      const matchTitle = `${specialistName || specialistRole || EMPTY_INFO_TEXT} → ${vacancyTitle || vacancyRole || EMPTY_INFO_TEXT}`;
    const specialistLocation = firstNonEmptyString(
      item.specialist_live_location,
      item.candidate?.location,
      item.specialist?.location,
      item.specialist_location,
      extractLabeledValue(item.specialist_original_text, ["Локация", "Location", "Город", "City"])
      ) || EMPTY_INFO_TEXT;
    const candidateReference = buildCandidateReference({ ...item, specialist_source_meta: specialistSourceMeta }, specialistName, specialistLocation);
    const candidateBenchOrigin = deriveBenchOriginLabel(item, specialistSourceMeta, item.specialist_source_display);
    const candidateBenchTable = firstNonEmptyString(
      specialistSourceMeta.table_name,
      specialistSourceMeta.sheet_name,
      extractSourceDisplayField(item.specialist_source_display, ["Таблица", "Table", "Лист", "Sheet"])
    );
    const specialistSourceUrl = extractSpecialistCvUrl(
      specialistSourceMeta,
      item.specialist_live_resume_url,
      item.specialist_original_text,
      extractResumeUrlFromText(item.specialist_description)
    ) || null;
    const specialistTableUrl = extractSpecialistTableUrl(
      specialistSourceMeta,
      item.specialist_source_url,
      item.specialist_source_display
    ) || null;
    const score = normalizeMatchScore(item.score ?? item.similarity_score ?? 0);
    const scoreComponents = parseObjectLike(item.score_components);
    const stackOverlap = toArray(scoreComponents.stack_overlap ?? item.stack_overlap ?? item.overlap);
    const vacancyRate = item.vacancy?.rate
      ?? item.vacancy_rate
      ?? formatMoneyRange(item.vacancy_rate_min, item.vacancy_rate_max, item.vacancy_currency);
    const candidateRate = item.candidate?.rate
      ?? item.specialist?.rate
      ?? item.candidate_rate
      ?? item.specialist_rate
      ?? formatMoneyRange(item.specialist_rate_min, item.specialist_rate_max, item.specialist_currency)
      ?? formatMoneyRange(item.rate_min, item.rate_max, item.currency);
    const matchCreatedDate = toDisplayDate(item.match_created_at ?? item.created_at ?? item.updated_at ?? item.date);
    const vacancyId = String(item.vacancy_id ?? item.vacancy?.id ?? "").trim();
    const specialistId = String(item.specialist_id ?? item.specialist?.id ?? item.candidate?.id ?? "").trim();
    const matchId = String(item.match_id ?? item.id ?? `${vacancyId}:${specialistId}`).trim();

    return {
      id: matchId,
      matchId,
      vacancyId,
      specialistId,
      score,
      rank: Number(item.rank ?? item.stored_match_rank ?? 0) || null,
      title: matchTitle,
      vacancy: {
        company: vacancyTitle,
        companyName: vacancyCompanyName,
        role: vacancyRole,
        stack: toArray(item.vacancy?.stack ?? item.vacancy_stack ?? item.vacancy_skills),
          grade: normalizeDisplayGrade(firstNonEmptyString(item.vacancy?.grade, item.vacancy_grade)) || EMPTY_INFO_TEXT,
          rate: firstNonEmptyString(vacancyRate, EMPTY_INFO_TEXT),
          location: firstNonEmptyString(item.vacancy?.location, item.vacancy_location, EMPTY_INFO_TEXT),
        sourceUrl: item.vacancy?.sourceUrl ?? item.vacancy?.source_url ?? item.vacancy_source_url ?? item.source_url ?? null
      },
      candidate: {
        name: specialistName,
        role: specialistRole,
        stack: toArray(item.candidate?.stack ?? item.specialist?.stack ?? item.candidate_stack ?? item.specialist_stack),
          grade: normalizeDisplayGrade(firstNonEmptyString(item.candidate?.grade, item.specialist?.grade, item.candidate_grade, item.specialist_grade)) || EMPTY_INFO_TEXT,
          rate: firstNonEmptyString(candidateRate, EMPTY_INFO_TEXT),
        location: specialistLocation,
        isInternal: Boolean(item.is_internal || item.specialist?.is_internal),
        isOwnBenchSource: Boolean(item.is_own_bench_source || item.specialist?.is_own_bench_source),
        identityHint: candidateReference.identity,
        benchReference: candidateReference.reference,
        benchOrigin: candidateBenchOrigin,
        benchTable: candidateBenchTable,
        sourceDisplay: firstNonEmptyString(item.candidate?.sourceDisplay, item.specialist?.sourceDisplay, item.specialist_source_display, ""),
        sourceMeta: specialistSourceMeta,
        sourceUrl: specialistSourceUrl,
        tableUrl: specialistTableUrl
      },
      status: firstNonEmptyString(item.status, "На проверке"),
      feedback: String(item.hr_feedback ?? item.feedback ?? "").trim(),
      date: toDisplayDate(item.date ?? item.updated_at ?? item.match_created_at ?? item.created_at),
      createdDate: matchCreatedDate,
      scoreComponents,
      stackOverlap,
      source,
      priorityLabel:
        firstNonEmptyString(
          item.priorityLabel,
          item.priority_label,
          source === "own_bench" ? "Наш специалист" : "Партнерский бенч"
        )
    };
  }

  return {
    id: "",
    matchId: "",
    vacancyId: "",
    specialistId: "",
    score: 0,
    title: "Автоматический мэтчинг",
    vacancy: { company: EMPTY_INFO_TEXT, stack: [], grade: EMPTY_INFO_TEXT, rate: EMPTY_INFO_TEXT, location: EMPTY_INFO_TEXT },
    candidate: { name: EMPTY_INFO_TEXT, role: EMPTY_INFO_TEXT, stack: [], grade: EMPTY_INFO_TEXT, rate: EMPTY_INFO_TEXT, location: EMPTY_INFO_TEXT, identityHint: "", benchReference: "" },
    status: "На проверке",
    feedback: "",
    date: EMPTY_INFO_TEXT,
    createdDate: EMPTY_INFO_TEXT,
    source: "partner_bench",
    priorityLabel: "Партнерский бенч"
  };
}

async function getList(path, normalizer, fallbackItems, params) {
  try {
    const payload = await request(path, { params });
    return extractItems(payload).map(normalizer);
  } catch (error) {
    if (!USE_MOCKS_ON_ERROR) {
      throw error;
    }

    console.warn(`API fallback for ${path}:`, error);
    return fallbackItems.map(normalizer);
  }
}

async function getListPage(path, params) {
  const payload = await request(path, { params });
  return normalizeListPayload(payload);
}

async function getAllPages(path, normalizer, fallbackItems, params) {
  try {
    const pageSize = 200;
    const firstPage = await getListPage(path, { ...(params ?? {}), limit: pageSize, offset: 0 });
    const rawItems = [...firstPage.items];

    for (let offset = pageSize; offset < firstPage.total; offset += pageSize) {
      const page = await getListPage(path, { ...(params ?? {}), limit: pageSize, offset });
      rawItems.push(...page.items);
    }

    return rawItems.map(normalizer);
  } catch (error) {
    if (!USE_MOCKS_ON_ERROR) {
      throw error;
    }

    console.warn(`API fallback for ${path}:`, error);
    return fallbackItems.map(normalizer);
  }
}

export async function getVacancies(params) {
  return getAllPages("/api/vacancies", normalizeVacancy, vacancies, params);
}

export async function getBench(params) {
  return getAllPages("/api/specialists", normalizeBench, benchItems, params);
}

export async function getBenchPage(params) {
  try {
    const page = await getListPage("/api/specialists", params);
    return {
      ...page,
      items: page.items.map(normalizeBench)
    };
  } catch (error) {
    if (!USE_MOCKS_ON_ERROR) {
      throw error;
    }

    console.warn("API fallback for /api/specialists page:", error);
    const normalizedItems = benchItems.map(normalizeBench);
    const offset = Number(params?.offset ?? 0);
    const limit = Number(params?.limit ?? normalizedItems.length);
    return {
      items: normalizedItems.slice(offset, offset + limit),
      total: normalizedItems.length,
      limit,
      offset
    };
  }
}

export async function getBenchTotals() {
  const [allPage, ownPage, partnerPage] = await Promise.all([
    getListPage("/api/specialists", { bench_scope: "all", limit: 1, offset: 0 }),
    getListPage("/api/specialists", { bench_scope: "own", limit: 1, offset: 0 }),
    getListPage("/api/specialists", { bench_scope: "partner", limit: 1, offset: 0 })
  ]);

  return {
    all: allPage.total,
    own: ownPage.total,
    partner: partnerPage.total
  };
}

export async function importTextSync(payload) {
  return request("/api/imports/text-sync", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function importUrlSync(payload) {
  return request("/api/imports/url-sync", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function importFileSync({ file, forcedType, benchOrigin }) {
  const formData = new FormData();
  formData.append("file", file);
  if (forcedType) {
    formData.append("forced_type", forcedType);
  }
  if (benchOrigin) {
    formData.append("bench_origin", benchOrigin);
  }
  return request("/api/imports/file-sync", {
    method: "POST",
    body: formData
  });
}

export async function getTelegramChannels() {
  return request("/api/admin/telegram/channels");
}

export async function upsertTelegramChannel(payload) {
  return request("/api/admin/telegram/channels", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function importTelegramVacancies(params) {
  return request("/api/admin/telegram/import-vacancies", {
    method: "POST",
    params
  });
}

export async function rebuildMatching(params) {
  return request("/api/admin/matching/rebuild", {
    method: "POST",
    params
  });
}

export async function runFullRefresh(params) {
  return request("/api/admin/refresh/full", {
    method: "POST",
    params
  });
}

export async function getJobStatus(jobId) {
  return request(`/api/jobs/${jobId}`);
}

export async function saveCsvExport(payload) {
  return request("/api/admin/exports/save-csv", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify(payload)
  });
}

function normalizeManualRunItem(item) {
  return {
    ...item,
    title: firstNonEmptyString(item.title, "—"),
    display_name: firstNonEmptyString(item.display_name, ""),
    role_label: firstNonEmptyString(item.role_label, ""),
    subtitle: firstNonEmptyString(item.subtitle, ""),
    meta: firstNonEmptyString(item.meta, ""),
    identity_hint: firstNonEmptyString(item.identity_hint, ""),
    reference: firstNonEmptyString(item.reference, ""),
    kind_label: firstNonEmptyString(item.kind_label, "Результат"),
    source_bucket_label: firstNonEmptyString(item.source_bucket_label, ""),
    tags: toArray(item.tags),
    overlap: toArray(item.overlap),
    score: normalizeMatchScore(item.score)
  };
}

function normalizeManualRunResponse(payload) {
  const items = extractItems(payload).map(normalizeManualRunItem);
  const sections = Array.isArray(payload?.sections)
    ? payload.sections.map((section) => ({
        ...section,
        title: firstNonEmptyString(section.title, "Результаты"),
        empty_text: firstNonEmptyString(section.empty_text, "Совпадений нет"),
        items: extractItems(section).map(normalizeManualRunItem)
      }))
    : [];

  return {
    ...payload,
    title: firstNonEmptyString(payload?.title, "Ручной прогон"),
    description: firstNonEmptyString(payload?.description, ""),
    matched_profile: firstNonEmptyString(payload?.matched_profile, ""),
    items,
    sections
  };
}

export async function getPartnerBenchSources() {
  return request("/api/admin/partner-bench-sources");
}

export async function getInbox(params) {
  return getList("/api/inbox", normalizeInbox, inboxItems, params);
}

export async function getLogs(params) {
  return getList("/api/logs", normalizeLog, logs, params);
}

export async function getMatches(params) {
  try {
    const { timeoutMs = 120000, ...queryParams } = params ?? {};
    const baseParams = {
      limit: 1000,
      ...queryParams
    };

    const payload = await request("/api/matches", {
      params: baseParams,
      timeoutMs
    });
    return extractItems(payload).map(normalizeMatch);
  } catch (error) {
    if (!USE_MOCKS_ON_ERROR) {
      throw error;
    }

    console.warn("API fallback for /api/matches:", error);
    return matches.map((item, index) =>
      normalizeMatch({
        ...item,
        source: item.source ?? (index === 0 ? "own_bench" : "partner_bench"),
        priorityLabel: item.priorityLabel ?? (index === 0 ? "Наш специалист" : "Партнерский бенч")
      })
    );
  }
}

export async function submitMatchFeedback({ vacancyId, specialistId, action, reasonCode, reasonText, comment, score, rank }) {
  return request(`/api/matches/${vacancyId}/${specialistId}/feedback`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      action,
      reason_code: reasonCode || null,
      reason_text: reasonText || null,
      comment: comment || null,
      score: typeof score === "number" ? score : null,
      rank: typeof rank === "number" ? rank : null
    })
  });
}

export async function getHealth() {
  return request("/api/health");
}

export async function runManualMatch(payload) {
  const result = await request("/api/manual-run", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
  return normalizeManualRunResponse(result);
}

export async function getSettings() {
  return request("/api/settings");
}

export async function updateSettings(payload) {
  return request("/api/settings", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function getRoleDictionary() {
  return request("/api/settings/role-dictionary");
}

export async function updateRoleDictionary(payload) {
  return request("/api/settings/role-dictionary", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function getManagedEntities(params) {
  return request("/api/settings/entities", { params });
}

export async function updateManagedEntity(entityType, entityId, payload) {
  return request(`/api/settings/entities/${entityType}/${entityId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function deleteManagedEntity(entityType, entityId) {
  return request(`/api/settings/entities/${entityType}/${entityId}`, {
    method: "DELETE"
  });
}

export async function runOwnBenchSync() {
  return request("/api/admin/jobs/own-bench-sync", {
    method: "POST"
  });
}

export async function runPartnerSync() {
  return request("/api/admin/jobs/partner-sync", {
    method: "POST"
  });
}

export async function runVacancyStatusReconcile() {
  return request("/api/admin/vacancies/reconcile-statuses", {
    method: "POST"
  });
}

export const api = {
  getVacancies,
  getBench,
  getBenchPage,
  getBenchTotals,
  importTextSync,
  importUrlSync,
  importFileSync,
  getTelegramChannels,
  upsertTelegramChannel,
  importTelegramVacancies,
  rebuildMatching,
  runFullRefresh,
  getJobStatus,
  saveCsvExport,
  getPartnerBenchSources,
  getApiBaseUrl,
  getInbox,
  getLogs,
  getMatches,
  submitMatchFeedback,
  getHealth,
  runManualMatch,
  getSettings,
  updateSettings,
  getRoleDictionary,
  updateRoleDictionary,
  getManagedEntities,
  updateManagedEntity,
  deleteManagedEntity,
  runOwnBenchSync,
  runPartnerSync,
  runVacancyStatusReconcile
};





