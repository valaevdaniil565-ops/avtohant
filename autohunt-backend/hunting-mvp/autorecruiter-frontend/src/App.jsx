
import React from "react";
import {
  dashboardStats,
  navItems
} from "./data";
import { api } from "./api";

const iconPaths = {
  grid: "M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z",
  inbox: "M4 5h16v10l-2 5H6l-2-5zM4 13h16",
  briefcase: "M8 6V4h8v2M4 8h16v10H4z",
  users: "M9 11a3 3 0 1 0 0-6a3 3 0 0 0 0 6zm6 1a2.5 2.5 0 1 0 0-5a2.5 2.5 0 0 0 0 5zM4 20a5 5 0 0 1 10 0M13 20a4 4 0 0 1 7 0",
  link: "M10 14l4-4M7 17H6a4 4 0 1 1 0-8h3M17 7h1a4 4 0 1 1 0 8h-3",
  bolt: "M13 2L4 14h6l-1 8l9-12h-6z",
  wave: "M3 12h4l2-6l4 12l2-6h6",
  gear: "M12 3l1 2.2l2.4.6l-.5 2.4l1.7 1.7l-1.7 1.7l.5 2.4l-2.4.6L12 21l-1-2.2l-2.4-.6l.5-2.4L7.4 14l1.7-1.7l-.5-2.4l2.4-.6zM12 9a3 3 0 1 0 0 6a3 3 0 0 0 0-6z"
};

const initialTheme = "light";
const initialCollections = {
  inbox: [],
  vacancies: [],
  bench: [],
  matches: [],
  logs: []
};
const emptyCollections = {
  inbox: [],
  vacancies: [],
  bench: [],
  matches: [],
  logs: []
};
const defaultSettings = {
  ttlDefault: "30",
  ttlLongTerm: "90",
  matchThreshold: "50"
};
const initialApiStatus = {
  state: "checking",
  title: "Проверяем backend",
  message: "Frontend пытается подключиться к API и базе данных.",
  details: ""
};
const EMPTY_INFO_TEXT = "нет информации в посте";
const GRADE_FILTER_OPTIONS = ["Junior", "Junior+", "Middle-", "Middle", "Middle+", "Senior-", "Senior", "Senior+", "Lead"];
const MATCH_REJECT_REASONS = [
  { code: "role_mismatch", label: "Не та роль" },
  { code: "stack_mismatch", label: "Не подходит стек" },
  { code: "grade_mismatch", label: "Не подходит грейд" },
  { code: "rate_mismatch", label: "Ставка специалиста выше бюджета" },
  { code: "location_mismatch", label: "Не подходит формат/локация" },
  { code: "hidden_or_wrong_specialist", label: "Специалист скрыт или неактуален" },
  { code: "bad_vacancy", label: "Вакансия невалидна" },
  { code: "duplicate", label: "Дубль совпадения" },
  { code: "other", label: "Другое" }
];

function buildRoleFilterOptions(roleDictionary = []) {
  return Array.from(
    new Set(
      roleDictionary
        .map((item) => String(item?.label ?? item?.name ?? item?.canonical_role ?? item?.role ?? "").trim())
        .filter(Boolean)
    )
  ).sort((left, right) => left.localeCompare(right, "ru"));
}

function buildBenchOwnerFilterOptions(items = [], partnerBenchSources = [], ownBenchSourceUrl = "") {
  const values = new Set();
  if (ownBenchSourceUrl) {
    values.add("Наш бенч");
  }
  for (const source of partnerBenchSources || []) {
    const name = String(source?.name ?? "").trim();
    if (name) {
      values.add(name);
    }
  }
  for (const item of items || []) {
    const owner = resolveBenchExportPartnerName(item, partnerBenchSources, ownBenchSourceUrl);
    if (owner) {
      values.add(owner);
    }
  }
  return Array.from(values).sort((left, right) => left.localeCompare(right, "ru"));
}

const exampleTexts = {
  vacancy: [
    "Senior Java Developer",
    "Стек: Java 17, Spring Boot, Kafka, PostgreSQL.",
    "Формат: офис/гибрид, Москва.",
    "До 450 000 ₽."
  ].join("\n"),
  bench: [
    "Senior Python Developer",
    "Опыт: 6 лет.",
    "Стек: Python, Django, FastAPI, PostgreSQL.",
    "Локация: удаленно, ставка 400 000 ₽."
  ].join("\n")
};

const keywordStopwords = new Set([
  "это",
  "для",
  "или",
  "как",
  "что",
  "где",
  "при",
  "без",
  "под",
  "над",
  "из",
  "на",
  "по",
  "до",
  "от",
  "вы",
  "мы",
  "they",
  "with",
  "from",
  "that",
  "this",
  "your",
  "have",
  "has",
  "the",
  "and",
  "опыт",
  "лет",
  "год",
  "года"
]);

const roleProfiles = [
  { id: "python", terms: ["python", "питон", "питонист", "django", "fastapi", "flask"] },
  { id: "java", terms: ["java", "spring", "spring boot", "kotlin"] },
  { id: "php", terms: ["php", "bitrix", "laravel", "symfony"] },
  { id: "frontend", terms: ["frontend", "front-end", "react", "vue", "angular", "javascript", "typescript"] },
  { id: "designer", terms: ["designer", "design", "дизайнер", "ux", "ui", "figma", "product design"] },
  { id: "analyst", terms: ["analyst", "analysis", "аналитик", "системный аналитик", "business analyst", "business analysis"] },
  { id: "qa", terms: ["qa", "quality assurance", "тестировщик", "tester", "test automation", "авто qa", "manual qa"] },
  { id: "devops", terms: ["devops", "sre", "platform engineer", "kubernetes", "terraform", "argo cd", "argocd"] },
  { id: "data", terms: ["data engineer", "data analyst", "data scientist", "etl", "bi", "analyst data", "ml engineer"] },
  { id: "mobile", terms: ["android", "ios", "mobile", "swift", "kotlin developer", "flutter", "react native"] },
  { id: "product", terms: ["product manager", "project manager", "pm", "delivery manager", "scrum master"] }
];

const matchFamilyLabels = {
  uxui: "UX/UI дизайн",
  react: "React frontend",
  qa_manual: "ручное тестирование",
  aqa: "автотестирование",
  java: "Java",
  go: "Go",
  python: "Python",
  php: "PHP",
  devops: "DevOps/SRE",
  pm: "управление проектами",
  dotnet: ".NET",
  sap: "SAP",
  "1c": "1C",
  fullstack: "fullstack",
  frontend_other: "frontend",
  data_engineer: "Data Engineering",
  data_science: "Data Science",
  analyst: "аналитика"
};

const matchEvidenceLabels = {
  designer: "дизайнер",
  qa: "QA",
  manual: "ручное тестирование",
  frontend: "frontend",
  react: "React",
  figma: "Figma",
  ux: "UX",
  ui: "UI"
};

function normalizeText(value) {
  return String(value ?? "")
    .toLowerCase()
    .replace(/\s+/g, " ")
    .trim();
}

function uniqueNonEmpty(values) {
  const seen = new Set();
  const out = [];
  for (const value of values) {
    const text = String(value ?? "").trim();
    if (!text || text === "—" || text === EMPTY_INFO_TEXT) {
      continue;
    }
    const key = normalizeText(text);
    if (!key || seen.has(key)) {
      continue;
    }
    seen.add(key);
    out.push(text);
  }
  return out;
}

function formatMatchFamily(value) {
  const key = normalizeText(value).replace(/^family:/, "");
  return matchFamilyLabels[key] ?? "";
}

function formatMatchEvidenceToken(value) {
  const raw = String(value ?? "").trim();
  if (!raw) {
    return "";
  }
  if (/^profile_\d+$/i.test(raw)) {
    return "";
  }
  if (raw.startsWith("family:")) {
    return formatMatchFamily(raw);
  }
  const key = normalizeText(raw);
  return matchEvidenceLabels[key] ?? raw;
}

function buildMatchEvidenceLabels(match) {
  return uniqueNonEmpty([
    formatMatchFamily(match?.scoreComponents?.required_family),
    formatMatchFamily(match?.scoreComponents?.candidate_family),
    ...(Array.isArray(match?.stackOverlap) ? match.stackOverlap.map(formatMatchEvidenceToken) : [])
  ]);
}

function buildDisplayStack(match, side) {
  const stack = side === "candidate" ? match?.candidate?.stack : match?.vacancy?.stack;
  const familyKey = side === "candidate"
    ? match?.scoreComponents?.candidate_family
    : match?.scoreComponents?.required_family;
  return uniqueNonEmpty([
    formatMatchFamily(familyKey),
    ...buildMatchEvidenceLabels(match),
    ...(Array.isArray(stack) ? stack : [])
  ]).slice(0, 6);
}

function extractFirstUrl(value) {
  const match = String(value ?? "").match(/https?:\/\/\S+/i);
  return match ? match[0] : "";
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

function normalizeComparableValue(value) {
  const text = String(value ?? "").trim();
  return text && text !== "—" && text !== EMPTY_INFO_TEXT ? text : "";
}

function formatDisplayPercent(value) {
  const numeric = Number(value ?? 0);
  if (!Number.isFinite(numeric)) {
    return "0.0%";
  }
  return `${numeric.toFixed(1)}%`;
}

function normalizeUnitScore(value) {
  const numeric = Number(value ?? 0);
  if (!Number.isFinite(numeric) || numeric <= 0) {
    return 0;
  }
  return Math.max(0, Math.min(1, numeric > 1 ? numeric / 100 : numeric));
}

function buildScoreCalculationDetails(match) {
  const components = match?.scoreComponents ?? {};
  const overlap = Array.isArray(match?.stackOverlap) ? match.stackOverlap.filter(Boolean) : [];
  return {
    humanSummary: buildHumanScoreSummary(match, components, overlap)
  };
}

function buildHumanScoreSummary(match, components, overlap) {
  const primary = normalizeUnitScore(components.primary_score);
  const stack = normalizeUnitScore(components.stack_score);
  const grade = normalizeUnitScore(components.grade_score);
  const rate = normalizeUnitScore(components.rate_score);
  const weakParts = [];
  const strongParts = [];

  if (primary >= 0.9) strongParts.push("роль/направление совпали");
  else weakParts.push("роль не подтверждена полностью");

  if (stack >= 0.5) strongParts.push(overlap.length ? `есть пересечение по стеку: ${overlap.slice(0, 4).join(", ")}` : "стек частично совпал");
  else weakParts.push("стек дал слабый вклад");

  if (grade >= 0.75) strongParts.push("грейд совместим");
  else weakParts.push("грейд не усилил совпадение");

  if (rate >= 0.75) strongParts.push("ставка подходит");
  else weakParts.push("ставка не подтверждена или выше бюджета");

  const strongText = strongParts.length ? strongParts.join("; ") : "сильных подтверждений мало";
  const weakText = weakParts.length ? `Ограничения: ${weakParts.join("; ")}.` : "";
  return `${strongText}. ${weakText}`.trim();
}

function firstNonEmptyString(...values) {
  for (const value of values) {
    const text = String(value ?? "").trim();
    if (text && text !== "—" && text !== EMPTY_INFO_TEXT) {
      return text;
    }
  }
  return "";
}

function isMissingInfo(value) {
  const text = String(value ?? "").trim();
  return !text || text === "—" || text === EMPTY_INFO_TEXT;
}

function sideLabel(title) {
  return String(title ?? "").toLowerCase().includes("специалист") ? "специалиста" : "вакансии";
}

function contextualEmptyText(title, field) {
  const side = sideLabel(title);
  const labels = {
    name: side === "специалиста" ? "нет имени специалиста" : "нет названия вакансии",
    subtitle: side === "специалиста" ? "нет роли специалиста" : "нет роли вакансии",
    stack: `нет стека ${side}`,
    grade: `нет грейда ${side}`,
    rate: `нет ставки ${side}`,
    location: `нет локации ${side}`
  };
  return labels[field] || `нет данных ${side}`;
}

function displayOrContext(value, title, field) {
  return isMissingInfo(value) ? contextualEmptyText(title, field) : value;
}

function formatMatchTitle(match) {
  const candidateName = displayOrContext(match?.candidate?.name, "Специалист", "name");
  const vacancyName = displayOrContext(match?.vacancy?.company, "Вакансия", "name");
  return `${candidateName} → ${vacancyName}`;
}

function isOwnBenchMatchItem(item) {
  return item?.source === "own_bench" || Boolean(item?.candidate?.isOwnBenchSource);
}

function compareMatchesOwnBenchThenScore(left, right, sortOrder = "desc") {
  const leftOwn = isOwnBenchMatchItem(left) ? 0 : 1;
  const rightOwn = isOwnBenchMatchItem(right) ? 0 : 1;
  if (leftOwn !== rightOwn) {
    return leftOwn - rightOwn;
  }
  const delta = Number(right?.score || 0) - Number(left?.score || 0);
  return sortOrder === "asc" ? -delta : delta;
}

function extractSourceDisplayField(sourceDisplay, labels) {
  const text = String(sourceDisplay ?? "");
  if (!text) {
    return "";
  }

  for (const label of labels) {
    const pattern = new RegExp(`${label}\\s*:\\s*([^;\\n]+)`, "i");
    const match = text.match(pattern);
    if (match?.[1]) {
      const value = String(match[1] ?? "").trim();
      if (value) {
        return value;
      }
    }
  }

  return "";
}

function buildMatchExplanation(match) {
  const scoreDetails = buildScoreCalculationDetails(match);
  return [
    {
      label: "Почему такой процент",
      value: scoreDetails.humanSummary || "Система сравнила роль, стек, грейд, ставку и формат работы. Подробных подтверждений для этой пары мало, поэтому стоит проверить её вручную."
    }
  ];
}

function normalizeSourceUrlForMatch(value) {
  const raw = String(value ?? "").trim();
  if (!raw) {
    return "";
  }

  try {
    const url = new URL(raw);
    return `${url.origin}${url.pathname}`.replace(/\/+$/, "").toLowerCase();
  } catch {
    return raw.replace(/[?#].*$/, "").replace(/\/+$/, "").toLowerCase();
  }
}

function resolvePartnerBenchName(match, partnerBenchSources) {
  if (match?.candidate?.isOwnBenchSource) {
    return "Наш бенч";
  }

  const sourceMeta = match?.candidate?.sourceMeta ?? {};
  const candidateUrls = [
    sourceMeta.external_url,
    sourceMeta.source_url,
    match?.candidate?.sourceUrl
  ].map(normalizeSourceUrlForMatch).filter(Boolean);

  const partnerName = partnerBenchSources.find((item) => {
    const sourceUrl = normalizeSourceUrlForMatch(item?.source_url);
    return sourceUrl && candidateUrls.some((candidateUrl) => candidateUrl === sourceUrl);
  })?.name;

  if (partnerName) {
    return partnerName;
  }

  return match?.candidate?.benchOrigin || "Партнёрский бенч";
}

function resolvePartnerSourceName(
  { isOwnBench = false, sourceMeta = {}, sourceUrl = "", sourceDisplay = "", fallback = "" },
  partnerBenchSources,
  ownBenchSourceUrl = ""
) {
  if (isOwnBench) {
    return "Наш бенч";
  }

  const candidateUrls = [
    sourceMeta?.external_url,
    sourceMeta?.source_url,
    sourceMeta?.external_metadata?.source_url,
    sourceUrl
  ].map(normalizeSourceUrlForMatch).filter(Boolean);

  const normalizedOwnUrl = normalizeSourceUrlForMatch(ownBenchSourceUrl);
  if (normalizedOwnUrl && candidateUrls.some((candidateUrl) => candidateUrl === normalizedOwnUrl)) {
    return "Наш бенч";
  }

  const partnerName = (partnerBenchSources || []).find((item) => {
    const partnerSourceUrl = normalizeSourceUrlForMatch(item?.source_url);
    return partnerSourceUrl && candidateUrls.some((candidateUrl) => candidateUrl === partnerSourceUrl);
  })?.name;
  if (partnerName) {
    return partnerName;
  }

  const explicit = firstNonEmptyString(
    sourceMeta?.partner_name,
    sourceMeta?.partner,
    sourceMeta?.company_name,
    sourceMeta?.company,
    sourceMeta?.source_sender_name,
    sourceMeta?.manager_name,
    sourceMeta?.chat_title,
    extractSourceDisplayField(sourceDisplay, ["Партнер", "Партнёр", "Компания", "Источник", "Менеджер"])
  );

  if (explicit && !/^web_api$/i.test(explicit)) {
    return explicit;
  }

  return fallback || "Партнёрский бенч";
}

function resolveBenchExportPartnerName(item, partnerBenchSources, ownBenchSourceUrl) {
  const meta = item?.meta ?? {};
  const sourceMeta = meta?.source_meta ?? {};
  return resolvePartnerSourceName(
    {
      isOwnBench: Boolean(meta?.is_own_bench_source) || /^наш бенч$/i.test(String(meta?.benchOrigin ?? meta?.bench_origin ?? "").trim()),
      sourceMeta,
      sourceUrl: sourceMeta?.external_url || sourceMeta?.source_url || meta?.source_url,
      sourceDisplay: meta?.source_display,
      fallback: meta?.benchOrigin ?? meta?.bench_origin ?? ""
    },
    partnerBenchSources,
    ownBenchSourceUrl
  );
}

function resolveVacancyExportPartnerName(item, partnerBenchSources) {
  const meta = item?.meta ?? {};
  const sourceMeta = meta?.source_meta ?? {};
  return resolvePartnerSourceName(
    {
      sourceMeta,
      sourceUrl: sourceMeta?.external_url || sourceMeta?.source_url || meta?.source_url,
      sourceDisplay: meta?.source_display,
      fallback: item?.[0] ?? ""
    },
    partnerBenchSources
  );
}

function resolveInboxExportPartnerName(item, partnerBenchSources) {
  const meta = item?.meta ?? {};
  const sourceMeta = meta?.source_meta ?? {};
  return resolvePartnerSourceName(
    {
      sourceMeta,
      sourceUrl: sourceMeta?.external_url || sourceMeta?.source_url || meta?.source_url,
      sourceDisplay: meta?.source_display,
      fallback: item?.[1] ?? ""
    },
    partnerBenchSources
  );
}

function isTelegramUrl(value) {
  return /https?:\/\/t\.me\//i.test(String(value ?? "").trim());
}

function pickActualSpecialistLink(...values) {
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

function pickResumeLink(...values) {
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

function extractResumeLinkFromText(value) {
  const text = String(value ?? "");
  if (!text) {
    return "";
  }
  const labeledMatch = text.match(/(?:Резюме|Resume|CV)\s*:\s*(https?:\/\/\S+)/i);
  if (labeledMatch?.[1]) {
    return labeledMatch[1].trim();
  }
  return "";
}

function pickCvLink(meta) {
  const sourceMeta = meta?.source_meta ?? {};
  return pickResumeLink(
    meta?.cv_url,
    sourceMeta?.structured_fields?.resume_url,
    sourceMeta?.row_map?.resume_url,
    sourceMeta?.resume_url,
    extractResumeLinkFromText(meta?.description),
    extractResumeLinkFromText(meta?.original_text)
  );
}

function pickTableLink(meta) {
  const sourceMeta = meta?.source_meta ?? {};
  const candidate = firstNonEmptyString(
    sourceMeta?.external_url,
    sourceMeta?.source_url,
    sourceMeta?.external_metadata?.source_url,
    meta?.table_url,
    meta?.source_url
  );
  return isSpreadsheetUrl(candidate) ? candidate : "";
}

function buildSpecialistAccess(meta = {}, reference = "") {
  const cvUrl = pickCvLink(meta);
  if (cvUrl) {
    return {
      href: cvUrl,
      text: "Открыть CV"
    };
  }

  const tableUrl = pickTableLink(meta);
  if (tableUrl) {
    return {
      href: tableUrl,
      text: reference ? `Открыть таблицу (${reference})` : "Открыть таблицу"
    };
  }

  return {
    href: "",
    text: EMPTY_INFO_TEXT
  };
}

function buildMatchCandidateAccess(match) {
  const candidate = match?.candidate ?? {};
  const reference = normalizeComparableValue(candidate.benchReference);
  if (candidate.sourceUrl) {
    return {
      href: candidate.sourceUrl,
      text: "Открыть CV"
    };
  }
  if (candidate.tableUrl) {
    return {
      href: candidate.tableUrl,
      text: reference ? `Открыть таблицу (${reference})` : "Открыть таблицу"
    };
  }
  return {
    href: "",
    text: reference || EMPTY_INFO_TEXT
  };
}

function buildDialogLinkRow(label, href, text) {
  const normalizedHref = String(href ?? "").trim();
  if (!normalizedHref) {
    return null;
  }

  return {
    label,
    value: text ?? normalizedHref,
    href: normalizedHref
  };
}

function resolveCollectionItemSourceUrl(item) {
  const meta = item?.meta ?? item ?? {};
  return pickActualSpecialistLink(
    meta.source_url,
    meta.sourceUrl,
    meta.source_display,
    meta.original_text
  );
}

function enrichManualRunResultWithLinks(result, mode, sourceCollections) {
  if (!result || typeof result !== "object") {
    return result;
  }

  const sourceItems = mode === "vacancy" ? sourceCollections.bench : sourceCollections.vacancies;
  const sourceUrlById = new Map(
    (sourceItems || []).map((item) => {
      const meta = item?.meta ?? item ?? {};
      return [String(meta.id ?? ""), resolveCollectionItemSourceUrl(item)];
    }).filter(([id, url]) => id && url)
  );

  const enrichItem = (item) => ({
    ...item,
    source_url: String(item?.source_url ?? "").trim() || sourceUrlById.get(String(item?.id ?? "")) || ""
  });

  return {
    ...result,
    items: Array.isArray(result.items) ? result.items.map(enrichItem) : [],
    sections: Array.isArray(result.sections)
      ? result.sections.map((section) => ({
          ...section,
          items: Array.isArray(section.items) ? section.items.map(enrichItem) : []
        }))
      : []
  };
}

function itemContainsFilters(item, filters) {
  const haystack = normalizeText(`${JSON.stringify(item)} ${JSON.stringify(item?.meta ?? {})}`);
  return filters.every((filter) => {
    if (!filter) {
      return true;
    }

    const aliases = filter === "ок" || filter === "ok" ? ["ок", "ok"] : [filter];
    return aliases.some((alias) => haystack.includes(alias));
  });
}

function extractKeywords(value) {
  return normalizeText(value)
    .replace(/[^\p{L}\p{N}+#.]/gu, " ")
    .split(" ")
    .filter((word) => word.length > 2)
    .filter((word) => !keywordStopwords.has(word));
}

function extractRoleProfileIds(value) {
  const haystack = ` ${normalizeText(value)} `;
  return roleProfiles
    .filter((profile) => profile.terms.some((term) => haystack.includes(` ${normalizeText(term)} `)))
    .map((profile) => profile.id);
}

function extractRoleLine(value) {
  const lines = String(value ?? "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);

  return lines.find((line) =>
    /developer|engineer|designer|аналитик|дизайнер|разработчик|devops|qa|tester|тестировщик/i.test(line)
  ) ?? "";
}

function buildRunCorpus(mode, collections) {
  if (mode === "bench") {
    return collections.vacancies.map((item) => ({
      id: item[0],
      title: item.meta?.role ?? item.meta?.title ?? item[0],
      subtitle: `${item[2]} • ${item[4]}`,
      meta: item[3],
      tags: item[1],
      kindLabel: "Вакансия",
      searchableText: [
        item.meta?.role,
        item.meta?.title,
        item.meta?.company,
        item[0],
        item[1].join(" "),
        item[2],
        item[3],
        item[4],
        item[5]
      ].join(" "),
      roleProfiles: extractRoleProfileIds([
        item.meta?.role,
        item.meta?.title,
        item.meta?.description,
        item[0],
        item[1].join(" ")
      ].join(" "))
    }));
  }

  return collections.bench.map((item) => ({
    id: item[0],
    title: item.meta?.name ?? item.meta?.candidate ?? item.meta?.specialist ?? item[0],
    subtitle: `${item[2]} • ${item[4]}`,
    meta: item[3],
    tags: item[1],
    kindLabel: "Бенч",
    searchableText: [
      item.meta?.name,
      item.meta?.role,
      item.meta?.title,
      item[0],
      item[1].join(" "),
      item[2],
      item[3],
      item[4],
      item[5],
      item[6]
    ].join(" "),
    roleProfiles: extractRoleProfileIds([
      item.meta?.role,
      item.meta?.name,
      item.meta?.description,
      item[0],
      item[1].join(" ")
    ].join(" "))
  }));
}

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function normalizeExportText(value) {
  const text = String(value ?? "").trim();
  return text && text !== "—" ? text : EMPTY_INFO_TEXT;
}

function renderExportCell(cell) {
  if (cell && typeof cell === "object" && !Array.isArray(cell)) {
    const text = normalizeExportText(cell.text ?? cell.value);
    const href = String(cell.href ?? "").trim();
    if (href) {
      return `<a href="${escapeHtml(href)}">${escapeHtml(text)}</a>`;
    }
    return escapeHtml(text);
  }

  return escapeHtml(normalizeExportText(cell));
}

function downloadWordExport({ filename, title, subtitle = "", sections }) {
  const generatedAt = new Date().toLocaleString("ru-RU");
  const sectionHtml = sections.map((section) => {
    const headerHtml = section.columns.map((column) => `<th>${escapeHtml(column)}</th>`).join("");
    const rowsHtml = section.rows.length
      ? section.rows.map((row) => `<tr>${row.map((cell) => `<td>${renderExportCell(cell)}</td>`).join("")}</tr>`).join("")
      : `<tr><td colspan="${section.columns.length}">${escapeHtml("Нет данных для выгрузки.")}</td></tr>`;

    return `
      <section class="section">
        <h2>${escapeHtml(section.title)}</h2>
        ${section.subtitle ? `<p class="section-subtitle">${escapeHtml(section.subtitle)}</p>` : ""}
        <table>
          <thead><tr>${headerHtml}</tr></thead>
          <tbody>${rowsHtml}</tbody>
        </table>
      </section>
    `;
  }).join("");

  const html = `
    <html>
      <head>
        <meta charset="utf-8" />
        <title>${escapeHtml(title)}</title>
        <style>
          body { font-family: Calibri, Arial, sans-serif; color: #1f2937; padding: 24px; }
          h1 { font-size: 22px; margin: 0 0 8px; }
          h2 { font-size: 16px; margin: 22px 0 8px; }
          p { margin: 0 0 12px; }
          .meta { color: #6b7280; font-size: 12px; margin-bottom: 18px; }
          .section-subtitle { color: #4b5563; font-size: 13px; }
          table { border-collapse: collapse; width: 100%; margin-top: 8px; }
          th, td { border: 1px solid #d1d5db; text-align: left; vertical-align: top; padding: 8px; font-size: 12px; }
          th { background: #f3f4f6; }
          a { color: #2563eb; text-decoration: underline; }
        </style>
      </head>
      <body>
        <h1>${escapeHtml(title)}</h1>
        ${subtitle ? `<p>${escapeHtml(subtitle)}</p>` : ""}
        <div class="meta">Сформировано: ${escapeHtml(generatedAt)}</div>
        ${sectionHtml}
      </body>
    </html>
  `;

  const blob = new Blob(["\ufeff", html], {
    type: "application/msword;charset=utf-8"
  });
  const objectUrl = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = objectUrl;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  window.setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
}

function normalizeCsvCell(value) {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return normalizeExportText(value.text ?? value.value ?? value.href ?? "");
  }
  return normalizeExportText(value);
}

function escapeCsvCell(value) {
  const text = normalizeCsvCell(value).replace(/\r?\n/g, " ").replace(/\s+/g, " ").trim();
  return `"${text.replace(/"/g, '""')}"`;
}

function downloadCsvExport({ filename, columns, rows }) {
  const csv = [
    columns.map(escapeCsvCell).join(";"),
    ...rows.map((row) => row.map(escapeCsvCell).join(";"))
  ].join("\r\n");

  const blob = new Blob(["\ufeff", csv], {
    type: "text/csv;charset=utf-8"
  });
  const objectUrl = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = objectUrl;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  window.setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
}

function buildManualRunResult(queryText, mode, collections) {
  if (!queryText.trim()) {
    return {
      title: "Нет текста для анализа",
      description: "Вставьте описание вакансии или бенча, чтобы получить релевантную выдачу.",
      items: []
    };
  }

  const queryKeywords = extractKeywords(queryText);
  if (!queryKeywords.length) {
    return {
      title: "Ключевые слова не выделены",
      description: "Добавьте больше деталей: стек, грейд, домен, локацию, формат работы и ставку.",
      items: []
    };
  }

  const explicitRoleProfiles = extractRoleProfileIds([queryText, extractRoleLine(queryText)].join(" "));
  if (!explicitRoleProfiles.length) {
    return {
      title: mode === "bench" ? "Топ-10 вакансий для специалиста" : "Топ-10 специалистов под вакансию",
      description: "Не удалось надёжно определить профиль из текста. Укажите явную роль: например, Python, дизайнер, QA, DevOps.",
      items: []
    };
  }

  const querySet = new Set(queryKeywords);
  const ranked = buildRunCorpus(mode, collections)
    .map((item) => {
      const hasRoleMatch = item.roleProfiles.some((profile) => explicitRoleProfiles.includes(profile));
      const targetKeywords = extractKeywords(item.searchableText);
      const targetSet = new Set(targetKeywords);
      const overlap = [...querySet].filter((word) => targetSet.has(word));
      const score = hasRoleMatch && targetSet.size
        ? Math.round((overlap.length / querySet.size) * 55 + (overlap.length / targetSet.size) * 20 + 25)
        : 0;

      return {
        ...item,
        hasRoleMatch,
        score,
        overlap
      };
    })
    .filter((item) => item.hasRoleMatch)
    .filter((item) => item.overlap.length > 0)
    .filter((item) => item.score >= 35)
    .sort((a, b) => b.score - a.score)
    .slice(0, 10);

  return {
    title: mode === "bench" ? "Топ-10 вакансий для специалиста" : "Топ-10 специалистов под вакансию",
    description: ranked.length
      ? "Показаны только записи с подтверждённым совпадением по профилю и ключевым словам."
      : "Подходящих записей по текущему тексту не найдено.",
    items: ranked
  };
}

function buildActivitySeries(seed, modifier) {
  return [0, 0, 0, 0, 0, 0, 0].map((_, index) => Math.max(0, Math.round(seed * modifier[index])));
}

function buildActivityLabels(days = 7, now = new Date()) {
  const formatter = new Intl.DateTimeFormat("ru-RU", {
    day: "2-digit",
    month: "2-digit"
  });

  return Array.from({ length: days }, (_, index) => {
    const day = new Date(now);
    day.setHours(12, 0, 0, 0);
    day.setDate(now.getDate() - (days - 1 - index));
    return formatter.format(day);
  });
}

function sleep(ms) {
  return new Promise((resolve) => window.setTimeout(resolve, ms));
}

async function waitForJobsToFinish(jobIds, { timeoutMs = 90000, pollMs = 3000, onProgress } = {}) {
  const ids = (jobIds || []).filter(Boolean);
  if (!ids.length) {
    return [];
  }

  const startedAt = Date.now();
  let lastStatuses = [];
  while (Date.now() - startedAt < timeoutMs) {
    lastStatuses = await Promise.all(ids.map((id) => api.getJobStatus(id).catch((error) => ({ job_id: id, status: "unknown", error: error.message }))));
    const unfinished = lastStatuses.filter((job) => !["completed", "failed"].includes(String(job?.status ?? "").toLowerCase()));
    if (onProgress) {
      onProgress({
        completed: ids.length - unfinished.length,
        total: ids.length,
        statuses: lastStatuses
      });
    }
    if (!unfinished.length) {
      return lastStatuses;
    }
    await sleep(pollMs);
  }
  return lastStatuses;
}

const collectionLoaders = {
  vacancies: api.getVacancies,
  bench: api.getBench,
  matches: api.getMatches,
  logs: api.getLogs
};

function App() {
  const [path, setPath] = React.useState(window.location.pathname);
  const [theme, setTheme] = React.useState(initialTheme);
  const [sourceCollections, setSourceCollections] = React.useState(initialCollections);
  const [collections, setCollections] = React.useState(initialCollections);
  const [notice, setNotice] = React.useState(null);
  const [actionDialog, setActionDialog] = React.useState(null);
  const [rejectDialogMatch, setRejectDialogMatch] = React.useState(null);
  const [runText, setRunText] = React.useState("");
  const [runRate, setRunRate] = React.useState("");
  const [runMode, setRunMode] = React.useState("vacancy");
  const [runResult, setRunResult] = React.useState(null);
  const [matchesSortOrder, setMatchesSortOrder] = React.useState("desc");
  const [matchesScope, setMatchesScope] = React.useState("all");
  const [matchesLoadState, setMatchesLoadState] = React.useState({
    isLoading: false,
    loaded: 0,
    requested: 0,
    complete: false,
    error: ""
  });
  const [benchLoadState, setBenchLoadState] = React.useState({
    isLoading: false,
    loaded: 0,
    requested: 0,
    total: 0,
    complete: false,
    error: ""
  });
  const [settings, setSettings] = React.useState(defaultSettings);
  const [settingsTheme, setSettingsTheme] = React.useState(initialTheme);
  const [benchScope, setBenchScope] = React.useState("all");
  const [telegramChannels, setTelegramChannels] = React.useState([]);
  const [partnerBenchSources, setPartnerBenchSources] = React.useState([]);
  const [benchTotals, setBenchTotals] = React.useState({ all: 0, own: 0, partner: 0 });
  const [ownBenchSourceUrl, setOwnBenchSourceUrl] = React.useState("");
  const [isOwnBenchSyncing, setIsOwnBenchSyncing] = React.useState(false);
  const [isRefreshingAll, setIsRefreshingAll] = React.useState(false);
  const [refreshProgress, setRefreshProgress] = React.useState(null);
  const [apiStatus, setApiStatus] = React.useState(initialApiStatus);
  const [roleDictionary, setRoleDictionary] = React.useState([]);
  const [managedVacancies, setManagedVacancies] = React.useState([]);
  const [managedBench, setManagedBench] = React.useState([]);
  const matchesLoadSeqRef = React.useRef(0);
  const benchLoadSeqRef = React.useRef(0);
  const refreshProgressResetRef = React.useRef(null);

  React.useEffect(() => {
    const onChange = () => setPath(window.location.pathname);
    window.addEventListener("popstate", onChange);
    return () => window.removeEventListener("popstate", onChange);
  }, []);

  React.useEffect(() => {
    document.documentElement.dataset.theme = theme;
    document.documentElement.style.colorScheme = theme;
  }, [theme]);

  React.useEffect(() => {
    if (!notice) {
      return undefined;
    }
    if (typeof notice === "object" && notice.persistent) {
      return undefined;
    }

    const timeoutId = window.setTimeout(() => setNotice(null), 3200);
    return () => window.clearTimeout(timeoutId);
  }, [notice]);

  const loadTelegramChannels = React.useCallback(async () => {
    try {
      const payload = await api.getTelegramChannels();
      setTelegramChannels(Array.isArray(payload?.items) ? payload.items : []);
    } catch (error) {
      console.error("Failed to load telegram channels:", error);
    }
  }, []);

  const loadSettings = React.useCallback(async () => {
    try {
      const payload = await api.getSettings();
      const items = Array.isArray(payload?.items) ? payload.items : [];
      const ownBenchSetting = items.find((item) => item.key === "own_bench_source_url");
      setOwnBenchSourceUrl(String(ownBenchSetting?.value ?? "").trim());
    } catch (error) {
      console.error("Failed to load settings:", error);
    }
  }, []);

  const loadPartnerBenchSources = React.useCallback(async () => {
    try {
      const payload = await api.getPartnerBenchSources();
      setPartnerBenchSources(Array.isArray(payload?.items) ? payload.items : []);
    } catch (error) {
      console.error("Failed to load partner bench sources:", error);
      setPartnerBenchSources([]);
    }
  }, []);

  const loadRoleDictionary = React.useCallback(async () => {
    try {
      const payload = await api.getRoleDictionary();
      setRoleDictionary(Array.isArray(payload?.items) ? payload.items : []);
    } catch (error) {
      console.error("Failed to load role dictionary:", error);
      setRoleDictionary([]);
    }
  }, []);

  const loadManagedEntities = React.useCallback(async () => {
    try {
      const [vacanciesPayload, ownBenchPayload, partnerBenchPayload] = await Promise.all([
        api.getManagedEntities({ entity_type: "vacancy", limit: 1000 }),
        api.getManagedEntities({ entity_type: "specialist", bench_scope: "own", limit: 1000 }),
        api.getManagedEntities({ entity_type: "specialist", bench_scope: "partner", limit: 1000 })
      ]);
      setManagedVacancies(Array.isArray(vacanciesPayload?.items) ? vacanciesPayload.items : []);
      const ownItems = Array.isArray(ownBenchPayload?.items) ? ownBenchPayload.items : [];
      const partnerItems = Array.isArray(partnerBenchPayload?.items) ? partnerBenchPayload.items : [];
      setManagedBench([...ownItems, ...partnerItems]);
    } catch (error) {
      console.error("Failed to load managed entities:", error);
      setManagedVacancies([]);
      setManagedBench([]);
    }
  }, []);

  const loadBenchTotals = React.useCallback(async () => {
    try {
      const payload = await api.getBenchTotals();
      setBenchTotals({
        all: Number(payload?.all ?? 0),
        own: Number(payload?.own ?? 0),
        partner: Number(payload?.partner ?? 0)
      });
    } catch (error) {
      console.error("Failed to load bench totals:", error);
      setBenchTotals({ all: 0, own: 0, partner: 0 });
    }
  }, []);

  const loadMatchesProgressive = React.useCallback(async () => {
    const sequence = matchesLoadSeqRef.current + 1;
    matchesLoadSeqRef.current = sequence;
    const limits = [25, 50, 100, 200, 500, 1000];
    let latestItems = [];

    setMatchesLoadState({
      isLoading: true,
      loaded: 0,
      requested: limits[0],
      complete: false,
      error: ""
    });

    for (const limit of limits) {
      if (matchesLoadSeqRef.current !== sequence) {
        return latestItems;
      }

      setMatchesLoadState((prev) => ({
        ...prev,
        isLoading: true,
        requested: limit,
        error: ""
      }));

      try {
        latestItems = await api.getMatches({
          limit,
          timeoutMs: limit >= 500 ? 180000 : 90000
        });
      } catch (error) {
        const message = String(error?.message || "");
        const isAbortLikeError = /abort|aborted|signal/i.test(message);
        if (latestItems.length > 0 && isAbortLikeError) {
          if (matchesLoadSeqRef.current === sequence) {
            setMatchesLoadState({
              isLoading: false,
              loaded: latestItems.length,
              requested: limit,
              complete: true,
              error: ""
            });
            setNotice(`Показаны уже загруженные совпадения: ${latestItems.length}. Большая пачка не успела ответить, данные на экране сохранены.`);
          }
          return latestItems;
        }

        if (matchesLoadSeqRef.current === sequence) {
          setMatchesLoadState((prev) => ({
            ...prev,
            isLoading: false,
            error: error.message || "Не удалось загрузить совпадения"
          }));
        }
        throw error;
      }

      if (matchesLoadSeqRef.current !== sequence) {
        return latestItems;
      }

      setSourceCollections((prev) => ({ ...prev, matches: latestItems }));
      setCollections((prev) => ({ ...prev, matches: latestItems }));
      setMatchesLoadState({
        isLoading: latestItems.length >= limit && limit !== limits[limits.length - 1],
        loaded: latestItems.length,
        requested: limit,
        complete: latestItems.length < limit || limit === limits[limits.length - 1],
        error: ""
      });

      if (latestItems.length < limit) {
        break;
      }
    }

    return latestItems;
  }, []);

  const loadBenchProgressive = React.useCallback(async () => {
    const sequence = benchLoadSeqRef.current + 1;
    benchLoadSeqRef.current = sequence;
    const pageSize = 50;
    let latestItems = [];
    let totalItems = 0;

    setBenchLoadState({
      isLoading: true,
      loaded: 0,
      requested: pageSize,
      total: 0,
      complete: false,
      error: ""
    });

    for (let offset = 0; ; offset += pageSize) {
      if (benchLoadSeqRef.current !== sequence) {
        return latestItems;
      }

      setBenchLoadState((prev) => ({
        ...prev,
        isLoading: true,
        requested: offset + pageSize,
        error: ""
      }));

      try {
        const page = await api.getBenchPage({
          bench_scope: benchScope,
          limit: pageSize,
          offset
        });

        if (benchLoadSeqRef.current !== sequence) {
          return latestItems;
        }

        const pageItems = Array.isArray(page?.items) ? page.items : [];
        totalItems = Number(page?.total ?? totalItems ?? 0);
        if (!Number.isFinite(totalItems) || totalItems < 0) {
          totalItems = offset + pageItems.length;
        }

        latestItems = offset === 0 ? pageItems : [...latestItems, ...pageItems];
        setSourceCollections((prev) => ({ ...prev, bench: latestItems }));
        setCollections((prev) => ({ ...prev, bench: latestItems }));

        const isComplete = !pageItems.length || latestItems.length >= totalItems;
        setBenchLoadState({
          isLoading: !isComplete,
          loaded: latestItems.length,
          requested: Math.min(offset + pageSize, Math.max(totalItems, offset + pageSize)),
          total: totalItems,
          complete: isComplete,
          error: ""
        });

        if (isComplete) {
          break;
        }
      } catch (error) {
        if (benchLoadSeqRef.current === sequence) {
          setBenchLoadState((prev) => ({
            ...prev,
            isLoading: false,
            loaded: latestItems.length,
            total: totalItems,
            complete: latestItems.length > 0,
            error: error.message || "Не удалось загрузить специалистов"
          }));
        }

        if (latestItems.length > 0) {
          setNotice(`Показаны уже загруженные специалисты: ${latestItems.length}. Остальная часть не успела ответить, данные на экране сохранены.`);
          return latestItems;
        }

        throw error;
      }
    }

    return latestItems;
  }, [benchScope]);

  const loadCollection = React.useCallback(async (pageName) => {
    const loader = collectionLoaders[pageName];

    if (!loader) {
      return [];
    }

    if (pageName === "matches") {
      return loadMatchesProgressive();
    }

    if (pageName === "bench") {
      return loadBenchProgressive();
    }

    const params = pageName === "bench" ? { bench_scope: benchScope } : undefined;
    const items = await loader(params);
    setSourceCollections((prev) => ({ ...prev, [pageName]: items }));
    setCollections((prev) => ({ ...prev, [pageName]: items }));
    return items;
  }, [benchScope, loadBenchProgressive, loadMatchesProgressive]);

  React.useEffect(() => {
    let isMounted = true;
    const apiBaseUrl = api.getApiBaseUrl();
    const apiTarget = apiBaseUrl || "текущий домен frontend";

    api.getHealth()
      .then((payload) => {
        if (!isMounted) {
          return;
        }

        if (!payload || typeof payload !== "object") {
          setApiStatus({
            state: "error",
            title: "Backend не подключен",
            message: "API вернул не JSON. Чаще всего Vercel отвечает страницей frontend вместо FastAPI.",
            details: `API base: ${apiTarget}. Проверьте VITE_API_BASE_URL и сделайте redeploy frontend.`
          });
          return;
        }

        if (payload.database !== "ok") {
          setApiStatus({
            state: "warning",
            title: "Backend отвечает, но база недоступна",
            message: "FastAPI найден, но PostgreSQL/pgvector не подключен или DATABASE_URL неверный.",
            details: `API base: ${apiTarget}. Health status: ${payload.status ?? "unknown"}.`
          });
          return;
        }

        setApiStatus({
          state: "ok",
          title: "Backend подключен",
          message: "API и база данных доступны.",
          details: `API base: ${apiTarget}.`
        });
      })
      .catch((error) => {
        if (!isMounted) {
          return;
        }

        setApiStatus({
          state: "error",
          title: "Backend не подключен",
          message: "Frontend не получает данные из API, поэтому таблицы и счетчики остаются пустыми.",
          details: `API base: ${apiTarget}. Ошибка: ${error.message}.`
        });
      });

    return () => {
      isMounted = false;
    };
  }, []);

  React.useEffect(() => {
    ["vacancies", "bench", "logs"].forEach((pageName) => {
      loadCollection(pageName).catch((error) => {
        console.error(`Failed to load ${pageName}:`, error);
      });
    });
    loadTelegramChannels();
    loadSettings();
    loadPartnerBenchSources();
    loadBenchTotals();
    loadRoleDictionary();
    loadManagedEntities();
  }, [loadBenchTotals, loadCollection, loadTelegramChannels, loadSettings, loadPartnerBenchSources, loadRoleDictionary, loadManagedEntities]);

  const current = navItems.find((item) => item.path === path) ?? navItems[0];
  React.useEffect(() => {
    if (!collectionLoaders[current.id]) {
      return;
    }
    if (current.id === "matches" || current.id === "bench" || sourceCollections[current.id].length === 0) {
      loadCollection(current.id).catch((error) => {
        console.error(`Failed to load ${current.id}:`, error);
      });
    }
  }, [current.id, loadCollection]);

  const sortedMatches = React.useMemo(() => {
    const copy = [...collections.matches];
    copy.sort((a, b) => compareMatchesOwnBenchThenScore(a, b, matchesSortOrder));
    return copy;
  }, [collections.matches, matchesSortOrder]);

  const navigate = (nextPath) => {
    if (nextPath === window.location.pathname) return;
    window.history.pushState({}, "", nextPath);
    setPath(nextPath);
  };

  const clearAllResults = React.useCallback(() => {
    setCollections(emptyCollections);
    setRunResult(null);
    setRunRate("");
  }, []);

  const applyTheme = (nextTheme) => {
    setTheme(nextTheme);
    setSettingsTheme(nextTheme);
  };

  const ownBenchCount = benchTotals.own;
  const partnerBenchCount = benchTotals.partner;
  const dashboardStatsView = [
    { ...dashboardStats[1], value: String(collections.vacancies.length) },
    { label: "Наши специалисты", value: String(ownBenchCount), accent: "purple" },
    { label: "Партнёрские специалисты", value: String(partnerBenchCount), accent: "blue" },
    { ...dashboardStats[3], value: String(collections.matches.length) }
  ];

  const statsByPage = {
    vacancies: collections.vacancies.length,
    bench: collections.bench.length,
    matches: collections.matches.length,
    logs: collections.logs.length
  };
  const hasLoadedData = Object.values(statsByPage).some((value) => value > 0);
  const ownBenchMatchesCount = sortedMatches.filter((item) => item.source === "own_bench" || item.candidate?.isOwnBenchSource).length;
  const partnerBenchMatchesCount = sortedMatches.filter((item) => item.source !== "own_bench" && !item.candidate?.isOwnBenchSource).length;
  const visibleMatches = React.useMemo(
    () =>
      sortedMatches.filter((item) =>
        matchesScope === "all"
          ? true
          : matchesScope === "partner"
          ? item.source !== "own_bench" && !item.candidate?.isOwnBenchSource
          : item.source === "own_bench" || item.candidate?.isOwnBenchSource
      ),
    [sortedMatches, matchesScope]
  );
  const digestSummary = {
    time: "16:00",
    todaysVacancies: collections.vacancies.length,
    channelsStatus: "Ожидаем список приоритетных каналов",
    partnersStatus: "Ожидаем список приоритетных партнеров"
  };
  const activityLabels = buildActivityLabels();
  const benchActivity = buildActivitySeries(collections.bench.length, [0.4, 0.6, 0.8, 0.7, 1, 0.5, 0.9]);
  const vacancyActivity = buildActivitySeries(collections.vacancies.length, [0.6, 0.5, 0.7, 0.9, 0.8, 0.6, 1]);

  const handlePageRefresh = (pageName) => {
    if (pageName === "run") {
      setRunResult(null);
      return;
    }

    loadCollection(pageName).catch((error) => {
      console.error(`Failed to refresh ${pageName}:`, error);
    });
  };

  const refreshAllCollections = React.useCallback(async () => {
    await Promise.all([
      loadCollection("vacancies"),
      loadCollection("bench"),
      loadCollection("matches"),
      loadCollection("logs"),
      loadTelegramChannels(),
      loadSettings(),
      loadPartnerBenchSources(),
      loadBenchTotals(),
      loadRoleDictionary(),
      loadManagedEntities()
    ]);
  }, [
    loadBenchTotals,
    loadCollection,
    loadManagedEntities,
    loadPartnerBenchSources,
    loadRoleDictionary,
    loadSettings,
    loadTelegramChannels
  ]);

  const refreshAllCollectionsSettled = React.useCallback(async () => {
    const tasks = [
      ["вакансии", () => loadCollection("vacancies")],
      ["специалисты", () => loadCollection("bench")],
      ["совпадения", () => loadCollection("matches")],
      ["логи", () => loadCollection("logs")],
      ["Telegram-каналы", loadTelegramChannels],
      ["настройки", loadSettings],
      ["партнёры", loadPartnerBenchSources],
      ["счётчики бенча", loadBenchTotals],
      ["справочник ролей", loadRoleDictionary],
      ["управление записями", loadManagedEntities]
    ];
    const results = await Promise.allSettled(tasks.map(([, task]) => task()));
    return results
      .map((result, index) => ({ result, label: tasks[index][0] }))
      .filter(({ result }) => result.status === "rejected")
      .map(({ result, label }) => `${label}: ${result.reason?.message || result.reason || "ошибка"}`);
  }, [
    loadBenchTotals,
    loadCollection,
    loadManagedEntities,
    loadPartnerBenchSources,
    loadRoleDictionary,
    loadSettings,
    loadTelegramChannels
  ]);

  const handleSearch = (pageName, rawFilters) => {
    const filters = rawFilters.map(normalizeText).filter(Boolean);
    const source = sourceCollections[pageName];
    const roleFilterValues = new Set(buildRoleFilterOptions(roleDictionary).map(normalizeText).filter(Boolean));

    if (!source) {
      return;
    }

    const filtered = filters.length
      ? source.filter((item) => {
          const extraHaystack = pageName === "bench"
            ? normalizeText(resolveBenchExportPartnerName(item, partnerBenchSources, ownBenchSourceUrl))
            : "";
          return filters.every((filter) => {
            if (roleFilterValues.has(filter) && (pageName === "bench" || pageName === "vacancies")) {
              const roleHaystack = normalizeText([
                item?.[1],
                item?.[2],
                item?.meta?.canonical_role,
                item?.meta?.role,
                item?.meta?.role_label
              ].filter(Boolean).join(" "));
              return roleHaystack.includes(filter);
            }
            return itemContainsFilters(item, [filter]) || extraHaystack.includes(filter);
          });
        })
      : source;
    setCollections((prev) => ({ ...prev, [pageName]: filtered }));
  };

  const handleRunProcess = async () => {
    try {
      const result = await api.runManualMatch({
        mode: runMode,
        text: runText,
        limit: 10,
        rate: runRate ? Number(runRate) : undefined
      });
      setRunResult(enrichManualRunResultWithLinks(result, result?.mode || runMode, sourceCollections));
    } catch (error) {
      console.error("Failed to run manual match:", error);
      setRunResult({
        mode: runMode,
        title: "Ручной прогон недоступен",
        description: `Backend ручного прогона не ответил: ${error.message}. Локальный упрощённый подбор отключён, чтобы результат не расходился с мэпом.`,
        matched_profile: "",
        items: [],
        sections: runMode === "vacancy"
          ? [
              { id: "own", title: "Наш бенч", empty_text: "Нет данных от backend", items: [] },
              { id: "partner", title: "Партнёрский бенч", empty_text: "Нет данных от backend", items: [] }
            ]
          : [{ id: "vacancies", title: "Вакансии", empty_text: "Нет данных от backend", items: [] }]
      });
    }
  };

  const handleMatchAction = async (action, match) => {
    if (!match?.vacancyId || !match?.specialistId) {
      setNotice("Не удалось обработать совпадение: backend не вернул ID вакансии или специалиста.");
      return;
    }

    if (action === "reject") {
      setRejectDialogMatch(match);
      return;
    }

    try {
      await api.submitMatchFeedback({
        vacancyId: match.vacancyId,
        specialistId: match.specialistId,
        action,
        score: match.score,
        rank: match.rank
      });
      setCollections((prev) => ({
        ...prev,
        matches: prev.matches.filter((item) =>
          item.matchId
            ? item.matchId !== match.matchId
            : item.vacancyId !== match.vacancyId || item.specialistId !== match.specialistId
        )
      }));
      setNotice(action === "approve" ? `Совпадение "${match.title}" подтверждено.` : `Совпадение "${match.title}" отклонено.`);
    } catch (error) {
      console.error("Failed to submit match feedback:", error);
      setNotice(`Не удалось сохранить решение по совпадению: ${error.message}`);
    }
  };

  const handleRejectMatchSubmit = async ({ match, reasonCode, reasonText, comment }) => {
    if (!match?.vacancyId || !match?.specialistId) {
      setNotice("Не удалось отклонить совпадение: backend не вернул ID вакансии или специалиста.");
      return;
    }

    try {
      await api.submitMatchFeedback({
        vacancyId: match.vacancyId,
        specialistId: match.specialistId,
        action: "reject",
        reasonCode,
        reasonText,
        comment,
        score: match.score,
        rank: match.rank
      });
      setCollections((prev) => ({
        ...prev,
        matches: prev.matches.filter((item) =>
          item.matchId
            ? item.matchId !== match.matchId
            : item.vacancyId !== match.vacancyId || item.specialistId !== match.specialistId
        )
      }));
      setRejectDialogMatch(null);
      setNotice(`Совпадение "${match.title}" отклонено, причина сохранена для обучения.`);
    } catch (error) {
      console.error("Failed to reject match:", error);
      setNotice(`Не удалось сохранить отклонение: ${error.message}`);
    }
  };

  const handleSettingsChange = (key, value) => {
    setSettings((prev) => ({ ...prev, [key]: value }));
  };

  const handleSettingsSave = () => {
    setTheme(settingsTheme);
    setNotice("Настройки сохранены.");
  };

  const handleSettingsReset = () => {
    setSettings(defaultSettings);
    setSettingsTheme(initialTheme);
    setTheme(initialTheme);
    setNotice("Настройки сброшены.");
  };

  const handleManualImport = async ({ sourceKind, payload, forcedType, benchOrigin }) => {
    if (sourceKind === "text") {
      await api.importTextSync({ text: payload, forced_type: forcedType, bench_origin: benchOrigin });
    } else if (sourceKind === "url") {
      await api.importUrlSync({ url: payload, forced_type: forcedType, bench_origin: benchOrigin });
    } else if (sourceKind === "file") {
      await api.importFileSync({ file: payload, forcedType, benchOrigin });
    }
    await Promise.all([loadCollection("vacancies"), loadCollection("bench"), loadCollection("matches"), loadBenchTotals()]);
    setNotice("Импорт завершен, база обновлена.");
  };

  const handleTelegramChannelSave = async (payload) => {
    await api.upsertTelegramChannel({
      telegram_id: Number(payload.telegram_id),
      title: payload.title,
      username: payload.username || null,
      source_kind: payload.source_kind,
      is_active: true
    });
    await loadTelegramChannels();
    setNotice("Telegram-канал сохранен.");
  };

  const handleTelegramVacanciesImport = async () => {
    const result = await api.importTelegramVacancies({ limit: 300 });
    await Promise.all([loadCollection("vacancies"), loadCollection("matches")]);
    setNotice(`Из Telegram подтянуто вакансий: ${result.imported_vacancies ?? 0}.`);
  };

  const handleMatchingRebuild = async () => {
    const result = await api.rebuildMatching({ limit: 500 });
    await Promise.all([loadCollection("matches"), loadCollection("vacancies"), loadCollection("bench"), loadBenchTotals()]);
    setNotice(`Релевантность пересчитана. Обработано вакансий: ${result.processed_vacancies ?? 0}.`);
  };

  const updateRefreshProgress = React.useCallback((percent, label) => {
    const safePercent = Math.max(0, Math.min(100, Math.round(Number(percent) || 0)));
    setRefreshProgress({
      percent: safePercent,
      label,
      remaining: Math.max(0, 100 - safePercent)
    });
  }, []);

  const handleRefreshAll = async () => {
    if (isRefreshingAll) {
      return;
    }

    setIsRefreshingAll(true);
    setNotice(null);
    if (refreshProgressResetRef.current) {
      window.clearTimeout(refreshProgressResetRef.current);
      refreshProgressResetRef.current = null;
    }
    updateRefreshProgress(3, "Запускаем обновление");
    let refreshStage = "запуска обновления";
    let syncWarnings = [];
    try {
      let result = null;
      try {
        refreshStage = "запуска полного обновления";
        result = await api.runFullRefresh({ limit: 500 });
        updateRefreshProgress(15, "Синхронизация запущена");
      } catch (refreshError) {
        console.error("Full refresh job failed to start:", refreshError);
        setNotice("Полное обновление не стартовало, пробуем обновить данные и пересчитать мэпы отдельно.");
        updateRefreshProgress(20, "Переходим к пересчёту");
      }
      const refreshJobIds = [result?.own_bench_job_id, result?.partner_sync_job_id].filter(Boolean);
      const syncHints = [
        result?.own_bench_job_id ? "наш бенч поставлен в синк" : "",
        result?.partner_sync_job_id ? "партнёры поставлены в синк" : ""
      ].filter(Boolean).join(", ");

      if (refreshJobIds.length) {
        setNotice(`Обновление запущено: ${syncHints}. Ждём синк и потом пересчитаем мэпы.`);
        refreshStage = "синхронизации источников";
        const jobStatuses = await waitForJobsToFinish(refreshJobIds, {
          onProgress: ({ completed, total }) => {
            const ratio = total ? completed / total : 0;
            updateRefreshProgress(15 + ratio * 35, `Синк источников: ${completed} из ${total}`);
          }
        });
        const failedJobs = jobStatuses.filter((job) => String(job?.status ?? "").toLowerCase() === "failed");
        const unfinishedJobs = jobStatuses.filter((job) => !["completed", "failed"].includes(String(job?.status ?? "").toLowerCase()));
        if (unfinishedJobs.length) {
          const labels = unfinishedJobs.map((job) => `${job.kind || job.job_id}: ${job.status || "неизвестный статус"}`);
          throw new Error(`синк источников не завершился: ${labels.join("; ")}`);
        }
        if (failedJobs.length) {
          console.error("Some refresh jobs failed:", failedJobs);
          syncWarnings = failedJobs.map((job) => `${job.kind || job.job_id}: ${job.error || "ошибка job"}`);
          setNotice("Часть синка завершилась с ошибкой, но мэпы всё равно будут пересчитаны по доступным данным.");
        }
      }
      updateRefreshProgress(58, "Пересчитываем мэпы");
      refreshStage = "пересчёта мэпов";
      const rebuildResult = await api.rebuildMatching({ limit: 5000 });
      updateRefreshProgress(82, "Загружаем свежие данные");
      refreshStage = "загрузки свежих данных";
      const refreshErrors = await refreshAllCollectionsSettled();
      updateRefreshProgress(100, "Готово");
      if (syncWarnings.length || refreshErrors.length) {
        const warningParts = [
          ...syncWarnings.map((warning) => `синк: ${warning}`),
          ...refreshErrors.map((warning) => `загрузка: ${warning}`)
        ];
        setNotice({
          text: `Обновление выполнено частично${syncHints ? `: ${syncHints}` : ""}. Мэпы пересчитаны: обработано вакансий ${rebuildResult.processed_vacancies ?? 0}. Проверь: ${warningParts.slice(0, 3).join("; ")}.`,
          persistent: true
        });
      } else {
        setNotice({
          text: `Обновление завершено${syncHints ? `: ${syncHints}` : ""}. Мэпы пересчитаны: обработано вакансий ${rebuildResult.processed_vacancies ?? 0}.`,
          persistent: true
        });
      }
    } catch (error) {
      console.error("Failed to refresh all project data:", error);
      try {
        updateRefreshProgress(82, "Обновляем доступные данные");
        await refreshAllCollectionsSettled();
      } catch (refreshError) {
        console.error("Failed to refresh collections after full refresh error:", refreshError);
      }
      updateRefreshProgress(100, "Завершено с ошибкой");
      setNotice({
        text: `Не удалось полностью обновить проект на этапе ${refreshStage}. Ошибка: ${error?.message || error || "неизвестная ошибка"}. Часть данных могла обновиться, проверь вкладки и повтори ещё раз.`,
        persistent: true
      });
    } finally {
      setIsRefreshingAll(false);
      refreshProgressResetRef.current = window.setTimeout(() => {
        setRefreshProgress(null);
        refreshProgressResetRef.current = null;
      }, 900);
    }
  };

  const handleOwnBenchSync = async () => {
    const normalizedUrl = String(ownBenchSourceUrl ?? "").trim();
    if (!normalizedUrl) {
      setNotice("Вставьте ссылку на наш бенч перед обновлением.");
      return;
    }
    setIsOwnBenchSyncing(true);
    try {
      await api.updateSettings({
        items: [{ key: "own_bench_source_url", value: normalizedUrl }]
      });
      const job = await api.runOwnBenchSync();
      setNotice("Обновление нашего бенча запущено. Ждём завершения синка.");
      const [jobStatus] = await waitForJobsToFinish([job?.job_id], {
        onProgress: ({ completed, total }) => {
          setNotice(`Синхронизация нашего бенча: ${completed} из ${total}.`);
        }
      });
      const status = String(jobStatus?.status ?? "").toLowerCase();
      if (status !== "completed") {
        throw new Error(jobStatus?.error || "синхронизация не завершилась");
      }
      await Promise.all([loadCollection("bench"), loadCollection("matches"), loadBenchTotals()]);
      setNotice("Наш бенч обновлён, таблица и совпадения перечитаны.");
    } catch (error) {
      console.error("Failed to sync own bench:", error);
      setNotice(`Не удалось обновить наш бенч: ${error?.message || error || "неизвестная ошибка"}. Старые данные не должны быть удалены.`);
    } finally {
      setIsOwnBenchSyncing(false);
    }
  };

  const handleRoleDictionarySave = async (items) => {
    const payload = {
      items: items
        .map((item, index) => ({
          id: String(item?.id ?? `role_${index + 1}`).trim(),
          label: String(item?.label ?? "").trim(),
          aliases: String(item?.aliases ?? "")
            .split(",")
            .map((alias) => alias.trim())
            .filter(Boolean)
        }))
        .filter((item) => item.label)
    };
    const result = await api.updateRoleDictionary(payload);
    setRoleDictionary(Array.isArray(result?.items) ? result.items : []);
    await Promise.all([loadCollection("vacancies"), loadCollection("bench"), loadManagedEntities(), loadBenchTotals()]);
    setNotice("Справочник ролей обновлён.");
  };

  const handleManagedEntitySave = async (entityType, entityId, payload) => {
    await api.updateManagedEntity(entityType, entityId, payload);
    await Promise.all([loadCollection("vacancies"), loadCollection("bench"), loadManagedEntities(), loadBenchTotals()]);
    setNotice("Запись обновлена.");
  };

  const handleManagedEntityDelete = async (entityType, entityId) => {
    await api.deleteManagedEntity(entityType, entityId);
    await Promise.all([loadCollection("vacancies"), loadCollection("bench"), loadManagedEntities(), loadBenchTotals()]);
    setNotice("Запись скрыта из активной выдачи.");
  };

  const handleExportInbox = React.useCallback(() => {
    downloadWordExport({
      filename: "autohunt_inbox.doc",
      title: "Выгрузка входящих сообщений",
      subtitle: `Сообщений в текущем списке: ${collections.inbox.length}`,
      sections: [
        {
          title: "Входящие",
          columns: ["Тип", "Партнёр / источник", "Специалист / автор", "Чат / источник", "Превью", "Статус", "Дата", "Добавлено в БД", "Ссылка на пост"],
          rows: collections.inbox.map((item) => [
            item[0],
            resolveInboxExportPartnerName(item, partnerBenchSources),
            item[2],
            item[1],
            item[3],
            item[4],
            item[5],
            item[6],
            {
              text: String(item?.meta?.message_url ?? item?.meta?.messageUrl ?? "").trim() ? "Открыть пост" : EMPTY_INFO_TEXT,
              href: String(item?.meta?.message_url ?? item?.meta?.messageUrl ?? "").trim()
            }
          ])
        }
      ]
    });
    setNotice("Выгрузка входящих подготовлена.");
  }, [collections.inbox, partnerBenchSources]);

  const handleExportVacancies = React.useCallback(async () => {
    const payload = {
      filename: "autohunt_vacancies.csv",
      columns: ["Партнёр / источник", "Владелец чата", "Вакансия", "Роль", "Грейд", "Ставка", "Дата публикации", "Добавлено в БД", "Сообщение из Telegram"],
      rows: collections.vacancies.map((item) => {
        const meta = item?.meta ?? {};
        const telegramMessageText = firstNonEmptyString(
          meta.original_text,
          meta.normalized_text,
          meta.description,
          meta.preview,
          meta.summary,
          meta.source_display,
          EMPTY_INFO_TEXT
        );
        return [
          resolveVacancyExportPartnerName(item, partnerBenchSources),
          item[0],
          item[1],
          item[2],
          item[3],
          item[4],
          item[5],
          item[6],
          telegramMessageText
        ];
      })
    };
    const result = await api.saveCsvExport(payload);
    setNotice(`Выгрузка вакансий сохранена: ${result.path}`);
  }, [collections.vacancies, partnerBenchSources]);

  const handleExportBench = React.useCallback(() => {
    const benchTitle = benchScope === "own"
      ? "Выгрузка нашего бенча"
      : benchScope === "partner"
        ? "Выгрузка бенча партнёров"
        : "Выгрузка всего бенча";
    const benchFilename = benchScope === "own"
      ? "autohunt_bench_own.doc"
      : benchScope === "partner"
        ? "autohunt_bench_partner.doc"
        : "autohunt_bench_all.doc";

    downloadWordExport({
      filename: benchFilename,
      title: benchTitle,
      subtitle: `Специалистов в текущем списке: ${collections.bench.length}`,
      sections: [
        {
          title: benchScope === "own" ? "Наш бенч" : benchScope === "partner" ? "Бенч партнёров" : "Все специалисты",
          columns: ["Компания / бенч", "ФИО", "Роль", "Грейд", "Ставка", "Строка в таблице", "Дата обновления", "Добавлено в БД", "CV"],
          rows: collections.bench.map((item) => {
            const meta = item?.meta ?? {};
            const access = buildSpecialistAccess(meta, item[4]);
            return [
              resolveBenchExportPartnerName(item, partnerBenchSources, ownBenchSourceUrl),
              item[0],
              item[1],
              item[2],
              item[3],
              item[4],
              item[5],
              item[6],
              { text: access.text, href: access.href }
            ];
          })
        }
      ]
    });
    setNotice("Выгрузка бенча подготовлена.");
  }, [benchScope, collections.bench, ownBenchSourceUrl, partnerBenchSources]);

  const handleExportMatches = React.useCallback(() => {
    const sectionTitle = matchesScope === "all"
      ? "Все совпадения"
      : matchesScope === "partner"
        ? "Совпадения по бенчу партнёров"
        : "Совпадения по нашему бенчу";
    const filename = matchesScope === "all"
      ? "autohunt_matches_all.doc"
      : matchesScope === "partner"
        ? "autohunt_matches_partner.doc"
        : "autohunt_matches_own.doc";
    downloadWordExport({
      filename,
      title: "Выгрузка совпадений",
      subtitle: `Совпадений в текущем списке: ${visibleMatches.length}`,
      sections: [
        {
          title: sectionTitle,
          columns: ["Компания партнёра", "Таблица", "Вакансия", "Ссылка на вакансию", "Специалист", "CV / профиль", "Совпадение", "Дата и время", "Добавлено в БД", "Почему релевантно"],
          rows: visibleMatches.map((match) => {
            const candidateAccessLink = buildMatchCandidateAccess(match);
            const hasCvLink = Boolean(match.candidate.sourceUrl);
            const partnerName = resolvePartnerBenchName(match, partnerBenchSources);
            const sourceParts = [match.candidate.benchTable ? `Таблица: ${match.candidate.benchTable}` : ""].filter(Boolean);
            const candidateAccess = candidateAccessLink.href
              ? { text: candidateAccessLink.text, href: candidateAccessLink.href }
              : [...sourceParts, match.candidate.benchReference || `Строка в таблице: ${EMPTY_INFO_TEXT}`].filter(Boolean).join(" · ");
            const exportReason = buildMatchExplanation(match)
              .filter((detail) => hasCvLink ? detail.label !== "Строка в таблице" : true)
              .map((detail) => `${detail.label}: ${detail.value}`)
              .join(" | ");

            return [
              partnerName,
              match.candidate.benchTable || EMPTY_INFO_TEXT,
              match.vacancy.company,
              { text: match.vacancy.sourceUrl ? "Открыть вакансию" : EMPTY_INFO_TEXT, href: match.vacancy.sourceUrl },
              match.candidate.name,
              candidateAccess,
              formatDisplayPercent(match.score),
              match.date || EMPTY_INFO_TEXT,
              match.createdDate || EMPTY_INFO_TEXT,
              exportReason
            ];
          })
        }
      ]
    });
    setNotice("Выгрузка совпадений подготовлена.");
  }, [matchesScope, partnerBenchSources, visibleMatches]);

  const handleRowAction = (kind, payload) => {
    if (!payload) {
      return;
    }

    const meta = payload.meta ?? {};
    const sourceUrl = extractFirstUrl(meta.source_url) || extractFirstUrl(meta.source_display);
    const specialistAccess = buildSpecialistAccess(meta, payload?.[4] ?? meta.benchReference ?? EMPTY_INFO_TEXT);
    const inboxPostUrl = String(meta.message_url ?? meta.messageUrl ?? "").trim();

    const dialogByKind = {
      inbox: {
        title: `Источник: ${payload[1] ?? EMPTY_INFO_TEXT}`,
        rows: [
          ["Тип", payload[0]],
          ["Автор", payload[2]],
          ["Превью", payload[3]],
          ["Статус", payload[4]],
          ["Дата", payload[5]],
          ["Добавлено в БД", payload[6]],
          buildDialogLinkRow("Ссылка на пост", inboxPostUrl, "Открыть пост")
        ]
      },
      vacancies: {
        title: `Вакансия: ${payload[1] ?? EMPTY_INFO_TEXT}`,
        rows: [
          ["Владелец чата", payload[0]],
          ["Роль", payload[2]],
          ["Грейд", payload[3]],
          ["Ставка", payload[4]],
          ["Дата публикации", payload[5]],
          ["Добавлено в БД", payload[6]],
          buildDialogLinkRow("Источник вакансии", sourceUrl, "Открыть источник")
        ].filter(Boolean)
      },
      bench: {
        title: `Профиль: ${payload[0] ?? EMPTY_INFO_TEXT}`,
        rows: [
          ["Специалист", payload[1]],
          ["Грейд", payload[2]],
          ["Ставка", payload[3]],
          ["Строка в таблице", payload[4] ?? meta.benchReference ?? EMPTY_INFO_TEXT],
          ["Дата обновления", payload[5] ?? EMPTY_INFO_TEXT],
          ["Добавлено в БД", payload[6] ?? EMPTY_INFO_TEXT],
          buildDialogLinkRow(specialistAccess.href === pickCvLink(meta) && specialistAccess.href ? "CV" : "Таблица / CV", specialistAccess.href, specialistAccess.text)
        ].filter(Boolean)
      },
      logs: {
        title: `Лог: ${payload[2] ?? EMPTY_INFO_TEXT}`,
        rows: [
          ["Статус", payload[0]],
          ["Модель", payload[1]],
          ["Message ID", payload[2]],
          ["Длительность", payload[3]],
          ["Дата", payload[4]],
          ["Добавлено в БД", payload[5]]
        ]
      }
    };

    const dialog = dialogByKind[kind];
    if (dialog) {
      setActionDialog(dialog);
    }
  };

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand__mark">⚡</div>
          <div>
            <div className="brand__title">Matcher</div>
            <div className="brand__subtitle">Recruiting Platform</div>
          </div>
        </div>

        <nav className="menu">
          {navItems.map((item) => (
            <button
              key={item.id}
              className={`menu__item ${current.id === item.id ? "is-active" : ""}`}
              type="button"
              onClick={() => navigate(item.path)}
            >
              <Icon name={item.icon} />
              <span>{item.label}</span>
            </button>
          ))}
        </nav>

        <div className="sidebar__bottom">
          <div className="theme-toggle">
            <span>Тема</span>
            <button type="button" onClick={() => applyTheme(theme === "dark" ? "light" : "dark")}>
              {theme === "dark" ? "☾" : "☀"}
            </button>
          </div>

          <div className="profile">
            <div className="profile__avatar">Д</div>
            <div>
              <div className="profile__name">Дмитрий Петров</div>
              <div className="profile__role">Admin</div>
            </div>
          </div>

          <button
            className="logout"
            type="button"
            onClick={() => {
              clearAllResults();
              navigate("/");
              setNotice("Сессия завершена. Интерфейс возвращен в исходное состояние.");
            }}
          >
            ⌫ Выйти
          </button>
        </div>
      </aside>

      <main className="content">
        <TopBar
          onClear={clearAllResults}
          onRefreshAll={handleRefreshAll}
          isRefreshingAll={isRefreshingAll}
        />
        <BackendStatusBanner status={apiStatus} hasLoadedData={hasLoadedData} />
        {current.id === "dashboard" && (
          <DashboardPage
            navigate={navigate}
            stats={dashboardStatsView}
            matches={sortedMatches}
            vacanciesCount={statsByPage.vacancies}
            logsCount={statsByPage.logs}
            ownBenchMatchesCount={ownBenchMatchesCount}
            partnerBenchMatchesCount={partnerBenchMatchesCount}
            digestSummary={digestSummary}
            benchActivity={benchActivity}
            vacancyActivity={vacancyActivity}
            activityLabels={activityLabels}
          />
        )}
        {current.id === "vacancies" && (
          <VacanciesPage
            items={collections.vacancies}
            total={statsByPage.vacancies}
            onRefresh={() => handlePageRefresh("vacancies")}
            onExport={handleExportVacancies}
            onSearch={(filters) => handleSearch("vacancies", filters)}
            onOpen={(item) => handleRowAction("vacancies", item)}
            roleDictionary={roleDictionary}
          />
        )}
        {current.id === "bench" && (
          <BenchPage
            items={collections.bench}
            total={statsByPage.bench}
            loadingState={benchLoadState}
            benchScope={benchScope}
            ownBenchSourceUrl={ownBenchSourceUrl}
            onOwnBenchSourceUrlChange={setOwnBenchSourceUrl}
            onOwnBenchSync={handleOwnBenchSync}
            isOwnBenchSyncing={isOwnBenchSyncing}
            onBenchScopeChange={setBenchScope}
            onRefresh={() => handlePageRefresh("bench")}
            onExport={handleExportBench}
            onSearch={(filters) => handleSearch("bench", filters)}
            onOpen={(item) => handleRowAction("bench", item)}
            roleDictionary={roleDictionary}
            partnerBenchSources={partnerBenchSources}
          />
        )}
        {current.id === "matches" && (
          <MatchesPage
            items={collections.matches}
            loadingState={matchesLoadState}
            scope={matchesScope}
            onScopeChange={setMatchesScope}
            sortOrder={matchesSortOrder}
            onSortChange={setMatchesSortOrder}
            onRefresh={() => handlePageRefresh("matches")}
            onExport={handleExportMatches}
            onAction={handleMatchAction}
          />
        )}
        {current.id === "run" && (
          <RunPage
            mode={runMode}
            value={runText}
            rate={runRate}
            result={runResult}
            onModeChange={setRunMode}
            onChange={setRunText}
            onRateChange={setRunRate}
            onClear={() => {
              setRunText("");
              setRunRate("");
              setRunResult(null);
            }}
            onProcess={handleRunProcess}
          />
        )}
        {current.id === "logs" && (
          <LogsPage
            items={collections.logs}
            total={statsByPage.logs}
            onRefresh={() => handlePageRefresh("logs")}
            onSearch={(filters) => handleSearch("logs", filters)}
            onOpen={(item) => handleRowAction("logs", item)}
          />
        )}
        {current.id === "settings" && (
          <SettingsPage
            settings={settings}
            theme={settingsTheme}
            roleDictionary={roleDictionary}
            managedVacancies={managedVacancies}
            managedBench={managedBench}
            partnerBenchSources={partnerBenchSources}
            onThemeChange={setSettingsTheme}
            onSettingsChange={handleSettingsChange}
            onSave={handleSettingsSave}
            onReset={handleSettingsReset}
            onRoleDictionarySave={handleRoleDictionarySave}
            onManagedEntitySave={handleManagedEntitySave}
            onManagedEntityDelete={handleManagedEntityDelete}
            onManualImport={handleManualImport}
            onTelegramVacanciesImport={handleTelegramVacanciesImport}
            onMatchingRebuild={handleMatchingRebuild}
          />
        )}
      </main>
      {refreshProgress ? <RefreshProgressCircle progress={refreshProgress} /> : null}
      {notice ? <Notice notice={notice} onClose={() => setNotice(null)} /> : null}
      {actionDialog ? <ActionDialog {...actionDialog} onClose={() => setActionDialog(null)} /> : null}
      {rejectDialogMatch ? (
        <RejectMatchDialog
          match={rejectDialogMatch}
          reasons={MATCH_REJECT_REASONS}
          onClose={() => setRejectDialogMatch(null)}
          onSubmit={handleRejectMatchSubmit}
        />
      ) : null}
    </div>
  );
}

function TopBar({ onClear, onRefreshAll, isRefreshingAll }) {
  return (
    <header className="topbar topbar--stacked">
      <div className="topbar__row">
        <div className="topbar__left" />
        <div className="topbar__actions">
          <button
            type="button"
            className="btn btn--success btn--compact"
            onClick={onRefreshAll}
            disabled={isRefreshingAll}
            title="Подтянуть вакансии, обновить бенчи и пересчитать совпадения"
          >
            {isRefreshingAll ? "Обновляем..." : "Обновить всё"}
          </button>
          <button type="button" className="icon-button" onClick={onClear} title="Очистить результаты">
            ✕
          </button>
        </div>
      </div>
    </header>
  );
}

function BackendStatusBanner({ status, hasLoadedData }) {
  const shouldShowEmptyDataWarning = status.state === "ok" && !hasLoadedData;
  const visibleStatus = shouldShowEmptyDataWarning
    ? {
        state: "warning",
        title: "Backend подключен, но данных пока нет",
        message: "База пустая: нужно загрузить вакансии/бенч или запустить синхронизацию источников.",
        details: status.details
      }
    : status;

  if (visibleStatus.state === "ok") {
    return null;
  }

  return (
    <div className={`backend-status backend-status--${visibleStatus.state}`}>
      <strong>{visibleStatus.title}</strong>
      <p>{visibleStatus.message}</p>
      {visibleStatus.details ? <span>{visibleStatus.details}</span> : null}
    </div>
  );
}

function DashboardPage({
  navigate,
  stats,
  matches,
  vacanciesCount,
  logsCount,
  ownBenchMatchesCount,
  partnerBenchMatchesCount,
  digestSummary,
  benchActivity,
  vacancyActivity,
  activityLabels
}) {
  return (
    <section className="page">
      <PageHeading
        title="Дашборд"
        subtitle="Обзор активности мэтчинга и ежедневных подборок"
        actionLabel="Открыть вакансии"
        onAction={() => navigate("/vacancies")}
      />

      <div className="stat-grid">
        {stats.map((stat) => (
          <article key={stat.label} className={`stat-card stat-card--${stat.accent}`}>
            <div className="stat-card__value">{stat.value}</div>
            <div className="stat-card__label">{stat.label}</div>
          </article>
        ))}
      </div>

      <div className="micro-stat-grid">
        <article className="micro-stat-card">
          <span className="micro-stat-card__icon">◫</span>
          <div>
            <div className="micro-stat-card__label">Активных вакансий</div>
            <strong>{vacanciesCount}</strong>
          </div>
        </article>
        <article className="micro-stat-card">
          <span className="micro-stat-card__icon">◌</span>
          <div>
            <div className="micro-stat-card__label">Наши специалисты в мэтчинге</div>
            <strong>{ownBenchMatchesCount}</strong>
          </div>
        </article>
        <article className="micro-stat-card">
          <span className="micro-stat-card__icon">△</span>
          <div>
            <div className="micro-stat-card__label">Партнерские совпадения</div>
            <strong>{partnerBenchMatchesCount}</strong>
          </div>
        </article>
      </div>

      <Panel title="Активность за неделю" subtitle="">
        <ActivityChart labels={activityLabels} benchValues={benchActivity} vacancyValues={vacancyActivity} />
      </Panel>

      <div className="dashboard-grid">
        <Panel title="Управление данными" subtitle="Ручную загрузку, редактирование и справочник ролей мы перенесли в настройки">
          <div className="priority-note">
            Для загрузки новых вакансий и специалистов, редактирования карточек и настройки мэппинга ролей откройте вкладку «Настройки».
          </div>
        </Panel>

        <Panel title="Приоритет мэтчинга" subtitle="Сначала наш бенч, затем партнеры">
          {matches.length ? (
            <div className="compact-list">
              {matches.map((match) => (
                <div key={match.title} className="compact-list__item">
                  <div>
                    <div className="compact-list__title">
                      {match.priorityLabel}: {match.vacancy.company} ↔ {match.candidate.name}
                    </div>
                    <div className="compact-list__text">{match.title}</div>
                    {match.vacancy.sourceUrl || match.candidate.sourceUrl ? (
                      <div className="compact-list__text">
                        {match.vacancy.sourceUrl ? (
                          <a href={match.vacancy.sourceUrl} target="_blank" rel="noreferrer">
                            Открыть вакансию
                          </a>
                        ) : null}
                        {match.vacancy.sourceUrl && buildMatchCandidateAccess(match).href ? " · " : null}
                        {buildMatchCandidateAccess(match).href ? (
                          <a href={buildMatchCandidateAccess(match).href} target="_blank" rel="noreferrer">
                            {buildMatchCandidateAccess(match).text}
                          </a>
                        ) : null}
                      </div>
                    ) : null}
                  </div>
                  <Badge tone="purple">{formatDisplayPercent(match.score)}</Badge>
                </div>
              ))}
            </div>
          ) : (
            <InlineEmptyState text="Совпадений пока нет. При запуске сначала проверяем наш бенч, затем партнеров." />
          )}
        </Panel>

        <Panel title="Ежедневный дайджест" subtitle="Подборка новых вакансий к 16:00">
          <div className="digest-card">
            <div className="digest-card__row">
              <span>Время отправки</span>
              <strong>{digestSummary.time}</strong>
            </div>
            <div className="digest-card__row">
              <span>Сегодняшних вакансий в витрине</span>
              <strong>{digestSummary.todaysVacancies}</strong>
            </div>
            <div className="digest-card__row">
              <span>Каналы для парсинга</span>
              <Badge tone="blue">{digestSummary.channelsStatus}</Badge>
            </div>
            <div className="digest-card__row">
              <span>Приоритет партнеров</span>
              <Badge tone="gold">{digestSummary.partnersStatus}</Badge>
            </div>
          </div>
        </Panel>
      </div>
    </section>
  );
}

function InboxPage({ items, total, onRefresh, onExport, onSearch, onOpen }) {
  return (
    <section className="page">
      <PageHeading
        title="Входящие сообщения"
        subtitle={`Всего сообщений: ${total}`}
        actionLabel="Обновить"
        onAction={onRefresh}
        extraActionLabel="Выгрузить"
        onExtraAction={onExport}
      />
      <FilterBar fields={["Поиск по чату...", "Тип", "Статус"]} buttonLabel="Искать" onSubmit={onSearch} />
      <Table
        columns={["Тип", "Чат / источник", "Превью", "Статус", "Дата", "Добавлено в БД", ""]}
        rows={items.map((item) => [
          <Badge key={`t-${item[1]}`} tone={item[0] === "Бенч" ? "blue" : item[0] === "Другое" ? "gray" : "purple"}>
            {item[0]}
          </Badge>,
          <div key={`c-${item[1]}`}>
            <div className="cell-title">{item[1]}</div>
            <div className="cell-subtitle">{item[2]}</div>
          </div>,
          item[3],
          <Badge key={`s-${item[1]}`} tone={item[4] === "Активно" ? "green" : "gray"}>
            {item[4]}
          </Badge>,
          item[5],
          item[6],
          <button key={`open-${item[1]}`} className="table-action" type="button" onClick={() => onOpen(item)} title="Открыть источник">
            ↗
          </button>
        ])}
        emptyMessage="Входящих сообщений пока нет."
      />
    </section>
  );
}

function VacanciesPage({ items, total, onRefresh, onExport, onSearch, onOpen, roleDictionary = [] }) {
  const roleOptions = buildRoleFilterOptions(roleDictionary);
  return (
    <section className="page">
      <PageHeading
        title="Вакансии"
        subtitle={`Всего вакансий: ${total}`}
        actionLabel="Обновить"
        onAction={onRefresh}
        extraActionLabel="Выгрузить"
        onExtraAction={onExport}
      />
      <FilterBar
        fields={[
          "Владелец чата",
          { label: "Роль", options: roleOptions },
          { label: "Грейд", options: GRADE_FILTER_OPTIONS },
          "Ставка"
        ]}
        buttonLabel="Искать"
        onSubmit={onSearch}
      />
      <Table
        columns={["Владелец чата", "Роль", "Грейд", "Ставка", "Дата публикации", "Добавлено в БД", ""]}
        rows={items.map((item) => [
          <div key={`owner-${item[1]}`} className="cell-subtitle">{item[0]}</div>,
          <div key={`specialist-${item[1]}`} className="cell-title">{item[2]}</div>,
          <Badge key={`grade-${item[1]}`} tone={item[3] === "Senior" ? "purple" : item[3] === "Junior" ? "green" : "blue"}>
            {item[3]}
          </Badge>,
          item[4],
          item[5],
          item[6],
          <button key={`details-${item[1]}`} className="table-action" type="button" onClick={() => onOpen(item)} title="Показать детали">
            ⋯
          </button>
        ])}
        emptyMessage="Список вакансий пуст."
      />
    </section>
  );
}

function BenchPage({
  items,
  total,
  loadingState,
  benchScope,
  ownBenchSourceUrl,
  onOwnBenchSourceUrlChange,
  onOwnBenchSync,
  isOwnBenchSyncing,
  onBenchScopeChange,
  onRefresh,
  onExport,
  onSearch,
  onOpen,
  roleDictionary = [],
  partnerBenchSources = []
}) {
  const roleOptions = buildRoleFilterOptions(roleDictionary);
  const ownerOptions = buildBenchOwnerFilterOptions(items, partnerBenchSources, ownBenchSourceUrl);
  const requestedLimit = Number(loadingState?.requested ?? 0);
  const loadedCount = Number(loadingState?.loaded ?? items.length);
  const totalCount = Number(loadingState?.total ?? total ?? 0);
  const progressBase = totalCount > 0 ? totalCount : requestedLimit;
  const progressPercent = progressBase > 0 ? Math.min(100, Math.round((loadedCount / progressBase) * 100)) : 0;
  return (
    <section className="page">
      <PageHeading
        title="Специалисты"
        subtitle={`Показано специалистов: ${items.length}`}
        actionLabel="Обновить"
        onAction={onRefresh}
        extraActionLabel="Выгрузить"
        onExtraAction={onExport}
      />
      <div className="panel-actions">
        <button className={`ghost-tab ${benchScope === "all" ? "is-active" : ""}`} type="button" onClick={() => onBenchScopeChange("all")}>
          Все специалисты
        </button>
        <button className={`ghost-tab ${benchScope === "own" ? "is-active" : ""}`} type="button" onClick={() => onBenchScopeChange("own")}>
          Наши специалисты
        </button>
        <button className={`ghost-tab ${benchScope === "partner" ? "is-active" : ""}`} type="button" onClick={() => onBenchScopeChange("partner")}>
          Партнёрские специалисты
        </button>
      </div>
      {loadingState?.isLoading || loadingState?.error ? (
        <div className={`status-banner ${loadingState?.error ? "status-banner--warning" : ""}`}>
          {loadingState?.error ? (
            <span>Загрузка специалистов остановилась: {loadingState.error}. Уже показано: {items.length}.</span>
          ) : (
            <>
              <span>
                Загружаем специалистов пачками. Уже показано: {items.length}
                {totalCount > 0 ? ` из ${totalCount}` : ""}; сейчас запрашиваем до {requestedLimit}.
              </span>
              <div className="load-progress" aria-label="Прогресс загрузки специалистов">
                <span style={{ width: `${progressPercent}%` }} />
              </div>
            </>
          )}
        </div>
      ) : null}
      {benchScope === "own" ? (
        <Panel title="Обновление наших специалистов" subtitle="Вставьте актуальную ссылку и запустите синхронизацию">
          <div className="form-grid">
            <label className="field">
              <span>Ссылка на наших специалистов</span>
              <input
                value={ownBenchSourceUrl}
                onChange={(event) => onOwnBenchSourceUrlChange(event.target.value)}
                placeholder="https://docs.google.com/..."
              />
              <small>Будет сохранена в настройках и использована для обновления наших специалистов.</small>
            </label>
          </div>
          <div className="editor-footer">
            <button className="btn btn--primary" type="button" onClick={onOwnBenchSync} disabled={isOwnBenchSyncing}>
              {isOwnBenchSyncing ? "Обновляем..." : "Обновить наших специалистов"}
            </button>
          </div>
        </Panel>
      ) : null}
      <FilterBar
        fields={[
          { label: "Владелец чата", options: ownerOptions },
          { label: "Специалист", options: roleOptions },
          { label: "Грейд", options: GRADE_FILTER_OPTIONS },
          "Ставка"
        ]}
        buttonLabel="Искать"
        onSubmit={onSearch}
      />
      <Panel title="Логика подбора" subtitle="">
        <div className="priority-note">
          Для табличных бенчей показываем ещё и вкладку/строку, чтобы быстрее находить нужного специалиста по ссылке на CV.
        </div>
      </Panel>
      <Table
        columns={["ФИО", "Специалист", "Грейд", "Ставка", "Строка в таблице", "Дата обновления", "Добавлено в БД", ""]}
        rows={items.map((item) => [
          <div key={`person-${item[0]}`} className="person-cell">
            <div className="avatar-mini">{item[0][0]}</div>
            <span>{item[0]}</span>
          </div>,
          <div key={`role-${item[0]}`} className="cell-title">{item[1]}</div>,
          <Badge key={`grade-${item[0]}`} tone={item[2] === "Lead" ? "gold" : item[2] === "Senior" ? "purple" : "blue"}>
            {item[2]}
          </Badge>,
          item[3],
          <div key={`row-${item[0]}`} className="cell-subtitle">{item[4] || EMPTY_INFO_TEXT}</div>,
          <div key={`date-${item[0]}`} className="cell-subtitle">{item[5] || EMPTY_INFO_TEXT}</div>,
          <div key={`created-${item[0]}`} className="cell-subtitle">{item[6] || EMPTY_INFO_TEXT}</div>,
          <button key={`candidate-${item[0]}`} className="table-action" type="button" onClick={() => onOpen(item)} title="Открыть профиль">
            ↗
          </button>
        ])}
        emptyMessage="Список специалистов пуст."
      />
    </section>
  );
}

function MatchesPage({ items, loadingState, scope, onScopeChange, sortOrder, onSortChange, onRefresh, onExport, onAction }) {
  const ownBenchMatches = items.filter((item) => item.source === "own_bench" || item.candidate?.isOwnBenchSource);
  const partnerBenchMatches = items.filter((item) => item.source !== "own_bench" && !item.candidate?.isOwnBenchSource);
  const visibleItems = [...(scope === "all" ? items : scope === "partner" ? partnerBenchMatches : ownBenchMatches)].sort(
    (left, right) => compareMatchesOwnBenchThenScore(left, right, sortOrder)
  );
  const requestedLimit = Number(loadingState?.requested ?? 0);
  const loadedCount = Number(loadingState?.loaded ?? items.length);
  const progressPercent = requestedLimit > 0 ? Math.min(100, Math.round((loadedCount / requestedLimit) * 100)) : 0;

  return (
    <section className="page">
      <PageHeading
        title="Совпадения"
        subtitle={`Всего совпадений: ${items.length}`}
        actionLabel="Обновить"
        onAction={onRefresh}
        extraActionLabel="Выгрузить"
        onExtraAction={onExport}
      />

      {loadingState?.isLoading || loadingState?.error ? (
        <div className={`status-banner ${loadingState?.error ? "status-banner--warning" : ""}`}>
          {loadingState?.error ? (
            <span>Загрузка совпадений остановилась: {loadingState.error}. Уже показано: {items.length}.</span>
          ) : (
            <>
              <span>Загружаем совпадения пачками. Уже показано: {items.length}; сейчас запрашиваем до {requestedLimit}.</span>
              <div className="load-progress" aria-label="Прогресс загрузки совпадений">
                <span style={{ width: `${progressPercent}%` }} />
              </div>
            </>
          )}
        </div>
      ) : null}

      <div className="stat-grid stat-grid--three">
        <article className="stat-card">
          <div className="stat-card__value">{items.length}</div>
          <div className="stat-card__label">Всего</div>
        </article>
        <article className="stat-card stat-card--gold">
          <div className="stat-card__value">{ownBenchMatches.length}</div>
          <div className="stat-card__label">Наш бенч</div>
        </article>
        <article className="stat-card stat-card--green">
          <div className="stat-card__value">{partnerBenchMatches.length}</div>
          <div className="stat-card__label">Партнеры</div>
        </article>
      </div>

      <Panel title="Правило приоритета" subtitle="">
        <div className="priority-note">
          Сначала ищем совпадения по нашему бенчу. Если внутренних совпадений нет, показываем партнерский бенч. Если не подошел никто, явно фиксируем, что вакансия обработана и совпадений не найдено.
        </div>
      </Panel>

      {!ownBenchMatches.length && partnerBenchMatches.length ? (
        <div className="status-banner status-banner--warning">
          По нашему бенчу совпадений не найдено. Ниже показаны только партнерские специалисты.
        </div>
      ) : null}

      {!items.length ? (
        <div className="status-banner">
          Совпадений не найдено. Вакансия обработана: сначала проверен наш бенч, затем партнерские бенчи.
        </div>
      ) : null}

      <div className="sort-switch" role="group" aria-label="Сортировка совпадений">
        <div className="panel-actions">
          <button
            className={`ghost-tab ${scope === "all" ? "is-active" : ""}`}
            type="button"
            onClick={() => onScopeChange("all")}
          >
            Все совпадения
          </button>
          <button
            className={`ghost-tab ${scope === "own" ? "is-active" : ""}`}
            type="button"
            onClick={() => onScopeChange("own")}
          >
            Наш бенч совпадений
          </button>
          <button
            className={`ghost-tab ${scope === "partner" ? "is-active" : ""}`}
            type="button"
            onClick={() => onScopeChange("partner")}
          >
            Бенч партнёров совпадений
          </button>
        </div>
        <div className="panel-actions sort-switch__sort">
          <button
            className={`ghost-tab ${sortOrder === "desc" ? "is-active" : ""}`}
            type="button"
            onClick={() => onSortChange("desc")}
          >
            Сначала больше
          </button>
          <button
            className={`ghost-tab ${sortOrder === "asc" ? "is-active" : ""}`}
            type="button"
            onClick={() => onSortChange("asc")}
          >
            Сначала меньше
          </button>
        </div>
      </div>

      <div className="match-list">
        {visibleItems.length ? (
          visibleItems.map((match, index) => (
            <article key={match.matchId || `${match.source}-${match.vacancy.company}-${match.candidate.name}-${match.date}-${index}`} className="match-card">
              <div className="match-card__head">
                <div className="score-box">{formatDisplayPercent(match.score)}</div>
                <div>
                  <div className="match-card__eyebrow">Релевантность</div>
                  <h3>{formatMatchTitle(match)}</h3>
                </div>
                <div className="match-card__badges">
                  <Badge tone={match.source === "own_bench" ? "green" : "gold"}>{match.priorityLabel}</Badge>
                  <Badge tone="blue">{match.status}</Badge>
                </div>
              </div>

              <div className="match-card__content">
                <CompareCard
                  title="Вакансия"
                  name={match.vacancy.company}
                  stack={buildDisplayStack(match, "vacancy")}
                  grade={match.vacancy.grade}
                  rate={match.vacancy.rate}
                  location={match.vacancy.location}
                  sourceUrl={match.vacancy.sourceUrl}
                  sourceLabel="Открыть вакансию"
                />
                <div className="match-card__connector">⇄</div>
                <CompareCard
                  title="Специалист"
                  name={match.candidate.name}
                  subtitle={match.candidate.role && match.candidate.role !== match.candidate.name ? match.candidate.role : ""}
                  stack={buildDisplayStack(match, "candidate")}
                  grade={match.candidate.grade}
                  rate={match.candidate.rate}
                  location={match.candidate.location}
                  identityHint={match.candidate.identityHint}
                  reference={match.candidate.benchReference}
                  sourceUrl={match.candidate.sourceUrl}
                  sourceLabel="Открыть CV"
                  missingSourceLabel="без CV"
                  fallbackSourceUrl={match.candidate.tableUrl}
                  fallbackSourceLabel="Открыть таблицу"
                />
              </div>

              <MatchExplanation details={buildMatchExplanation(match)} />

              <div className="match-card__footer">
                <span>{match.date}</span>
                <span>Совпадение добавлено: {match.createdDate || EMPTY_INFO_TEXT}</span>
                <div className="match-card__actions">
                  <button className="btn btn--ghost" type="button" onClick={() => onAction("reject", match)}>
                    Отклонить
                  </button>
                  <button className="btn btn--success" type="button" onClick={() => onAction("approve", match)}>
                    Подтвердить
                  </button>
                </div>
              </div>
            </article>
          ))
        ) : (
          <Panel title="Результаты" subtitle="">
            <InlineEmptyState text={scope === "all" ? "Совпадений пока нет." : scope === "own" ? "Совпадений по нашему бенчу пока нет." : "Совпадений по бенчу партнёров пока нет."} />
          </Panel>
        )}
      </div>
    </section>
  );
}

function RunPage({ mode, value, rate, result, onModeChange, onChange, onRateChange, onClear, onProcess }) {
  const resultMode = result?.mode || mode;

  return (
    <section className="page">
      <PageHeading title="Ручной прогон" subtitle="Вставьте текст и получите Top-10 релевантной выдачи с противоположной стороны" />
      <div className="split-grid">
        <Panel title="Входные данные" subtitle="">
          <div className="panel-actions">
            <button className={`ghost-tab ${mode === "bench" ? "is-active" : ""}`} type="button" onClick={() => onModeChange("bench")}>
              Специалист на бенче → вакансии
            </button>
            <button className={`ghost-tab ${mode === "vacancy" ? "is-active" : ""}`} type="button" onClick={() => onModeChange("vacancy")}>
              Вакансия → специалисты
            </button>
          </div>

          <div className="input-label">{mode === "bench" ? "Текст специалиста на бенче" : "Текст вакансии"}</div>
          <textarea
            className="editor"
            value={value}
            onChange={(event) => onChange(event.target.value)}
            placeholder={mode === "bench" ? "Вставьте описание специалиста..." : "Вставьте описание вакансии..."}
          />

          <label className="field field--compact">
            <span>{mode === "bench" ? "Ставка специалиста" : "Ставка вакансии"}</span>
            <input
              value={rate}
              inputMode="numeric"
              onChange={(event) => onRateChange(event.target.value.replace(/[^\d]/g, ""))}
              placeholder={mode === "bench" ? "Например, 2200" : "Например, 3500"}
            />
            <small>Это отдельный фильтр под полем текста, чтобы вручную проверять релевантность по ставке.</small>
          </label>

          <div className="editor-footer">
            <button className="btn btn--ghost" type="button" onClick={onClear}>
              Очистить
            </button>
            <button className="btn btn--primary" type="button" onClick={onProcess}>
              Найти топ
            </button>
          </div>
        </Panel>

        <Panel title="Результат" subtitle="">
          {result ? (
            <div className="run-results">
              <div className="result-card result-card--summary">
                <div className="result-card__title">{result.title}</div>
                <p>{result.description}</p>
                {result.matched_profile ? <p><strong>Профиль:</strong> {result.matched_profile}</p> : null}
              </div>
              {(result.sections?.length ? result.sections : [{ id: "default", title: "Результаты", empty_text: "Совпадений нет", items: result.items || [] }]).map((section) => (
                <div key={section.id} className="result-card">
                  <div className="result-card__title">{section.title}</div>
                  {section.items.length ? (
                    section.items.map((item) => (
                      <article key={`${section.id}-${item.id}`} className="run-result-item">
                        <div className="run-result-item__head">
                          <div>
                            <div className="run-result-item__title">{item.display_name || item.title}</div>
                            {item.display_name && item.role_label ? <div className="cell-subtitle">{item.role_label}</div> : null}
                            {item.subtitle ? <div className="cell-subtitle">{item.subtitle}</div> : null}
                          </div>
                          <Badge tone="purple">{item.score}%</Badge>
                        </div>
                        <div className="run-result-item__meta">
                          <span>{item.source_bucket_label ?? item.kind_label ?? item.kindLabel}</span>
                          <span>{item.meta}</span>
                        </div>
                        {item.identity_hint ? <div className="cell-subtitle">Ориентир в списке: {item.identity_hint}</div> : null}
                        {item.reference ? <div className="cell-subtitle">{item.reference}</div> : null}
                        {item.source_url ? (
                          <div className="run-result-item__meta">
                            <a href={item.source_url} target="_blank" rel="noreferrer">
                              {resultMode === "vacancy" ? "Открыть CV / профиль" : "Открыть вакансию"}
                            </a>
                          </div>
                        ) : null}
                        <TagList items={item.tags} />
                        {item.overlap.length ? (
                          <div className="run-result-item__footer">
                            <span>Совпало:</span>
                            <div className="tag-list">
                              {item.overlap.slice(0, 6).map((word) => (
                                <Badge key={word} tone="blue">{word}</Badge>
                              ))}
                            </div>
                          </div>
                        ) : null}
                      </article>
                    ))
                  ) : (
                    <InlineEmptyState text={section.empty_text || "Совпадений нет"} />
                  )}
                </div>
              ))}
            </div>
          ) : (
            <div className="empty-state">
              <div className="empty-state__icon">⚡</div>
              <p>Вставьте текст и запустите ручной прогон, чтобы увидеть топ выдачи.</p>
            </div>
          )}
        </Panel>
      </div>
      <footer className="page-footer">© 2026 ООО "Пятый элемент". Все права защищены.</footer>
    </section>
  );
}

function ActivityChart({ labels, benchValues, vacancyValues }) {
  const maxValue = Math.max(1, ...benchValues, ...vacancyValues);
  const chartHeight = 180;
  const hasActivity = [...benchValues, ...vacancyValues].some((value) => value > 0);
  const benchPoints = benchValues
    .map((value, index) => `${(index / (benchValues.length - 1 || 1)) * 100},${chartHeight - (value / maxValue) * chartHeight}`)
    .join(" ");
  const vacancyPoints = vacancyValues
    .map((value, index) => `${(index / (vacancyValues.length - 1 || 1)) * 100},${chartHeight - (value / maxValue) * chartHeight}`)
    .join(" ");

  return (
    <div className="activity-chart">
      <svg viewBox={`0 0 100 ${chartHeight}`} preserveAspectRatio="none" aria-hidden="true">
        {[0, 1, 2, 3, 4].map((step) => (
          <line key={step} x1="0" y1={(chartHeight / 4) * step} x2="100" y2={(chartHeight / 4) * step} />
        ))}
        {hasActivity ? <polyline className="activity-chart__line activity-chart__line--bench" points={benchPoints} /> : null}
        {hasActivity ? <polyline className="activity-chart__line activity-chart__line--vacancy" points={vacancyPoints} /> : null}
      </svg>
      <div className="activity-chart__labels">
        {labels.map((label) => (
          <span key={label}>{label}</span>
        ))}
      </div>
      <div className="activity-chart__legend">
        <Badge tone="blue">Специалисты</Badge>
        <Badge tone="purple">Вакансии</Badge>
      </div>
    </div>
  );
}

function LogsPage({ items, total, onRefresh, onSearch, onOpen }) {
  return (
    <section className="page">
      <PageHeading title="Логи обработки" subtitle="Диагностика и история обработки сообщений" actionLabel="Обновить" onAction={onRefresh} />

      <div className="stat-grid">
        <article className="stat-card stat-card--blue"><div className="stat-card__value">{total}</div><div className="stat-card__label">Всего обработок</div></article>
        <article className="stat-card stat-card--green"><div className="stat-card__value">0</div><div className="stat-card__label">Успешных</div></article>
        <article className="stat-card stat-card--red"><div className="stat-card__value">0</div><div className="stat-card__label">С ошибками</div></article>
        <article className="stat-card stat-card--purple"><div className="stat-card__value">0 мс</div><div className="stat-card__label">Среднее время</div></article>
      </div>

      <Panel title="Успешность обработки" subtitle="">
        <div className="progress-block">
          <div className="progress-block__row">
            <span>Успешность обработки</span>
            <strong>0%</strong>
          </div>
          <div className="progress"><span style={{ width: "0%" }} /></div>
        </div>
      </Panel>

      <FilterBar fields={["Результат"]} buttonLabel="Искать" onSubmit={onSearch} />
      <Table
        columns={["Статус", "Модель", "ID сообщения", "Время (мс)", "Дата", "Добавлено в БД", ""]}
        rows={items.map((item) => [
          <Badge key={`log-status-${item[2]}`} tone={item[0] === "OK" ? "green" : "red"}>{item[0]}</Badge>,
          item[1],
          item[2],
          item[3],
          item[4],
          item[5],
          <button key={`log-${item[2]}`} className="table-action" type="button" onClick={() => onOpen(item)} title="Показать лог">
            ⋯
          </button>
        ])}
        emptyMessage="Логи пока отсутствуют."
      />
    </section>
  );
}

function SettingsPage({
  settings,
  theme,
  roleDictionary,
  managedVacancies,
  managedBench,
  partnerBenchSources,
  onThemeChange,
  onSettingsChange,
  onSave,
  onReset,
  onRoleDictionarySave,
  onManagedEntitySave,
  onManagedEntityDelete,
  onManualImport,
  onTelegramVacanciesImport,
  onMatchingRebuild
}) {
  const [settingsTab, setSettingsTab] = React.useState("roles");
  return (
    <section className="page">
      <PageHeading title="Настройки" subtitle="Настройка интерфейса, справочника ролей и управление данными" />
      <div className="panel-actions">
        <button className={`ghost-tab ${settingsTab === "roles" ? "is-active" : ""}`} type="button" onClick={() => setSettingsTab("roles")}>
          Справочник ролей
        </button>
        <button className={`ghost-tab ${settingsTab === "entities" ? "is-active" : ""}`} type="button" onClick={() => setSettingsTab("entities")}>
          Вакансии и бенч
        </button>
        <button className={`ghost-tab ${settingsTab === "system" ? "is-active" : ""}`} type="button" onClick={() => setSettingsTab("system")}>
          Системные
        </button>
      </div>
      <div className="settings-stack">
        {settingsTab === "roles" ? (
          <RoleDictionaryPanel items={roleDictionary} onSave={onRoleDictionarySave} />
        ) : null}

        {settingsTab === "entities" ? (
          <>
            <Panel title="Ручная загрузка и актуализация" subtitle="Добавление вакансий и специалистов теперь живёт в настройках">
              <ImportControlPanel
                onManualImport={onManualImport}
                onTelegramVacanciesImport={onTelegramVacanciesImport}
                onMatchingRebuild={onMatchingRebuild}
              />
            </Panel>
            <ManagedEntitiesPanel
              title="Управление вакансиями"
              entityType="vacancy"
              items={managedVacancies}
              onSave={onManagedEntitySave}
              onDelete={onManagedEntityDelete}
            />
            <ManagedEntitiesPanel
              title="Управление бенчем"
              entityType="specialist"
              items={managedBench}
              onSave={onManagedEntitySave}
              onDelete={onManagedEntityDelete}
            />
          </>
        ) : null}

        {settingsTab === "system" ? (
          <>
            <Panel title="Оформление" subtitle="Настройка внешнего вида интерфейса">
              <div className="theme-switch">
                <button className={`theme-switch__item ${theme === "dark" ? "is-selected" : ""}`} type="button" onClick={() => onThemeChange("dark")}>
                  <span>☾</span>
                  <strong>Темная тема</strong>
                </button>
                <button className={`theme-switch__item ${theme === "light" ? "is-selected" : ""}`} type="button" onClick={() => onThemeChange("light")}>
                  <span>☀</span>
                  <strong>Светлая тема</strong>
                </button>
              </div>
              <p className="hint">Выбранная тема сохраняется после нажатия на кнопку сохранения.</p>
            </Panel>

            <Panel title="Время жизни записей (TTL)" subtitle="Настройка срока актуальности вакансий и бенча">
              <div className="form-grid">
                <Field
                  label="TTL по умолчанию (дней)"
                  value={settings.ttlDefault}
                  hint="Стандартный срок актуальности записи"
                  onChange={(value) => onSettingsChange("ttlDefault", value)}
                />
                <Field
                  label="TTL для long-term (дней)"
                  value={settings.ttlLongTerm}
                  hint="Увеличенный срок для долгосрочных проектов"
                  onChange={(value) => onSettingsChange("ttlLongTerm", value)}
                />
              </div>
            </Panel>

            <Panel title="Параметры рекрутинга" subtitle="Настройка алгоритма подбора совпадений">
              <div className="form-grid form-grid--single">
                <Field
                  label="Минимальный порог релевантности (%)"
                  value={settings.matchThreshold}
                  hint="Совпадения ниже этого порога не показываются"
                  onChange={(value) => onSettingsChange("matchThreshold", value)}
                />
              </div>
              <div className="editor-footer">
                <button className="btn btn--ghost" type="button" onClick={onReset}>
                  Сбросить
                </button>
                <button className="btn btn--primary" type="button" onClick={onSave}>
                  Сохранить
                </button>
              </div>
            </Panel>

            <Panel title="Актуальные бенчи партнёров" subtitle="Прямые ссылки на действующие партнёрские бенчи из общего реестра">
              {partnerBenchSources?.length ? (
                <div className="settings-stack">
                  {partnerBenchSources.map((item) => (
                    <div key={`${item.name}-${item.source_url}`} className="dialog-card__row">
                      <span>{item.name}</span>
                      <strong>
                        <a href={item.source_url} target="_blank" rel="noreferrer">
                          Открыть бенч
                        </a>
                      </strong>
                    </div>
                  ))}
                </div>
              ) : (
                <p className="hint">Список ещё не загружен.</p>
              )}
            </Panel>
          </>
        ) : null}
      </div>
    </section>
  );
}

function RoleDictionaryPanel({ items, onSave }) {
  const [draft, setDraft] = React.useState([]);

  React.useEffect(() => {
    setDraft((items || []).map((item) => ({
      id: item.id,
      label: item.label,
      aliases: Array.isArray(item.aliases) ? item.aliases.join(", ") : ""
    })));
  }, [items]);

  return (
    <Panel title="Справочник ролей" subtitle="И вакансии, и бенч мэпятся в этот единый список">
      <div className="settings-stack">
        {(draft || []).map((item, index) => (
          <div key={`${item.id}-${index}`} className="managed-editor">
            <div className="form-grid">
              <Field label="Код" value={item.id} hint="Служебный идентификатор" onChange={(value) => setDraft((prev) => prev.map((entry, entryIndex) => entryIndex === index ? { ...entry, id: value } : entry))} />
              <Field label="Каноническая роль" value={item.label} hint="Как роль будет показываться во фронте" onChange={(value) => setDraft((prev) => prev.map((entry, entryIndex) => entryIndex === index ? { ...entry, label: value } : entry))} />
            </div>
            <Field label="Алиасы" value={item.aliases} hint="Через запятую: сырые названия, стек, сокращения" onChange={(value) => setDraft((prev) => prev.map((entry, entryIndex) => entryIndex === index ? { ...entry, aliases: value } : entry))} />
            <div className="editor-footer">
              <button className="btn btn--ghost" type="button" onClick={() => setDraft((prev) => prev.filter((_, entryIndex) => entryIndex !== index))}>
                Удалить роль
              </button>
            </div>
          </div>
        ))}
        <div className="editor-footer">
          <button className="btn btn--ghost" type="button" onClick={() => setDraft((prev) => [...prev, { id: `role_${prev.length + 1}`, label: "", aliases: "" }])}>
            Добавить роль
          </button>
          <button className="btn btn--primary" type="button" onClick={() => onSave(draft)}>
            Сохранить справочник
          </button>
        </div>
      </div>
    </Panel>
  );
}

function ManagedEntitiesPanel({ title, entityType, items, onSave, onDelete }) {
  const [editingId, setEditingId] = React.useState(null);
  const [draft, setDraft] = React.useState({});

  const startEdit = (item) => {
    setEditingId(item.id);
    setDraft({
      title: item.title ?? "",
      role: item.canonical_role ?? item.role ?? "",
      grade: item.grade ?? "",
      location: item.location ?? "",
      status: item.status ?? "active"
    });
  };

  const saveEdit = async (item) => {
    await onSave(entityType, item.id, draft);
    setEditingId(null);
    setDraft({});
  };

  return (
    <Panel title={title} subtitle="Редактирование активных карточек и скрытие мусорных записей">
      {items?.length ? (
        <div className="settings-stack">
          {items.map((item) => {
            const isEditing = editingId === item.id;
            return (
              <div key={item.id} className="managed-editor">
                {isEditing ? (
                  <>
                    <div className="form-grid">
                      <Field label="Название" value={draft.title ?? ""} hint="Для вакансии это заголовок, для бенча это ФИО/ярлык" onChange={(value) => setDraft((prev) => ({ ...prev, title: value }))} />
                      <Field label="Роль" value={draft.role ?? ""} hint="Каноническая роль из справочника" onChange={(value) => setDraft((prev) => ({ ...prev, role: value }))} />
                    </div>
                    <div className="form-grid">
                      <Field label="Грейд" value={draft.grade ?? ""} hint="Junior / Middle / Senior ..." onChange={(value) => setDraft((prev) => ({ ...prev, grade: value }))} />
                      <Field label="Локация" value={draft.location ?? ""} hint="Город или формат" onChange={(value) => setDraft((prev) => ({ ...prev, location: value }))} />
                    </div>
                    <Field label="Статус" value={draft.status ?? ""} hint="active / hidden / closed / hired" onChange={(value) => setDraft((prev) => ({ ...prev, status: value }))} />
                    <div className="editor-footer">
                      <button className="btn btn--ghost" type="button" onClick={() => { setEditingId(null); setDraft({}); }}>
                        Отмена
                      </button>
                      <button className="btn btn--primary" type="button" onClick={() => saveEdit(item)}>
                        Сохранить
                      </button>
                    </div>
                  </>
                ) : (
                  <>
                    <div className="managed-editor__summary">
                      <div>
                        <div className="cell-title">{item.title || EMPTY_INFO_TEXT}</div>
                        <div className="cell-subtitle">
                          {(item.canonical_role || item.role || EMPTY_INFO_TEXT)} · {item.grade || EMPTY_INFO_TEXT} · {item.location || EMPTY_INFO_TEXT}
                        </div>
                        <div className="cell-subtitle">
                          {item.owner || EMPTY_INFO_TEXT} · {item.status || EMPTY_INFO_TEXT}
                        </div>
                      </div>
                      <div className="panel-actions">
                        <button className="btn btn--ghost" type="button" onClick={() => startEdit(item)}>
                          Редактировать
                        </button>
                        <button className="btn btn--ghost" type="button" onClick={() => onDelete(entityType, item.id)}>
                          Скрыть
                        </button>
                      </div>
                    </div>
                  </>
                )}
              </div>
            );
          })}
        </div>
      ) : (
        <p className="hint">Записей пока нет.</p>
      )}
    </Panel>
  );
}

function PageHeading({ title, subtitle, actionLabel, onAction, extraActionLabel, onExtraAction }) {
  return (
    <div className="page-heading">
      <div>
        <h1>{title}</h1>
        <p>{subtitle}</p>
      </div>
      {(actionLabel || extraActionLabel) ? (
        <div className="panel-actions">
          {extraActionLabel ? (
            <button className="btn btn--ghost" type="button" onClick={onExtraAction}>
              ↓ {extraActionLabel}
            </button>
          ) : null}
          {actionLabel ? (
            <button className="btn btn--ghost" type="button" onClick={onAction}>
              ⟳ {actionLabel}
            </button>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}

function ImportControlPanel({
  onManualImport,
  onTelegramVacanciesImport,
  onMatchingRebuild
}) {
  const [sourceKind, setSourceKind] = React.useState("text");
  const [forcedType, setForcedType] = React.useState("VACANCY");
  const [benchOrigin, setBenchOrigin] = React.useState("own");
  const [textValue, setTextValue] = React.useState("");
  const [urlValue, setUrlValue] = React.useState("");
  const [fileValue, setFileValue] = React.useState(null);
  const [isSubmitting, setIsSubmitting] = React.useState(false);

  const submitImport = async () => {
    const payload =
      sourceKind === "text"
        ? textValue
        : sourceKind === "url"
          ? urlValue
          : fileValue;
    if (!payload) {
      return;
    }
    setIsSubmitting(true);
    try {
      await onManualImport({
        sourceKind,
        payload,
        forcedType,
        benchOrigin: forcedType === "BENCH" ? benchOrigin : null
      });
      setTextValue("");
      setUrlValue("");
      setFileValue(null);
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <div className="settings-stack">
      <div className="panel-actions">
        <button className={`ghost-tab ${sourceKind === "text" ? "is-active" : ""}`} type="button" onClick={() => setSourceKind("text")}>
          Текст
        </button>
        <button className={`ghost-tab ${sourceKind === "url" ? "is-active" : ""}`} type="button" onClick={() => setSourceKind("url")}>
          Ссылка
        </button>
        <button className={`ghost-tab ${sourceKind === "file" ? "is-active" : ""}`} type="button" onClick={() => setSourceKind("file")}>
          Файл
        </button>
      </div>

      <div className="form-grid">
        <div className="field">
          <label>Что загружаем</label>
          <div className="panel-actions">
            <button className={`ghost-tab ${forcedType === "VACANCY" ? "is-active" : ""}`} type="button" onClick={() => setForcedType("VACANCY")}>
              Вакансия
            </button>
            <button className={`ghost-tab ${forcedType === "BENCH" ? "is-active" : ""}`} type="button" onClick={() => setForcedType("BENCH")}>
              Бенч
            </button>
          </div>
        </div>
        {forcedType === "BENCH" ? (
          <div className="field">
            <label>Для бенча</label>
            <div className="panel-actions">
              <button className={`ghost-tab ${benchOrigin === "own" ? "is-active" : ""}`} type="button" onClick={() => setBenchOrigin("own")}>
                Наш бенч
              </button>
              <button className={`ghost-tab ${benchOrigin === "partner" ? "is-active" : ""}`} type="button" onClick={() => setBenchOrigin("partner")}>
                Партнёры
              </button>
            </div>
          </div>
        ) : null}
      </div>

      {sourceKind === "text" ? (
        <textarea className="editor editor--compact" value={textValue} onChange={(event) => setTextValue(event.target.value)} placeholder="Вставь текст вакансии или бенча..." />
      ) : null}
      {sourceKind === "url" ? (
        <input className="standalone-input" value={urlValue} onChange={(event) => setUrlValue(event.target.value)} placeholder="https://..." />
      ) : null}
      {sourceKind === "file" ? (
        <input className="standalone-input" type="file" onChange={(event) => setFileValue(event.target.files?.[0] ?? null)} />
      ) : null}

      <div className="editor-footer">
        <button className="btn btn--primary" type="button" disabled={isSubmitting} onClick={submitImport}>
          Загрузить в базу
        </button>
        <button className="btn btn--ghost" type="button" disabled={isSubmitting} onClick={onTelegramVacanciesImport}>
          Подтянуть вакансии из TG
        </button>
        <button className="btn btn--ghost" type="button" disabled={isSubmitting} onClick={onMatchingRebuild}>
          Пересчитать релевантность
        </button>
      </div>
    </div>
  );
}

function FilterBar({ fields, buttonLabel, onSubmit }) {
  const normalizedFields = React.useMemo(
    () => fields.map((field) => (typeof field === "string" ? { label: field } : field)),
    [fields]
  );
  const [values, setValues] = React.useState(() => normalizedFields.map(() => ""));
  const fieldsSignature = normalizedFields
    .map((field) => `${field.label}:${(field.options ?? []).join(",")}`)
    .join("|");

  React.useEffect(() => {
    setValues(normalizedFields.map(() => ""));
  }, [fieldsSignature]);

  return (
    <div className="filter-bar">
      {normalizedFields.map((field, index) => (
        <div key={field.label} className="filter-input">
          {Array.isArray(field.options) && field.options.length ? (
            <select
              value={values[index] ?? ""}
              aria-label={field.label}
              onChange={(event) =>
                setValues((prev) => prev.map((item, itemIndex) => (itemIndex === index ? event.target.value : item)))
              }
            >
              <option value="">{field.label}</option>
              {field.options.map((option) => (
                <option key={option} value={option}>
                  {option}
                </option>
              ))}
            </select>
          ) : (
            <input
              value={values[index] ?? ""}
              placeholder={field.label}
              onChange={(event) =>
                setValues((prev) => prev.map((item, itemIndex) => (itemIndex === index ? event.target.value : item)))
              }
              onKeyDown={(event) => {
                if (event.key === "Enter") onSubmit(values);
              }}
            />
          )}
        </div>
      ))}
      {buttonLabel ? (
        <button className="btn btn--ghost btn--search" type="button" onClick={() => onSubmit(values)}>
          ⌕ {buttonLabel}
        </button>
      ) : null}
    </div>
  );
}

function RefreshProgressCircle({ progress }) {
  const percent = Math.max(0, Math.min(100, Number(progress?.percent ?? 0)));
  const remaining = Math.max(0, Number(progress?.remaining ?? 100 - percent));
  const label = progress?.label || "Обновляем";

  return (
    <div className="refresh-progress" role="status" aria-live="polite">
      <div className="refresh-progress__ring" style={{ "--progress": `${percent}%` }}>
        <span>{percent}%</span>
      </div>
      <div className="refresh-progress__text">
        <strong>{label}</strong>
        <span>Осталось {remaining}%</span>
      </div>
    </div>
  );
}

function Notice({ notice, onClose }) {
  const normalizedNotice = typeof notice === "string" ? { text: notice, persistent: false } : notice;
  const text = normalizedNotice?.text || "";
  const persistent = Boolean(normalizedNotice?.persistent);

  return (
    <div className={`notice-toast ${persistent ? "notice-toast--persistent" : ""}`} role="status" aria-live="polite">
      <span>{text}</span>
      {persistent ? (
        <button className="notice-toast__close" type="button" onClick={onClose} title="Закрыть сообщение">
          ✕
        </button>
      ) : null}
    </div>
  );
}

function RejectMatchDialog({ match, reasons, onClose, onSubmit }) {
  const [reasonCode, setReasonCode] = React.useState(reasons[0]?.code || "");
  const [comment, setComment] = React.useState("");
  const [error, setError] = React.useState("");
  const selectedReason = reasons.find((reason) => reason.code === reasonCode) || reasons[0];
  const isOther = reasonCode === "other";

  const handleSubmit = () => {
    const trimmedComment = comment.trim();
    if (!selectedReason?.code) {
      setError("Выберите причину отклонения.");
      return;
    }
    if (isOther && !trimmedComment) {
      setError("Напишите, что именно не так.");
      return;
    }
    setError("");
    onSubmit({
      match,
      reasonCode: selectedReason.code,
      reasonText: selectedReason.label,
      comment: trimmedComment
    });
  };

  return (
    <div className="dialog-backdrop" role="presentation" onClick={onClose}>
      <div className="dialog-card reject-dialog" role="dialog" aria-modal="true" aria-label="Причина отклонения" onClick={(event) => event.stopPropagation()}>
        <div className="dialog-card__head">
          <div>
            <h3>Почему отклоняем?</h3>
            <p>{formatMatchTitle(match)}</p>
          </div>
          <button className="icon-button" type="button" onClick={onClose} title="Закрыть">
            ✕
          </button>
        </div>
        <div className="dialog-card__body">
          <div className="reject-options">
            {reasons.map((reason) => (
              <label key={reason.code} className={`reject-option ${reasonCode === reason.code ? "is-selected" : ""}`}>
                <input
                  type="radio"
                  name="reject-reason"
                  value={reason.code}
                  checked={reasonCode === reason.code}
                  onChange={() => {
                    setReasonCode(reason.code);
                    setError("");
                  }}
                />
                <span>{reason.label}</span>
              </label>
            ))}
          </div>
          {isOther ? (
            <label className="field field--compact">
              <span>Что именно не так</span>
              <textarea
                className="reject-comment"
                value={comment}
                onChange={(event) => {
                  setComment(event.target.value);
                  setError("");
                }}
                placeholder="Например: специалист уже на проекте, вакансия не из нашей специализации, стек не совпал..."
              />
            </label>
          ) : null}
          {error ? <div className="form-error">{error}</div> : null}
          <div className="dialog-card__actions">
            <button className="btn btn--ghost" type="button" onClick={onClose}>
              Отмена
            </button>
            <button className="btn btn--primary" type="button" onClick={handleSubmit}>
              Сохранить отклонение
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}

function ActionDialog({ title, rows, onClose }) {
  return (
    <div className="dialog-backdrop" role="presentation" onClick={onClose}>
      <div className="dialog-card" role="dialog" aria-modal="true" aria-label={title} onClick={(event) => event.stopPropagation()}>
        <div className="dialog-card__head">
          <h3>{title}</h3>
          <button className="icon-button" type="button" onClick={onClose} title="Закрыть">
            ✕
          </button>
        </div>
        <div className="dialog-card__body">
          {rows.map((row) => {
            const normalizedRow = Array.isArray(row) ? { label: row[0], value: row[1] } : row;
            const label = normalizedRow?.label ?? EMPTY_INFO_TEXT;
            const value = normalizedRow?.value || EMPTY_INFO_TEXT;
            const href = normalizedRow?.href;

            return (
              <div key={label} className="dialog-card__row">
                <span>{label}</span>
                {href ? (
                  <strong>
                    <a href={href} target="_blank" rel="noreferrer">
                      {value}
                    </a>
                  </strong>
                ) : (
                  <strong>{value}</strong>
                )}
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function Panel({ title, subtitle, children }) {
  return (
    <section className="panel">
      <div className="panel__header">
        <div>
          <h2>{title}</h2>
          {subtitle ? <p>{subtitle}</p> : null}
        </div>
      </div>
      {children}
    </section>
  );
}

function Table({ columns, rows, emptyMessage = "Результатов нет." }) {
  return (
    <div className="table-wrap">
      <table className="table">
        <thead>
          <tr>
            {columns.map((column) => (
              <th key={column}>{column}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.length ? (
            rows.map((row, rowIndex) => (
              <tr key={rowIndex}>
                {row.map((cell, cellIndex) => (
                  <td key={cellIndex}>{cell}</td>
                ))}
              </tr>
            ))
          ) : (
            <tr>
              <td className="table__empty" colSpan={columns.length}>
                {emptyMessage}
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}

function TagList({ items, emptyText = EMPTY_INFO_TEXT }) {
  if (!items.length) return <span className="muted">{emptyText}</span>;
  return (
    <div className="tag-list">
      {items.map((item) => (
        <Badge key={item} tone="purple">{item}</Badge>
      ))}
    </div>
  );
}

function Badge({ tone = "gray", children }) {
  return <span className={`badge badge--${tone}`}>{children}</span>;
}

function CompareCard({
  title,
  name,
  subtitle,
  stack,
  grade,
  rate,
  location,
  identityHint,
  reference,
  sourceUrl,
  sourceLabel,
  missingSourceLabel,
  fallbackSourceUrl,
  fallbackSourceLabel
}) {
  const displayName = displayOrContext(name, title, "name");
  const displaySubtitle = subtitle ? displayOrContext(subtitle, title, "subtitle") : "";
  const displayGrade = displayOrContext(grade, title, "grade");
  const displayRate = displayOrContext(rate, title, "rate");
  const displayLocation = displayOrContext(location, title, "location");

  return (
    <div className="compare-card">
      <div className="compare-card__label">{title}</div>
      <div className="compare-card__name">{displayName}</div>
      {displaySubtitle ? <div className="cell-subtitle">{displaySubtitle}</div> : null}
      <TagList items={stack} emptyText={contextualEmptyText(title, "stack")} />
      <div className="compare-card__meta">
        <Badge tone={isMissingInfo(grade) ? "gray" : "blue"}>{displayGrade}</Badge>
        <span className={isMissingInfo(rate) ? "muted" : ""}>{displayRate}</span>
      </div>
      <div className="cell-subtitle">Локация: {displayLocation}</div>
      {identityHint && identityHint !== "—" && identityHint !== EMPTY_INFO_TEXT ? <div className="cell-subtitle">Ориентир в списке: {identityHint}</div> : null}
      {reference ? <div className="cell-subtitle">Таблица: {reference}</div> : null}
      {sourceUrl ? (
        <div className="compare-card__meta">
          <a href={sourceUrl} target="_blank" rel="noreferrer">
            {sourceLabel}
          </a>
        </div>
      ) : missingSourceLabel ? (
        <div className="compare-card__meta">
          <Badge tone="red">{missingSourceLabel}</Badge>
          {fallbackSourceUrl ? (
            <a href={fallbackSourceUrl} target="_blank" rel="noreferrer">
              {fallbackSourceLabel || "Открыть источник"}
            </a>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}

function MatchExplanation({ details }) {
  return (
    <div className="match-explanation">
      <div>
        <div className="match-explanation__eyebrow">Краткий бриф</div>
        <strong>Почему система считает пару релевантной</strong>
      </div>
      <div className="match-explanation__grid">
        {details.map((detail) => (
          <div key={detail.label} className="match-explanation__item">
            <span>{detail.label}</span>
            <p>{detail.value}</p>
          </div>
        ))}
      </div>
    </div>
  );
}

function Field({ label, value, hint, onChange }) {
  return (
    <label className="field">
      <span>{label}</span>
      <input value={value} onChange={(event) => onChange(event.target.value)} />
      <small>{hint}</small>
    </label>
  );
}

function InlineEmptyState({ text }) {
  return <div className="inline-empty-state">{text}</div>;
}

function Icon({ name }) {
  return (
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={iconPaths[name]} />
    </svg>
  );
}

export default App;
