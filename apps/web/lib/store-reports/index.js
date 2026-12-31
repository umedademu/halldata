import { WONDERLAND_HYAKUNEBASHI_REPORT } from "./wonderland-hyakunebashi.js";

function normalizeStoreText(value) {
  return String(value ?? "").trim().replace(/\s+/g, "").toLocaleLowerCase("ja");
}

const STORE_INVESTIGATION_REPORTS = [WONDERLAND_HYAKUNEBASHI_REPORT];

const REPORT_BY_STORE_ID = new Map(
  STORE_INVESTIGATION_REPORTS.map((report) => [String(report.storeId ?? "").trim(), report]),
);

const REPORT_BY_STORE_NAME = new Map(
  STORE_INVESTIGATION_REPORTS.map((report) => [normalizeStoreText(report.storeName), report]),
);

export function getStoreInvestigationReport(storeOrIdentity) {
  if (!storeOrIdentity) {
    return null;
  }

  if (typeof storeOrIdentity === "string") {
    const trimmed = storeOrIdentity.trim();
    if (!trimmed) {
      return null;
    }
    return REPORT_BY_STORE_ID.get(trimmed) ?? REPORT_BY_STORE_NAME.get(normalizeStoreText(trimmed)) ?? null;
  }

  const storeId = String(storeOrIdentity.id ?? storeOrIdentity.storeId ?? "").trim();
  if (storeId && REPORT_BY_STORE_ID.has(storeId)) {
    return REPORT_BY_STORE_ID.get(storeId);
  }

  const normalizedName = normalizeStoreText(storeOrIdentity.storeName ?? storeOrIdentity.name ?? "");
  if (normalizedName && REPORT_BY_STORE_NAME.has(normalizedName)) {
    return REPORT_BY_STORE_NAME.get(normalizedName);
  }

  return null;
}

export function hasStoreInvestigationReport(storeOrIdentity) {
  return Boolean(getStoreInvestigationReport(storeOrIdentity));
}

export function listStoreInvestigationReports() {
  return [...STORE_INVESTIGATION_REPORTS];
}

export function isJugglerReportLabel(label) {
  return /ジャグラー/.test(String(label ?? ""));
}

export function extractPrimaryRbMetric(detailText) {
  const source = String(detailText ?? "");
  const match = source.match(/(?:・)?(RB\s*1\/\d+(?:\.\d+)?)/);
  if (!match) {
    return {
      rbText: "",
      remainingDetail: source,
    };
  }

  const rbText = match[1].replace(/\s+/g, " ").trim();
  const matchIndex = match.index ?? 0;
  const before = source.slice(0, matchIndex);
  const after = source.slice(matchIndex + match[0].length);
  const joined = `${before}${after}`
    .replace(/^[・\s]+/, "")
    .replace(/[・\s]+$/, "")
    .replace(/・{2,}/g, "・")
    .replace(/・（/g, "（");

  return {
    rbText,
    remainingDetail: joined,
  };
}

export function parseRbDenominator(rbText) {
  const match = String(rbText ?? "").match(/1\/(\d+(?:\.\d+)?)/);
  return match ? Number(match[1]) : Number.NaN;
}

export function classifyJugglerRbTone(rbText) {
  const denominator = parseRbDenominator(rbText);
  if (!Number.isFinite(denominator)) {
    return "neutral";
  }
  if (denominator <= 300) {
    return "strong";
  }
  if (denominator <= 330) {
    return "positive";
  }
  if (denominator >= 370) {
    return "negative";
  }
  return "neutral";
}

