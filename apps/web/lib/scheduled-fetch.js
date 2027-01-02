export const SCHEDULED_FETCH_VERSION = 1;
export const SCHEDULED_FETCH_CONFIG_PATH = "scheduled-fetch/config.json";
export const SCHEDULED_FETCH_STATUS_PATH = "scheduled-fetch/status.json";
export const DEFAULT_SCHEDULED_FETCH_TIME = "01:00";
export const DEFAULT_SCHEDULED_FETCH_TIMEZONE = "Asia/Tokyo";
export const MAX_SCHEDULED_FETCH_STORES = 80;

export function normalizeScheduledFetchStoreId(value) {
  return String(value ?? "").trim();
}

export function normalizeScheduledFetchStoreIds(values) {
  if (!Array.isArray(values)) {
    return [];
  }
  return [...new Set(values.map(normalizeScheduledFetchStoreId).filter(Boolean))].slice(
    0,
    MAX_SCHEDULED_FETCH_STORES,
  );
}

export function reorderScheduledFetchStoreIds(storeIds, fromIndex, toIndex) {
  const list = normalizeScheduledFetchStoreIds(storeIds);
  if (
    !Number.isInteger(fromIndex) ||
    !Number.isInteger(toIndex) ||
    fromIndex < 0 ||
    toIndex < 0 ||
    fromIndex >= list.length ||
    toIndex >= list.length ||
    fromIndex === toIndex
  ) {
    return list;
  }
  const next = [...list];
  const [moved] = next.splice(fromIndex, 1);
  next.splice(toIndex, 0, moved);
  return next;
}

export function moveScheduledFetchStoreId(storeIds, draggedStoreId, targetStoreId) {
  const list = normalizeScheduledFetchStoreIds(storeIds);
  const normalizedDraggedId = normalizeScheduledFetchStoreId(draggedStoreId);
  const normalizedTargetId = normalizeScheduledFetchStoreId(targetStoreId);
  if (!normalizedDraggedId || !normalizedTargetId || normalizedDraggedId === normalizedTargetId) {
    return list;
  }
  const fromIndex = list.indexOf(normalizedDraggedId);
  const toIndex = list.indexOf(normalizedTargetId);
  if (fromIndex < 0 || toIndex < 0) {
    return list;
  }
  return reorderScheduledFetchStoreIds(list, fromIndex, toIndex);
}

export function normalizeScheduledFetchTime(value) {
  const text = String(value ?? "").trim();
  if (/^(?:[01]\d|2[0-3]):[0-5]\d$/u.test(text)) {
    return text;
  }
  return DEFAULT_SCHEDULED_FETCH_TIME;
}

export function normalizeScheduledFetchTimestamp(value, fallback = "") {
  const text = String(value ?? "").trim();
  if (!text) {
    return fallback;
  }
  return Number.isFinite(Date.parse(text)) ? text : fallback;
}

export function isStoreEligibleForScheduledFetch(
  store,
  { minrepoAvailable = false } = {},
) {
  if (!store || typeof store !== "object") {
    return false;
  }
  if (store.isPendingRegistration) {
    return false;
  }
  if (!String(store.id ?? "").trim() || !String(store.storeName ?? "").trim()) {
    return false;
  }
  if (!String(store.latestDate ?? "").trim()) {
    return false;
  }
  if (!/^https?:\/\/(?:www\.)?min-repo\.com(?:\/|$)/iu.test(String(store.storeUrl ?? "").trim())) {
    return false;
  }
  return Boolean(minrepoAvailable);
}

export function normalizeScheduledFetchConfig(payload) {
  const source = payload && typeof payload === "object" ? payload : {};
  return {
    version: SCHEDULED_FETCH_VERSION,
    enabled: source.enabled !== false,
    scheduleTime: normalizeScheduledFetchTime(source.scheduleTime),
    timezone: String(source.timezone ?? "").trim() || DEFAULT_SCHEDULED_FETCH_TIMEZONE,
    storeIds: normalizeScheduledFetchStoreIds(source.storeIds),
    updatedAt: normalizeScheduledFetchTimestamp(source.updatedAt, ""),
  };
}

function normalizeStoreRunResult(entry) {
  if (!entry || typeof entry !== "object") {
    return null;
  }
  const storeId = normalizeScheduledFetchStoreId(entry.storeId);
  if (!storeId) {
    return null;
  }
  return {
    storeId,
    storeName: String(entry.storeName ?? "").trim(),
    status: String(entry.status ?? "").trim() || "unknown",
    previousLatestDate: String(entry.previousLatestDate ?? "").trim(),
    latestDate: String(entry.latestDate ?? "").trim(),
    daysAdded: Math.max(0, Number.parseInt(entry.daysAdded ?? 0, 10) || 0),
    recordsAdded: Math.max(0, Number.parseInt(entry.recordsAdded ?? 0, 10) || 0),
    addedDates: Array.isArray(entry.addedDates)
      ? entry.addedDates.map((item) => String(item ?? "").trim()).filter(Boolean)
      : [],
    message: String(entry.message ?? "").trim(),
  };
}

export function normalizeScheduledFetchStatus(payload) {
  if (!payload || typeof payload !== "object") {
    return null;
  }
  const startedAt = normalizeScheduledFetchTimestamp(payload.startedAt, "");
  const finishedAt = normalizeScheduledFetchTimestamp(payload.finishedAt, "");
  const status = String(payload.status ?? "").trim();
  if (!status && !startedAt && !finishedAt) {
    return null;
  }

  const storeResults = (Array.isArray(payload.storeResults) ? payload.storeResults : [])
    .map(normalizeStoreRunResult)
    .filter(Boolean);

  return {
    version: SCHEDULED_FETCH_VERSION,
    status: status || "unknown",
    startedAt,
    finishedAt,
    scheduleTime: normalizeScheduledFetchTime(payload.scheduleTime),
    totalStores: Math.max(0, Number.parseInt(payload.totalStores ?? storeResults.length, 10) || 0),
    updatedStores: Math.max(0, Number.parseInt(payload.updatedStores ?? 0, 10) || 0),
    upToDateStores: Math.max(0, Number.parseInt(payload.upToDateStores ?? 0, 10) || 0),
    skippedStores: Math.max(0, Number.parseInt(payload.skippedStores ?? 0, 10) || 0),
    failedStores: Math.max(0, Number.parseInt(payload.failedStores ?? 0, 10) || 0),
    totalDaysAdded: Math.max(0, Number.parseInt(payload.totalDaysAdded ?? 0, 10) || 0),
    totalRecordsAdded: Math.max(0, Number.parseInt(payload.totalRecordsAdded ?? 0, 10) || 0),
    message: String(payload.message ?? "").trim(),
    storeResults,
  };
}
