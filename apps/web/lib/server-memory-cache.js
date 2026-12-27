export function createTtlLruCache({
  maxEntries = 200,
  ttlMs = 5 * 60 * 1000,
  maxWeight = 0,
  getWeight = null,
} = {}) {
  const entries = new Map();
  let totalWeight = 0;

  function removeKey(key) {
    const existing = entries.get(key);
    if (!existing) {
      return;
    }
    totalWeight = Math.max(0, totalWeight - existing.weight);
    entries.delete(key);
  }

  function evictExpired(now) {
    for (const [key, entry] of entries.entries()) {
      if (entry.expiresAt <= now) {
        totalWeight = Math.max(0, totalWeight - entry.weight);
        entries.delete(key);
      }
    }
  }

  function evictIfNeeded(incomingWeight) {
    while (
      entries.size > 0 &&
      (entries.size >= maxEntries ||
        (maxWeight > 0 && totalWeight + incomingWeight > maxWeight))
    ) {
      const oldestKey = entries.keys().next().value;
      removeKey(oldestKey);
    }
  }

  return {
    get(key, now = Date.now()) {
      const entry = entries.get(key);
      if (!entry) {
        return undefined;
      }
      if (entry.expiresAt <= now) {
        removeKey(key);
        return undefined;
      }
      // Refresh LRU position.
      entries.delete(key);
      entries.set(key, entry);
      return entry.value;
    },
    set(key, value, now = Date.now()) {
      const weight =
        typeof getWeight === "function" ? Math.max(1, Number(getWeight(value)) || 1) : 1;
      if (maxWeight > 0 && weight > maxWeight) {
        return false;
      }
      removeKey(key);
      evictExpired(now);
      evictIfNeeded(weight);
      entries.set(key, {
        value,
        weight,
        expiresAt: now + ttlMs,
      });
      totalWeight += weight;
      return true;
    },
    delete(key) {
      removeKey(key);
    },
    clear() {
      entries.clear();
      totalWeight = 0;
    },
    stats() {
      return {
        size: entries.size,
        totalWeight,
      };
    },
  };
}

export function getSharedMemoryCache(registryKey, options) {
  const globalKey = `__halldataMemoryCache:${registryKey}`;
  if (!globalThis[globalKey]) {
    globalThis[globalKey] = createTtlLruCache(options);
  }
  return globalThis[globalKey];
}

export function buildStaticStoreEntryCacheKey(storeEntry) {
  if (!storeEntry || !storeEntry.dataFile) {
    return "";
  }
  const dataFile = String(storeEntry.dataFile ?? "").trim();
  const id = String(storeEntry.id ?? "").trim();
  const storeName = String(storeEntry.storeName ?? "").trim();
  const latestDate = String(storeEntry.latestDate ?? "").trim();
  const recordCount = Number(storeEntry.recordCount ?? 0) || 0;
  const machineCount = Number(storeEntry.machineCount ?? 0) || 0;
  const closedDateCount = Number(storeEntry.closedDateCount ?? 0) || 0;
  const eventKey = JSON.stringify([
    Array.isArray(storeEntry.eventDayTails) ? storeEntry.eventDayTails : [],
    Array.isArray(storeEntry.eventMonthDays) ? storeEntry.eventMonthDays : [],
    Boolean(storeEntry.eventZoro),
    Array.isArray(storeEntry.eventWeekdays) ? storeEntry.eventWeekdays : [],
  ]);
  return `${dataFile}|${id}|${storeName}|${latestDate}|${recordCount}|${machineCount}|${closedDateCount}|${eventKey}`;
}

export function buildPrecomputedSnapshotCacheKey(relativePath, dataVersion, historyReset) {
  const pathText = String(relativePath ?? "").trim();
  if (!pathText) {
    return "";
  }
  return [
    pathText,
    String(dataVersion?.latestDate ?? ""),
    String(dataVersion?.recordCount ?? 0),
    String(dataVersion?.machineCount ?? 0),
    String(dataVersion?.closedDateCount ?? 0),
    JSON.stringify(historyReset ?? null),
  ].join("|");
}
