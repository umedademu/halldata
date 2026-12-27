export const CROSS_STORE_MACHINE_INDEX_VERSION = 1;
export const CROSS_STORE_MACHINE_INDEX_PATH = `cross-store-machine-index/v${CROSS_STORE_MACHINE_INDEX_VERSION}.json`;

function normalizeDateText(value) {
  const text = String(value ?? "").trim();
  return /^\d{4}-\d{2}-\d{2}$/u.test(text) ? text : null;
}

function readFiniteInt(value) {
  const numeric = Number(value);
  return Number.isFinite(numeric) ? Math.trunc(numeric) : 0;
}

export function buildStoreEntryIndexVersionStamp(storeEntry) {
  if (!storeEntry || typeof storeEntry !== "object") {
    return "";
  }
  const latestDate = normalizeDateText(storeEntry.latestDate ?? storeEntry.summary?.latestDate) ?? "";
  const recordCount = readFiniteInt(storeEntry.recordCount ?? storeEntry.summary?.recordCount);
  const machineCount = readFiniteInt(storeEntry.machineCount ?? storeEntry.summary?.machineCount);
  const closedDateCount = readFiniteInt(
    storeEntry.closedDateCount ?? storeEntry.summary?.closedDateCount,
  );
  return `${latestDate}|${recordCount}|${machineCount}|${closedDateCount}`;
}

export function buildCrossStoreMachineIndexRecord(staticStore, storeEntry = null) {
  const storeId = String(staticStore?.store?.id ?? storeEntry?.id ?? "").trim();
  const storeName = String(staticStore?.store?.storeName ?? storeEntry?.storeName ?? "").trim();
  if (!storeId || !storeName) {
    return null;
  }

  const versionStamp = buildStoreEntryIndexVersionStamp(storeEntry ?? staticStore);
  const latestDate =
    normalizeDateText(staticStore?.summary?.latestDate ?? storeEntry?.latestDate) ?? null;
  const machines = (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .map((machine) => {
      const name = String(machine?.machineName ?? "").trim();
      if (!name) {
        return null;
      }
      const earliestDate = normalizeDateText(machine?.earliestDate);
      const machineLatestDate = normalizeDateText(machine?.latestDate);
      const slotCount = Math.max(0, readFiniteInt(machine?.slotCount));
      return [name, earliestDate, machineLatestDate, slotCount];
    })
    .filter(Boolean);

  return {
    v: versionStamp,
    n: storeName,
    l: latestDate,
    m: machines,
  };
}

export function isCrossStoreMachineIndexRecordFresh(indexRecord, storeEntry) {
  if (!indexRecord || typeof indexRecord !== "object" || !Array.isArray(indexRecord.m)) {
    return false;
  }
  const expectedStamp = buildStoreEntryIndexVersionStamp(storeEntry);
  const expectedName = String(storeEntry?.storeName ?? "").trim();
  if (!expectedStamp || !expectedName) {
    return false;
  }
  return indexRecord.v === expectedStamp && indexRecord.n === expectedName;
}

function resolveMachineTuple(tuple, names = null, dates = null) {
  const rawName = tuple?.[0];
  const rawEarliest = tuple?.[1];
  const rawLatest = tuple?.[2];
  const machineName = String(
    typeof rawName === "number" && Array.isArray(names) ? names[rawName] ?? "" : rawName ?? "",
  ).trim();
  const earliestDate = normalizeDateText(
    typeof rawEarliest === "number" && Array.isArray(dates) ? dates[rawEarliest] : rawEarliest,
  );
  const latestDate = normalizeDateText(
    typeof rawLatest === "number" && Array.isArray(dates) ? dates[rawLatest] : rawLatest,
  );
  const slotCount = Math.max(0, readFiniteInt(tuple?.[3]));
  return [machineName, earliestDate, latestDate, slotCount];
}

export function buildLightweightStaticStoreFromIndexRecord(
  storeEntry,
  indexRecord,
  indexPayload = null,
) {
  if (!storeEntry || !indexRecord || !Array.isArray(indexRecord.m)) {
    return null;
  }
  const storeId = String(storeEntry.id ?? "").trim();
  const storeName = String(storeEntry.storeName ?? indexRecord.n ?? "").trim();
  if (!storeId || !storeName) {
    return null;
  }
  const names = Array.isArray(indexPayload?.names) ? indexPayload.names : null;
  const dates = Array.isArray(indexPayload?.dates) ? indexPayload.dates : null;

  return {
    version: 1,
    generatedAt: null,
    _fromCrossStoreMachineIndex: true,
    store: {
      id: storeId,
      legacyIds: Array.isArray(storeEntry.legacyIds) ? storeEntry.legacyIds : [],
      storeName,
      storeUrl: String(storeEntry.storeUrl ?? "").trim(),
      prefectureName: String(storeEntry.prefectureName ?? "").trim(),
      areaName: String(storeEntry.areaName ?? "").trim(),
      eventDayTails: Array.isArray(storeEntry.eventDayTails) ? storeEntry.eventDayTails : [],
      eventMonthDays: Array.isArray(storeEntry.eventMonthDays) ? storeEntry.eventMonthDays : [],
      eventZoro: Boolean(storeEntry.eventZoro),
      eventWeekdays: Array.isArray(storeEntry.eventWeekdays) ? storeEntry.eventWeekdays : [],
      eventSourceText: String(storeEntry.eventSourceText ?? "").trim(),
    },
    summary: {
      machineCount: readFiniteInt(storeEntry.machineCount),
      latestDate: normalizeDateText(storeEntry.latestDate ?? indexRecord.l),
      recordCount: readFiniteInt(storeEntry.recordCount),
      closedDateCount: readFiniteInt(storeEntry.closedDateCount),
    },
    storeDayStatuses: [],
    machines: indexRecord.m
      .map((tuple) => {
        const [machineName, earliestDate, latestDate, slotCount] = resolveMachineTuple(
          tuple,
          names,
          dates,
        );
        return {
          machineName,
          earliestDate,
          latestDate,
          slotCount,
          dataFile: "",
        };
      })
      .filter((machine) => machine.machineName),
  };
}

export function mergeCrossStoreMachineIndexPayload(existingPayload, updatedRecordsByStoreId) {
  const existingValid =
    existingPayload &&
    existingPayload.version === CROSS_STORE_MACHINE_INDEX_VERSION &&
    existingPayload.stores &&
    typeof existingPayload.stores === "object";
  const existingStores = existingValid ? existingPayload.stores : {};
  const existingNames = existingValid && Array.isArray(existingPayload.names) ? existingPayload.names : null;
  const existingDates = existingValid && Array.isArray(existingPayload.dates) ? existingPayload.dates : null;

  const decodedStores = {};
  for (const [storeId, record] of Object.entries(existingStores)) {
    if (!storeId || !record || !Array.isArray(record.m)) {
      continue;
    }
    decodedStores[storeId] = {
      v: String(record.v ?? ""),
      n: String(record.n ?? ""),
      l: normalizeDateText(record.l),
      m: record.m.map((tuple) => resolveMachineTuple(tuple, existingNames, existingDates)),
    };
  }
  for (const [storeId, record] of Object.entries(updatedRecordsByStoreId ?? {})) {
    if (!storeId || !record || !Array.isArray(record.m)) {
      continue;
    }
    decodedStores[storeId] = {
      v: String(record.v ?? ""),
      n: String(record.n ?? ""),
      l: normalizeDateText(record.l),
      m: record.m.map((tuple) => resolveMachineTuple(tuple, null, null)),
    };
  }

  const names = [];
  const nameIndexByValue = new Map();
  const dates = [];
  const dateIndexByValue = new Map();
  const internName = (value) => {
    const text = String(value ?? "").trim();
    let idx = nameIndexByValue.get(text);
    if (idx === undefined) {
      idx = names.length;
      names.push(text);
      nameIndexByValue.set(text, idx);
    }
    return idx;
  };
  const internDate = (value) => {
    const text = normalizeDateText(value);
    if (!text) {
      return null;
    }
    let idx = dateIndexByValue.get(text);
    if (idx === undefined) {
      idx = dates.length;
      dates.push(text);
      dateIndexByValue.set(text, idx);
    }
    return idx;
  };

  const encodedStores = {};
  for (const [storeId, record] of Object.entries(decodedStores)) {
    encodedStores[storeId] = {
      v: record.v,
      n: record.n,
      l: record.l,
      m: record.m
        .filter((tuple) => tuple[0])
        .map(([machineName, earliestDate, latestDate, slotCount]) => [
          internName(machineName),
          internDate(earliestDate),
          internDate(latestDate),
          slotCount,
        ]),
    };
  }

  return {
    version: CROSS_STORE_MACHINE_INDEX_VERSION,
    generatedAt: new Date().toISOString(),
    names,
    dates,
    stores: encodedStores,
  };
}
