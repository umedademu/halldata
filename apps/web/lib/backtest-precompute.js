import { withEffectiveBonusCounts } from "./bonus-counts.js";
import {
  packSnapshotsForClientBacktest,
  unpackSnapshotsForClientBacktest,
} from "./hunt-backtest-client.js";
import { isHuntJugglerMachine } from "./hunt-machine-display.js";
import {
  findHuntScoreStoreConfig,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  getHuntScoreLogicDetails,
} from "./hunt-score.js";
import {
  canonicalMachineName,
  listEquivalentMachineNames,
  normalizeDifferenceMode,
  withCanonicalMachineName,
} from "./machine-difference.js";
import { normalizeSettingEstimateMode } from "./setting-estimates.js";

export const HUNT_SCORE_CACHE_VERSION = 17;
export const PRECOMPUTED_BACKTEST_SNAPSHOT_VERSION = 1;
export const DEFAULT_PRECOMPUTED_BACKTEST_DAYS = 90;
export const PRECOMPUTED_BACKTEST_MAX_ROWS = 250000;
export const MACHINE_EVALUATION_PRECOMPUTE_VERSION = 1;

const MINREPO_PLACEHOLDER_DIFFERENCE_ABS_MAX = 1;
const MINREPO_PLACEHOLDER_DIFFERENCE_MIN_RECORDS = 4;
const MINREPO_PLACEHOLDER_DIFFERENCE_MIN_DAILY_RECORDS = 2;
const SCORE_EPSILON = 0.000000001;

function readFiniteNumber(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function normalizeDateText(value) {
  const text = String(value ?? "").trim();
  return /^\d{4}-\d{2}-\d{2}$/u.test(text) ? text : null;
}

function sanitizePathSegment(value) {
  return String(value ?? "")
    .trim()
    .replace(/[^a-zA-Z0-9._-]+/gu, "_")
    .replace(/^_+|_+$/gu, "");
}

export function buildPrecomputedBacktestSnapshotPath(
  storeId,
  logicKey,
  scoreDifferenceMode = "bonus",
  settingEstimateMode = "bonus",
) {
  const safeStoreId = sanitizePathSegment(storeId);
  const safeLogicKey = sanitizePathSegment(logicKey);
  const safeDiffMode = sanitizePathSegment(normalizeDifferenceMode(scoreDifferenceMode));
  const safeSettingMode = sanitizePathSegment(normalizeSettingEstimateMode(settingEstimateMode));
  if (!safeStoreId || !safeLogicKey) {
    return "";
  }
  return `stores/${safeStoreId}/backtest-snapshots/v${PRECOMPUTED_BACKTEST_SNAPSHOT_VERSION}/${safeLogicKey}__${safeDiffMode}__${safeSettingMode}.json`;
}

function readClosedDateCount(staticStore) {
  const summaryCount = readFiniteNumber(staticStore?.summary?.closedDateCount);
  if (summaryCount !== null) {
    return summaryCount;
  }
  if (!Array.isArray(staticStore?.storeDayStatuses)) {
    return 0;
  }
  return staticStore.storeDayStatuses.filter(
    (entry) => String(entry?.status ?? "").trim().toLowerCase() === "closed",
  ).length;
}

export function buildPrecomputedBacktestDataVersion(staticStore) {
  return {
    latestDate: normalizeDateText(staticStore?.summary?.latestDate),
    recordCount: readFiniteNumber(staticStore?.summary?.recordCount) ?? 0,
    machineCount: readFiniteNumber(staticStore?.summary?.machineCount) ?? 0,
    closedDateCount: readClosedDateCount(staticStore),
  };
}

export function buildPrecomputedBacktestHistoryResetSignature(storeName) {
  const storeConfig = findHuntScoreStoreConfig(storeName);
  const resetHistoryGapDays = Number(storeConfig?.resetHistoryGapDays);
  return {
    resetHistoryGapDays:
      Number.isFinite(resetHistoryGapDays) && resetHistoryGapDays > 0
        ? resetHistoryGapDays
        : null,
    resetHistoryDates: (Array.isArray(storeConfig?.resetHistoryDates)
      ? storeConfig.resetHistoryDates
      : []
    )
      .map((dateText) => String(dateText ?? "").trim())
      .filter(Boolean)
      .sort(),
    slotHistoryStartDates: (Array.isArray(storeConfig?.slotHistoryStartDates)
      ? storeConfig.slotHistoryStartDates
      : []
    )
      .map((rule) => ({
        machineName: String(rule?.machineName ?? "").trim(),
        slotNumbers: (Array.isArray(rule?.slotNumbers) ? rule.slotNumbers : [])
          .map((slotNumber) => String(slotNumber ?? "").trim())
          .filter(Boolean)
          .sort((left, right) => left.localeCompare(right, "ja", { numeric: true })),
        slotNumberMin: Number.isFinite(Number(rule?.slotNumberMin))
          ? Number(rule.slotNumberMin)
          : null,
        slotNumberMax: Number.isFinite(Number(rule?.slotNumberMax))
          ? Number(rule.slotNumberMax)
          : null,
        startDate: String(rule?.startDate ?? "").trim(),
      }))
      .filter((rule) => rule.startDate && (rule.slotNumbers.length > 0 || rule.slotNumberMin !== null))
      .sort((left, right) =>
        [
          left.machineName.localeCompare(right.machineName, "ja"),
          left.startDate.localeCompare(right.startDate, "ja"),
          (left.slotNumbers[0] ?? "").localeCompare(right.slotNumbers[0] ?? "", "ja", {
            numeric: true,
          }),
          (left.slotNumberMin ?? -1) - (right.slotNumberMin ?? -1),
          (left.slotNumberMax ?? -1) - (right.slotNumberMax ?? -1),
        ].find((comparison) => comparison !== 0) ?? 0,
      ),
  };
}

export function buildMachineEvaluationSettingsSignature(settingRows = []) {
  const configuredEntries = (Array.isArray(settingRows) ? settingRows : [])
    .filter((setting) => Boolean(setting?.logicKey && setting?.conditionKey))
    .map((setting) => [
      String(setting.machineKey ?? "").trim(),
      String(setting.logicKey ?? "").trim(),
      String(setting.conditionKey ?? "").trim(),
    ])
    .sort((left, right) => left[0].localeCompare(right[0], "ja"));

  if (configuredEntries.length === 0) {
    return "";
  }

  return JSON.stringify({
    v: MACHINE_EVALUATION_PRECOMPUTE_VERSION,
    entries: configuredEntries,
  });
}

export function resolveFixedStoreHuntScoreLogic(storeName = "") {
  const storeDefaultKey = getDefaultHuntScoreLogicKey(storeName);
  return getHuntScoreLogicDetail(storeDefaultKey, storeName);
}

export function listDefaultPrecomputeLogicKeysForStore(storeName = "") {
  const storeDefaultKey = getDefaultHuntScoreLogicKey(storeName);
  return storeDefaultKey ? [storeDefaultKey] : [];
}

function isSite7Record(record) {
  return String(record?.data_source ?? "").trim().toLowerCase() === "site7";
}

function hasSite7DifferenceSource(record) {
  return (
    String(record?.site7_difference_source ?? record?.site7DifferenceSource ?? "")
      .trim()
      .toLowerCase() === "graph"
  );
}

function isMinrepoDifferenceRecord(record) {
  return !isSite7Record(record) && !hasSite7DifferenceSource(record);
}

function detailRecordHasMeaningfulNonDifferenceResult(record) {
  const effectiveRecord = withEffectiveBonusCounts(record);
  return ["bonus_difference_value", "games_count", "bb_count", "rb_count"].some((key) =>
    Number.isFinite(readFiniteNumber(effectiveRecord?.[key])),
  );
}

function isPlaceholderDifferenceValue(value) {
  return (
    Number.isFinite(value) &&
    Number.isInteger(value) &&
    Math.abs(value) <= MINREPO_PLACEHOLDER_DIFFERENCE_ABS_MAX
  );
}

function detailRecordHasActivePlay(row) {
  const effectiveRecord = withEffectiveBonusCounts(row);
  return (
    (readFiniteNumber(effectiveRecord?.games_count) ?? 0) > 0 ||
    (readFiniteNumber(effectiveRecord?.bb_count) ?? 0) > 0 ||
    (readFiniteNumber(effectiveRecord?.rb_count) ?? 0) > 0
  );
}

function applyMinrepoPlaceholderJugglerFallback(rows) {
  const statsByMachineName = new Map();
  const statsByMachineDate = new Map();
  for (const row of Array.isArray(rows) ? rows : []) {
    const machineName = canonicalMachineName(row?.machine_name);
    if (!machineName || !isHuntJugglerMachine(machineName) || !isMinrepoDifferenceRecord(row)) {
      continue;
    }
    const differenceValue = readFiniteNumber(row?.difference_value);
    if (!Number.isFinite(differenceValue)) {
      continue;
    }
    const isPlaceholder = isPlaceholderDifferenceValue(differenceValue);
    const hasMeaningful = detailRecordHasMeaningfulNonDifferenceResult(row);
    const hasActivePlay = detailRecordHasActivePlay(row);

    const stats = statsByMachineName.get(machineName) ?? {
      finiteCount: 0,
      placeholderCount: 0,
      meaningfulCount: 0,
    };
    stats.finiteCount += 1;
    if (isPlaceholder) {
      stats.placeholderCount += 1;
    }
    if (hasMeaningful) {
      stats.meaningfulCount += 1;
    }
    statsByMachineName.set(machineName, stats);

    const targetDate = String(row?.target_date ?? "").trim();
    if (targetDate) {
      const dayKey = `${machineName}\u0000${targetDate}`;
      const dayStats = statsByMachineDate.get(dayKey) ?? {
        finiteCount: 0,
        placeholderCount: 0,
        meaningfulCount: 0,
        activePlayCount: 0,
      };
      dayStats.finiteCount += 1;
      if (isPlaceholder) {
        dayStats.placeholderCount += 1;
      }
      if (hasMeaningful) {
        dayStats.meaningfulCount += 1;
      }
      if (hasActivePlay) {
        dayStats.activePlayCount += 1;
      }
      statsByMachineDate.set(dayKey, dayStats);
    }
  }

  const placeholderMachines = new Set();
  for (const [machineName, stats] of statsByMachineName.entries()) {
    if (
      stats.finiteCount >= MINREPO_PLACEHOLDER_DIFFERENCE_MIN_RECORDS &&
      stats.finiteCount === stats.placeholderCount &&
      stats.meaningfulCount > 0
    ) {
      placeholderMachines.add(machineName);
    }
  }

  const placeholderMachineDates = new Set();
  for (const [dayKey, stats] of statsByMachineDate.entries()) {
    if (
      stats.finiteCount >= MINREPO_PLACEHOLDER_DIFFERENCE_MIN_DAILY_RECORDS &&
      stats.finiteCount === stats.placeholderCount &&
      stats.meaningfulCount > 0 &&
      stats.activePlayCount > 0
    ) {
      placeholderMachineDates.add(dayKey);
    }
  }

  if (placeholderMachines.size === 0 && placeholderMachineDates.size === 0) {
    return rows;
  }

  return rows.map((row) => {
    const machineName = canonicalMachineName(row?.machine_name);
    if (!machineName || !isMinrepoDifferenceRecord(row)) {
      return row;
    }
    const targetDate = String(row?.target_date ?? "").trim();
    const isTarget =
      placeholderMachines.has(machineName) ||
      (targetDate && placeholderMachineDates.has(`${machineName}\u0000${targetDate}`));
    if (!isTarget) {
      return row;
    }
    const rawDifferenceValue = readFiniteNumber(row?.raw_difference_value ?? row?.difference_value);
    return {
      ...row,
      raw_difference_value: Number.isFinite(rawDifferenceValue) ? rawDifferenceValue : null,
      difference_value: null,
      estimated_grape_count: null,
      estimated_grape_denominator: null,
      estimated_grape_probability: null,
      estimated_grape_status: null,
      estimated_grape_source: null,
      estimated_grape_version: null,
      setting_estimate_grape_average: null,
      setting_estimate_grape_status: null,
      setting_estimate_grape_source: null,
      setting_estimate_grape_version: null,
    };
  });
}

export function normalizeRawRecordsForPrecompute(records, storeId = null) {
  const normalizedRows = (Array.isArray(records) ? records : [])
    .map((record) =>
      withEffectiveBonusCounts({
        store_id: record?.store_id ?? storeId ?? null,
        machine_name: String(record?.machine_name ?? "").trim(),
        target_date: String(record?.target_date ?? "").trim(),
        slot_number: String(record?.slot_number ?? "").trim(),
        raw_difference_value: readFiniteNumber(record?.raw_difference_value),
        difference_value: readFiniteNumber(record?.difference_value),
        bonus_difference_value: readFiniteNumber(record?.bonus_difference_value),
        games_count: readFiniteNumber(record?.games_count),
        payout_rate: readFiniteNumber(record?.payout_rate),
        bb_count: readFiniteNumber(record?.bb_count),
        rb_count: readFiniteNumber(record?.rb_count),
        setting_estimate_average: readFiniteNumber(record?.setting_estimate_average),
        setting_estimate_status: String(record?.setting_estimate_status ?? "").trim() || null,
        setting_estimate_source: String(record?.setting_estimate_source ?? "").trim() || null,
        setting_estimate_version: readFiniteNumber(record?.setting_estimate_version),
        setting_estimate_grape_average: readFiniteNumber(record?.setting_estimate_grape_average),
        setting_estimate_grape_status:
          String(record?.setting_estimate_grape_status ?? "").trim() || null,
        setting_estimate_grape_source:
          String(record?.setting_estimate_grape_source ?? "").trim() || null,
        setting_estimate_grape_version: readFiniteNumber(record?.setting_estimate_grape_version),
        estimated_difference_value: readFiniteNumber(record?.estimated_difference_value),
        estimated_difference_status:
          String(record?.estimated_difference_status ?? "").trim() || null,
        estimated_difference_source:
          String(record?.estimated_difference_source ?? "").trim() || null,
        estimated_difference_version: readFiniteNumber(record?.estimated_difference_version),
        estimated_grape_count: readFiniteNumber(record?.estimated_grape_count),
        estimated_grape_denominator: readFiniteNumber(record?.estimated_grape_denominator),
        estimated_grape_probability: readFiniteNumber(record?.estimated_grape_probability),
        estimated_grape_status: String(record?.estimated_grape_status ?? "").trim() || null,
        estimated_grape_source: String(record?.estimated_grape_source ?? "").trim() || null,
        estimated_grape_version: readFiniteNumber(record?.estimated_grape_version),
        combined_ratio_text: record?.combined_ratio_text ?? null,
        bb_ratio_text: record?.bb_ratio_text ?? null,
        rb_ratio_text: record?.rb_ratio_text ?? null,
        at_count: record?.at_count ?? null,
        at_display_slot: record?.at_display_slot ?? null,
        at_source: record?.at_source ?? null,
        at_fetched_at: record?.at_fetched_at ?? null,
        data_source: String(record?.data_source ?? "").trim() || null,
        site7_difference_source:
          String(record?.site7_difference_source ?? record?.site7DifferenceSource ?? "").trim() ||
          null,
        site7_fetched_at:
          String(record?.site7_fetched_at ?? record?.site7FetchedAt ?? "").trim() || null,
      }),
    )
    .filter((record) => record.machine_name && record.target_date && record.slot_number)
    .map(withCanonicalMachineName);

  const fallbackNormalized = applyMinrepoPlaceholderJugglerFallback(normalizedRows);
  const rowsByKey = new Map();
  for (const row of fallbackNormalized) {
    const key = [
      canonicalMachineName(row.machine_name),
      row.target_date,
      row.slot_number,
    ].join("\u0000");
    rowsByKey.set(key, row);
  }
  return [...rowsByKey.values()];
}

export function buildPrecomputedBacktestPayload({
  staticStore,
  snapshots,
  logicKey,
  scoreDifferenceMode = "bonus",
  settingEstimateMode = "bonus",
  coverageStartDate = null,
  coverageEndDate = null,
  coversFullHistory = false,
  coversAllTargetMachines = true,
  includesDefaultMachineEvaluation = false,
  machineEvaluationSignature = "",
  availableMachineNames = [],
}) {
  const storeId = String(staticStore?.store?.id ?? "").trim();
  const storeName = String(
    staticStore?.store?.storeName ?? staticStore?.store?.store_name ?? "",
  ).trim();
  const normalizedLogicKey = String(logicKey ?? "").trim();
  const normalizedDiffMode = normalizeDifferenceMode(scoreDifferenceMode);
  const normalizedSetMode = normalizeSettingEstimateMode(settingEstimateMode);
  const packedSnapshots = packSnapshotsForClientBacktest(snapshots, {
    maxRows: PRECOMPUTED_BACKTEST_MAX_ROWS,
  });
  if (!storeId || !storeName || !normalizedLogicKey || !packedSnapshots) {
    return null;
  }

  const sortedDates = (Array.isArray(snapshots) ? snapshots : [])
    .map((snapshot) => normalizeDateText(snapshot?.baseDate))
    .filter(Boolean)
    .sort();
  const resolvedCoverageStartDate =
    normalizeDateText(coverageStartDate) ?? sortedDates[0] ?? null;
  const resolvedCoverageEndDate =
    normalizeDateText(coverageEndDate) ?? sortedDates.at(-1) ?? null;

  return {
    version: PRECOMPUTED_BACKTEST_SNAPSHOT_VERSION,
    cacheVersion: HUNT_SCORE_CACHE_VERSION,
    generatedAt: new Date().toISOString(),
    storeId,
    storeName,
    logicKey: normalizedLogicKey,
    scoreDifferenceMode: normalizedDiffMode,
    settingEstimateMode: normalizedSetMode,
    dataVersion: buildPrecomputedBacktestDataVersion(staticStore),
    historyReset: buildPrecomputedBacktestHistoryResetSignature(storeName),
    coverageStartDate: resolvedCoverageStartDate,
    coverageEndDate: resolvedCoverageEndDate,
    coversFullHistory: Boolean(coversFullHistory),
    coversAllTargetMachines: Boolean(coversAllTargetMachines),
    includesDefaultMachineEvaluation: Boolean(includesDefaultMachineEvaluation),
    machineEvaluationSignature: String(machineEvaluationSignature ?? ""),
    availableMachineNames: [
      ...new Set(
        (Array.isArray(availableMachineNames) ? availableMachineNames : [])
          .map((name) => String(name ?? "").trim())
          .filter(Boolean),
      ),
    ],
    packedSnapshots,
  };
}

export function isPrecomputedBacktestPayloadValid(
  payload,
  {
    staticStore,
    logicKey,
    scoreDifferenceMode = "bonus",
    settingEstimateMode = "bonus",
    targetDateRange = null,
    requireAllTargetMachines = true,
    requireDefaultMachineEvaluation = false,
    expectedMachineEvaluationSignature = "",
  } = {},
) {
  if (!payload || typeof payload !== "object" || !payload.packedSnapshots) {
    return false;
  }

  const storeId = String(staticStore?.store?.id ?? "").trim();
  const storeName = String(
    staticStore?.store?.storeName ?? staticStore?.store?.store_name ?? "",
  ).trim();
  if (!storeId || !storeName) {
    return false;
  }

  if (
    payload.version !== PRECOMPUTED_BACKTEST_SNAPSHOT_VERSION ||
    payload.cacheVersion !== HUNT_SCORE_CACHE_VERSION ||
    payload.storeId !== storeId ||
    payload.logicKey !== String(logicKey ?? "").trim() ||
    payload.scoreDifferenceMode !== normalizeDifferenceMode(scoreDifferenceMode) ||
    payload.settingEstimateMode !== normalizeSettingEstimateMode(settingEstimateMode)
  ) {
    return false;
  }

  const expectedDataVersion = buildPrecomputedBacktestDataVersion(staticStore);
  const actualDataVersion = payload.dataVersion ?? {};
  if (
    actualDataVersion.latestDate !== expectedDataVersion.latestDate ||
    actualDataVersion.recordCount !== expectedDataVersion.recordCount ||
    actualDataVersion.machineCount !== expectedDataVersion.machineCount ||
    actualDataVersion.closedDateCount !== expectedDataVersion.closedDateCount
  ) {
    return false;
  }

  const expectedHistoryReset = buildPrecomputedBacktestHistoryResetSignature(storeName);
  if (JSON.stringify(payload.historyReset ?? null) !== JSON.stringify(expectedHistoryReset)) {
    return false;
  }

  if (requireAllTargetMachines && payload.coversAllTargetMachines !== true) {
    return false;
  }

  if (requireDefaultMachineEvaluation) {
    if (
      payload.includesDefaultMachineEvaluation !== true ||
      String(payload.machineEvaluationSignature ?? "") !==
        String(expectedMachineEvaluationSignature ?? "")
    ) {
      return false;
    }
  }

  const requestedStartDate = normalizeDateText(targetDateRange?.startDate);
  const requestedEndDate = normalizeDateText(targetDateRange?.endDate);
  const coverageStartDate = normalizeDateText(payload.coverageStartDate);
  const coverageEndDate = normalizeDateText(payload.coverageEndDate);

  if (requestedStartDate && payload.coversFullHistory !== true) {
    if (!coverageStartDate || coverageStartDate > requestedStartDate) {
      return false;
    }
  }
  if (requestedEndDate) {
    if (!coverageEndDate || coverageEndDate < requestedEndDate) {
      return false;
    }
  }

  return true;
}

function compareCombinedRows(left, right) {
  const scoreDiff = (Number(right?.huntScore) || 0) - (Number(left?.huntScore) || 0);
  if (Math.abs(scoreDiff) > SCORE_EPSILON) {
    return scoreDiff;
  }
  return (
    String(left?.machineName ?? "").localeCompare(String(right?.machineName ?? ""), "ja") ||
    String(left?.slotNumber ?? "").localeCompare(String(right?.slotNumber ?? ""), "ja", {
      numeric: true,
    })
  );
}

export function combinePrecomputedLogicSnapshots(snapshotGroups, logicKeys = [], storeName = "") {
  const safeGroups = Array.isArray(snapshotGroups) ? snapshotGroups : [];
  if (safeGroups.length === 0) {
    return [];
  }
  if (safeGroups.length === 1) {
    return Array.isArray(safeGroups[0]) ? safeGroups[0] : [];
  }

  const logicDetails = getHuntScoreLogicDetails(logicKeys, storeName);
  const snapshotMaps = safeGroups.map(
    (snapshots) =>
      new Map(
        (Array.isArray(snapshots) ? snapshots : [])
          .map((snapshot) => [String(snapshot?.baseDate ?? "").trim(), snapshot])
          .filter(([baseDate]) => Boolean(baseDate)),
      ),
  );
  const baseSnapshots = Array.isArray(safeGroups[0]) ? safeGroups[0] : [];

  return baseSnapshots
    .map((baseSnapshot) => {
      const baseDate = String(baseSnapshot?.baseDate ?? "").trim();
      const matchingSnapshots = snapshotMaps.map((snapshotMap) => snapshotMap.get(baseDate) ?? null);
      if (!baseDate || matchingSnapshots.some((snapshot) => !snapshot)) {
        return null;
      }

      const rowMaps = matchingSnapshots.map(
        (snapshot) =>
          new Map(
            (Array.isArray(snapshot?.rows) ? snapshot.rows : [])
              .map((row) => [String(row?.rowKey ?? "").trim(), row])
              .filter(([rowKey]) => Boolean(rowKey)),
          ),
      );
      const rows = (Array.isArray(baseSnapshot.rows) ? baseSnapshot.rows : [])
        .map((baseRow) => {
          const rowKey = String(baseRow?.rowKey ?? "").trim();
          if (!rowKey) {
            return null;
          }
          let combinedScore = 0;
          for (const rowMap of rowMaps) {
            const partRow = rowMap.get(rowKey);
            const partScore = Number(partRow?.huntScore);
            if (!Number.isFinite(partScore)) {
              return null;
            }
            combinedScore += partScore;
          }
          return {
            ...baseRow,
            huntScore: combinedScore,
          };
        })
        .filter(Boolean)
        .sort(compareCombinedRows)
        .map((row, index) => ({
          ...row,
          rank: index + 1,
        }));

      if (rows.length === 0) {
        return null;
      }

      return {
        baseDate,
        nextBusinessDate: baseSnapshot.nextBusinessDate ?? null,
        huntScoreLogicSnapshots: matchingSnapshots.map((snapshot, index) => ({
          key: logicDetails[index]?.key ?? String(logicKeys[index] ?? ""),
          name: logicDetails[index]?.name ?? "",
          rows: Array.isArray(snapshot.rows) ? snapshot.rows : [],
        })),
        rows,
      };
    })
    .filter(Boolean)
    .sort((left, right) => right.baseDate.localeCompare(left.baseDate));
}

export function filterPrecomputedSnapshotsForRequest(
  snapshots,
  { targetDateRange = null, allowedMachineNames = null } = {},
) {
  const startDate = normalizeDateText(targetDateRange?.startDate);
  const endDate = normalizeDateText(targetDateRange?.endDate);
  const hasMachineFilter = Array.isArray(allowedMachineNames) && allowedMachineNames.length > 0;
  const allowedCanonicalSet = hasMachineFilter
    ? new Set(
        allowedMachineNames
          .flatMap((name) => listEquivalentMachineNames(name))
          .map(canonicalMachineName)
          .filter(Boolean),
      )
    : null;

  const filterRows = (rows) => {
    const safeRows = Array.isArray(rows) ? rows : [];
    if (!allowedCanonicalSet) {
      return safeRows;
    }
    const filtered = [];
    for (const row of safeRows) {
      if (allowedCanonicalSet.has(canonicalMachineName(row?.machineName))) {
        filtered.push(row);
      }
    }
    return filtered.map((row, index) => ({
      ...row,
      rank: index + 1,
    }));
  };

  const result = [];
  for (const snapshot of Array.isArray(snapshots) ? snapshots : []) {
    const baseDate = normalizeDateText(snapshot?.baseDate);
    if (!baseDate) {
      continue;
    }
    if (startDate && baseDate < startDate) {
      continue;
    }
    if (endDate && baseDate > endDate) {
      continue;
    }

    const rows = filterRows(snapshot.rows);
    if (rows.length === 0) {
      continue;
    }

    if (Array.isArray(snapshot.huntScoreLogicSnapshots) && snapshot.huntScoreLogicSnapshots.length > 1) {
      result.push({
        ...snapshot,
        rows,
        huntScoreLogicSnapshots: snapshot.huntScoreLogicSnapshots.map((logicSnapshot) => ({
          ...logicSnapshot,
          rows: filterRows(logicSnapshot.rows),
        })),
      });
    } else {
      result.push({
        ...snapshot,
        rows,
      });
    }
  }

  return result;
}

export function unpackPrecomputedBacktestPayload(payload) {
  if (!payload?.packedSnapshots) {
    return [];
  }
  return unpackSnapshotsForClientBacktest(payload.packedSnapshots);
}
