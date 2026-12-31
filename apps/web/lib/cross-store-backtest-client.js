import {
  buildBoundaryGapFilters,
  buildConditionRequirementOptions,
  buildScoreFilter,
  buildScopedRankFilters,
  normalizeDateText,
} from "./hunt-bookmark.js";
import {
  canonicalMachineName,
  normalizeDifferenceMode,
} from "./machine-difference.js";
import {
  normalizeSettingDistribution,
  shouldShowSettingDistribution,
} from "./setting-distribution.js";
import { normalizeSettingEstimateMode } from "./setting-estimates.js";

const DEFAULT_CROSS_STORE_BACKTEST_LIMIT = 100;
const MAX_CROSS_STORE_BACKTEST_LIMIT = 300;
const DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS = 30;
const DEFAULT_CROSS_STORE_MIN_ACTUAL_ROWS = 10;
const DEFAULT_CROSS_STORE_MIN_MATCHED_DATES = 3;
const UNKNOWN_PREFECTURE_LABEL = "都道府県未設定";
const UNKNOWN_AREA_LABEL = "地域未設定";
const AIM_JUGGLER_GROUP_NAME = "アイムジャグラーEX";
const AIM_JUGGLER_MACHINE_NAMES = ["SアイムジャグラーＥＸ", "ネオアイムジャグラーEX"];
const HANABI_GROUP_NAME = "ハナビ";
const HANABI_MACHINE_NAMES = ["新ハナビ", "スマスロ ハナビ"];

function normalizeMachineKey(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

const AIM_GROUP_KEY = normalizeMachineKey(AIM_JUGGLER_GROUP_NAME);
const HANABI_GROUP_KEY = normalizeMachineKey(HANABI_GROUP_NAME);
const AIM_MEMBER_KEY_SET = new Set(AIM_JUGGLER_MACHINE_NAMES.map(normalizeMachineKey));
const HANABI_MEMBER_KEY_SET = new Set(HANABI_MACHINE_NAMES.map(normalizeMachineKey));

function createFormReader(formDataOrEntries) {
  if (formDataOrEntries && typeof formDataOrEntries.getAll === "function") {
    return {
      has: (key) =>
        typeof formDataOrEntries.has === "function"
          ? formDataOrEntries.has(key)
          : formDataOrEntries.getAll(key).length > 0,
      getAll: (key) => formDataOrEntries.getAll(key),
    };
  }

  const valuesByKey = new Map();
  const entries = Array.isArray(formDataOrEntries)
    ? formDataOrEntries
    : Object.entries(formDataOrEntries ?? {}).flatMap(([key, value]) =>
        Array.isArray(value) ? value.map((item) => [key, item]) : [[key, value]],
      );
  for (const [key, value] of entries) {
    if (value === undefined || value === null) {
      continue;
    }
    const normalizedKey = String(key);
    if (!valuesByKey.has(normalizedKey)) {
      valuesByKey.set(normalizedKey, []);
    }
    valuesByKey.get(normalizedKey).push(String(value));
  }

  return {
    has: (key) => valuesByKey.has(key),
    getAll: (key) => valuesByKey.get(key) ?? [],
  };
}

function readSingleValue(reader, key) {
  const values = reader.getAll(key);
  return values.length > 0 ? String(values[0] ?? "") : "";
}

function readOptionalValue(reader, key) {
  return reader.has(key) ? readSingleValue(reader, key) : undefined;
}

function readMultiValues(reader, key) {
  return reader.getAll(key).map((value) => String(value ?? ""));
}

function readPositiveInteger(value, fallbackValue = null) {
  const text = String(value ?? "").trim();
  if (!text) {
    return fallbackValue;
  }
  const numeric = Number(text);
  return Number.isInteger(numeric) && numeric >= 1 ? numeric : fallbackValue;
}

function readNonNegativeInteger(value, fallbackValue = null) {
  const text = String(value ?? "").trim();
  if (!text) {
    return fallbackValue;
  }
  const numeric = Number(text);
  return Number.isInteger(numeric) && numeric >= 0 ? numeric : fallbackValue;
}

function normalizeIntegerList(values, min, max) {
  const set = new Set();
  for (const raw of Array.isArray(values) ? values : [values]) {
    for (const part of String(raw ?? "").split(",")) {
      const trimmed = part.trim();
      if (!trimmed) {
        continue;
      }
      const n = Number(trimmed);
      if (Number.isInteger(n) && n >= min && n <= max) {
        set.add(n);
      }
    }
  }
  return [...set].sort((a, b) => a - b);
}

function normalizeStringList(values) {
  return [...new Set((Array.isArray(values) ? values : [values]).map((v) => String(v ?? "").trim()).filter(Boolean))];
}

function arraysEqual(left, right) {
  if (left.length !== right.length) {
    return false;
  }
  for (let i = 0; i < left.length; i += 1) {
    if (left[i] !== right[i]) {
      return false;
    }
  }
  return true;
}

function setsEqual(leftValues, rightValues) {
  const left = [...new Set(leftValues)].sort();
  const right = [...new Set(rightValues)].sort();
  return arraysEqual(left, right);
}

export function normalizeCrossStoreRankingMetric(value) {
  return value === "differenceTotal" ? "differenceTotal" : "payoutRate";
}

export function normalizeCrossStoreLimit(value) {
  return Math.min(
    readPositiveInteger(value, DEFAULT_CROSS_STORE_BACKTEST_LIMIT),
    MAX_CROSS_STORE_BACKTEST_LIMIT,
  );
}

export function parseCrossStoreOptionsFromFormData(formDataOrEntries) {
  const reader = createFormReader(formDataOrEntries);
  return {
    logicKey: readMultiValues(reader, "logicKey"),
    periodMode: readSingleValue(reader, "periodMode"),
    recentDays: readSingleValue(reader, "recentDays"),
    startDate: readSingleValue(reader, "startDate"),
    endDate: readSingleValue(reader, "endDate"),
    machineNames: readMultiValues(reader, "machine"),
    machineTouched: readSingleValue(reader, "machineTouched"),
    combineAimJuggler: readMultiValues(reader, "aimMachineGroup"),
    combineHanabi: readMultiValues(reader, "hanabiMachineGroup"),
    scoreDifferenceMode: readSingleValue(reader, "scoreDifferenceMode"),
    differenceMode: readSingleValue(reader, "differenceMode"),
    settingEstimateMode: readSingleValue(reader, "settingEstimateMode"),
    settingDistribution: readSingleValue(reader, "settingDistribution"),
    rankMin: readOptionalValue(reader, "rankMin"),
    rankMax: readOptionalValue(reader, "rankMax"),
    rankScope: readSingleValue(reader, "rankScope"),
    machineRankMin: readOptionalValue(reader, "machineRankMin"),
    machineRankMax: readOptionalValue(reader, "machineRankMax"),
    selectedRankMin: readOptionalValue(reader, "selectedRankMin"),
    selectedRankMax: readOptionalValue(reader, "selectedRankMax"),
    scoreMin: readOptionalValue(reader, "scoreMin"),
    scoreMax: readOptionalValue(reader, "scoreMax"),
    nextGapScope: readSingleValue(reader, "nextGapScope"),
    upperGapMin: readOptionalValue(reader, "upperGapMin"),
    upperGapMax: readOptionalValue(reader, "upperGapMax"),
    nextGapMin: readOptionalValue(reader, "nextGapMin"),
    nextGapMax: readOptionalValue(reader, "nextGapMax"),
    machineUpperGapMin: readOptionalValue(reader, "machineUpperGapMin"),
    machineUpperGapMax: readOptionalValue(reader, "machineUpperGapMax"),
    machineNextGapMin: readOptionalValue(reader, "machineNextGapMin"),
    machineNextGapMax: readOptionalValue(reader, "machineNextGapMax"),
    selectedUpperGapMin: readOptionalValue(reader, "selectedUpperGapMin"),
    selectedUpperGapMax: readOptionalValue(reader, "selectedUpperGapMax"),
    selectedNextGapMin: readOptionalValue(reader, "selectedNextGapMin"),
    selectedNextGapMax: readOptionalValue(reader, "selectedNextGapMax"),
    rankRequired: readMultiValues(reader, "rankRequired"),
    machineRankRequired: readMultiValues(reader, "machineRankRequired"),
    selectedRankRequired: readMultiValues(reader, "selectedRankRequired"),
    scoreRequired: readMultiValues(reader, "scoreRequired"),
    upperGapRequired: readMultiValues(reader, "upperGapRequired"),
    nextGapRequired: readMultiValues(reader, "nextGapRequired"),
    machineUpperGapRequired: readMultiValues(reader, "machineUpperGapRequired"),
    machineNextGapRequired: readMultiValues(reader, "machineNextGapRequired"),
    selectedUpperGapRequired: readMultiValues(reader, "selectedUpperGapRequired"),
    selectedNextGapRequired: readMultiValues(reader, "selectedNextGapRequired"),
    prefectures: readMultiValues(reader, "prefecture"),
    areaKeys: readMultiValues(reader, "area"),
    dayTails: readMultiValues(reader, "backtestDayTail"),
    zoro: readSingleValue(reader, "backtestZoro") === "1",
    weekdays: readMultiValues(reader, "backtestWeekday"),
    monthDays: readMultiValues(reader, "backtestMonthDay"),
    minActualRows: readSingleValue(reader, "minActualRows"),
    minMatchedDateCount: readSingleValue(reader, "minMatchedDateCount"),
    minSlotCount: readSingleValue(reader, "minSlotCount"),
    maxSlotCount: readSingleValue(reader, "maxSlotCount"),
    limit: readSingleValue(reader, "limit"),
    rankingMetric: readSingleValue(reader, "rankingMetric"),
  };
}

function resolveCanonicalRequestedMachineSelection(options, loadedScope) {
  const rawNames = normalizeStringList(options?.machineNames);
  const combineAimExplicit = normalizeStringList(options?.combineAimJuggler);
  const combineHanabiExplicit = normalizeStringList(options?.combineHanabi);
  const hasAimGroupSelected = rawNames.some((n) => normalizeMachineKey(n) === AIM_GROUP_KEY);
  const hasHanabiGroupSelected = rawNames.some((n) => normalizeMachineKey(n) === HANABI_GROUP_KEY);
  const combineAim =
    hasAimGroupSelected ||
    (combineAimExplicit.length > 0 &&
      combineAimExplicit.some((v) => ["1", "true", "on"].includes(v.toLowerCase())));
  const combineHanabi =
    hasHanabiGroupSelected ||
    (combineHanabiExplicit.length > 0 &&
      combineHanabiExplicit.some((v) => ["1", "true", "on"].includes(v.toLowerCase())));

  const expanded = new Set();
  for (const name of rawNames) {
    const key = normalizeMachineKey(name);
    if (key === AIM_GROUP_KEY) {
      for (const m of AIM_JUGGLER_MACHINE_NAMES) expanded.add(canonicalMachineName(m));
    } else if (key === HANABI_GROUP_KEY) {
      for (const m of HANABI_MACHINE_NAMES) expanded.add(canonicalMachineName(m));
    } else {
      expanded.add(canonicalMachineName(name));
    }
  }
  if (combineAim && [...expanded].some((n) => AIM_MEMBER_KEY_SET.has(normalizeMachineKey(n)))) {
    for (const m of AIM_JUGGLER_MACHINE_NAMES) expanded.add(canonicalMachineName(m));
  }
  if (combineHanabi && [...expanded].some((n) => HANABI_MEMBER_KEY_SET.has(normalizeMachineKey(n)))) {
    for (const m of HANABI_MACHINE_NAMES) expanded.add(canonicalMachineName(m));
  }

  const availableCanonicalSet = new Set(
    (Array.isArray(loadedScope?.availableMachineNames) ? loadedScope.availableMachineNames : []).map(
      canonicalMachineName,
    ),
  );
  const resolvedCanonicalNames =
    availableCanonicalSet.size > 0
      ? [...expanded].filter((name) => availableCanonicalSet.has(name))
      : [...expanded];

  return {
    resolvedCanonicalNames,
    combineAim,
    combineHanabi,
  };
}

function normalizeSlotCountBounds(options) {
  const minSlotCount = readNonNegativeInteger(options?.minSlotCount, null);
  const maxSlotCount = readNonNegativeInteger(options?.maxSlotCount, null);
  return { minSlotCount, maxSlotCount };
}

function isLocationSubsetOfLoaded(nextPrefectures, nextAreaKeys, loadedScope) {
  const loadedPrefectures = normalizeStringList(loadedScope?.loadedPrefectures);
  const loadedAreaKeys = normalizeStringList(loadedScope?.loadedAreaKeys);

  if (loadedPrefectures.length > 0) {
    const loadedPrefSet = new Set(loadedPrefectures);
    // If server was filtered to specific prefectures, removing prefecture filter widens scope.
    if (nextPrefectures.length === 0 && nextAreaKeys.length === 0) {
      return false;
    }
    if (nextPrefectures.length > 0) {
      for (const pref of nextPrefectures) {
        if (!loadedPrefSet.has(pref)) {
          return false;
        }
      }
    } else {
      // Every selected areaKey must belong to a loaded prefecture.
      for (const areaKey of nextAreaKeys) {
        const pref = String(areaKey).split(" / ")[0] ?? "";
        if (!loadedPrefSet.has(pref)) {
          return false;
        }
      }
    }
  }

  if (loadedAreaKeys.length > 0) {
    const loadedAreaSet = new Set(loadedAreaKeys);
    if (nextAreaKeys.length === 0) {
      return false;
    }
    for (const areaKey of nextAreaKeys) {
      if (!loadedAreaSet.has(areaKey)) {
        return false;
      }
    }
  }

  return true;
}

export function canFilterCrossStoreRowsOnClient(parsedOptions, loadedScope) {
  if (!loadedScope || !loadedScope.hasClientRows) {
    return false;
  }

  if (!loadedScope.useStoreDefaultLogic) {
    const nextLogicKeys = normalizeStringList(parsedOptions?.logicKey);
    const loadedLogicKeys = normalizeStringList(loadedScope.huntScoreLogicKeys);
    if (
      nextLogicKeys.length > 0 &&
      loadedLogicKeys.length > 0 &&
      !arraysEqual(nextLogicKeys, loadedLogicKeys)
    ) {
      return false;
    }
  }

  const nextPeriodMode = parsedOptions?.periodMode === "range" ? "range" : "recent";
  if (nextPeriodMode !== (loadedScope.periodMode === "range" ? "range" : "recent")) {
    return false;
  }
  if (nextPeriodMode === "recent") {
    const nextRecentDays = readPositiveInteger(
      parsedOptions?.recentDays,
      DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS,
    );
    if (nextRecentDays !== Number(loadedScope.recentDays)) {
      return false;
    }
  } else {
    let startDate = normalizeDateText(parsedOptions?.startDate);
    let endDate = normalizeDateText(parsedOptions?.endDate);
    if (startDate && !endDate) endDate = startDate;
    else if (!startDate && endDate) startDate = endDate;
    if (startDate && endDate && startDate > endDate) {
      [startDate, endDate] = [endDate, startDate];
    }
    if (
      (startDate ?? "") !== (normalizeDateText(loadedScope.startDate) ?? "") ||
      (endDate ?? "") !== (normalizeDateText(loadedScope.endDate) ?? "")
    ) {
      return false;
    }
  }

  const nextMachineSel = resolveCanonicalRequestedMachineSelection(parsedOptions, loadedScope);
  const loadedMachineCanonicalNames = normalizeStringList(loadedScope.selectedMachineNames).map(
    canonicalMachineName,
  );
  const hasAimSelected = loadedMachineCanonicalNames.some((n) =>
    AIM_MEMBER_KEY_SET.has(normalizeMachineKey(n)),
  );
  const hasHanabiSelected = loadedMachineCanonicalNames.some((n) =>
    HANABI_MEMBER_KEY_SET.has(normalizeMachineKey(n)),
  );
  if (
    !setsEqual(nextMachineSel.resolvedCanonicalNames, loadedMachineCanonicalNames) ||
    (hasAimSelected && nextMachineSel.combineAim !== Boolean(loadedScope.combineAimJuggler)) ||
    (hasHanabiSelected && nextMachineSel.combineHanabi !== Boolean(loadedScope.combineHanabi))
  ) {
    return false;
  }

  if (
    normalizeDifferenceMode(parsedOptions?.scoreDifferenceMode) !==
      normalizeDifferenceMode(loadedScope.scoreDifferenceMode) ||
    normalizeDifferenceMode(parsedOptions?.differenceMode) !==
      normalizeDifferenceMode(loadedScope.differenceMode) ||
    normalizeSettingEstimateMode(parsedOptions?.settingEstimateMode) !==
      normalizeSettingEstimateMode(loadedScope.settingEstimateMode)
  ) {
    return false;
  }

  const nextSettingDist = normalizeSettingDistribution(parsedOptions?.settingDistribution);
  const loadedSettingDist = normalizeSettingDistribution(loadedScope.settingDistribution);
  if (nextSettingDist === "show" && loadedSettingDist !== "show") {
    return false;
  }

  // Event filters must match.
  const nextDayTails = normalizeIntegerList(parsedOptions?.dayTails, 0, 9);
  const nextWeekdays = normalizeIntegerList(parsedOptions?.weekdays, 0, 6);
  const nextMonthDays = normalizeIntegerList(parsedOptions?.monthDays, 1, 31);
  const nextZoro = Boolean(parsedOptions?.zoro);
  const loadedEvents = loadedScope.eventFilters ?? {};
  if (
    !arraysEqual(nextDayTails, normalizeIntegerList(loadedEvents.dayTails, 0, 9)) ||
    !arraysEqual(nextWeekdays, normalizeIntegerList(loadedEvents.weekdays, 0, 6)) ||
    !arraysEqual(nextMonthDays, normalizeIntegerList(loadedEvents.monthDays, 1, 31)) ||
    nextZoro !== Boolean(loadedEvents.zoro)
  ) {
    return false;
  }

  // Numeric rank / score / gap filters & required flags must match.
  const hasScopedRankOption =
    parsedOptions?.machineRankMin !== undefined ||
    parsedOptions?.machineRankMax !== undefined ||
    parsedOptions?.selectedRankMin !== undefined ||
    parsedOptions?.selectedRankMax !== undefined;
  const scopedRank = buildScopedRankFilters({
    ...parsedOptions,
    rankMin:
      parsedOptions?.rankMin !== undefined
        ? parsedOptions.rankMin
        : hasScopedRankOption
          ? null
          : 1,
    rankMax:
      parsedOptions?.rankMax !== undefined
        ? parsedOptions.rankMax
        : hasScopedRankOption
          ? null
          : 3,
  });
  const gaps = buildBoundaryGapFilters(parsedOptions);
  const score = buildScoreFilter(
    parsedOptions?.scoreMin !== undefined ? parsedOptions.scoreMin : 70,
    parsedOptions?.scoreMax !== undefined ? parsedOptions.scoreMax : null,
    loadedScope.scoreMaxLimit ?? 100,
  );
  const req = buildConditionRequirementOptions(parsedOptions, {
    rankRequired: true,
    machineRankRequired: true,
    selectedRankRequired: true,
    scoreRequired: true,
    nextGapRequired: false,
    upperGapRequired: false,
  });
  const eqNum = (a, b) => (a ?? null) === (b ?? null);
  if (
    !eqNum(scopedRank.machineRankFilter.rankMin, loadedScope.machineRankMin) ||
    !eqNum(scopedRank.machineRankFilter.rankMax, loadedScope.machineRankMax) ||
    !eqNum(scopedRank.selectedRankFilter.rankMin, loadedScope.selectedRankMin) ||
    !eqNum(scopedRank.selectedRankFilter.rankMax, loadedScope.selectedRankMax) ||
    !eqNum(score.scoreMin, loadedScope.scoreMin) ||
    !eqNum(score.scoreMax, loadedScope.scoreMax) ||
    !eqNum(gaps.machineUpperGapFilter.upperGapMin, loadedScope.machineUpperGapMin) ||
    !eqNum(gaps.machineUpperGapFilter.upperGapMax, loadedScope.machineUpperGapMax) ||
    !eqNum(gaps.machineNextGapFilter.nextGapMin, loadedScope.machineNextGapMin) ||
    !eqNum(gaps.machineNextGapFilter.nextGapMax, loadedScope.machineNextGapMax) ||
    !eqNum(gaps.selectedUpperGapFilter.upperGapMin, loadedScope.selectedUpperGapMin) ||
    !eqNum(gaps.selectedUpperGapFilter.upperGapMax, loadedScope.selectedUpperGapMax) ||
    !eqNum(gaps.selectedNextGapFilter.nextGapMin, loadedScope.selectedNextGapMin) ||
    !eqNum(gaps.selectedNextGapFilter.nextGapMax, loadedScope.selectedNextGapMax) ||
    Boolean(req.machineRankRequired) !== Boolean(loadedScope.machineRankRequired) ||
    Boolean(req.selectedRankRequired) !== Boolean(loadedScope.selectedRankRequired) ||
    Boolean(req.scoreRequired) !== Boolean(loadedScope.scoreRequired) ||
    Boolean(req.machineUpperGapRequired) !== Boolean(loadedScope.machineUpperGapRequired) ||
    Boolean(req.machineNextGapRequired) !== Boolean(loadedScope.machineNextGapRequired) ||
    Boolean(req.selectedUpperGapRequired) !== Boolean(loadedScope.selectedUpperGapRequired) ||
    Boolean(req.selectedNextGapRequired) !== Boolean(loadedScope.selectedNextGapRequired)
  ) {
    return false;
  }

  // Slot count bounds can narrow on client, widening falls back to server.
  const { minSlotCount: nextMinSlot, maxSlotCount: nextMaxSlot } =
    normalizeSlotCountBounds(parsedOptions);
  const loadedMinSlot = loadedScope.loadedMinSlotCount ?? null;
  const loadedMaxSlot = loadedScope.loadedMaxSlotCount ?? null;
  if (loadedMinSlot !== null && (nextMinSlot === null || nextMinSlot < loadedMinSlot)) {
    return false;
  }
  if (loadedMaxSlot !== null && (nextMaxSlot === null || nextMaxSlot > loadedMaxSlot)) {
    return false;
  }

  const nextPrefectures = normalizeStringList(parsedOptions?.prefectures);
  const nextAreaKeys = normalizeStringList(parsedOptions?.areaKeys);
  if (!isLocationSubsetOfLoaded(nextPrefectures, nextAreaKeys, loadedScope)) {
    return false;
  }

  return true;
}

export function compareCrossStoreBacktestRows(left, right, rankingMetric) {
  if (rankingMetric === "differenceTotal") {
    return (
      Number(right.differenceTotal ?? 0) - Number(left.differenceTotal ?? 0) ||
      Number(right.payoutRate ?? 0) - Number(left.payoutRate ?? 0) ||
      Number(right.actualRowCount ?? 0) - Number(left.actualRowCount ?? 0) ||
      String(left.store?.storeName ?? "").localeCompare(String(right.store?.storeName ?? ""), "ja")
    );
  }

  return (
    Number(right.payoutRate ?? 0) - Number(left.payoutRate ?? 0) ||
    Number(right.actualRowCount ?? 0) - Number(left.actualRowCount ?? 0) ||
    Number(right.differenceTotal ?? 0) - Number(left.differenceTotal ?? 0) ||
    String(left.store?.storeName ?? "").localeCompare(String(right.store?.storeName ?? ""), "ja")
  );
}

function storeLocationMatchesFilter(prefectureNameRaw, areaNameRaw, prefSet, areaSet) {
  const prefectureName = String(prefectureNameRaw ?? "").trim() || UNKNOWN_PREFECTURE_LABEL;
  const areaName = String(areaNameRaw ?? "").trim() || UNKNOWN_AREA_LABEL;
  const areaKey = `${prefectureName} / ${areaName}`;

  if (prefSet.size > 0 && !prefSet.has(prefectureName)) {
    return false;
  }
  if (areaSet.size > 0 && !areaSet.has(areaKey)) {
    return false;
  }
  return true;
}

export function filterAndRankCrossStoreBacktestRows(allEvaluatedRows, parsedOptions, loadedScope = null) {
  const minActualRows = readNonNegativeInteger(
    parsedOptions?.minActualRows,
    DEFAULT_CROSS_STORE_MIN_ACTUAL_ROWS,
  );
  const minMatchedDateCount = readNonNegativeInteger(
    parsedOptions?.minMatchedDateCount,
    DEFAULT_CROSS_STORE_MIN_MATCHED_DATES,
  );
  const { minSlotCount, maxSlotCount } = normalizeSlotCountBounds(parsedOptions);
  const limit = normalizeCrossStoreLimit(parsedOptions?.limit);
  const rankingMetric = normalizeCrossStoreRankingMetric(parsedOptions?.rankingMetric);
  const settingDistribution = normalizeSettingDistribution(parsedOptions?.settingDistribution);
  const showSettingDistribution = shouldShowSettingDistribution(settingDistribution);
  const prefSet = new Set(normalizeStringList(parsedOptions?.prefectures));
  const areaSet = new Set(normalizeStringList(parsedOptions?.areaKeys));

  const matchedRows = (Array.isArray(allEvaluatedRows) ? allEvaluatedRows : [])
    .filter((row) => {
      if (!row || !row.store) {
        return false;
      }
      if (!storeLocationMatchesFilter(row.store.prefectureName, row.store.areaName, prefSet, areaSet)) {
        return false;
      }
      const slotCount = Number(row.slotCount ?? 0);
      if (minSlotCount !== null && slotCount < minSlotCount) {
        return false;
      }
      if (maxSlotCount !== null && slotCount > maxSlotCount) {
        return false;
      }
      if (Number(row.actualRowCount ?? 0) < minActualRows) {
        return false;
      }
      if (Number(row.matchedDateCount ?? 0) < minMatchedDateCount) {
        return false;
      }
      return true;
    })
    .sort((left, right) => compareCrossStoreBacktestRows(left, right, rankingMetric));

  const rankedRows = matchedRows.slice(0, limit).map((row, index) => ({
    ...row,
    rank: index + 1,
  }));

  let scannedStoreCount = Number(loadedScope?.scannedStoreCount ?? 0);
  if (Array.isArray(loadedScope?.scannedStoreLocations) && loadedScope.scannedStoreLocations.length > 0) {
    scannedStoreCount = loadedScope.scannedStoreLocations.filter(([pref, area]) =>
      storeLocationMatchesFilter(pref, area, prefSet, areaSet),
    ).length;
  }

  return {
    rows: rankedRows,
    rankedStoreCount: rankedRows.length,
    scannedStoreCount,
    rankingMetric,
    showSettingDistribution,
  };
}
