import { filterMachinesForBacktestPeriod } from "./backtest-machine-period.js";
import { buildHuntScoreBacktestDetail } from "./hunt-backtest.js";
import { normalizeDateText } from "./hunt-bookmark.js";
import {
  canonicalMachineName,
  normalizeDifferenceMode,
} from "./machine-difference.js";
import {
  normalizeBeamHikariNeoSpatialSelectionEnabled,
} from "./machine-evaluation-modes.js";
import { normalizeSettingEstimateMode } from "./setting-estimates.js";

export const MAX_CLIENT_BACKTEST_ROWS = 40000;

const DEFAULT_RECENT_DAYS = 90;
const AIM_JUGGLER_GROUP_NAME = "アイムジャグラーEX";
const AIM_JUGGLER_MACHINE_NAMES = ["SアイムジャグラーＥＸ", "ネオアイムジャグラーEX"];
const HANABI_GROUP_NAME = "ハナビ";
const HANABI_MACHINE_NAMES = ["新ハナビ", "スマスロ ハナビ"];

const NEXT_RECORD_FIELDS = [
  "games_count",
  "bb_count",
  "rb_count",
  "difference_value",
  "bonus_difference_value",
  "estimated_difference_value",
  "estimated_difference_version",
  "setting_estimate_average",
  "setting_estimate_version",
  "setting_estimate_grape_average",
  "setting_estimate_grape_version",
  "estimated_grape_count",
  "estimated_grape_denominator",
  "estimated_grape_probability",
  "at_count",
  "at_display_slot",
  "raw_bb_count",
  "raw_rb_count",
  "effective_bb_count",
  "effective_rb_count",
  "site7_difference_source",
];

function trimTrailingNulls(values) {
  let end = values.length;
  while (end > 0 && (values[end - 1] === null || values[end - 1] === undefined)) {
    end -= 1;
  }
  return values.slice(0, end);
}

function packNextRecord(record) {
  if (!record || typeof record !== "object") {
    return null;
  }

  const tuple = NEXT_RECORD_FIELDS.map((field) => {
    if (field === "site7_difference_source") {
      const value = record.site7_difference_source ?? record.site7DifferenceSource ?? null;
      return value === undefined ? null : value;
    }
    const value = record[field];
    return value === undefined ? null : value;
  });
  return trimTrailingNulls(tuple);
}

function unpackNextRecord(tuple, machineName) {
  if (!Array.isArray(tuple)) {
    return null;
  }

  const record = {
    machine_name: machineName,
  };
  for (let index = 0; index < tuple.length && index < NEXT_RECORD_FIELDS.length; index += 1) {
    const value = tuple[index];
    if (value !== null && value !== undefined) {
      record[NEXT_RECORD_FIELDS[index]] = value;
    }
  }
  return record;
}

function packMachineEvaluation(machineEvaluation) {
  if (!machineEvaluation || typeof machineEvaluation !== "object") {
    return null;
  }

  const score = machineEvaluation.score ?? null;
  const matchesAdoption = machineEvaluation.matchesAdoption ? 1 : 0;
  const nextGap = machineEvaluation.nextGap ?? null;
  return trimTrailingNulls([score, matchesAdoption, nextGap]);
}

function unpackMachineEvaluation(tuple) {
  if (!Array.isArray(tuple)) {
    return null;
  }

  return {
    score: tuple[0] ?? null,
    matchesAdoption: Boolean(tuple[1]),
    nextGap: tuple[2] ?? null,
  };
}

export function packSnapshotsForClientBacktest(snapshots, options = {}) {
  if (!Array.isArray(snapshots) || snapshots.length === 0) {
    return null;
  }

  const maxRows = Number.isInteger(options?.maxRows) && options.maxRows > 0
    ? options.maxRows
    : MAX_CLIENT_BACKTEST_ROWS;
  let totalRows = 0;
  for (const snapshot of snapshots) {
    totalRows += Array.isArray(snapshot?.rows) ? snapshot.rows.length : 0;
    const logicSnapshots = Array.isArray(snapshot?.huntScoreLogicSnapshots)
      ? snapshot.huntScoreLogicSnapshots
      : [];
    if (logicSnapshots.length > 1) {
      for (const logicSnapshot of logicSnapshots) {
        totalRows += Math.ceil((Array.isArray(logicSnapshot?.rows) ? logicSnapshot.rows.length : 0) / 3);
      }
    }
    if (totalRows > maxRows) {
      return null;
    }
  }

  const machineNames = [];
  const machineIndexByName = new Map();
  const internMachineName = (value) => {
    const name = String(value ?? "").trim();
    let index = machineIndexByName.get(name);
    if (index === undefined) {
      index = machineNames.length;
      machineIndexByName.set(name, index);
      machineNames.push(name);
    }
    return index;
  };

  const packedSnapshots = snapshots.map((snapshot) => {
    const baseDate = String(snapshot?.baseDate ?? "").trim();
    const nextBusinessDate = snapshot?.nextBusinessDate ?? null;
    const rows = (Array.isArray(snapshot?.rows) ? snapshot.rows : []).map((row) => {
      const rowNextDate = row?.nextBusinessDate ?? null;
      return trimTrailingNulls([
        String(row?.rowKey ?? ""),
        internMachineName(row?.machineName),
        String(row?.slotNumber ?? ""),
        row?.huntScore ?? null,
        row?.rank ?? null,
        packMachineEvaluation(row?.machineEvaluation),
        packNextRecord(row?.nextRecord),
        rowNextDate && rowNextDate !== nextBusinessDate ? rowNextDate : null,
      ]);
    });

    const entry = {
      d: baseDate,
      n: nextBusinessDate,
      r: rows,
    };

    const logicSnapshots = Array.isArray(snapshot?.huntScoreLogicSnapshots)
      ? snapshot.huntScoreLogicSnapshots
      : [];
    if (logicSnapshots.length > 1) {
      entry.l = logicSnapshots.map((logicSnapshot) => ({
        k: String(logicSnapshot?.key ?? ""),
        n: String(logicSnapshot?.name ?? ""),
        r: (Array.isArray(logicSnapshot?.rows) ? logicSnapshot.rows : []).map((row) => [
          String(row?.rowKey ?? ""),
          internMachineName(row?.machineName),
          String(row?.slotNumber ?? ""),
          row?.huntScore ?? null,
          row?.rank ?? null,
        ]),
      }));
    }

    return entry;
  });

  return {
    v: 1,
    m: machineNames,
    s: packedSnapshots,
  };
}

export function unpackSnapshotsForClientBacktest(packed) {
  if (!packed || !Array.isArray(packed.m) || !Array.isArray(packed.s)) {
    return [];
  }

  const machineNames = packed.m;
  return packed.s.map((entry) => {
    const baseDate = String(entry?.d ?? "");
    const nextBusinessDate = entry?.n ?? null;
    const rows = (Array.isArray(entry?.r) ? entry.r : []).map((tuple) => {
      const machineName = machineNames[tuple[1]] ?? "";
      const row = {
        rowKey: tuple[0] ?? "",
        machineName,
        slotNumber: tuple[2] ?? "",
        huntScore: tuple[3] ?? null,
        rank: tuple[4] ?? null,
        nextBusinessDate: tuple[7] ?? nextBusinessDate,
        machineEvaluation: unpackMachineEvaluation(tuple[5]),
        nextRecord: unpackNextRecord(tuple[6], machineName),
      };
      return row;
    });

    const snapshot = {
      baseDate,
      nextBusinessDate,
      rows,
    };

    if (Array.isArray(entry?.l) && entry.l.length > 1) {
      snapshot.huntScoreLogicSnapshots = entry.l.map((logicEntry) => ({
        key: logicEntry?.k ?? "",
        name: logicEntry?.n ?? "",
        rows: (Array.isArray(logicEntry?.r) ? logicEntry.r : []).map((tuple) => ({
          rowKey: tuple[0] ?? "",
          machineName: machineNames[tuple[1]] ?? "",
          slotNumber: tuple[2] ?? "",
          huntScore: tuple[3] ?? null,
          rank: tuple[4] ?? null,
        })),
      }));
    }

    return snapshot;
  });
}

function normalizeMachineNameKey(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

const AIM_GROUP_KEY = normalizeMachineNameKey(AIM_JUGGLER_GROUP_NAME);
const HANABI_GROUP_KEY = normalizeMachineNameKey(HANABI_GROUP_NAME);
const AIM_MEMBER_KEY_SET = new Set(AIM_JUGGLER_MACHINE_NAMES.map(normalizeMachineNameKey));
const HANABI_MEMBER_KEY_SET = new Set(HANABI_MACHINE_NAMES.map(normalizeMachineNameKey));

function splitOptionValues(value) {
  if (Array.isArray(value)) {
    return value.flatMap((item) => splitOptionValues(item));
  }
  if (value === null || value === undefined || value === "") {
    return [];
  }
  return String(value)
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);
}

function readSingleValue(reader, key) {
  const values = reader.getAll(key);
  return values.length > 0 ? String(values[0] ?? "") : "";
}

function readMultiValues(reader, key) {
  return reader.getAll(key).map((value) => String(value ?? ""));
}

function createFormReader(formDataOrEntries) {
  if (formDataOrEntries && typeof formDataOrEntries.getAll === "function") {
    return {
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
    getAll: (key) => valuesByKey.get(key) ?? [],
  };
}

export function parseBacktestOptionsFromFormData(formDataOrEntries) {
  const reader = createFormReader(formDataOrEntries);
  return {
    periodMode: readSingleValue(reader, "periodMode"),
    recentDays: readSingleValue(reader, "recentDays"),
    startDate: readSingleValue(reader, "startDate"),
    endDate: readSingleValue(reader, "endDate"),
    machineNames: readMultiValues(reader, "machine"),
    machineTouched: readSingleValue(reader, "machineTouched"),
    huntScoreLogicKeys: readMultiValues(reader, "huntScoreLogicKey"),
    logicConditionMode: readSingleValue(reader, "logicConditionMode"),
    machineEvaluationMode: readSingleValue(reader, "machineEvaluationMode"),
    beamHikariNeoSpatialSelection: readSingleValue(reader, "beamHikariNeoSpatialSelection"),
    combineAimJuggler: readMultiValues(reader, "aimMachineGroup"),
    combineHanabi: readMultiValues(reader, "hanabiMachineGroup"),
    scoreDifferenceMode: readSingleValue(reader, "scoreDifferenceMode"),
    differenceMode: readSingleValue(reader, "differenceMode"),
    settingEstimateMode: readSingleValue(reader, "settingEstimateMode"),
    settingDistribution: readSingleValue(reader, "settingDistribution"),
    rankMin: readSingleValue(reader, "rankMin"),
    rankMax: readSingleValue(reader, "rankMax"),
    rankScope: readSingleValue(reader, "rankScope"),
    machineRankMin: readSingleValue(reader, "machineRankMin"),
    machineRankMax: readSingleValue(reader, "machineRankMax"),
    selectedRankMin: readSingleValue(reader, "selectedRankMin"),
    selectedRankMax: readSingleValue(reader, "selectedRankMax"),
    scoreMin: readSingleValue(reader, "scoreMin"),
    scoreMax: readSingleValue(reader, "scoreMax"),
    machineEvaluationScoreMin: readSingleValue(reader, "machineEvaluationScoreMin"),
    machineEvaluationScoreMax: readSingleValue(reader, "machineEvaluationScoreMax"),
    machineEvaluationRankMin: readSingleValue(reader, "machineEvaluationRankMin"),
    machineEvaluationRankMax: readSingleValue(reader, "machineEvaluationRankMax"),
    selectedMachineEvaluationRankMin: readSingleValue(reader, "selectedMachineEvaluationRankMin"),
    selectedMachineEvaluationRankMax: readSingleValue(reader, "selectedMachineEvaluationRankMax"),
    machineEvaluationNextGapMin: readSingleValue(reader, "machineEvaluationNextGapMin"),
    machineEvaluationNextGapMax: readSingleValue(reader, "machineEvaluationNextGapMax"),
    selectedMachineEvaluationNextGapMin: readSingleValue(
      reader,
      "selectedMachineEvaluationNextGapMin",
    ),
    selectedMachineEvaluationNextGapMax: readSingleValue(
      reader,
      "selectedMachineEvaluationNextGapMax",
    ),
    machineEvaluationUpperGapMin: readSingleValue(reader, "machineEvaluationUpperGapMin"),
    machineEvaluationUpperGapMax: readSingleValue(reader, "machineEvaluationUpperGapMax"),
    selectedMachineEvaluationUpperGapMin: readSingleValue(
      reader,
      "selectedMachineEvaluationUpperGapMin",
    ),
    selectedMachineEvaluationUpperGapMax: readSingleValue(
      reader,
      "selectedMachineEvaluationUpperGapMax",
    ),
    nextGapScope: readSingleValue(reader, "nextGapScope"),
    nextGapMin: readSingleValue(reader, "nextGapMin"),
    nextGapMax: readSingleValue(reader, "nextGapMax"),
    upperGapMin: readSingleValue(reader, "upperGapMin"),
    upperGapMax: readSingleValue(reader, "upperGapMax"),
    machineNextGapMin: readSingleValue(reader, "machineNextGapMin"),
    machineNextGapMax: readSingleValue(reader, "machineNextGapMax"),
    selectedNextGapMin: readSingleValue(reader, "selectedNextGapMin"),
    selectedNextGapMax: readSingleValue(reader, "selectedNextGapMax"),
    machineUpperGapMin: readSingleValue(reader, "machineUpperGapMin"),
    machineUpperGapMax: readSingleValue(reader, "machineUpperGapMax"),
    selectedUpperGapMin: readSingleValue(reader, "selectedUpperGapMin"),
    selectedUpperGapMax: readSingleValue(reader, "selectedUpperGapMax"),
    rankRequired: readMultiValues(reader, "rankRequired"),
    machineRankRequired: readMultiValues(reader, "machineRankRequired"),
    selectedRankRequired: readMultiValues(reader, "selectedRankRequired"),
    scoreRequired: readMultiValues(reader, "scoreRequired"),
    machineEvaluationScoreRequired: readMultiValues(reader, "machineEvaluationScoreRequired"),
    machineEvaluationRankRequired: readMultiValues(reader, "machineEvaluationRankRequired"),
    selectedMachineEvaluationRankRequired: readMultiValues(
      reader,
      "selectedMachineEvaluationRankRequired",
    ),
    machineEvaluationNextGapRequired: readMultiValues(reader, "machineEvaluationNextGapRequired"),
    selectedMachineEvaluationNextGapRequired: readMultiValues(
      reader,
      "selectedMachineEvaluationNextGapRequired",
    ),
    machineEvaluationUpperGapRequired: readMultiValues(reader, "machineEvaluationUpperGapRequired"),
    selectedMachineEvaluationUpperGapRequired: readMultiValues(
      reader,
      "selectedMachineEvaluationUpperGapRequired",
    ),
    nextGapRequired: readMultiValues(reader, "nextGapRequired"),
    upperGapRequired: readMultiValues(reader, "upperGapRequired"),
    machineNextGapRequired: readMultiValues(reader, "machineNextGapRequired"),
    selectedNextGapRequired: readMultiValues(reader, "selectedNextGapRequired"),
    machineUpperGapRequired: readMultiValues(reader, "machineUpperGapRequired"),
    selectedUpperGapRequired: readMultiValues(reader, "selectedUpperGapRequired"),
    dailySelectionMode: readMultiValues(reader, "dailySelectionMode"),
    eventTouched: readSingleValue(reader, "backtestEventTouched") === "1",
    dayTails: readMultiValues(reader, "backtestDayTail"),
    zoro: readSingleValue(reader, "backtestZoro") === "1",
    weekdays: readMultiValues(reader, "backtestWeekday"),
    monthDays: readMultiValues(reader, "backtestMonthDay"),
  };
}

function shiftDateText(dateText, days) {
  const normalizedDate = normalizeDateText(dateText);
  if (!normalizedDate) {
    return null;
  }

  const baseDate = new Date(`${normalizedDate}T00:00:00Z`);
  if (Number.isNaN(baseDate.getTime())) {
    return null;
  }

  baseDate.setUTCDate(baseDate.getUTCDate() + days);
  return baseDate.toISOString().slice(0, 10);
}

function readPositiveInteger(value, fallbackValue = null) {
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed >= 1 ? parsed : fallbackValue;
}

function isTruthyFlag(value) {
  return value === true || value === "1" || value === "true" || value === "on";
}

function expandRequestedMachineNames(options = {}) {
  const machineTouched = isTruthyFlag(options.machineTouched);
  const rawNames = (Array.isArray(options.machineNames) ? options.machineNames : [options.machineNames])
    .map((name) => String(name ?? "").trim())
    .filter(Boolean);
  const combineAimValues = splitOptionValues(options.combineAimJuggler);
  const combineHanabiValues = splitOptionValues(options.combineHanabi);
  const combineAim =
    rawNames.some((name) => normalizeMachineNameKey(name) === AIM_GROUP_KEY) ||
    (combineAimValues.length > 0
      ? combineAimValues.some((value) => ["1", "true", "on"].includes(value))
      : !machineTouched);
  const combineHanabi =
    rawNames.some((name) => normalizeMachineNameKey(name) === HANABI_GROUP_KEY) ||
    (combineHanabiValues.length > 0
      ? combineHanabiValues.some((value) => ["1", "true", "on"].includes(value))
      : !machineTouched);

  const expanded = new Set();
  for (const name of rawNames) {
    const key = normalizeMachineNameKey(name);
    if (key === AIM_GROUP_KEY) {
      for (const member of AIM_JUGGLER_MACHINE_NAMES) {
        expanded.add(member);
      }
    } else if (key === HANABI_GROUP_KEY) {
      for (const member of HANABI_MACHINE_NAMES) {
        expanded.add(member);
      }
    } else {
      expanded.add(name);
    }
  }

  if (combineAim && [...expanded].some((name) => AIM_MEMBER_KEY_SET.has(normalizeMachineNameKey(name)))) {
    for (const member of AIM_JUGGLER_MACHINE_NAMES) {
      expanded.add(member);
    }
  }
  if (combineHanabi && [...expanded].some((name) => HANABI_MEMBER_KEY_SET.has(normalizeMachineNameKey(name)))) {
    for (const member of HANABI_MACHINE_NAMES) {
      expanded.add(member);
    }
  }

  return {
    machineTouched,
    expandedNames: [...expanded],
  };
}

function resolveStoreRequestedMachines(options, loadedScope) {
  const rawAllMachineOptions = Array.isArray(loadedScope?.allMachineOptions)
    ? loadedScope.allMachineOptions
    : [];
  const allMachineOptions = rawAllMachineOptions.length > 0
    ? rawAllMachineOptions
    : (Array.isArray(loadedScope?.loadedMachineNames) ? loadedScope.loadedMachineNames : []).map(
        (name) => ({ name }),
      );
  const storeMachineOptionByName = new Map();
  const storeMachineOptionByCanonical = new Map();
  for (const option of allMachineOptions) {
    const name = String(option?.name ?? "").trim();
    if (!name) {
      continue;
    }
    storeMachineOptionByName.set(name, option);
    storeMachineOptionByCanonical.set(canonicalMachineName(name), option);
  }

  const { machineTouched, expandedNames } = expandRequestedMachineNames(options);
  if (!machineTouched && expandedNames.length === 0) {
    const periodMachines = filterMachinesForBacktestPeriod(allMachineOptions, {
      periodMode: options?.periodMode === "range" ? "range" : "recent",
      startDate: options?.startDate ?? "",
      endDate: options?.endDate ?? "",
      fallbackLatestDate: loadedScope?.storeLatestDate ?? loadedScope?.loadedEndDate ?? null,
    });
    return {
      machineTouched: false,
      resolvedOptions: periodMachines,
      resolvedNames: periodMachines.map((option) => option.name),
    };
  }

  const resolvedOptions = [];
  const seen = new Set();
  for (const rawName of expandedNames) {
    const option =
      storeMachineOptionByName.get(rawName) ??
      storeMachineOptionByCanonical.get(canonicalMachineName(rawName));
    if (option && !seen.has(option.name)) {
      seen.add(option.name);
      resolvedOptions.push(option);
    }
  }

  return {
    machineTouched,
    resolvedOptions,
    resolvedNames: resolvedOptions.map((option) => option.name),
  };
}

function resolveRequestedDateRange(options, anchorLatestDate) {
  const periodMode = options?.periodMode === "range" ? "range" : "recent";
  const recentDays = readPositiveInteger(options?.recentDays, DEFAULT_RECENT_DAYS);

  if (periodMode === "range") {
    let startDate = normalizeDateText(options?.startDate);
    let endDate = normalizeDateText(options?.endDate);
    if (startDate && !endDate) {
      endDate = startDate;
    } else if (!startDate && endDate) {
      startDate = endDate;
    }
    if (startDate && endDate) {
      return {
        startDate: startDate <= endDate ? startDate : endDate,
        endDate: startDate <= endDate ? endDate : startDate,
      };
    }
  }

  const normalizedLatest = normalizeDateText(anchorLatestDate);
  if (!normalizedLatest) {
    return null;
  }
  return {
    startDate: shiftDateText(normalizedLatest, -(recentDays - 1)),
    endDate: normalizedLatest,
  };
}

function normalizeOrderedKeys(values) {
  return [...new Set((Array.isArray(values) ? values : [values]).map((v) => String(v ?? "").trim()).filter(Boolean))];
}

function arraysEqual(left, right) {
  if (left.length !== right.length) {
    return false;
  }
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) {
      return false;
    }
  }
  return true;
}

export function canReaggregateBacktestOnClient(parsedOptions, loadedScope) {
  if (!loadedScope || !loadedScope.hasCompactSnapshots) {
    return false;
  }

  const loadedStartDate = normalizeDateText(loadedScope.loadedStartDate);
  const loadedEndDate = normalizeDateText(loadedScope.loadedEndDate);
  if (!loadedStartDate || !loadedEndDate) {
    return false;
  }

  const loadedLogicKeys = normalizeOrderedKeys(loadedScope.huntScoreLogicKeys);
  const nextLogicKeys = normalizeOrderedKeys(parsedOptions?.huntScoreLogicKeys);
  if (
    nextLogicKeys.length > 0 &&
    loadedLogicKeys.length > 0 &&
    !arraysEqual(loadedLogicKeys, nextLogicKeys)
  ) {
    return false;
  }

  if (
    normalizeDifferenceMode(parsedOptions?.scoreDifferenceMode) !==
    normalizeDifferenceMode(loadedScope.scoreDifferenceMode)
  ) {
    return false;
  }

  if (
    normalizeSettingEstimateMode(parsedOptions?.settingEstimateMode) !==
    normalizeSettingEstimateMode(loadedScope.settingEstimateMode)
  ) {
    return false;
  }

  if (
    normalizeBeamHikariNeoSpatialSelectionEnabled(parsedOptions?.beamHikariNeoSpatialSelection) !==
    Boolean(loadedScope.beamHikariNeoSpatialSelectionEnabled)
  ) {
    return false;
  }

  const loadedMachineNames = Array.isArray(loadedScope.loadedMachineNames)
    ? loadedScope.loadedMachineNames
    : [];
  const loadedMachineCanonicalSet = new Set(loadedMachineNames.map(canonicalMachineName));
  const { resolvedOptions, resolvedNames } = resolveStoreRequestedMachines(
    parsedOptions,
    loadedScope,
  );

  for (const machineName of resolvedNames) {
    if (!loadedMachineCanonicalSet.has(canonicalMachineName(machineName))) {
      return false;
    }
  }

  let anchorLatestDate = null;
  for (const option of resolvedOptions) {
    const machineLatest = normalizeDateText(option?.latestDate);
    if (machineLatest && (!anchorLatestDate || machineLatest > anchorLatestDate)) {
      anchorLatestDate = machineLatest;
    }
  }
  if (!anchorLatestDate) {
    anchorLatestDate = normalizeDateText(loadedScope.storeLatestDate) ?? loadedEndDate;
  }

  const requestedRange = resolveRequestedDateRange(parsedOptions, anchorLatestDate);
  if (!requestedRange?.startDate || !requestedRange?.endDate) {
    return false;
  }

  return requestedRange.startDate >= loadedStartDate && requestedRange.endDate <= loadedEndDate;
}

export function reaggregateBacktestOnClient(unpackedSnapshots, parsedOptions, loadedScope) {
  const safeSnapshots = Array.isArray(unpackedSnapshots) ? unpackedSnapshots : [];
  const { machineTouched, resolvedNames } = resolveStoreRequestedMachines(
    parsedOptions,
    loadedScope,
  );

  let snapshotsForRequest = safeSnapshots;
  if (machineTouched && resolvedNames.length === 0) {
    snapshotsForRequest = [];
  } else if (resolvedNames.length > 0) {
    const requestedCanonicalSet = new Set(resolvedNames.map(canonicalMachineName));
    snapshotsForRequest = safeSnapshots.filter((snapshot) =>
      (Array.isArray(snapshot?.rows) ? snapshot.rows : []).some((row) =>
        requestedCanonicalSet.has(canonicalMachineName(row?.machineName)),
      ),
    );
  }

  const backtest = {
    ...buildHuntScoreBacktestDetail(snapshotsForRequest, {
      ...parsedOptions,
      huntScoreLogicKeys: loadedScope.huntScoreLogicKeys,
      huntScoreLogics: loadedScope.huntScoreLogics,
      logicConditionMode:
        (loadedScope.huntScoreLogicKeys?.length ?? 0) > 1
          ? parsedOptions?.logicConditionMode
          : "sum",
      scoreDifferenceMode: loadedScope.scoreDifferenceMode,
      settingEstimateMode: loadedScope.settingEstimateMode,
      beamHikariNeoSpatialSelection: loadedScope.beamHikariNeoSpatialSelectionEnabled ? "on" : "",
      machineSlotCounts: loadedScope.machineSlotCounts,
      machineOrder: loadedScope.machineOrder,
    }),
    allMachineOptions: loadedScope.allMachineOptions ?? [],
    storeLatestDate: loadedScope.storeLatestDate ?? null,
    huntScoreLogic: loadedScope.huntScoreLogic ?? null,
  };

  return {
    backtest,
    rankingDateCount: snapshotsForRequest.length,
  };
}
