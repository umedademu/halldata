import { cache } from "react";

import { createHash, createHmac } from "node:crypto";

import { withEffectiveBonusCounts } from "./bonus-counts";
import {
  filterMachinesForBacktestPeriod,
  filterMachinesForTargetDate,
} from "./backtest-machine-period";
import { createEventFilters } from "./event-filters";
import {
  buildMachineEvaluationSettingsSignature,
  buildPrecomputedBacktestDataVersion,
  buildPrecomputedBacktestHistoryResetSignature,
  buildPrecomputedBacktestPayload,
  buildPrecomputedBacktestSnapshotPath,
  combinePrecomputedLogicSnapshots,
  filterPrecomputedSnapshotsForRequest,
  HUNT_SCORE_CACHE_VERSION,
  isPrecomputedBacktestPayloadValid,
  resolveFixedStoreHuntScoreLogic,
  unpackPrecomputedBacktestPayload,
} from "./backtest-precompute";
import {
  buildPrecomputedSnapshotCacheKey,
  buildStaticStoreEntryCacheKey,
  getSharedMemoryCache,
} from "./server-memory-cache";
import { compareCrossStoreBacktestRows } from "./cross-store-backtest-client";
import {
  CROSS_STORE_MACHINE_INDEX_PATH,
  CROSS_STORE_MACHINE_INDEX_VERSION,
  buildCrossStoreMachineIndexRecord,
  buildLightweightStaticStoreFromIndexRecord,
  isCrossStoreMachineIndexRecordFresh,
  mergeCrossStoreMachineIndexPayload,
} from "./cross-store-machine-index";
import {
  buildHuntScoreBacktestDetail,
  calculateBacktestScoreFilterMax,
  normalizeSettingDistribution,
  shouldShowSettingDistribution,
} from "./hunt-backtest";
import { packSnapshotsForClientBacktest } from "./hunt-backtest-client";
import {
  buildBoundaryGapFilters,
  buildConditionRequirementOptions,
  buildNextGapFilter,
  buildRankFilter,
  buildScoreFilter,
  buildScopedRankFilters,
  buildUpperGapFilter,
} from "./hunt-bookmark";
import {
  buildHuntRankingDateLoadRange,
  buildHuntRankingSnapshotDateRange,
} from "./hunt-ranking-date-range";
import {
  buildCombinedHuntScoreSnapshots,
  buildHuntScoreSnapshots,
  canonicalHuntScoreTargetMachineName,
  findHuntScoreStoreConfig,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  getHuntScoreLogicDetails,
  isHuntScoreTargetStore,
  listHuntScoreRankingDateOptions,
  listHuntScoreLogicOptions,
  listHuntScoreSourceMachineNames,
  listHuntScoreSourceMachineNamesForStoreMachines,
  listHuntScoreTargetMachineNames,
  listHuntScoreTargetMachineNamesForStoreMachines,
} from "./hunt-score";
import { isHuntJugglerMachine } from "./hunt-machine-display";
import { hasExpectedRbForHuntRankingRow } from "./hunt-ranking-expectations";
import {
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
  normalizeBeamHikariNeoSpatialSelectionEnabled,
  normalizeMachineEvaluationBacktestMode,
  normalizeMachineEvaluationDayMode,
} from "./machine-evaluation";
import {
  MY_HALL_CLOUD_DATA_VERSION,
  MY_HALL_CLOUD_INDEX_PATH,
  buildMyHallClientDataPath,
  normalizeMyHallClientId,
  normalizeMyHallStoreIds,
} from "./my-hall";
import {
  DEFAULT_SCHEDULED_FETCH_TIMEZONE,
  SCHEDULED_FETCH_CONFIG_PATH,
  SCHEDULED_FETCH_STATUS_PATH,
  SCHEDULED_FETCH_VERSION,
  normalizeScheduledFetchConfig,
  normalizeScheduledFetchStatus,
  normalizeScheduledFetchStoreIds,
  normalizeScheduledFetchTime,
  normalizeScheduledFetchTimestamp,
} from "./scheduled-fetch";
import {
  canonicalMachineName,
  normalizeDifferenceMode,
  listEquivalentMachineNames,
  selectDifferenceValue,
  withCanonicalMachineName,
} from "./machine-difference";
import { normalizeSettingEstimateMode } from "./setting-estimates";

const PAGE_SIZE = 1000;
const DEFAULT_FETCH_CACHE_TTL_MS = 0;
const HUNT_BACKTEST_DEFAULT_EVENT_FILTERS = {
  "Aパーク春日店": {
    dayTails: [0],
    weekdays: [0, 6],
  },
  "A-PARK屋形原": {
    dayTails: [0],
  },
  "Aパーク屋形原店": {
    dayTails: [0],
  },
  "SLOT玉屋222中尾": {
    dayTails: [2],
  },
  "玉屋中尾店": {
    dayTails: [2],
  },
};
const DEFAULT_HUNT_RANKING_LIMIT = 30;
const DEFAULT_HUNT_BACKTEST_RECENT_DAYS = 90;
const MACHINE_EVALUATION_HISTORY_WINDOW_DAYS = 60;
const HUNT_SCORE_INITIAL_CACHE_DAYS = 14;
const HUNT_SCORE_CACHE_PREFIX = `hunt-score-cache/v${HUNT_SCORE_CACHE_VERSION}`;
const DEFAULT_HUNT_RANK_REQUIRED = true;
const DEFAULT_HUNT_SCORE_REQUIRED = true;
const DEFAULT_HUNT_NEXT_GAP_REQUIRED = false;
const DAILY_SELECTION_MODE_MACHINE_TOP_NEXT_GAP = "machineTopNextGap";
const DEFAULT_CROSS_STORE_BACKTEST_LIMIT = 100;
const MAX_CROSS_STORE_BACKTEST_LIMIT = 300;
const DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS = 30;
const DEFAULT_CROSS_STORE_MIN_ACTUAL_ROWS = 10;
const DEFAULT_CROSS_STORE_MIN_MATCHED_DATES = 3;
const CROSS_STORE_BACKTEST_CONCURRENCY = 12;
const HUNT_SCORE_DATE_CACHE_CONCURRENCY = 12;
const CROSS_STORE_BACKTEST_WINDOW_BUFFER_DAYS = 35;
const CROSS_STORE_BACKTEST_NEXT_RESULT_BUFFER_DAYS = 7;
const HUNT_SCORE_ACTIVE_MACHINE_WINDOW_DAYS = 7;
const MACHINE_DETAIL_HUNT_SCORE_LOOKBACK_DAYS = 90;
const HUNT_SCORE_RANKING_DETAIL_MEMORY_CACHE_TTL_MS = 5 * 60 * 1000;
const STATIC_WEB_DATA_INDEX_MEMORY_CACHE_TTL_MS = 15 * 1000;
const CROSS_STORE_MACHINE_INDEX_MEMORY_CACHE_TTL_MS = 30 * 1000;
const STATIC_STORE_MEMORY_CACHE_TTL_MS = 5 * 60 * 1000;
const STATIC_STORE_MEMORY_CACHE_MAX_ENTRIES = 500;
const PRECOMPUTED_BACKTEST_MEMORY_CACHE_TTL_MS = 5 * 60 * 1000;
const PRECOMPUTED_BACKTEST_MEMORY_CACHE_MAX_ENTRIES = 180;
const PRECOMPUTED_BACKTEST_MEMORY_CACHE_MAX_ROWS = 1_500_000;
const MINREPO_PLACEHOLDER_DIFFERENCE_ABS_MAX = 1;
const MINREPO_PLACEHOLDER_DIFFERENCE_MIN_RECORDS = 4;
const MINREPO_PLACEHOLDER_DIFFERENCE_MIN_DAILY_RECORDS = 2;
const STORE_DAY_STATUS_CLOSED = "closed";
const DEFAULT_CROSS_STORE_MACHINE_NAMES = [
  "SアイムジャグラーＥＸ",
  "ネオアイムジャグラーEX",
  "マイジャグラーV",
  "ゴーゴージャグラー３",
  "ファンキージャグラー２ＫＴ",
  "ミスタージャグラー",
  "ジャグラーガールズSS",
  "ハッピージャグラーＶＩＩＩ",
  "ウルトラミラクルジャグラー",
];

function hasConfiguredMachineEvaluationSettings(machineEvaluationSettings = []) {
  return (Array.isArray(machineEvaluationSettings) ? machineEvaluationSettings : []).some((setting) =>
    Boolean(setting?.logicKey && setting?.conditionKey),
  );
}

function requireActiveConditionFilters(requirementOptions, filters = {}) {
  return {
    rankRequired: filters.hasRankFilter ? true : Boolean(requirementOptions.rankRequired),
    machineRankRequired: filters.hasMachineRankFilter
      ? true
      : Boolean(requirementOptions.machineRankRequired),
    selectedRankRequired: filters.hasSelectedRankFilter
      ? true
      : Boolean(requirementOptions.selectedRankRequired),
    scoreRequired: filters.hasScoreFilter ? true : Boolean(requirementOptions.scoreRequired),
    nextGapRequired: filters.hasNextGapFilter
      ? true
      : Boolean(requirementOptions.nextGapRequired),
    upperGapRequired: filters.hasUpperGapFilter
      ? true
      : Boolean(requirementOptions.upperGapRequired),
    machineNextGapRequired: filters.hasMachineNextGapFilter
      ? true
      : Boolean(requirementOptions.machineNextGapRequired),
    selectedNextGapRequired: filters.hasSelectedNextGapFilter
      ? true
      : Boolean(requirementOptions.selectedNextGapRequired),
    machineUpperGapRequired: filters.hasMachineUpperGapFilter
      ? true
      : Boolean(requirementOptions.machineUpperGapRequired),
    selectedUpperGapRequired: filters.hasSelectedUpperGapFilter
      ? true
      : Boolean(requirementOptions.selectedUpperGapRequired),
    machineEvaluationScoreRequired: filters.hasMachineEvaluationScoreFilter
      ? true
      : Boolean(requirementOptions.machineEvaluationScoreRequired),
    machineEvaluationRankRequired: filters.hasMachineEvaluationRankFilter
      ? true
      : Boolean(requirementOptions.machineEvaluationRankRequired),
    selectedMachineEvaluationRankRequired: filters.hasSelectedMachineEvaluationRankFilter
      ? true
      : Boolean(requirementOptions.selectedMachineEvaluationRankRequired),
    machineEvaluationNextGapRequired: filters.hasMachineEvaluationNextGapFilter
      ? true
      : Boolean(requirementOptions.machineEvaluationNextGapRequired),
    selectedMachineEvaluationNextGapRequired: filters.hasSelectedMachineEvaluationNextGapFilter
      ? true
      : Boolean(requirementOptions.selectedMachineEvaluationNextGapRequired),
    machineEvaluationUpperGapRequired: filters.hasMachineEvaluationUpperGapFilter
      ? true
      : Boolean(requirementOptions.machineEvaluationUpperGapRequired),
    selectedMachineEvaluationUpperGapRequired: filters.hasSelectedMachineEvaluationUpperGapFilter
      ? true
      : Boolean(requirementOptions.selectedMachineEvaluationUpperGapRequired),
  };
}

function buildMachineEvaluationConditionFilters(options = {}) {
  return {
    machineEvaluationScoreFilter: buildScoreFilter(
      options?.machineEvaluationScoreMin,
      options?.machineEvaluationScoreMax,
      100,
    ),
    machineEvaluationRankFilter: buildRankFilter(
      options?.machineEvaluationRankMin,
      options?.machineEvaluationRankMax,
    ),
    selectedMachineEvaluationRankFilter: buildRankFilter(
      options?.selectedMachineEvaluationRankMin,
      options?.selectedMachineEvaluationRankMax,
    ),
    machineEvaluationNextGapFilter: buildNextGapFilter(
      options?.machineEvaluationNextGapMin,
      options?.machineEvaluationNextGapMax,
    ),
    selectedMachineEvaluationNextGapFilter: buildNextGapFilter(
      options?.selectedMachineEvaluationNextGapMin,
      options?.selectedMachineEvaluationNextGapMax,
    ),
    machineEvaluationUpperGapFilter: buildUpperGapFilter(
      options?.machineEvaluationUpperGapMin,
      options?.machineEvaluationUpperGapMax,
    ),
    selectedMachineEvaluationUpperGapFilter: buildUpperGapFilter(
      options?.selectedMachineEvaluationUpperGapMin,
      options?.selectedMachineEvaluationUpperGapMax,
    ),
  };
}

const UNKNOWN_PREFECTURE_LABEL = "都道府県未設定";
const UNKNOWN_AREA_LABEL = "地域未設定";
const SLOT_KEY_SEPARATOR = "\u0000";
const COMBINED_MACHINE_GROUPS = [
  {
    groupName: "アイムジャグラーEX",
    machineNames: ["ネオアイムジャグラーEX", "SアイムジャグラーＥＸ"],
    optionKey: "combineAimJuggler",
    allowPartial: true,
    slotLabelPrefixes: {
      "ネオアイムジャグラーEX": "ネオアイム",
      "SアイムジャグラーＥＸ": "Sアイム",
    },
  },
  {
    groupName: "ハナビ",
    machineNames: ["新ハナビ", "スマスロ ハナビ"],
    optionKey: "combineHanabi",
    slotLabelPrefixes: {
      "新ハナビ": "新ハナビ",
      "スマスロ ハナビ": "スマスロハナビ",
    },
  },
];

let cachedFileSettingsPromise = null;

function getFetchCacheTtlMs() {
  const value = Number(process.env.HALLDATA_FETCH_CACHE_TTL_MS);
  return Number.isFinite(value) && value >= 0 ? value : DEFAULT_FETCH_CACHE_TTL_MS;
}

function getRowsCache() {
  if (!globalThis.__halldataRowsCache) {
    globalThis.__halldataRowsCache = new Map();
  }
  return globalThis.__halldataRowsCache;
}

function getStoreMachineSummariesCache() {
  if (!globalThis.__halldataStoreMachineSummariesCache) {
    globalThis.__halldataStoreMachineSummariesCache = new Map();
  }
  return globalThis.__halldataStoreMachineSummariesCache;
}

function getHuntScoreRankingDetailMemoryCache() {
  if (!globalThis.__halldataHuntScoreRankingDetailMemoryCache) {
    globalThis.__halldataHuntScoreRankingDetailMemoryCache = new Map();
  }
  return globalThis.__halldataHuntScoreRankingDetailMemoryCache;
}

function normalizeMachineNameForGrouping(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

function findCombinedMachineGroup(machineName) {
  const normalizedMachineName = normalizeMachineNameForGrouping(machineName);
  return (
    COMBINED_MACHINE_GROUPS.find(
      (group) => normalizeMachineNameForGrouping(group.groupName) === normalizedMachineName,
    ) ?? null
  );
}

function findCombinedMachineChildGroup(machineName) {
  const normalizedMachineName = normalizeMachineNameForGrouping(canonicalMachineName(machineName));
  return (
    COMBINED_MACHINE_GROUPS.find((group) =>
      group.machineNames.some(
        (candidateName) =>
          normalizeMachineNameForGrouping(canonicalMachineName(candidateName)) === normalizedMachineName,
      ),
    ) ?? null
  );
}

function combinedMachineGroupContainsName(group, machineName) {
  const normalizedMachineName = normalizeMachineNameForGrouping(canonicalMachineName(machineName));
  if (!group || !normalizedMachineName) {
    return false;
  }
  if (normalizeMachineNameForGrouping(group.groupName) === normalizeMachineNameForGrouping(machineName)) {
    return true;
  }
  return group.machineNames.some(
    (candidateName) =>
      normalizeMachineNameForGrouping(canonicalMachineName(candidateName)) === normalizedMachineName,
  );
}

function expandCombinedMachineNamesForOptions(machineNames, options = {}) {
  const expandedMachineNames = new Set(
    (Array.isArray(machineNames) ? machineNames : [machineNames])
      .map((machineName) => String(machineName ?? "").trim())
      .filter(Boolean),
  );

  for (const group of COMBINED_MACHINE_GROUPS) {
    if (!shouldCombineMachineGroupForOptions(group, machineNames, options)) {
      continue;
    }
    if (![...expandedMachineNames].some((machineName) => combinedMachineGroupContainsName(group, machineName))) {
      continue;
    }
    for (const machineName of group.machineNames) {
      expandedMachineNames.add(machineName);
    }
  }

  return [...expandedMachineNames];
}

function buildMachineSummaryByCanonicalName(machines) {
  return new Map(
    (Array.isArray(machines) ? machines : []).map((machine) => [
      normalizeMachineNameForGrouping(canonicalMachineName(machine.machineName)),
      machine,
    ]),
  );
}

function getAvailableCombinedMachineGroup(group, machinesByCanonicalName) {
  const childMachines = group.machineNames
    .map((machineName) =>
      machinesByCanonicalName.get(normalizeMachineNameForGrouping(canonicalMachineName(machineName))),
    )
    .filter(Boolean);

  const requiredChildCount = group.allowPartial === true ? 1 : group.machineNames.length;
  return childMachines.length >= requiredChildCount ? childMachines : null;
}

function filterLatestCombinedMachineChildren(childMachines) {
  const latestDate = (Array.isArray(childMachines) ? childMachines : [])
    .map((machine) => String(machine?.latestDate ?? "").trim())
    .filter(Boolean)
    .sort((left, right) => right.localeCompare(left))[0] ?? "";
  if (!latestDate) {
    return Array.isArray(childMachines) ? childMachines : [];
  }
  return childMachines.filter((machine) => String(machine?.latestDate ?? "").trim() === latestDate);
}

function calculateWeightedMachineAverage(machines, key) {
  let total = 0;
  let weightTotal = 0;

  for (const machine of machines) {
    const value = readNumber(machine?.[key]);
    const weight = Number(machine?.slotCount ?? 0);
    if (!Number.isFinite(value) || !Number.isFinite(weight) || weight <= 0) {
      continue;
    }
    total += value * weight;
    weightTotal += weight;
  }

  return weightTotal > 0 ? total / weightTotal : null;
}

function buildCombinedMachineSummary(group, childMachines) {
  const activeChildMachines = filterLatestCombinedMachineChildren(childMachines);
  const latestDate =
    activeChildMachines.reduce((latest, machine) => {
      const machineLatestDate = String(machine.latestDate ?? "").trim();
      if (!machineLatestDate) {
        return latest;
      }
      return !latest || machineLatestDate > latest ? machineLatestDate : latest;
    }, "") || null;

  return {
    machineName: group.groupName,
    slotCount: activeChildMachines.reduce((sum, machine) => sum + Number(machine.slotCount ?? 0), 0),
    latestDate,
    latestAverageDifference: calculateWeightedMachineAverage(activeChildMachines, "latestAverageDifference"),
    latestAverageGames: calculateWeightedMachineAverage(activeChildMachines, "latestAverageGames"),
    latestAveragePayout: calculateWeightedMachineAverage(activeChildMachines, "latestAveragePayout"),
    dataFile: null,
    isCombinedMachineGroup: true,
    childMachineNames: childMachines.map((machine) => machine.machineName),
  };
}

function withCombinedMachineEntries(machines) {
  const machinesByCanonicalName = buildMachineSummaryByCanonicalName(machines);
  const emittedMachineNames = new Set();
  const emittedGroupNames = new Set();
  const entries = [];

  for (const machine of machines) {
    const childGroup = findCombinedMachineChildGroup(machine.machineName);
    if (!childGroup) {
      entries.push(machine);
      continue;
    }

    const childMachines = getAvailableCombinedMachineGroup(childGroup, machinesByCanonicalName);
    if (!childMachines) {
      entries.push(machine);
      continue;
    }

    if (!emittedGroupNames.has(childGroup.groupName)) {
      entries.push(buildCombinedMachineSummary(childGroup, childMachines));
      emittedGroupNames.add(childGroup.groupName);
      for (const childMachine of childMachines) {
        const canonicalChildName = normalizeMachineNameForGrouping(canonicalMachineName(childMachine.machineName));
        entries.push({
          ...childMachine,
          isCombinedMachineChild: true,
          parentMachineName: childGroup.groupName,
        });
        emittedMachineNames.add(canonicalChildName);
      }
    }

    const canonicalMachine = normalizeMachineNameForGrouping(canonicalMachineName(machine.machineName));
    if (!emittedMachineNames.has(canonicalMachine)) {
      entries.push(machine);
    }
  }

  return entries;
}

function compareStoreMachineRows(left, right) {
  const leftIsJuggler = isHuntJugglerMachine(left.machineName);
  const rightIsJuggler = isHuntJugglerMachine(right.machineName);
  if (leftIsJuggler !== rightIsJuggler) {
    return leftIsJuggler ? -1 : 1;
  }

  if (leftIsJuggler && rightIsJuggler) {
    const leftSlotCount = Number(left.slotCount ?? 0);
    const rightSlotCount = Number(right.slotCount ?? 0);
    if (leftSlotCount !== rightSlotCount) {
      return rightSlotCount - leftSlotCount;
    }

    const leftLatestDate = String(left.latestDate ?? "");
    const rightLatestDate = String(right.latestDate ?? "");
    if (leftLatestDate !== rightLatestDate) {
      return rightLatestDate.localeCompare(leftLatestDate, "ja");
    }

    return String(left.machineName ?? "").localeCompare(String(right.machineName ?? ""), "ja");
  }

  return Number(left.originalIndex ?? 0) - Number(right.originalIndex ?? 0);
}

function sortStoreMachineEntries(machines) {
  const machineEntries = Array.isArray(machines) ? machines : [];
  const blocks = [];

  for (let index = 0; index < machineEntries.length; index += 1) {
    const machine = machineEntries[index];
    if (!machine?.isCombinedMachineGroup) {
      blocks.push({ lead: machine, rows: [machine], originalIndex: index });
      continue;
    }

    const rows = [machine];
    let nextIndex = index + 1;
    while (
      nextIndex < machineEntries.length &&
      machineEntries[nextIndex]?.isCombinedMachineChild &&
      machineEntries[nextIndex]?.parentMachineName === machine.machineName
    ) {
      rows.push(machineEntries[nextIndex]);
      nextIndex += 1;
    }
    blocks.push({ lead: machine, rows, originalIndex: index });
    index = nextIndex - 1;
  }

  return blocks
    .sort((left, right) =>
      compareStoreMachineRows(
        { ...left.lead, originalIndex: left.originalIndex },
        { ...right.lead, originalIndex: right.originalIndex },
      ),
    )
    .flatMap((block) => block.rows);
}

function parseCombinedSlotKey(slotKey) {
  const text = String(slotKey ?? "");
  const separatorIndex = text.indexOf(SLOT_KEY_SEPARATOR);
  if (separatorIndex < 0) {
    return {
      machineName: "",
      slotNumber: text,
    };
  }

  return {
    machineName: text.slice(0, separatorIndex),
    slotNumber: text.slice(separatorIndex + SLOT_KEY_SEPARATOR.length),
  };
}

function getCombinedMachineChildOrder(machineName) {
  const childGroup = findCombinedMachineChildGroup(machineName);
  if (!childGroup) {
    return Number.MAX_SAFE_INTEGER;
  }
  const normalizedMachineName = normalizeMachineNameForGrouping(canonicalMachineName(machineName));
  const index = childGroup.machineNames.findIndex(
    (candidateName) =>
      normalizeMachineNameForGrouping(canonicalMachineName(candidateName)) === normalizedMachineName,
  );
  return index >= 0 ? index : Number.MAX_SAFE_INTEGER;
}

function compareSlotKeys(left, right) {
  const leftSlot = parseCombinedSlotKey(left);
  const rightSlot = parseCombinedSlotKey(right);

  if (leftSlot.machineName || rightSlot.machineName) {
    return (
      getCombinedMachineChildOrder(leftSlot.machineName) -
        getCombinedMachineChildOrder(rightSlot.machineName) ||
      leftSlot.machineName.localeCompare(rightSlot.machineName, "ja") ||
      compareSlotNumbers(leftSlot.slotNumber, rightSlot.slotNumber)
    );
  }

  return compareSlotNumbers(left, right);
}

function getCombinedSlotLabel(machineName, slotNumber) {
  const childGroup = findCombinedMachineChildGroup(machineName);
  const canonicalName = canonicalMachineName(machineName);
  const prefix = childGroup?.slotLabelPrefixes?.[canonicalName] ?? canonicalName;
  return `${prefix} ${slotNumber}番台`;
}

function buildFetchCacheKey(tableName, params) {
  return JSON.stringify({
    tableName,
    params: Object.entries(params).sort(([left], [right]) => left.localeCompare(right)),
  });
}

async function readFallbackSettings() {
  if (cachedFileSettingsPromise !== null) {
    return cachedFileSettingsPromise;
  }

  cachedFileSettingsPromise = (async () => {
    const settings = {};

    const [{ default: fs }, pathModule, urlModule] = await Promise.all([
      import("node:fs"),
      import("node:path"),
      import("node:url"),
    ]);

    const currentDirectory = pathModule.dirname(urlModule.fileURLToPath(import.meta.url));
    const envCandidates = [
      pathModule.resolve(currentDirectory, "../../../env.local"),
      pathModule.resolve(currentDirectory, "../../../.env.local"),
      pathModule.resolve(currentDirectory, "../.env.local"),
    ];

    for (const candidate of envCandidates) {
      if (!fs.existsSync(candidate)) {
        continue;
      }

      const lines = fs.readFileSync(candidate, "utf8").split(/\r?\n/u);
      for (const rawLine of lines) {
        let line = rawLine.trim();
        if (!line || line.startsWith("#") || !line.includes("=")) {
          continue;
        }
        if (line.startsWith("export ")) {
          line = line.slice(7).trim();
        }

        const separatorIndex = line.indexOf("=");
        const name = line.slice(0, separatorIndex).trim();
        let value = line.slice(separatorIndex + 1).trim();
        if (
          value.length >= 2 &&
          ((value.startsWith('"') && value.endsWith('"')) ||
            (value.startsWith("'") && value.endsWith("'")))
        ) {
          value = value.slice(1, -1);
        }
        settings[name] = value;
      }
    }

    return settings;
  })();

  return cachedFileSettingsPromise;
}

async function readSetting(name, fallback = "") {
  const fallbackSettings = await readFallbackSettings();
  return process.env[name] || fallbackSettings[name] || fallback;
}

function buildUrlFromHost(host, protocol = "https") {
  const safeHost = String(host ?? "").trim();
  if (!safeHost) {
    return "";
  }
  return `${String(protocol || "https").replace(/:$/u, "")}://${safeHost}`.replace(/\/+$/u, "");
}

async function getRequestBaseUrl() {
  try {
    const { headers } = await import("next/headers");
    const headerList = await headers();
    return buildUrlFromHost(
      headerList.get("x-forwarded-host") || headerList.get("host"),
      headerList.get("x-forwarded-proto") || "https",
    );
  } catch {
    return "";
  }
}

async function getStaticWebDataBaseUrl() {
  const configuredBaseUrl =
    (await readSetting("CLOUDFLARE_R2_PUBLIC_BASE_URL")) ||
    (await readSetting("CLOUDFLARE_R2_PUBLIC_URL")) ||
    (await readSetting("HALLDATA_R2_PUBLIC_BASE_URL"));
  if (configuredBaseUrl) {
    return configuredBaseUrl.replace(/\/+$/u, "");
  }
  throw new Error("R2の公開URLが設定されていません。CLOUDFLARE_R2_PUBLIC_BASE_URL を設定してください。");
}

function normalizeStaticDataPath(relativePath) {
  return String(relativePath ?? "")
    .replace(/\\/gu, "/")
    .replace(/^\/+/u, "")
    .split("/")
    .filter((part) => part && part !== "." && part !== "..")
    .join("/");
}

async function readStaticJsonFromPublicUrl(relativePath) {
  const baseUrl = await getStaticWebDataBaseUrl();
  if (!baseUrl) {
    return null;
  }

  const normalizedPath = normalizeStaticDataPath(relativePath);
  if (!normalizedPath) {
    return null;
  }

  const url = new URL(normalizedPath, `${baseUrl}/`);
  try {
    const response = await fetch(url, { cache: "no-store" });
    if (response.status === 404) {
      return null;
    }
    if (!response.ok) {
      throw new Error(`R2のJsonを読み込めませんでした。(${response.status}) ${normalizedPath}`);
    }
    return response.json();
  } catch (error) {
    if (error instanceof Error) {
      throw error;
    }
    throw new Error(`R2のJsonを読み込めませんでした。${normalizedPath}`);
  }
}

async function readStaticWebDataPayload(relativePath) {
  const normalizedPath = normalizeStaticDataPath(relativePath);
  if (!normalizedPath) {
    return null;
  }

  return readStaticJsonFromPublicUrl(normalizedPath);
}

function hashText(value) {
  return createHash("sha1").update(String(value ?? ""), "utf8").digest("hex");
}

function hashJson(value) {
  return hashText(JSON.stringify(value));
}

function formatAmzDate(date) {
  return date.toISOString().replace(/[:-]|\.\d{3}/gu, "");
}

function formatDateStamp(date) {
  return date.toISOString().slice(0, 10).replaceAll("-", "");
}

function hmacSha256(key, value, encoding = undefined) {
  const digest = createHmac("sha256", key).update(value, "utf8");
  return encoding ? digest.digest(encoding) : digest.digest();
}

function buildR2SigningKey(secretAccessKey, dateStamp, region, service) {
  const dateKey = hmacSha256(`AWS4${secretAccessKey}`, dateStamp);
  const regionKey = hmacSha256(dateKey, region);
  const serviceKey = hmacSha256(regionKey, service);
  return hmacSha256(serviceKey, "aws4_request");
}

async function writeJsonToR2(relativePath, payload, options = {}) {
  const [
    endpoint,
    bucketName,
    accessKeyId,
    secretAccessKey,
  ] = await Promise.all([
    readSetting("CLOUDFLARE_R2_ENDPOINT"),
    readSetting("CLOUDFLARE_R2_BUCKET_NAME"),
    readSetting("CLOUDFLARE_R2_ACCESS_KEY_ID"),
    readSetting("CLOUDFLARE_R2_SECRET_ACCESS_KEY"),
  ]);
  const normalizedPath = normalizeStaticDataPath(relativePath);
  if (!endpoint || !bucketName || !accessKeyId || !secretAccessKey || !normalizedPath) {
    return false;
  }

  const endpointUrl = endpoint.replace(/\/+$/u, "");
  const url = new URL(`${bucketName}/${normalizedPath}`, `${endpointUrl}/`);
  const body = JSON.stringify(payload);
  const cacheControl = String(options.cacheControl ?? "").trim() || "public, max-age=31536000, immutable";
  const payloadHash = createHash("sha256").update(body, "utf8").digest("hex");
  const now = new Date();
  const amzDate = formatAmzDate(now);
  const dateStamp = formatDateStamp(now);
  const region = "auto";
  const service = "s3";
  const credentialScope = `${dateStamp}/${region}/${service}/aws4_request`;
  const signedHeaders = "host;x-amz-content-sha256;x-amz-date";
  const canonicalHeaders = [
    `host:${url.host}`,
    `x-amz-content-sha256:${payloadHash}`,
    `x-amz-date:${amzDate}`,
    "",
  ].join("\n");
  const canonicalRequest = [
    "PUT",
    url.pathname,
    "",
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    createHash("sha256").update(canonicalRequest, "utf8").digest("hex"),
  ].join("\n");
  const signature = hmacSha256(
    buildR2SigningKey(secretAccessKey, dateStamp, region, service),
    stringToSign,
    "hex",
  );
  const response = await fetch(url, {
    method: "PUT",
    headers: {
      authorization: `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
      "cache-control": cacheControl,
      "content-type": "application/json; charset=utf-8",
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    },
    body,
  });

  return response.ok;
}

async function readStaticWebDataIndex() {
  const indexCache = getSharedMemoryCache("staticWebDataIndex", {
    maxEntries: 2,
    ttlMs: STATIC_WEB_DATA_INDEX_MEMORY_CACHE_TTL_MS,
  });
  const cachedIndex = indexCache.get("index.json");
  if (cachedIndex !== undefined) {
    return cachedIndex;
  }

  const payload = await readStaticWebDataPayload("index.json");
  if (!payload || !Array.isArray(payload.stores)) {
    return null;
  }
  const indexValue = {
    stores: payload.stores.filter((store) => store && typeof store === "object"),
  };
  indexCache.set("index.json", indexValue);
  return indexValue;
}

function normalizeMyHallUpdatedAt(value) {
  const text = String(value ?? "").trim();
  return Number.isFinite(Date.parse(text)) ? text : new Date().toISOString();
}

function normalizeMyHallCloudClient(value) {
  if (!value || typeof value !== "object") {
    return null;
  }

  const clientId = normalizeMyHallClientId(value.clientId);
  if (!clientId) {
    return null;
  }
  return {
    clientId,
    storeIds: normalizeMyHallStoreIds(value.storeIds),
    updatedAt: String(value.updatedAt ?? "").trim(),
  };
}

function buildMyHallCloudIndex(clients) {
  const normalizedClients = (Array.isArray(clients) ? clients : [])
    .map(normalizeMyHallCloudClient)
    .filter(Boolean)
    .sort((left, right) => left.clientId.localeCompare(right.clientId, "ja"));
  const storeIds = normalizeMyHallStoreIds(
    normalizedClients.flatMap((client) => client.storeIds),
  );

  return {
    version: MY_HALL_CLOUD_DATA_VERSION,
    updatedAt: new Date().toISOString(),
    storeIds,
    clients: normalizedClients,
  };
}

export async function getCloudMyHallIndex() {
  const payload = await readStaticWebDataPayload(MY_HALL_CLOUD_INDEX_PATH);
  if (!payload || typeof payload !== "object") {
    return buildMyHallCloudIndex([]);
  }
  const clients = Array.isArray(payload.clients) ? payload.clients : [];
  return buildMyHallCloudIndex(clients);
}

export async function updateCloudMyHallClient(clientId, storeIds, updatedAt) {
  const normalizedClientId = normalizeMyHallClientId(clientId);
  const clientDataPath = buildMyHallClientDataPath(normalizedClientId);
  if (!normalizedClientId || !clientDataPath) {
    throw new Error("ブラウザー識別子を作成できませんでした。");
  }

  const clientPayload = {
    version: MY_HALL_CLOUD_DATA_VERSION,
    clientId: normalizedClientId,
    storeIds: normalizeMyHallStoreIds(storeIds),
    updatedAt: normalizeMyHallUpdatedAt(updatedAt),
  };
  const currentIndex = await getCloudMyHallIndex();
  const clientsById = new Map(
    currentIndex.clients.map((client) => [client.clientId, client]),
  );
  clientsById.set(normalizedClientId, {
    clientId: normalizedClientId,
    storeIds: clientPayload.storeIds,
    updatedAt: clientPayload.updatedAt,
  });
  const nextIndex = buildMyHallCloudIndex([...clientsById.values()]);

  const savedClient = await writeJsonToR2(clientDataPath, clientPayload, {
    cacheControl: "no-store",
  });
  const savedIndex = await writeJsonToR2(MY_HALL_CLOUD_INDEX_PATH, nextIndex, {
    cacheControl: "no-store",
  });
  if (!savedClient || !savedIndex) {
    throw new Error("マイホールの保存先が設定されていません。");
  }
  return nextIndex;
}

export async function getCloudScheduledFetchConfig() {
  const payload = await readStaticWebDataPayload(SCHEDULED_FETCH_CONFIG_PATH);
  return normalizeScheduledFetchConfig(payload);
}

export async function getCloudScheduledFetchStatus() {
  const payload = await readStaticWebDataPayload(SCHEDULED_FETCH_STATUS_PATH);
  return normalizeScheduledFetchStatus(payload);
}

export async function updateCloudScheduledFetchConfig(input = {}) {
  const current = await getCloudScheduledFetchConfig();
  const nextConfig = {
    version: SCHEDULED_FETCH_VERSION,
    enabled: typeof input.enabled === "boolean" ? input.enabled : current.enabled,
    scheduleTime: normalizeScheduledFetchTime(input.scheduleTime ?? current.scheduleTime),
    timezone: DEFAULT_SCHEDULED_FETCH_TIMEZONE,
    storeIds: normalizeScheduledFetchStoreIds(
      Array.isArray(input.storeIds) ? input.storeIds : current.storeIds,
    ),
    updatedAt: normalizeScheduledFetchTimestamp(input.updatedAt, new Date().toISOString()),
  };

  const saved = await writeJsonToR2(SCHEDULED_FETCH_CONFIG_PATH, nextConfig, {
    cacheControl: "no-store",
  });
  if (!saved) {
    throw new Error("定期取得設定の保存先が設定されていません。");
  }
  return nextConfig;
}

function staticStoreMatchesId(storeEntry, storeId) {
  const requestedStoreId = String(storeId ?? "").trim();
  if (!requestedStoreId) {
    return false;
  }
  if (String(storeEntry?.id ?? "").trim() === requestedStoreId) {
    return true;
  }
  return (Array.isArray(storeEntry?.legacyIds) ? storeEntry.legacyIds : [])
    .some((legacyId) => String(legacyId ?? "").trim() === requestedStoreId);
}

function readStaticStoreEntryIdentity(storeEntry) {
  return {
    id: String(storeEntry?.id ?? "").trim(),
    storeName: String(storeEntry?.storeName ?? "").trim(),
    storeUrl: String(storeEntry?.storeUrl ?? "").trim(),
    prefectureName: String(
      storeEntry?.prefectureName ?? storeEntry?.site7Prefecture ?? storeEntry?.site7_prefecture ?? "",
    ).trim(),
    areaName: String(storeEntry?.areaName ?? storeEntry?.site7Area ?? storeEntry?.site7_area ?? "").trim(),
  };
}

function hasOwnValue(source, key) {
  return source && typeof source === "object" && Object.hasOwn(source, key);
}

function readStaticEventArray(source, camelKey, snakeKey, fallbackSource = null) {
  if (hasOwnValue(source, camelKey)) {
    return source[camelKey];
  }
  if (hasOwnValue(source, snakeKey)) {
    return source[snakeKey];
  }
  if (fallbackSource) {
    return readStaticEventArray(fallbackSource, camelKey, snakeKey);
  }
  return [];
}

function readStaticEventFlag(source, camelKey, snakeKey, fallbackSource = null) {
  if (hasOwnValue(source, camelKey)) {
    return Boolean(source[camelKey]);
  }
  if (hasOwnValue(source, snakeKey)) {
    return Boolean(source[snakeKey]);
  }
  if (fallbackSource) {
    return readStaticEventFlag(fallbackSource, camelKey, snakeKey);
  }
  return false;
}

function buildStaticEventFields(source, fallbackSource = null) {
  return {
    eventDayTails: normalizeEventDayTails(
      readStaticEventArray(source, "eventDayTails", "event_day_tails", fallbackSource),
    ),
    eventZoro: readStaticEventFlag(source, "eventZoro", "event_zoro", fallbackSource),
    eventWeekdays: normalizeEventWeekdays(
      readStaticEventArray(source, "eventWeekdays", "event_weekdays", fallbackSource),
    ),
    eventMonthDays: normalizeEventMonthDays(
      readStaticEventArray(source, "eventMonthDays", "event_month_days", fallbackSource),
    ),
    eventSourceText: String(
      source?.eventSourceText ??
        source?.event_source_text ??
        fallbackSource?.eventSourceText ??
        fallbackSource?.event_source_text ??
        "",
    ).trim(),
  };
}

function normalizeStoreDayStatuses(source) {
  const rawStatuses = Array.isArray(source)
    ? source
    : Array.isArray(source?.storeDayStatuses)
      ? source.storeDayStatuses
      : Array.isArray(source?.store_day_statuses)
        ? source.store_day_statuses
        : [];
  const statusesByDate = new Map();

  for (const status of rawStatuses) {
    if (!status || typeof status !== "object") {
      continue;
    }
    const targetDate = normalizeDateInput(status.targetDate ?? status.target_date);
    const statusText = String(status.status ?? "").trim();
    if (!targetDate || !statusText) {
      continue;
    }
    const payload = {
      targetDate,
      status: statusText,
    };
    for (const [sourceKey, outputKey] of [
      ["source", "source"],
      ["reason", "reason"],
      ["checkedAt", "checkedAt"],
      ["checked_at", "checkedAt"],
      ["sourceUpdatedAt", "sourceUpdatedAt"],
      ["source_updated_at", "sourceUpdatedAt"],
    ]) {
      const value = String(status[sourceKey] ?? "").trim();
      if (value) {
        payload[outputKey] = value;
      }
    }
    for (const [sourceKey, outputKey] of [
      ["observedSlotCount", "observedSlotCount"],
      ["observed_slot_count", "observedSlotCount"],
      ["observedNoPlaySlotCount", "observedNoPlaySlotCount"],
      ["observed_no_play_slot_count", "observedNoPlaySlotCount"],
    ]) {
      const value = readNumber(status[sourceKey]);
      if (Number.isInteger(value) && value >= 0) {
        payload[outputKey] = value;
      }
    }
    statusesByDate.set(targetDate, payload);
  }

  return [...statusesByDate.values()].sort((left, right) =>
    String(right.targetDate).localeCompare(String(left.targetDate), "ja"),
  );
}

function storeDayStatusIsClosed(status) {
  return String(status?.status ?? "").trim().toLowerCase() === STORE_DAY_STATUS_CLOSED;
}

function readStaticStoreDayStatuses(staticStore) {
  return normalizeStoreDayStatuses(staticStore);
}

function findStaticStoreDayStatus(staticStore, targetDate) {
  const normalizedTargetDate = normalizeDateInput(targetDate);
  if (!normalizedTargetDate) {
    return null;
  }
  return readStaticStoreDayStatuses(staticStore)
    .find((status) => status.targetDate === normalizedTargetDate) ?? null;
}

function mergeStaticStoreEntryIdentity(payload, storeEntry) {
  if (!payload || typeof payload !== "object") {
    return payload;
  }
  const store = payload.store && typeof payload.store === "object" ? payload.store : {};
  const entry = readStaticStoreEntryIdentity(storeEntry);
  const payloadStatuses = normalizeStoreDayStatuses(payload);
  const entryStatuses = normalizeStoreDayStatuses(storeEntry);
  const storeDayStatuses = payloadStatuses.length > 0 ? payloadStatuses : entryStatuses;
  const closedDateCount = storeDayStatuses.filter(storeDayStatusIsClosed).length;
  return {
    ...payload,
    summary: {
      ...(payload.summary && typeof payload.summary === "object" ? payload.summary : {}),
      closedDateCount,
    },
    storeDayStatuses,
    store: {
      ...store,
      id: String(store.id ?? "").trim() || entry.id,
      storeName: String(store.storeName ?? "").trim() || entry.storeName,
      storeUrl: String(store.storeUrl ?? "").trim() || entry.storeUrl,
      prefectureName: String(store.prefectureName ?? "").trim() || entry.prefectureName,
      areaName: String(store.areaName ?? "").trim() || entry.areaName,
      ...buildStaticEventFields(store, storeEntry),
    },
  };
}

async function readStaticStoreByEntry(storeEntry) {
  if (!storeEntry) {
    return null;
  }

  if (!storeEntry.dataFile) {
    const entry = readStaticStoreEntryIdentity(storeEntry);
    return {
      version: 1,
      generatedAt: null,
      store: {
        ...entry,
        legacyIds: Array.isArray(storeEntry.legacyIds) ? storeEntry.legacyIds : [],
        ...buildStaticEventFields(storeEntry),
      },
      summary: {
        machineCount: 0,
        latestDate: null,
        recordCount: 0,
        closedDateCount: normalizeStoreDayStatuses(storeEntry).filter(storeDayStatusIsClosed).length,
      },
      storeDayStatuses: normalizeStoreDayStatuses(storeEntry),
      machines: [],
    };
  }

  const storeCache = getSharedMemoryCache("staticStoreByEntry", {
    maxEntries: STATIC_STORE_MEMORY_CACHE_MAX_ENTRIES,
    ttlMs: STATIC_STORE_MEMORY_CACHE_TTL_MS,
  });
  const storeCacheKey = buildStaticStoreEntryCacheKey(storeEntry);
  if (storeCacheKey) {
    const cachedStore = storeCache.get(storeCacheKey);
    if (cachedStore !== undefined) {
      return cachedStore;
    }
  }

  const payload = await readStaticWebDataPayload(String(storeEntry.dataFile));
  const merged =
    payload && typeof payload === "object" ? mergeStaticStoreEntryIdentity(payload, storeEntry) : null;
  if (merged && storeCacheKey) {
    storeCache.set(storeCacheKey, merged);
  }
  return merged;
}

async function readStaticStoreById(storeId) {
  const index = await readStaticWebDataIndex();
  const storeEntry = index?.stores.find((entry) => staticStoreMatchesId(entry, storeId));
  if (!index || !storeEntry) {
    return null;
  }

  return readStaticStoreByEntry(storeEntry);
}

function buildQuery(params) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === "") {
      continue;
    }
    query.set(key, String(value));
  }
  return query;
}

function buildMachineNameFilter(machineNames) {
  const uniqueMachineNames = [...new Set((Array.isArray(machineNames) ? machineNames : []).map((value) => String(value ?? "").trim()).filter(Boolean))];

  if (uniqueMachineNames.length === 0) {
    return {};
  }

  if (uniqueMachineNames.length === 1) {
    return {
      machine_name: `eq.${uniqueMachineNames[0]}`,
    };
  }

  return {
    or: `(${uniqueMachineNames.map((name) => `machine_name.eq.${name}`).join(",")})`,
  };
}

function readJsonObject(value) {
  if (!value) {
    return {};
  }

  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
    } catch {
      return {};
    }
  }

  return typeof value === "object" && !Array.isArray(value) ? value : {};
}

function readNumber(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }

  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function readPositiveInteger(value, fallbackValue) {
  const number = Number(value);
  return Number.isInteger(number) && number >= 1 ? number : fallbackValue;
}

function hasProvidedOption(options, key) {
  return (
    options &&
    typeof options === "object" &&
    Object.hasOwn(options, key) &&
    options[key] !== undefined
  );
}

function readPositiveIntegerOption(options, key, fallbackValue) {
  if (!hasProvidedOption(options, key)) {
    return fallbackValue;
  }
  return readPositiveInteger(options?.[key], null);
}

function readNumberOption(options, key, fallbackValue) {
  if (!hasProvidedOption(options, key)) {
    return fallbackValue;
  }
  return readNumber(options?.[key]);
}

function readNonNegativeInteger(value, fallbackValue) {
  const number = Number(value);
  return Number.isInteger(number) && number >= 0 ? number : fallbackValue;
}

function readOptionalNonNegativeInteger(value) {
  const text = String(value ?? "").trim();
  if (!text) {
    return null;
  }
  const number = Number(text);
  return Number.isInteger(number) && number >= 0 ? number : null;
}

function buildHuntScoreRankingDetailMemoryCacheKey({
  storeId,
  requestedDate,
  requestedLimit,
  differenceMode,
  settingEstimateMode,
  machineOptions,
} = {}) {
  return hashJson({
    version: HUNT_SCORE_CACHE_VERSION,
    storeId: String(storeId ?? "").trim(),
    requestedDate: String(requestedDate ?? "").trim(),
    requestedLimit: normalizeRankingLimit(requestedLimit),
    huntScoreLogicKey: "",
    differenceMode: normalizeDifferenceMode(differenceMode),
    settingEstimateMode: normalizeSettingEstimateMode(settingEstimateMode),
    machineOptions: {
      machineNames: splitOptionValues(machineOptions?.machineNames),
      machineTouched: normalizeMachineSelectionTouched(machineOptions?.machineTouched),
      huntScoreLogicKeys: [],
      subHuntScoreLogicKey: String(machineOptions?.subHuntScoreLogicKey ?? "").trim(),
      combineAimJuggler: normalizeEnabledOption(machineOptions?.combineAimJuggler, false),
      combineHanabi: normalizeEnabledOption(machineOptions?.combineHanabi, false),
      expectedRbOnly: machineOptions?.expectedRbOnly === true,
      fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true,
      targetDateOnly: machineOptions?.targetDateOnly === true,
      beamHikariNeoSpatialSelectionEnabled:
        normalizeBeamHikariNeoSpatialSelectionEnabled(
          machineOptions?.beamHikariNeoSpatialSelection,
        ),
      machineEvaluationDayMode: normalizeMachineEvaluationDayMode(
        machineOptions?.machineEvaluationDayMode,
      ),
      machineEvaluationSettings: machineOptions?.machineEvaluationSettings ?? {},
    },
  });
}

function readHuntScoreRankingDetailMemoryCache(cacheKey) {
  const cache = getHuntScoreRankingDetailMemoryCache();
  const cachedEntry = cache.get(cacheKey);
  if (!cachedEntry) {
    return undefined;
  }
  if (cachedEntry.expiresAt <= Date.now()) {
    cache.delete(cacheKey);
    return undefined;
  }
  return cachedEntry.value;
}

function writeHuntScoreRankingDetailMemoryCache(cacheKey, value) {
  const cache = getHuntScoreRankingDetailMemoryCache();
  cache.set(cacheKey, {
    value,
    expiresAt: Date.now() + HUNT_SCORE_RANKING_DETAIL_MEMORY_CACHE_TTL_MS,
  });
}

function normalizeDateInput(value) {
  const text = String(value ?? "").trim();
  return /^\d{4}-\d{2}-\d{2}$/u.test(text) ? text : null;
}

function shiftDateInput(value, days) {
  const dateText = normalizeDateInput(value);
  if (!dateText) {
    return null;
  }

  const date = new Date(
    Number(dateText.slice(0, 4)),
    Number(dateText.slice(5, 7)) - 1,
    Number(dateText.slice(8, 10)),
  );
  date.setDate(date.getDate() + days);
  const year = String(date.getFullYear()).padStart(4, "0");
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function normalizeDateRangeInput(dateRange = null) {
  const startDate = normalizeDateInput(dateRange?.startDate);
  const endDate = normalizeDateInput(dateRange?.endDate);

  if (!startDate && !endDate) {
    return null;
  }
  if (startDate && endDate && startDate > endDate) {
    return {
      startDate: endDate,
      endDate: startDate,
    };
  }

  return {
    startDate,
    endDate,
  };
}

function expandDateRangeForHuntScoreSource(dateRange = null) {
  const normalizedDateRange = normalizeDateRangeInput(dateRange);
  if (!normalizedDateRange) {
    return null;
  }

  return {
    ...normalizedDateRange,
    startDate: normalizedDateRange.startDate
      ? shiftDateInput(normalizedDateRange.startDate, -MACHINE_DETAIL_HUNT_SCORE_LOOKBACK_DAYS)
      : null,
  };
}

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

function normalizeEnabledOption(value, fallbackValue = true) {
  const values = splitOptionValues(value);
  if (values.length === 0) {
    return fallbackValue;
  }
  return values.includes("1") || values.includes("true") || values.includes("on");
}

function normalizeMachineSelectionTouched(value) {
  return value === true || value === "1" || value === "true" || value === "on";
}

function machineSelectionIncludesCombinedGroup(group, machineNames) {
  return splitOptionValues(machineNames).some(
    (machineName) =>
      normalizeMachineNameForGrouping(machineName) === normalizeMachineNameForGrouping(group.groupName),
  );
}

function shouldCombineMachineGroupForOptions(group, machineNames, options = {}) {
  const optionKey = String(group?.optionKey ?? "").trim();
  if (!optionKey) {
    return false;
  }
  if (machineSelectionIncludesCombinedGroup(group, machineNames)) {
    return true;
  }

  const optionValues = splitOptionValues(options?.[optionKey]);
  if (optionValues.length > 0) {
    return normalizeEnabledOption(options?.[optionKey], false);
  }

  return !normalizeMachineSelectionTouched(options?.machineTouched);
}

function normalizeDailySelectionMode(value) {
  return splitOptionValues(value).includes(DAILY_SELECTION_MODE_MACHINE_TOP_NEXT_GAP)
    ? DAILY_SELECTION_MODE_MACHINE_TOP_NEXT_GAP
    : "";
}

function normalizeInitialMachineSelection(machineNames, options = {}) {
  const machineTouched = normalizeMachineSelectionTouched(options?.machineTouched);
  if (!machineTouched) {
    return machineNames;
  }

  const machineNameSet = new Set(machineNames);
  const machineNameByCanonicalName = new Map(
    machineNames.map((machineName) => [canonicalMachineName(machineName), machineName]),
  );
  const selectedMachineNames = [];
  const selectedMachineNameSet = new Set();

  for (const requestedMachineName of expandCombinedMachineNamesForOptions(
    splitOptionValues(options?.machineNames),
    options,
  )) {
    const machineName = machineNameSet.has(requestedMachineName)
      ? requestedMachineName
      : machineNameByCanonicalName.get(canonicalMachineName(requestedMachineName));
    if (!machineName || selectedMachineNameSet.has(machineName)) {
      continue;
    }
    selectedMachineNameSet.add(machineName);
    selectedMachineNames.push(machineName);
  }

  return selectedMachineNames;
}

function detailRecordHasMeaningfulResult(record) {
  const effectiveRecord = withEffectiveBonusCounts(record);
  return ["difference_value", "bonus_difference_value", "games_count", "bb_count", "rb_count"].some((key) =>
    Number.isFinite(readNumber(effectiveRecord?.[key])),
  );
}

function detailRecordHasMeaningfulNonDifferenceResult(record) {
  const effectiveRecord = withEffectiveBonusCounts(record);
  return ["bonus_difference_value", "games_count", "bb_count", "rb_count"].some((key) =>
    Number.isFinite(readNumber(effectiveRecord?.[key])),
  );
}

function hasSite7DifferenceSource(record) {
  return String(record?.site7_difference_source ?? record?.site7DifferenceSource ?? "")
    .trim()
    .toLowerCase() === "graph";
}

function isMinrepoDifferenceRecord(record) {
  return !isSite7Record(record) && !hasSite7DifferenceSource(record);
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
    (readNumber(effectiveRecord?.games_count) ?? 0) > 0 ||
    (readNumber(effectiveRecord?.bb_count) ?? 0) > 0 ||
    (readNumber(effectiveRecord?.rb_count) ?? 0) > 0
  );
}

function buildMinrepoPlaceholderJugglerTargets(rows) {
  const statsByMachineName = new Map();
  const statsByMachineDate = new Map();

  for (const row of Array.isArray(rows) ? rows : []) {
    const machineName = canonicalMachineName(row?.machine_name);
    if (!machineName || !isHuntJugglerMachine(machineName) || !isMinrepoDifferenceRecord(row)) {
      continue;
    }

    const differenceValue = readNumber(row?.difference_value);
    if (!Number.isFinite(differenceValue)) {
      continue;
    }

    const isPlaceholder = isPlaceholderDifferenceValue(differenceValue);
    const hasMeaningful = detailRecordHasMeaningfulNonDifferenceResult(row);
    const hasActivePlay = detailRecordHasActivePlay(row);

    const machineStats = statsByMachineName.get(machineName) ?? {
      finiteCount: 0,
      placeholderCount: 0,
      meaningfulCount: 0,
    };
    machineStats.finiteCount += 1;
    if (isPlaceholder) {
      machineStats.placeholderCount += 1;
    }
    if (hasMeaningful) {
      machineStats.meaningfulCount += 1;
    }
    statsByMachineName.set(machineName, machineStats);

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

  const machineNames = new Set();
  for (const [machineName, stats] of statsByMachineName.entries()) {
    if (
      stats.finiteCount >= MINREPO_PLACEHOLDER_DIFFERENCE_MIN_RECORDS &&
      stats.finiteCount === stats.placeholderCount &&
      stats.meaningfulCount > 0
    ) {
      machineNames.add(machineName);
    }
  }

  const machineDates = new Set();
  for (const [dayKey, stats] of statsByMachineDate.entries()) {
    if (
      stats.finiteCount >= MINREPO_PLACEHOLDER_DIFFERENCE_MIN_DAILY_RECORDS &&
      stats.finiteCount === stats.placeholderCount &&
      stats.meaningfulCount > 0 &&
      stats.activePlayCount > 0
    ) {
      machineDates.add(dayKey);
    }
  }

  return { machineNames, machineDates };
}

function clearDifferenceDerivedJugglerFields(row) {
  const rawDifferenceValue = readNumber(row?.raw_difference_value ?? row?.difference_value);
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
}

export function applyMinrepoPlaceholderJugglerFallback(rows) {
  const { machineNames, machineDates } = buildMinrepoPlaceholderJugglerTargets(rows);
  if (machineNames.size === 0 && machineDates.size === 0) {
    return rows;
  }

  return rows.map((row) => {
    const machineName = canonicalMachineName(row?.machine_name);
    if (!machineName || !isMinrepoDifferenceRecord(row)) {
      return row;
    }
    const targetDate = String(row?.target_date ?? "").trim();
    const isTarget =
      machineNames.has(machineName) ||
      (targetDate && machineDates.has(`${machineName}\u0000${targetDate}`));
    return isTarget ? clearDifferenceDerivedJugglerFields(row) : row;
  });
}

function buildRawRowsFromMachineDailyDetailRows(rows) {
  const expandedRows = [];

  for (const row of rows) {
    const machineName = String(row.machine_name ?? "").trim();
    const targetDate = String(row.target_date ?? "").trim();
    const recordsBySlot = readJsonObject(row.records_by_slot);
    if (!machineName || !targetDate) {
      continue;
    }

    for (const [slotNumber, record] of Object.entries(recordsBySlot)) {
      expandedRows.push(withEffectiveBonusCounts({
        machine_name: machineName,
        target_date: targetDate,
        slot_number: String(slotNumber ?? "").trim(),
        raw_difference_value: readNumber(record?.raw_difference_value),
        difference_value: record?.difference_value ?? null,
        bonus_difference_value: record?.bonus_difference_value ?? null,
        games_count: record?.games_count ?? null,
        payout_rate: record?.payout_rate ?? null,
        bb_count: record?.bb_count ?? null,
        rb_count: record?.rb_count ?? null,
        setting_estimate_average: record?.setting_estimate_average ?? null,
        setting_estimate_status: String(record?.setting_estimate_status ?? "").trim() || null,
        setting_estimate_source: String(record?.setting_estimate_source ?? "").trim() || null,
        setting_estimate_version: record?.setting_estimate_version ?? null,
        setting_estimate_grape_average: record?.setting_estimate_grape_average ?? null,
        setting_estimate_grape_status: String(record?.setting_estimate_grape_status ?? "").trim() || null,
        setting_estimate_grape_source: String(record?.setting_estimate_grape_source ?? "").trim() || null,
        setting_estimate_grape_version: record?.setting_estimate_grape_version ?? null,
        estimated_difference_value: record?.estimated_difference_value ?? null,
        estimated_difference_status: String(record?.estimated_difference_status ?? "").trim() || null,
        estimated_difference_source: String(record?.estimated_difference_source ?? "").trim() || null,
        estimated_difference_version: record?.estimated_difference_version ?? null,
        estimated_grape_count: record?.estimated_grape_count ?? null,
        estimated_grape_denominator: record?.estimated_grape_denominator ?? null,
        estimated_grape_probability: record?.estimated_grape_probability ?? null,
        estimated_grape_status: String(record?.estimated_grape_status ?? "").trim() || null,
        estimated_grape_source: String(record?.estimated_grape_source ?? "").trim() || null,
        estimated_grape_version: record?.estimated_grape_version ?? null,
        combined_ratio_text: record?.combined_ratio_text ?? null,
        bb_ratio_text: record?.bb_ratio_text ?? null,
        rb_ratio_text: record?.rb_ratio_text ?? null,
        at_count: record?.at_count ?? null,
        at_display_slot: record?.at_display_slot ?? null,
        at_source: record?.at_source ?? null,
        at_fetched_at: record?.at_fetched_at ?? null,
        site7_difference_source: String(record?.site7_difference_source ?? record?.site7DifferenceSource ?? "").trim() || null,
      }));
    }
  }

  return applyMinrepoPlaceholderJugglerFallback(expandedRows);
}

function dailyDetailRowHasMeaningfulResult(row) {
  const averageDifference = readNumber(row?.average_difference);
  const averageGames = readNumber(row?.average_games);
  if (Number.isFinite(averageDifference) || Number.isFinite(averageGames)) {
    return true;
  }

  const recordsBySlot = readJsonObject(row?.records_by_slot);
  return Object.values(recordsBySlot).some((record) => detailRecordHasMeaningfulResult(record));
}

async function fetchHuntScoreSourceRows(resultsTable, machineDailyDetailsTable, storeId, storeName) {
  const huntScoreMachineNames = [
    ...new Set(
      listHuntScoreSourceMachineNames(storeName).flatMap((name) => listEquivalentMachineNames(name)),
    ),
  ];

  if (huntScoreMachineNames.length === 0) {
    return {
      targetRows: [],
      storeRows: [],
    };
  }

  try {
    const [targetMachineRows, storeDateRows] = await Promise.all([
      fetchAllRows(machineDailyDetailsTable, {
        select: "machine_name,target_date,records_by_slot",
        store_id: `eq.${storeId}`,
        ...buildMachineNameFilter(huntScoreMachineNames),
        order: "target_date.desc,machine_name.asc",
      }),
      fetchAllRows(machineDailyDetailsTable, {
        select: "target_date,average_difference,average_games,records_by_slot",
        store_id: `eq.${storeId}`,
        order: "target_date.desc",
      }),
    ]);

    if (targetMachineRows.length > 0) {
      const targetRows = buildRawRowsFromMachineDailyDetailRows(targetMachineRows).map(
        withCanonicalMachineName,
      );
      const storeRows = [
        ...new Set(
          storeDateRows
            .filter((row) => dailyDetailRowHasMeaningfulResult(row))
            .map((row) => String(row.target_date ?? "").trim())
            .filter(Boolean),
        ),
      ].map((targetDate) => ({
        target_date: targetDate,
        difference_value: 0,
      }));
      return {
        targetRows,
        storeRows,
      };
    }
  } catch (error) {
    if (
      !(error instanceof Error) ||
      (!error.message.includes("(400)") &&
        !error.message.includes("(404)") &&
        !error.message.includes("(500)"))
    ) {
      throw error;
    }
  }

  const [fetchedTargetRows, fetchedStoreRows] = await Promise.all([
    fetchAllRows(resultsTable, {
      select:
        "store_id,machine_name,target_date,slot_number,difference_value,bonus_difference_value,games_count,payout_rate,bb_count,rb_count,combined_ratio_text,bb_ratio_text,rb_ratio_text",
      store_id: `eq.${storeId}`,
      ...buildMachineNameFilter(huntScoreMachineNames),
      order: "target_date.desc,slot_number.asc",
    }),
    fetchAllRows(resultsTable, {
      select: "target_date,difference_value,games_count,bb_count,rb_count",
      store_id: `eq.${storeId}`,
    }),
  ]);

  return {
    targetRows: applyMinrepoPlaceholderJugglerFallback(
      fetchedTargetRows.map(withCanonicalMachineName),
    ),
    storeRows: fetchedStoreRows,
  };
}

function normalizeStoreUrl(value) {
  const text = String(value ?? "").trim();
  if (!text) {
    throw new Error("店舗URLを入力してください。");
  }

  let parsedUrl;
  try {
    parsedUrl = new URL(text);
  } catch {
    throw new Error("店舗URLは http:// または https:// から入力してください。");
  }

  if (!["http:", "https:"].includes(parsedUrl.protocol) || !parsedUrl.hostname) {
    throw new Error("店舗URLは http:// または https:// から入力してください。");
  }

  if (parsedUrl.pathname !== "/") {
    parsedUrl.pathname = parsedUrl.pathname.replace(/\/+$/u, "") + "/";
  }
  parsedUrl.hash = "";
  return parsedUrl.toString();
}

function clearRowsCache() {
  globalThis.__halldataRowsCache?.clear();
  globalThis.__halldataStoreMachineSummariesCache?.clear();
}

function normalizeEventDayTails(value) {
  const sourceValues = Array.isArray(value) ? value : [];
  return [...new Set(sourceValues)]
    .map((item) => Number(item))
    .filter((item) => Number.isInteger(item) && item >= 0 && item <= 9)
    .sort((left, right) => left - right);
}

function normalizeEventWeekdays(value) {
  const sourceValues = Array.isArray(value) ? value : [];
  return [...new Set(sourceValues)]
    .map((item) => Number(item))
    .filter((item) => Number.isInteger(item) && item >= 0 && item <= 6)
    .sort((left, right) => left - right);
}

function normalizeEventMonthDays(value) {
  const sourceValues = Array.isArray(value) ? value : [];
  return [...new Set(sourceValues)]
    .map((item) => Number(item))
    .filter((item) => Number.isInteger(item) && item >= 1 && item <= 31)
    .sort((left, right) => left - right);
}

function buildEventFiltersFromStore(store) {
  return createEventFilters(
    normalizeEventDayTails(store?.event_day_tails),
    Boolean(store?.event_zoro),
    normalizeEventWeekdays(store?.event_weekdays),
    normalizeEventMonthDays(store?.event_month_days),
  );
}

async function fetchStoreEventRows(storesTable, storeId) {
  try {
    return await fetchAllRows(storesTable, {
      select: "id,store_name,store_url,event_day_tails,event_zoro,event_weekdays,event_month_days",
      id: `eq.${storeId}`,
    });
  } catch (error) {
    if (!(error instanceof Error) || !error.message.includes("(400)")) {
      throw error;
    }
    try {
      return await fetchAllRows(storesTable, {
        select: "id,store_name,store_url,event_day_tails,event_zoro,event_weekdays",
        id: `eq.${storeId}`,
      });
    } catch (fallbackError) {
      if (!(fallbackError instanceof Error) || !fallbackError.message.includes("(400)")) {
        throw fallbackError;
      }
      return fetchAllRows(storesTable, {
        select: "id,store_name,store_url,event_day_tails,event_zoro",
        id: `eq.${storeId}`,
      });
    }
  }
}

async function fetchAllRowsUncached(tableName, params) {
  throw new Error("表示用JSONが見つかりません。GUIアプリでWeb表示用データを生成してください。");
}

async function fetchAllRows(tableName, params) {
  const cacheTtlMs = getFetchCacheTtlMs();
  if (cacheTtlMs === 0) {
    return fetchAllRowsUncached(tableName, params);
  }

  const cacheKey = buildFetchCacheKey(tableName, params);
  const rowsCache = getRowsCache();
  const cachedEntry = rowsCache.get(cacheKey);
  const now = Date.now();

  if (cachedEntry?.rows && cachedEntry.expiresAt > now) {
    return cachedEntry.rows;
  }
  if (cachedEntry?.promise && cachedEntry.expiresAt > now) {
    return cachedEntry.promise;
  }

  const promise = fetchAllRowsUncached(tableName, params)
    .then((rows) => {
      rowsCache.set(cacheKey, {
        rows,
        expiresAt: Date.now() + cacheTtlMs,
      });
      return rows;
    })
    .catch((error) => {
      rowsCache.delete(cacheKey);
      throw error;
    });

  rowsCache.set(cacheKey, {
    promise,
    expiresAt: now + cacheTtlMs,
  });

  return promise;
}

function average(values) {
  const numericValues = values.filter((value) => typeof value === "number" && Number.isFinite(value));
  if (numericValues.length === 0) {
    return null;
  }
  const total = numericValues.reduce((sum, value) => sum + value, 0);
  return total / numericValues.length;
}

function compareSlotNumbers(left, right) {
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  const leftIsNumber = Number.isFinite(leftNumber);
  const rightIsNumber = Number.isFinite(rightNumber);

  if (leftIsNumber && rightIsNumber) {
    return leftNumber - rightNumber;
  }

  return String(left).localeCompare(String(right), "ja");
}

function readDefaultDifferenceValue(row, machineName = "") {
  return readNumber(selectDifferenceValue(row, "minrepo", machineName || row?.machine_name));
}

function buildMachineLatestSummaries(rows) {
  const buckets = new Map();
  let latestDate = null;

  for (const row of rows) {
    if (latestDate === null || row.target_date > latestDate) {
      latestDate = row.target_date;
    }

    const key = row.machine_name;
    const bucket = buckets.get(key);
    if (!bucket || row.target_date > bucket.latestDate) {
      buckets.set(key, {
        machineName: row.machine_name,
        slots: new Set(),
        rows: [],
        latestDate: row.target_date,
      });
    }

    const currentBucket = buckets.get(key);
    if (row.target_date !== currentBucket.latestDate) {
      continue;
    }

    currentBucket.rows.push(row);
    currentBucket.slots.add(row.slot_number);
  }

  const machines = [...buckets.values()]
    .map((bucket) => {
      const latestRows = bucket.rows;
      return {
        machineName: bucket.machineName,
        slotCount: bucket.slots.size,
        latestDate: bucket.latestDate,
        latestAverageDifference: average(
          latestRows.map((row) => readDefaultDifferenceValue(row, bucket.machineName)),
        ),
        latestAverageGames: average(latestRows.map((row) => row.games_count)),
        latestAveragePayout: average(latestRows.map((row) => row.payout_rate)),
      };
    })
    .sort((left, right) => {
      if (left.latestDate !== right.latestDate) {
        return right.latestDate.localeCompare(left.latestDate, "ja");
      }
      if (left.slotCount !== right.slotCount) {
        return right.slotCount - left.slotCount;
      }
      return left.machineName.localeCompare(right.machineName, "ja");
    });

  return {
    latestDate,
    machines,
  };
}

function buildStoreSummary(store, machineSummaries) {
  return {
    id: store.id,
    storeName: store.store_name,
    storeUrl: store.store_url,
    machineCount: machineSummaries.length,
    latestDate:
      machineSummaries.reduce((currentLatestDate, machine) => {
        if (!machine.latestDate) {
          return currentLatestDate;
        }
        if (currentLatestDate === null || machine.latestDate > currentLatestDate) {
          return machine.latestDate;
        }
        return currentLatestDate;
      }, null) ?? null,
  };
}

function buildMachineSummaryResultFromSummaryRows(rows) {
  const machines = rows
    .map((row) => ({
      machineName: String(row.machine_name ?? "").trim(),
      slotCount: Number(row.slot_count ?? 0),
      latestDate: row.latest_date ? String(row.latest_date) : null,
      latestAverageDifference:
        row.average_difference === null || row.average_difference === undefined
          ? null
          : Number(row.average_difference),
      latestAverageGames:
        row.average_games === null || row.average_games === undefined
          ? null
          : Number(row.average_games),
      latestAveragePayout:
        row.average_payout === null || row.average_payout === undefined
          ? null
          : Number(row.average_payout),
    }))
    .filter((machine) => machine.machineName && machine.latestDate)
    .sort((left, right) => {
      if (left.latestDate !== right.latestDate) {
        return right.latestDate.localeCompare(left.latestDate, "ja");
      }
      if (left.slotCount !== right.slotCount) {
        return right.slotCount - left.slotCount;
      }
      return left.machineName.localeCompare(right.machineName, "ja");
    });

  return {
    latestDate:
      machines.reduce((currentLatestDate, machine) => {
        if (!machine.latestDate) {
          return currentLatestDate;
        }
        if (currentLatestDate === null || machine.latestDate > currentLatestDate) {
          return machine.latestDate;
        }
        return currentLatestDate;
      }, null) ?? null,
    machines,
  };
}

function buildMachineDetailFromDailyRows(rows) {
  const slotNumbersSet = new Set();
  const dateRows = [];
  const allDifferenceValues = [];
  const allGamesValues = [];
  const allPayoutValues = [];
  const bestWorstCandidates = [];
  let recordCount = 0;

  const sortedRows = [...rows].sort((left, right) => {
    return String(right.target_date ?? "").localeCompare(String(left.target_date ?? ""), "ja");
  });

  for (const row of sortedRows) {
    const date = String(row.target_date ?? "").trim();
    const machineName = String(row.machine_name ?? "").trim();
    if (!date || !machineName) {
      continue;
    }

    const sourceRecords = readJsonObject(row.records_by_slot);
    const recordsBySlot = {};
    const dailyDifferenceValues = [];

    for (const slotNumber of Object.keys(sourceRecords).sort(compareSlotNumbers)) {
      const sourceRecord = sourceRecords[slotNumber] ?? {};
      const record = withCanonicalMachineName(withEffectiveBonusCounts({
        machine_name: machineName,
        target_date: date,
        slot_number: slotNumber,
        difference_value: sourceRecord.difference_value ?? null,
        bonus_difference_value: sourceRecord.bonus_difference_value ?? null,
        games_count: sourceRecord.games_count ?? null,
        payout_rate: sourceRecord.payout_rate ?? null,
        bb_count: sourceRecord.bb_count ?? null,
        rb_count: sourceRecord.rb_count ?? null,
        setting_estimate_average: sourceRecord.setting_estimate_average ?? null,
        setting_estimate_status: String(sourceRecord.setting_estimate_status ?? "").trim() || null,
        setting_estimate_source: String(sourceRecord.setting_estimate_source ?? "").trim() || null,
        setting_estimate_version: sourceRecord.setting_estimate_version ?? null,
        setting_estimate_grape_average: sourceRecord.setting_estimate_grape_average ?? null,
        setting_estimate_grape_status: String(sourceRecord.setting_estimate_grape_status ?? "").trim() || null,
        setting_estimate_grape_source: String(sourceRecord.setting_estimate_grape_source ?? "").trim() || null,
        setting_estimate_grape_version: sourceRecord.setting_estimate_grape_version ?? null,
        estimated_difference_value: sourceRecord.estimated_difference_value ?? null,
        estimated_difference_status: String(sourceRecord.estimated_difference_status ?? "").trim() || null,
        estimated_difference_source: String(sourceRecord.estimated_difference_source ?? "").trim() || null,
        estimated_difference_version: sourceRecord.estimated_difference_version ?? null,
        estimated_grape_count: sourceRecord.estimated_grape_count ?? null,
        estimated_grape_denominator: sourceRecord.estimated_grape_denominator ?? null,
        estimated_grape_probability: sourceRecord.estimated_grape_probability ?? null,
        estimated_grape_status: String(sourceRecord.estimated_grape_status ?? "").trim() || null,
        estimated_grape_source: String(sourceRecord.estimated_grape_source ?? "").trim() || null,
        estimated_grape_version: sourceRecord.estimated_grape_version ?? null,
        combined_ratio_text: sourceRecord.combined_ratio_text ?? null,
        bb_ratio_text: sourceRecord.bb_ratio_text ?? null,
        rb_ratio_text: sourceRecord.rb_ratio_text ?? null,
        at_count: sourceRecord.at_count ?? null,
        at_display_slot: sourceRecord.at_display_slot ?? null,
        at_source: sourceRecord.at_source ?? null,
        at_fetched_at: sourceRecord.at_fetched_at ?? null,
        data_source: String(sourceRecord.data_source ?? "").trim() || null,
        site7_difference_source:
          String(sourceRecord.site7_difference_source ?? sourceRecord.site7DifferenceSource ?? "").trim() || null,
        site7_fetched_at: readSite7FetchedAt(sourceRecord),
      }));
      recordsBySlot[slotNumber] = record;
      slotNumbersSet.add(slotNumber);
      recordCount += 1;

      const defaultDifferenceValue = readDefaultDifferenceValue(record, machineName);
      if (Number.isFinite(defaultDifferenceValue)) {
        allDifferenceValues.push(defaultDifferenceValue);
        dailyDifferenceValues.push(defaultDifferenceValue);
      }
      if (typeof record.games_count === "number" && Number.isFinite(record.games_count)) {
        allGamesValues.push(record.games_count);
      }
      if (typeof record.payout_rate === "number" && Number.isFinite(record.payout_rate)) {
        allPayoutValues.push(record.payout_rate);
      }
    }

    dateRows.push({
      date,
      recordsBySlot,
      hasSite7Data: Object.values(recordsBySlot).some(isSite7Record),
      site7FetchedAt: latestSite7FetchedAt(Object.values(recordsBySlot)),
    });

    const storedAverageDifference =
      row.average_difference === null || row.average_difference === undefined
        ? null
        : Number(row.average_difference);
    const dailyAverageDifference = Number.isFinite(storedAverageDifference)
      ? storedAverageDifference
      : average(dailyDifferenceValues);
    if (typeof dailyAverageDifference === "number" && Number.isFinite(dailyAverageDifference)) {
      bestWorstCandidates.push({
        date,
        value: dailyAverageDifference,
      });
    }
  }

  const slotNumbers = [...slotNumbersSet].sort(compareSlotNumbers);
  const dates = dateRows.map((row) => row.date);
  bestWorstCandidates.sort((left, right) => right.value - left.value);

  return {
    slotNumbers,
    dateRows,
    summary: {
      slotCount: slotNumbers.length,
      dayCount: dateRows.length,
      recordCount,
      startDate: dates.at(-1) ?? null,
      endDate: dates[0] ?? null,
      averageDifference: average(allDifferenceValues),
      averageGames: average(allGamesValues),
      averagePayout: average(allPayoutValues),
      bestDay: bestWorstCandidates[0] ?? null,
      worstDay: bestWorstCandidates.at(-1) ?? null,
    },
  };
}

function buildMachineDetail(rows) {
  const slots = new Set();
  const slotLabels = {};
  const recordsByDate = new Map();
  const dailyDifferences = new Map();
  const machineNames = [
    ...new Set(
      rows
        .map((row) => String(row.machine_name ?? "").trim())
        .filter(Boolean),
    ),
  ];
  const useMachineSlotLabels = machineNames.length > 1;

  for (const row of rows) {
    const slotKey = useMachineSlotLabels
      ? `${row.machine_name}${SLOT_KEY_SEPARATOR}${row.slot_number}`
      : row.slot_number;
    slots.add(slotKey);
    if (useMachineSlotLabels) {
      slotLabels[slotKey] = getCombinedSlotLabel(row.machine_name, row.slot_number);
    }
    if (!recordsByDate.has(row.target_date)) {
      recordsByDate.set(row.target_date, {});
    }
    recordsByDate.get(row.target_date)[slotKey] = row;

    const defaultDifferenceValue = readDefaultDifferenceValue(row, row.machine_name);
    if (Number.isFinite(defaultDifferenceValue)) {
      if (!dailyDifferences.has(row.target_date)) {
        dailyDifferences.set(row.target_date, []);
      }
      dailyDifferences.get(row.target_date).push(defaultDifferenceValue);
    }
  }

  const slotNumbers = [...slots].sort(compareSlotKeys);
  const dates = [...recordsByDate.keys()].sort((left, right) => right.localeCompare(left));
  const dateRows = dates.map((date) => ({
    date,
    recordsBySlot: recordsByDate.get(date),
    hasSite7Data: Object.values(recordsByDate.get(date) ?? {}).some(isSite7Record),
    site7FetchedAt: latestSite7FetchedAt(Object.values(recordsByDate.get(date) ?? {})),
  }));

  const bestWorstCandidates = [...dailyDifferences.entries()]
    .map(([date, values]) => ({
      date,
      value: average(values),
    }))
    .filter((entry) => typeof entry.value === "number");

  bestWorstCandidates.sort((left, right) => right.value - left.value);

  return {
    slotNumbers,
    slotLabels,
    dateRows,
    summary: {
      slotCount: slotNumbers.length,
      dayCount: dateRows.length,
      recordCount: rows.length,
      startDate: dates.at(-1) ?? null,
      endDate: dates[0] ?? null,
      averageDifference: average(
        rows.map((row) => readDefaultDifferenceValue(row, row.machine_name)),
      ),
      averageGames: average(rows.map((row) => row.games_count)),
      averagePayout: average(rows.map((row) => row.payout_rate)),
      bestDay: bestWorstCandidates[0] ?? null,
      worstDay: bestWorstCandidates.at(-1) ?? null,
    },
  };
}

export const getStoreList = cache(async function getStoreList() {
  const staticIndex = await readStaticWebDataIndex();
  if (staticIndex?.stores.length > 0) {
    return staticIndex.stores
      .map((store) => ({
        id: String(store.id ?? "").trim(),
        storeName: String(store.storeName ?? "").trim(),
        storeUrl: String(store.storeUrl ?? "").trim(),
        prefectureName: String(
          store.prefectureName ?? store.site7Prefecture ?? store.site7_prefecture ?? "",
        ).trim(),
        areaName: String(store.areaName ?? store.site7Area ?? store.site7_area ?? "").trim(),
        latestDate: normalizeDateInput(store.latestDate) ?? "",
        dataSource: "json",
        isPendingRegistration: !String(store.storeName ?? "").trim(),
      }))
      .filter((store) => store.id)
      .sort((left, right) => {
        if (left.isPendingRegistration !== right.isPendingRegistration) {
          return left.isPendingRegistration ? 1 : -1;
        }
        const leftLabel = left.isPendingRegistration ? left.storeUrl : left.storeName;
        const rightLabel = right.isPendingRegistration ? right.storeUrl : right.storeName;
        return leftLabel.localeCompare(rightLabel, "ja");
      });
  }

  return [];
});

export const getStoreIdentity = cache(async function getStoreIdentity(storeId) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    const store = readStaticStoreIdentity(staticStore);
    return {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
    };
  }

  return null;
});

export const getHuntScoreMachineEvaluationStoreSummaries = cache(
  async function getHuntScoreMachineEvaluationStoreSummaries() {
    const staticIndex = await readStaticWebDataIndex();
    return (Array.isArray(staticIndex?.stores) ? staticIndex.stores : [])
      .map((storeEntry) => {
        const store = readStaticStoreEntryIdentity(storeEntry);
        if (!isHuntScoreTargetStore(store.storeName)) {
          return null;
        }
        const latestDate = normalizeDateInput(storeEntry?.latestDate);
        if (!latestDate) {
          return null;
        }

        const machineNames = listHuntScoreTargetMachineNamesForStoreMachines(
          store.storeName,
          DEFAULT_CROSS_STORE_MACHINE_NAMES,
        );
        const machineEvaluationSettings = buildStoreMachineEvaluationSettings(
          store.storeName,
          machineNames,
          {},
        );
        const configuredMachineNames = machineEvaluationSettings
          .filter((setting) => setting?.logicKey && setting?.conditionKey)
          .map((setting) => String(setting.machineName ?? "").trim())
          .filter(Boolean);
        if (configuredMachineNames.length === 0) {
          return null;
        }

        return {
          dataSource: "json",
          resultRequested: false,
          store: {
            id: store.id,
            storeName: store.storeName,
            storeUrl: store.storeUrl,
          },
          availableMachineNames: configuredMachineNames,
          selectedDate: latestDate,
          requestedDate: "",
          machineSlotCounts: {},
          machineEvaluationSettings,
          rows: [],
          rankingGroups: [],
          totalCount: 0,
        };
      })
      .filter(Boolean);
  },
);

function readStaticStoreIdentity(staticStore) {
  const store = staticStore?.store && typeof staticStore.store === "object" ? staticStore.store : {};
  return {
    id: String(store.id ?? "").trim(),
    storeName: String(store.storeName ?? "").trim(),
    storeUrl: String(store.storeUrl ?? "").trim(),
    prefectureName: String(
      store.prefectureName ?? store.site7Prefecture ?? store.site7_prefecture ?? "",
    ).trim(),
    areaName: String(store.areaName ?? store.site7Area ?? store.site7_area ?? "").trim(),
    eventFilters: createEventFilters(
      normalizeEventDayTails(store.eventDayTails),
      Boolean(store.eventZoro),
      normalizeEventWeekdays(store.eventWeekdays),
      normalizeEventMonthDays(store.eventMonthDays),
    ),
    eventSourceText: String(store.eventSourceText ?? "").trim(),
  };
}

function readStaticStoreMachineNames(staticStore) {
  return (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .map((machine) => String(machine?.machineName ?? "").trim())
    .filter(Boolean);
}

function readStaticStoreMachinePeriodEntries(staticStore) {
  return (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .map((machine) => ({
      machineName: String(machine?.machineName ?? "").trim(),
      latestDate: normalizeDateInput(machine?.latestDate),
      earliestDate: normalizeDateInput(machine?.earliestDate),
    }))
    .filter((machine) => machine.machineName && machine.latestDate);
}

function readStaticStoreLatestDate(staticStore) {
  const machines = readStaticStoreMachinePeriodEntries(staticStore);
  return (
    machines.reduce((currentLatestDate, machine) => {
      if (!machine.latestDate) {
        return currentLatestDate;
      }
      if (currentLatestDate === null || machine.latestDate > currentLatestDate) {
        return machine.latestDate;
      }
      return currentLatestDate;
    }, null) ?? normalizeDateInput(staticStore?.summary?.latestDate)
  );
}

function readStaticStoreRecentMachineNames(staticStore) {
  const machines = readStaticStoreMachinePeriodEntries(staticStore);
  const latestDate = readStaticStoreLatestDate(staticStore);
  const activeStartDate = shiftDateInput(
    latestDate,
    -(HUNT_SCORE_ACTIVE_MACHINE_WINDOW_DAYS - 1),
  );

  if (!latestDate || !activeStartDate) {
    return readStaticStoreMachineNames(staticStore);
  }

  return machines
    .filter((machine) => machine.latestDate >= activeStartDate && machine.latestDate <= latestDate)
    .map((machine) => machine.machineName);
}

function readStaticStoreMachineNamesForPeriod(staticStore, options = {}) {
  const machines = readStaticStoreMachinePeriodEntries(staticStore);
  if (machines.length === 0) {
    return readStaticStoreMachineNames(staticStore);
  }

  if (options?.targetDateOnly === true || normalizeDateInput(options?.targetDate)) {
    return filterMachinesForTargetDate(machines, {
      targetDate: options?.targetDate ?? options?.requestedDate,
      fallbackLatestDate: normalizeDateInput(staticStore?.summary?.latestDate),
      recentWindowDays: HUNT_SCORE_ACTIVE_MACHINE_WINDOW_DAYS,
      clampToStoreLatest: options?.fallbackToPreviousDate === true,
    }).map((machine) => machine.machineName);
  }

  return filterMachinesForBacktestPeriod(machines, {
    periodMode: options?.periodMode,
    startDate: options?.startDate,
    endDate: options?.endDate,
    fallbackLatestDate: normalizeDateInput(staticStore?.summary?.latestDate),
    recentWindowDays: HUNT_SCORE_ACTIVE_MACHINE_WINDOW_DAYS,
  }).map((machine) => machine.machineName);
}

function buildStaticStoreTargetMachinePeriodOptions(staticStore, machineSlotCounts = {}) {
  const store = readStaticStoreIdentity(staticStore);
  const allMachineNames = readStaticStoreMachineNames(staticStore);
  const targetMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    store.storeName,
    allMachineNames,
  );
  const dateRangeByCanonicalTarget = new Map();

  for (const machine of readStaticStoreMachinePeriodEntries(staticStore)) {
    const canonicalName = canonicalMachineName(machine.machineName);
    const targetMachineName =
      canonicalHuntScoreTargetMachineName(canonicalName, store.storeName) ?? canonicalName;
    const keys = new Set([canonicalName, canonicalMachineName(targetMachineName)].filter(Boolean));
    for (const key of keys) {
      const current = dateRangeByCanonicalTarget.get(key) ?? {
        latestDate: null,
        earliestDate: null,
      };
      if (machine.latestDate && (!current.latestDate || machine.latestDate > current.latestDate)) {
        current.latestDate = machine.latestDate;
      }
      if (
        machine.earliestDate &&
        (!current.earliestDate || machine.earliestDate < current.earliestDate)
      ) {
        current.earliestDate = machine.earliestDate;
      }
      dateRangeByCanonicalTarget.set(key, current);
    }
  }

  return targetMachineNames.map((machineName) => {
    const range = dateRangeByCanonicalTarget.get(canonicalMachineName(machineName)) ?? {
      latestDate: null,
      earliestDate: null,
    };
    return {
      name: machineName,
      slotCount: readMachineSlotCount(machineSlotCounts, machineName),
      latestDate: range.latestDate,
      earliestDate: range.earliestDate,
    };
  });
}

function readStaticStoreMachineNamesForBacktest(staticStore, options = {}) {
  const periodMachineNames = readStaticStoreMachineNamesForPeriod(staticStore, options);
  if (!normalizeMachineSelectionTouched(options?.machineTouched)) {
    return periodMachineNames;
  }

  const allMachineNames = readStaticStoreMachineNames(staticStore);
  const allMachineNameSet = new Set(allMachineNames);
  const machineNameByCanonicalName = new Map(
    allMachineNames.map((machineName) => [canonicalMachineName(machineName), machineName]),
  );
  const requestedMachineNames = expandCombinedMachineNamesForOptions(
    splitOptionValues(options?.machineNames),
    options,
  )
    .map((machineName) =>
      allMachineNameSet.has(machineName)
        ? machineName
        : machineNameByCanonicalName.get(canonicalMachineName(machineName)),
    )
    .filter(Boolean);

  return [...new Set([...periodMachineNames, ...requestedMachineNames])];
}

function setMachineSlotCount(machineSlotCounts, machineName, rawSlotCount) {
  const normalizedMachineName = String(machineName ?? "").trim();
  const slotCount = Number(rawSlotCount ?? 0);
  if (!normalizedMachineName || !Number.isFinite(slotCount) || slotCount <= 0) {
    return;
  }

  machineSlotCounts[normalizedMachineName] = slotCount;
}

function readMachineSlotCount(machineSlotCounts, machineName) {
  const normalizedMachineName = String(machineName ?? "").trim();
  const slotCount = Number(machineSlotCounts?.[normalizedMachineName] ?? 0);
  return normalizedMachineName && Number.isFinite(slotCount) && slotCount > 0 ? slotCount : null;
}

function readCombinedStaticStoreMachineSlotCount(staticStore, group) {
  const childCanonicalNames = new Set(
    group.machineNames.map((machineName) => canonicalMachineName(machineName)),
  );
  let latestDate = "";
  let total = 0;

  for (const machine of Array.isArray(staticStore?.machines) ? staticStore.machines : []) {
    const canonicalName = canonicalMachineName(machine?.machineName);
    if (!childCanonicalNames.has(canonicalName)) {
      continue;
    }

    const machineLatestDate = normalizeDateInput(machine?.latestDate) ?? "";
    const slotCount = Number(machine?.slotCount ?? 0);
    if (!machineLatestDate || !Number.isFinite(slotCount) || slotCount <= 0) {
      continue;
    }

    if (machineLatestDate > latestDate) {
      latestDate = machineLatestDate;
      total = slotCount;
    } else if (machineLatestDate === latestDate) {
      total += slotCount;
    }
  }

  return total;
}

function buildActiveStaticStoreMachineSlotCountsByCanonicalName(staticStore) {
  const statsByCanonicalName = new Map();

  for (const machine of Array.isArray(staticStore?.machines) ? staticStore.machines : []) {
    const machineName = String(machine?.machineName ?? "").trim();
    const canonicalName = canonicalMachineName(machineName);
    const slotCount = Number(machine?.slotCount ?? 0);
    if (!machineName || !canonicalName || !Number.isFinite(slotCount) || slotCount <= 0) {
      continue;
    }

    const latestDate = normalizeDateInput(machine?.latestDate) ?? "";
    const currentStats = statsByCanonicalName.get(canonicalName);
    if (!currentStats || latestDate > currentStats.latestDate) {
      statsByCanonicalName.set(canonicalName, {
        latestDate,
        slotCount,
      });
      continue;
    }

    if (latestDate === currentStats.latestDate) {
      currentStats.slotCount += slotCount;
    }
  }

  return new Map(
    [...statsByCanonicalName.entries()].map(([canonicalName, stats]) => [
      canonicalName,
      stats.slotCount,
    ]),
  );
}

function buildStaticStoreMachineSlotCounts(staticStore) {
  const store = readStaticStoreIdentity(staticStore);
  const machineSlotCounts = {};
  const activeSlotCountsByCanonicalName =
    buildActiveStaticStoreMachineSlotCountsByCanonicalName(staticStore);

  for (const machine of Array.isArray(staticStore?.machines) ? staticStore.machines : []) {
    const machineName = String(machine?.machineName ?? "").trim();
    const canonicalName = canonicalMachineName(machineName);
    const slotCount = Number(activeSlotCountsByCanonicalName.get(canonicalName) ?? 0);
    if (!machineName || !canonicalName || !Number.isFinite(slotCount) || slotCount <= 0) {
      continue;
    }
    const targetMachineName =
      canonicalHuntScoreTargetMachineName(canonicalName, store.storeName) ?? canonicalName;
    const slotCountNames = new Set([machineName, canonicalName, targetMachineName].filter(Boolean));

    for (const slotCountName of slotCountNames) {
      setMachineSlotCount(machineSlotCounts, slotCountName, slotCount);
    }
  }

  for (const group of COMBINED_MACHINE_GROUPS) {
    setMachineSlotCount(
      machineSlotCounts,
      group.groupName,
      readCombinedStaticStoreMachineSlotCount(staticStore, group),
    );
  }

  return machineSlotCounts;
}

function rawRecordIsInDateRange(record, dateRange) {
  if (!dateRange?.startDate && !dateRange?.endDate) {
    return true;
  }

  const targetDate = normalizeDateInput(record?.target_date);
  if (!targetDate) {
    return false;
  }
  if (dateRange.startDate && targetDate < dateRange.startDate) {
    return false;
  }
  if (dateRange.endDate && targetDate > dateRange.endDate) {
    return false;
  }
  return true;
}

function readStaticStoreRecords(staticStore, dateRange = null) {
  const normalizedRows = (Array.isArray(staticStore?.records) ? staticStore.records : [])
    .map((record) => withEffectiveBonusCounts({
      store_id: record.store_id ?? staticStore?.store?.id ?? null,
      machine_name: String(record.machine_name ?? "").trim(),
      target_date: String(record.target_date ?? "").trim(),
      slot_number: String(record.slot_number ?? "").trim(),
      raw_difference_value: readNumber(record.raw_difference_value),
      difference_value: readNumber(record.difference_value),
      bonus_difference_value: readNumber(record.bonus_difference_value),
      games_count: readNumber(record.games_count),
      payout_rate: readNumber(record.payout_rate),
      bb_count: readNumber(record.bb_count),
      rb_count: readNumber(record.rb_count),
      setting_estimate_average: readNumber(record.setting_estimate_average),
      setting_estimate_status: String(record.setting_estimate_status ?? "").trim() || null,
      setting_estimate_source: String(record.setting_estimate_source ?? "").trim() || null,
      setting_estimate_version: readNumber(record.setting_estimate_version),
      setting_estimate_grape_average: readNumber(record.setting_estimate_grape_average),
      setting_estimate_grape_status: String(record.setting_estimate_grape_status ?? "").trim() || null,
      setting_estimate_grape_source: String(record.setting_estimate_grape_source ?? "").trim() || null,
      setting_estimate_grape_version: readNumber(record.setting_estimate_grape_version),
      estimated_difference_value: readNumber(record.estimated_difference_value),
      estimated_difference_status: String(record.estimated_difference_status ?? "").trim() || null,
      estimated_difference_source: String(record.estimated_difference_source ?? "").trim() || null,
      estimated_difference_version: readNumber(record.estimated_difference_version),
      estimated_grape_count: readNumber(record.estimated_grape_count),
      estimated_grape_denominator: readNumber(record.estimated_grape_denominator),
      estimated_grape_probability: readNumber(record.estimated_grape_probability),
      estimated_grape_status: String(record.estimated_grape_status ?? "").trim() || null,
      estimated_grape_source: String(record.estimated_grape_source ?? "").trim() || null,
      estimated_grape_version: readNumber(record.estimated_grape_version),
      combined_ratio_text: record.combined_ratio_text ?? null,
      bb_ratio_text: record.bb_ratio_text ?? null,
      rb_ratio_text: record.rb_ratio_text ?? null,
      at_count: record.at_count ?? null,
      at_display_slot: record.at_display_slot ?? null,
      at_source: record.at_source ?? null,
      at_fetched_at: record.at_fetched_at ?? null,
      data_source: String(record.data_source ?? "").trim() || null,
      site7_difference_source:
        String(record.site7_difference_source ?? record.site7DifferenceSource ?? "").trim() || null,
      site7_fetched_at: readSite7FetchedAt(record),
    }))
    .filter((record) => record.machine_name && record.target_date && record.slot_number)
    .map(withCanonicalMachineName);

  return applyMinrepoPlaceholderJugglerFallback(normalizedRows)
    .filter((record) => rawRecordIsInDateRange(record, dateRange));
}

function isSite7Record(record) {
  return String(record?.data_source ?? "").trim().toLowerCase() === "site7";
}

function readSite7FetchedAt(record) {
  const fetchedAt = String(record?.site7_fetched_at ?? record?.site7FetchedAt ?? "").trim();
  return fetchedAt || null;
}

function latestSite7FetchedAt(records) {
  return (Array.isArray(records) ? records : [])
    .filter(isSite7Record)
    .map(readSite7FetchedAt)
    .filter(Boolean)
    .sort((left, right) => {
      const leftTime = Date.parse(left);
      const rightTime = Date.parse(right);
      if (Number.isFinite(leftTime) && Number.isFinite(rightTime) && leftTime !== rightTime) {
        return rightTime - leftTime;
      }
      return String(right).localeCompare(String(left), "ja");
    })[0] ?? null;
}

function findStaticMachineEntries(staticStore, machineNames) {
  const store = readStaticStoreIdentity(staticStore);
  const machineNameSet = new Set(
    (Array.isArray(machineNames) ? machineNames : [machineNames])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName),
  );

  const entriesByDataFile = new Map();
  const addEntry = (machineName, dataFile) => {
    const normalizedMachineName = String(machineName ?? "").trim();
    const normalizedDataFile = normalizeStaticDataPath(dataFile);
    if (!normalizedMachineName || !normalizedDataFile || entriesByDataFile.has(normalizedDataFile)) {
      return;
    }
    entriesByDataFile.set(normalizedDataFile, {
      machineName: normalizedMachineName,
      dataFile: normalizedDataFile,
    });
  };

  (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .filter((machine) => machineNameSet.has(canonicalMachineName(machine?.machineName)))
    .forEach((machine) => {
      addEntry(machine.machineName, machine.dataFile);
    });

  if (entriesByDataFile.size > 0 && store.id) {
    const equivalentMachineNames = new Set(
      (Array.isArray(machineNames) ? machineNames : [machineNames])
        .flatMap((name) => listEquivalentMachineNames(name))
        .map((name) => String(name ?? "").trim())
        .filter(Boolean),
    );
    for (const machineName of equivalentMachineNames) {
      const digest = createHash("sha1").update(machineName, "utf8").digest("hex").slice(0, 12);
      addEntry(machineName, `stores/${store.id}/machines/machine-${digest}.json`);
    }
  }

  return [...entriesByDataFile.values()];
}

function buildStaticRecordKey(row) {
  return [
    canonicalMachineName(row?.machine_name),
    String(row?.target_date ?? "").trim(),
    String(row?.slot_number ?? "").trim(),
  ].join("\u0000");
}

async function readStaticMachineRecords(staticStore, machineNames, dateRange = null) {
  const store = readStaticStoreIdentity(staticStore);
  const machineEntries = findStaticMachineEntries(staticStore, machineNames);
  const fallbackMachineNameSet = new Set(
    (Array.isArray(machineNames) ? machineNames : [machineNames])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName),
  );

  const rowGroups = await Promise.all(machineEntries.map(async (machineEntry) => {
    if (!machineEntry.dataFile) {
      return [];
    }
    const payload = await readStaticWebDataPayload(machineEntry.dataFile);
    if (!payload || typeof payload !== "object") {
      return [];
    }

    return readStaticStoreRecords({
      store: staticStore.store,
      records: payload.records,
    }, dateRange);
  }));
  const fallbackRows = readStaticStoreRecords(staticStore, dateRange)
    .filter((row) => fallbackMachineNameSet.has(canonicalMachineName(row.machine_name)))
    .map((row) => ({
      ...row,
      store_id: row.store_id ?? store.id,
    }));
  const rowsByKey = new Map();

  for (const row of [...fallbackRows, ...rowGroups.flat()]) {
    rowsByKey.set(buildStaticRecordKey(row), row);
  }

  return [...rowsByKey.values()];
}

function buildStaticStoreDetail(staticStore) {
  const store = readStaticStoreIdentity(staticStore);
  const storeDayStatuses = readStaticStoreDayStatuses(staticStore);
  const closedDateCount = storeDayStatuses.filter(storeDayStatusIsClosed).length;
  const latestSummariesByCanonicalName = new Map(
    buildMachineLatestSummaries(readStaticStoreRecords(staticStore)).machines
      .map((machine) => [canonicalMachineName(machine.machineName), machine]),
  );
  const machines = (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .map((machine) => ({
      machineName: String(machine.machineName ?? "").trim(),
      slotCount: Number(machine.slotCount ?? 0),
      latestDate: machine.latestDate ? String(machine.latestDate) : null,
      latestAverageDifference:
        latestSummariesByCanonicalName.get(canonicalMachineName(machine.machineName))
          ?.latestAverageDifference ?? readNumber(machine.latestAverageDifference),
      latestAverageGames: readNumber(machine.latestAverageGames),
      latestAveragePayout: readNumber(machine.latestAveragePayout),
      dataFile: String(machine.dataFile ?? "").trim() || null,
    }))
    .filter((machine) => machine.machineName && machine.latestDate);
  const latestDate =
    machines.reduce((currentLatestDate, machine) => {
      if (!machine.latestDate) {
        return currentLatestDate;
      }
      if (currentLatestDate === null || machine.latestDate > currentLatestDate) {
        return machine.latestDate;
      }
      return currentLatestDate;
    }, null) ?? null;

  return {
    dataSource: "json",
    store: {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
      prefectureName: store.prefectureName,
      areaName: store.areaName,
    },
    summary: {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
      prefectureName: store.prefectureName,
      areaName: store.areaName,
      machineCount: machines.length,
      latestDate,
      closedDateCount,
    },
    storeDayStatuses,
    machines: sortStoreMachineEntries(withCombinedMachineEntries(machines)),
  };
}

function buildInitialBacktestDetail(
  store,
  options = {},
  huntScoreLogicKey = "",
  storeMachineNames = null,
  machineSlotCounts = {},
  allMachineOptions = null,
  storeLatestDate = null,
) {
  const storeName =
    typeof store === "string"
      ? store
      : String(store?.storeName ?? store?.store_name ?? "").trim();
  const machineNames = Array.isArray(storeMachineNames)
    ? listHuntScoreTargetMachineNamesForStoreMachines(storeName, storeMachineNames)
    : listHuntScoreTargetMachineNames(storeName);
  const selectedMachineNames = normalizeInitialMachineSelection(machineNames, options);
  const selectedMachineNameSet = new Set(selectedMachineNames);
  const defaultedOptions = buildBacktestOptionsForStore(store, options);
  const huntScoreLogic = resolveFixedStoreHuntScoreLogic(storeName);
  const huntScoreLogics = [huntScoreLogic];
  const logicConditionMode = "sum";
  const machineEvaluationBacktestMode = normalizeMachineEvaluationBacktestMode(
    defaultedOptions?.machineEvaluationMode,
  );
  const beamHikariNeoSpatialSelectionEnabled =
    normalizeBeamHikariNeoSpatialSelectionEnabled(
      defaultedOptions?.beamHikariNeoSpatialSelection,
    );
  const machineEvaluationSettings = buildStoreMachineEvaluationSettings(
    storeName,
    machineNames,
    defaultedOptions?.machineEvaluationSettings,
  );
  const scoreMaxLimit = calculateBacktestScoreFilterMax(
    logicConditionMode,
    Math.max(1, huntScoreLogics.length),
  );
  const periodMode = defaultedOptions?.periodMode === "range" ? "range" : "recent";
  const {
    rankScope,
    rankFilter,
    machineRankFilter,
    selectedRankFilter,
    hasRankFilter,
  } = buildScopedRankFilters(defaultedOptions);
  const scoreFilter = buildScoreFilter(defaultedOptions?.scoreMin, defaultedOptions?.scoreMax, scoreMaxLimit);
  const {
    machineEvaluationScoreFilter,
    machineEvaluationRankFilter,
    selectedMachineEvaluationRankFilter,
    machineEvaluationNextGapFilter,
    selectedMachineEvaluationNextGapFilter,
    machineEvaluationUpperGapFilter,
    selectedMachineEvaluationUpperGapFilter,
  } = buildMachineEvaluationConditionFilters(defaultedOptions);
  const {
    machineNextGapFilter,
    selectedNextGapFilter,
    machineUpperGapFilter,
    selectedUpperGapFilter,
  } = buildBoundaryGapFilters(defaultedOptions);
  const dailySelectionMode = normalizeDailySelectionMode(defaultedOptions?.dailySelectionMode);
  const usesMachineTopNextGapSelection =
    dailySelectionMode === DAILY_SELECTION_MODE_MACHINE_TOP_NEXT_GAP;
  const baseRequirementOptions = buildConditionRequirementOptions(defaultedOptions, {
    rankRequired: DEFAULT_HUNT_RANK_REQUIRED,
    scoreRequired: DEFAULT_HUNT_SCORE_REQUIRED,
    nextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    upperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    machineNextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    selectedNextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    machineUpperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    selectedUpperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
  });
  const hasScoreFilter = scoreFilter.hasScoreFilter;
  const requirementOptions = usesMachineTopNextGapSelection
    ? requireActiveConditionFilters(baseRequirementOptions, {
        hasRankFilter,
        hasMachineRankFilter: machineRankFilter.hasRankFilter,
        hasSelectedRankFilter: selectedRankFilter.hasRankFilter,
        hasScoreFilter,
        hasMachineNextGapFilter: machineNextGapFilter.hasNextGapFilter,
        hasSelectedNextGapFilter: selectedNextGapFilter.hasNextGapFilter,
        hasMachineUpperGapFilter: machineUpperGapFilter.hasUpperGapFilter,
        hasSelectedUpperGapFilter: selectedUpperGapFilter.hasUpperGapFilter,
        hasMachineEvaluationScoreFilter: machineEvaluationScoreFilter.hasScoreFilter,
        hasMachineEvaluationRankFilter: machineEvaluationRankFilter.hasRankFilter,
        hasSelectedMachineEvaluationRankFilter:
          selectedMachineEvaluationRankFilter.hasRankFilter,
        hasMachineEvaluationNextGapFilter: machineEvaluationNextGapFilter.hasNextGapFilter,
        hasSelectedMachineEvaluationNextGapFilter:
          selectedMachineEvaluationNextGapFilter.hasNextGapFilter,
        hasMachineEvaluationUpperGapFilter: machineEvaluationUpperGapFilter.hasUpperGapFilter,
        hasSelectedMachineEvaluationUpperGapFilter:
          selectedMachineEvaluationUpperGapFilter.hasUpperGapFilter,
      })
    : baseRequirementOptions;
  const combineAimJuggler = shouldCombineMachineGroupForOptions(
    COMBINED_MACHINE_GROUPS[0],
    defaultedOptions?.machineNames,
    defaultedOptions,
  );
  const combineHanabi = shouldCombineMachineGroupForOptions(
    COMBINED_MACHINE_GROUPS[1],
    defaultedOptions?.machineNames,
    defaultedOptions,
  );

  return {
    periodMode,
    recentDays: readPositiveInteger(defaultedOptions?.recentDays, DEFAULT_HUNT_BACKTEST_RECENT_DAYS),
    huntScoreLogic,
    huntScoreLogicKeys: [huntScoreLogic.key],
    huntScoreLogics,
    usesCombinedHuntScoreLogic: false,
    logicConditionMode,
    machineEvaluationBacktestMode,
    beamHikariNeoSpatialSelectionEnabled,
    hasMachineEvaluationSettings: machineEvaluationSettings.some((setting) =>
      Boolean(setting.logicKey && setting.conditionKey),
    ),
    startDate: normalizeDateInput(defaultedOptions?.startDate),
    endDate: normalizeDateInput(defaultedOptions?.endDate),
    latestDate: null,
    earliestDate: null,
    usedFallbackRange: false,
    machineOptions: machineNames.map((machineName) => ({
      name: machineName,
      checked: selectedMachineNameSet.has(machineName),
      slotCount: readMachineSlotCount(machineSlotCounts, machineName),
    })),
    allMachineOptions: Array.isArray(allMachineOptions)
      ? allMachineOptions
      : machineNames.map((machineName) => ({
          name: machineName,
          slotCount: readMachineSlotCount(machineSlotCounts, machineName),
          latestDate: null,
          earliestDate: null,
        })),
    storeLatestDate,
    selectedMachineNames,
    rankMin: rankFilter.rankMin,
    rankMax: rankFilter.rankMax,
    machineRankMin: machineRankFilter.rankMin,
    machineRankMax: machineRankFilter.rankMax,
    selectedRankMin: selectedRankFilter.rankMin,
    selectedRankMax: selectedRankFilter.rankMax,
    hasRankFilter,
    hasMachineRankFilter: machineRankFilter.hasRankFilter,
    hasSelectedRankFilter: selectedRankFilter.hasRankFilter,
    scoreMin: scoreFilter.scoreMin,
    scoreMax: scoreFilter.scoreMax,
    scoreMaxLimit,
    hasScoreFilter,
    machineEvaluationScoreMin: machineEvaluationScoreFilter.scoreMin,
    machineEvaluationScoreMax: machineEvaluationScoreFilter.scoreMax,
    hasMachineEvaluationScoreFilter: machineEvaluationScoreFilter.hasScoreFilter,
    machineEvaluationRankMin: machineEvaluationRankFilter.rankMin,
    machineEvaluationRankMax: machineEvaluationRankFilter.rankMax,
    hasMachineEvaluationRankFilter: machineEvaluationRankFilter.hasRankFilter,
    selectedMachineEvaluationRankMin: selectedMachineEvaluationRankFilter.rankMin,
    selectedMachineEvaluationRankMax: selectedMachineEvaluationRankFilter.rankMax,
    hasSelectedMachineEvaluationRankFilter: selectedMachineEvaluationRankFilter.hasRankFilter,
    machineEvaluationNextGapMin: machineEvaluationNextGapFilter.nextGapMin,
    machineEvaluationNextGapMax: machineEvaluationNextGapFilter.nextGapMax,
    hasMachineEvaluationNextGapFilter: machineEvaluationNextGapFilter.hasNextGapFilter,
    selectedMachineEvaluationNextGapMin: selectedMachineEvaluationNextGapFilter.nextGapMin,
    selectedMachineEvaluationNextGapMax: selectedMachineEvaluationNextGapFilter.nextGapMax,
    hasSelectedMachineEvaluationNextGapFilter:
      selectedMachineEvaluationNextGapFilter.hasNextGapFilter,
    machineEvaluationUpperGapMin: machineEvaluationUpperGapFilter.upperGapMin,
    machineEvaluationUpperGapMax: machineEvaluationUpperGapFilter.upperGapMax,
    hasMachineEvaluationUpperGapFilter: machineEvaluationUpperGapFilter.hasUpperGapFilter,
    selectedMachineEvaluationUpperGapMin: selectedMachineEvaluationUpperGapFilter.upperGapMin,
    selectedMachineEvaluationUpperGapMax: selectedMachineEvaluationUpperGapFilter.upperGapMax,
    hasSelectedMachineEvaluationUpperGapFilter:
      selectedMachineEvaluationUpperGapFilter.hasUpperGapFilter,
    machineNextGapMin: machineNextGapFilter.nextGapMin,
    machineNextGapMax: machineNextGapFilter.nextGapMax,
    hasMachineNextGapFilter: machineNextGapFilter.hasNextGapFilter,
    selectedNextGapMin: selectedNextGapFilter.nextGapMin,
    selectedNextGapMax: selectedNextGapFilter.nextGapMax,
    hasSelectedNextGapFilter: selectedNextGapFilter.hasNextGapFilter,
    machineUpperGapMin: machineUpperGapFilter.upperGapMin,
    machineUpperGapMax: machineUpperGapFilter.upperGapMax,
    hasMachineUpperGapFilter: machineUpperGapFilter.hasUpperGapFilter,
    selectedUpperGapMin: selectedUpperGapFilter.upperGapMin,
    selectedUpperGapMax: selectedUpperGapFilter.upperGapMax,
    hasSelectedUpperGapFilter: selectedUpperGapFilter.hasUpperGapFilter,
    rankRequired: requirementOptions.rankRequired,
    machineRankRequired: requirementOptions.machineRankRequired,
    selectedRankRequired: requirementOptions.selectedRankRequired,
    scoreRequired: requirementOptions.scoreRequired,
    machineEvaluationScoreRequired: requirementOptions.machineEvaluationScoreRequired,
    machineEvaluationRankRequired: requirementOptions.machineEvaluationRankRequired,
    selectedMachineEvaluationRankRequired:
      requirementOptions.selectedMachineEvaluationRankRequired,
    machineEvaluationNextGapRequired: requirementOptions.machineEvaluationNextGapRequired,
    selectedMachineEvaluationNextGapRequired:
      requirementOptions.selectedMachineEvaluationNextGapRequired,
    machineEvaluationUpperGapRequired: requirementOptions.machineEvaluationUpperGapRequired,
    selectedMachineEvaluationUpperGapRequired:
      requirementOptions.selectedMachineEvaluationUpperGapRequired,
    machineNextGapRequired: requirementOptions.machineNextGapRequired,
    selectedNextGapRequired: requirementOptions.selectedNextGapRequired,
    machineUpperGapRequired: requirementOptions.machineUpperGapRequired,
    selectedUpperGapRequired: requirementOptions.selectedUpperGapRequired,
    dailySelectionMode,
    rankScope,
    showGraph: "on",
    scoreDifferenceMode: normalizeDifferenceMode(defaultedOptions?.scoreDifferenceMode),
    differenceMode: normalizeDifferenceMode(defaultedOptions?.differenceMode),
    settingEstimateMode: normalizeSettingEstimateMode(defaultedOptions?.settingEstimateMode),
    settingDistribution: normalizeSettingDistribution(defaultedOptions?.settingDistribution),
    showSettingDistribution: shouldShowSettingDistribution(defaultedOptions?.settingDistribution),
    combineAimJuggler,
    combineHanabi,
    hasAimJugglerGroupOption:
      machineNames.includes("SアイムジャグラーＥＸ") || machineNames.includes("ネオアイムジャグラーEX"),
    hasHanabiGroupOption: machineNames.includes("新ハナビ") && machineNames.includes("スマスロ ハナビ"),
    eventFilters: {
      dayTails: normalizeEventDayTails(defaultedOptions?.dayTails),
      zoro: Boolean(defaultedOptions?.zoro),
      weekdays: normalizeEventWeekdays(defaultedOptions?.weekdays),
      monthDays: normalizeEventMonthDays(defaultedOptions?.monthDays),
    },
    breakdowns: [],
    targetDateCount: 0,
    matchedDateCount: 0,
    actualRowCount: 0,
    hasMatches: false,
    hasActualResults: false,
    summaries: [],
    graphPoints: [],
    total: {
      slotCount: null,
      averageHuntScore: null,
      actualRowCount: 0,
      differenceTotal: 0,
      gamesTotal: 0,
      averageGames: null,
      bbTotal: 0,
      rbTotal: 0,
      bbProbability: null,
      rbProbability: null,
      combinedProbability: null,
      payoutRate: null,
      averageSetting: null,
    },
  };
}

function resolveOptionalHuntScoreLogic(logicKey = "", storeName = "") {
  const normalizedLogicKey = String(logicKey ?? "").trim();
  if (!normalizedLogicKey) {
    return null;
  }

  const exists = listHuntScoreLogicOptions().some((option) => option.key === normalizedLogicKey);
  return exists ? getHuntScoreLogicDetail(normalizedLogicKey, storeName) : null;
}

function buildInitialHuntScoreDetail(staticStore, backtestOptions = {}, huntScoreLogicKey = "") {
  const store = readStaticStoreIdentity(staticStore);
  if (!isHuntScoreTargetStore(store.storeName)) {
    return null;
  }

  const storeDetail = buildStaticStoreDetail(staticStore);
  const normalizedRequestedDate = normalizeDateInput(backtestOptions?.requestedDate);
  const storeMachineNames = normalizedRequestedDate
    ? readStaticStoreMachineNamesForPeriod(staticStore, {
        targetDate: normalizedRequestedDate,
        targetDateOnly: true,
        fallbackToPreviousDate: backtestOptions?.fallbackToPreviousDate === true,
      })
    : readStaticStoreRecentMachineNames(staticStore);
  const backtestStoreMachineNames = backtestOptions?.skipBacktestDetail
    ? storeMachineNames
    : readStaticStoreMachineNamesForBacktest(staticStore, backtestOptions);
  const differenceMode = normalizeDifferenceMode(backtestOptions?.differenceMode);
  const settingEstimateMode = normalizeSettingEstimateMode(backtestOptions?.settingEstimateMode);
  const settingDistribution = normalizeSettingDistribution(backtestOptions?.settingDistribution);
  const beamHikariNeoSpatialSelectionEnabled =
    normalizeBeamHikariNeoSpatialSelectionEnabled(
      backtestOptions?.beamHikariNeoSpatialSelection,
    );
  const machineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    store.storeName,
    storeMachineNames,
  );
  const machineSlotCounts = buildStaticStoreMachineSlotCounts(staticStore);
  const allMachineOptions = buildStaticStoreTargetMachinePeriodOptions(
    staticStore,
    machineSlotCounts,
  );
  const storeLatestDate = readStaticStoreLatestDate(staticStore);
  const machineEvaluationSettings = buildStoreMachineEvaluationSettings(
    store.storeName,
    machineNames,
    backtestOptions?.machineEvaluationSettings,
  );
  const huntScoreLogic = resolveFixedStoreHuntScoreLogic(store.storeName);
  const huntScoreLogics = [huntScoreLogic];
  const subHuntScoreLogic = resolveOptionalHuntScoreLogic(
    backtestOptions?.subHuntScoreLogicKey,
    store.storeName,
  );
  return {
    dataSource: "json",
    resultRequested: false,
    huntScoreLogic,
    huntScoreLogicKeys: [huntScoreLogic.key],
    huntScoreLogics,
    subHuntScoreLogic,
    usesCombinedHuntScoreLogic: false,
    differenceMode,
    settingEstimateMode,
    settingDistribution,
    beamHikariNeoSpatialSelectionEnabled,
    showSettingDistribution: shouldShowSettingDistribution(settingDistribution),
    store: {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
    },
    availableMachineNames: machineNames,
    allMachineOptions,
    storeLatestDate,
    machineEvaluationSettings,
    rankingDates: [],
    rankingDateOptions: [],
    selectedDate: normalizedRequestedDate ?? storeDetail.summary.latestDate,
    requestedDate: normalizedRequestedDate ?? "",
    limit: DEFAULT_HUNT_RANKING_LIMIT,
    predictionDate: null,
    nextBusinessDate: null,
    machineSlotCounts,
    rows: [],
    rankingGroups: [],
    totalCount: 0,
    hasActualResults: false,
    backtest: backtestOptions?.skipBacktestDetail
      ? null
      : buildInitialBacktestDetail(
          store,
          backtestOptions,
          huntScoreLogic.key,
          backtestStoreMachineNames,
          machineSlotCounts,
          allMachineOptions,
          storeLatestDate,
        ),
  };
}

function applySnapshotHuntScores(snapshots) {
  for (const snapshot of Array.isArray(snapshots) ? snapshots : []) {
    for (const row of Array.isArray(snapshot.rows) ? snapshot.rows : []) {
      if (row?.currentRecord && Number.isFinite(row.huntScore)) {
        row.currentRecord.hunt_score = row.huntScore;
      }
    }
  }
}

function snapshotUsesSite7Data(snapshot) {
  return (Array.isArray(snapshot?.rows) ? snapshot.rows : []).some((row) =>
    isSite7Record(row?.currentRecord),
  );
}

function buildSnapshotSite7MachineNameSet(snapshot) {
  return new Set(
    (Array.isArray(snapshot?.rows) ? snapshot.rows : [])
      .filter((row) => isSite7Record(row?.currentRecord))
      .map((row) => String(row?.machineName ?? "").trim())
      .filter(Boolean),
  );
}

function buildSnapshotSite7MachineFetchedAtMap(snapshot) {
  const fetchedAtByMachineName = new Map();
  for (const row of Array.isArray(snapshot?.rows) ? snapshot.rows : []) {
    if (!isSite7Record(row?.currentRecord)) {
      continue;
    }
    const machineName = String(row?.machineName ?? "").trim();
    const fetchedAt = readSite7FetchedAt(row?.currentRecord);
    if (!machineName || !fetchedAt) {
      continue;
    }
    const currentFetchedAt = fetchedAtByMachineName.get(machineName);
    const latestFetchedAt = latestSite7FetchedAt([
      { data_source: "site7", site7_fetched_at: currentFetchedAt },
      { data_source: "site7", site7_fetched_at: fetchedAt },
    ]);
    fetchedAtByMachineName.set(machineName, latestFetchedAt ?? fetchedAt);
  }
  return fetchedAtByMachineName;
}

function decorateRowsWithSite7MachineData(
  rows,
  site7MachineNameSet,
  site7MachineFetchedAtByName = new Map(),
) {
  return (Array.isArray(rows) ? rows : []).map((row) => ({
    ...row,
    predictionMachineHasSite7Data: site7MachineNameSet.has(String(row?.machineName ?? "").trim()),
    predictionMachineSite7FetchedAt: site7MachineFetchedAtByName.get(String(row?.machineName ?? "").trim()) ?? null,
  }));
}

function buildMachineHuntScoreHighlightDetail(
  storeName,
  snapshots,
  storeMachineNames = null,
  machineSlotCounts = {},
) {
  const snapshotMachineNames = [
    ...new Set(
      (Array.isArray(snapshots) ? snapshots : [])
        .flatMap((snapshot) => (Array.isArray(snapshot.rows) ? snapshot.rows : []))
        .map((row) => String(row.machineName ?? "").trim())
        .filter(Boolean),
    ),
  ];
  const sourceMachineNames = Array.isArray(storeMachineNames)
    ? [...new Set([...storeMachineNames, ...snapshotMachineNames])]
    : snapshotMachineNames;
  const availableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    storeName,
    sourceMachineNames,
  );
  return {
    availableMachineNames,
    machineSlotCounts: Object.fromEntries(
      availableMachineNames.map((machineName) => [
        machineName,
        readMachineSlotCount(machineSlotCounts, machineName),
      ]),
    ),
    snapshots: (Array.isArray(snapshots) ? snapshots : []).map((snapshot) => ({
      date: snapshot.baseDate,
      rows: (Array.isArray(snapshot.rows) ? snapshot.rows : []).map((row) => ({
        machineName: String(row.machineName ?? "").trim(),
        slotNumber: String(row.slotNumber ?? "").trim(),
        huntScore: readNumber(row.huntScore),
        rank: readPositiveInteger(row.rank, null),
      })),
    })),
  };
}

function normalizeHuntScoreCacheMachineNames(sourceMachineNames, storeName = "") {
  if (!Array.isArray(sourceMachineNames) || sourceMachineNames.length === 0) {
    return ["__store__"];
  }
  return [
    ...new Set(
      sourceMachineNames
        .map((machineName) => {
          const canonicalName = canonicalMachineName(machineName);
          return canonicalHuntScoreTargetMachineName(canonicalName, storeName) ?? canonicalName;
        })
        .filter(Boolean),
    ),
  ].sort((left, right) => left.localeCompare(right, "ja"));
}

function normalizeHuntScoreCacheLogicKeys(logicKeys) {
  return [
    ...new Set(
      (Array.isArray(logicKeys) ? logicKeys : [logicKeys])
        .map((logicKey) => String(logicKey ?? "").trim())
        .filter(Boolean),
    ),
  ].sort();
}

function normalizeHuntScoreCacheHistoryResetConfig(storeName) {
  const storeConfig = findHuntScoreStoreConfig(storeName);
  const resetHistoryGapDays = Number(storeConfig?.resetHistoryGapDays);
  return {
    resetHistoryGapDays:
      Number.isFinite(resetHistoryGapDays) && resetHistoryGapDays > 0 ? resetHistoryGapDays : null,
    resetHistoryDates: (Array.isArray(storeConfig?.resetHistoryDates) ? storeConfig.resetHistoryDates : [])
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
        slotNumberMin: Number.isFinite(Number(rule?.slotNumberMin)) ? Number(rule.slotNumberMin) : null,
        slotNumberMax: Number.isFinite(Number(rule?.slotNumberMax)) ? Number(rule.slotNumberMax) : null,
        startDate: String(rule?.startDate ?? "").trim(),
      }))
      .filter((rule) => rule.startDate && (rule.slotNumbers.length > 0 || rule.slotNumberMin !== null))
      .sort((left, right) =>
        [
          left.machineName.localeCompare(right.machineName, "ja"),
          left.startDate.localeCompare(right.startDate, "ja"),
          (left.slotNumbers[0] ?? "").localeCompare(right.slotNumbers[0] ?? "", "ja", { numeric: true }),
        ].find((comparison) => comparison !== 0) ?? 0,
      ),
  };
}

function buildHuntScoreCacheSignature(
  staticStore,
  {
    sourceMachineNames = null,
    logicKeys = [],
    differenceMode = undefined,
    settingEstimateMode = undefined,
    dateRange = null,
    machineEvaluationHistoryWindowDays = null,
  } = {},
) {
  const store = readStaticStoreIdentity(staticStore);
  const normalizedDateRange = normalizeDateRangeInput(dateRange);
  const normalizedMachineEvaluationHistoryWindowDays = Number(machineEvaluationHistoryWindowDays);
  return {
    version: HUNT_SCORE_CACHE_VERSION,
    storeId: store.id,
    storeName: store.storeName,
    dataVersion: {
      generatedAt: String(staticStore?.generatedAt ?? "").trim(),
      latestDate: normalizeDateInput(staticStore?.summary?.latestDate),
      recordCount: readNumber(staticStore?.summary?.recordCount),
      machineCount: readNumber(staticStore?.summary?.machineCount),
    },
    sourceMachineNames: normalizeHuntScoreCacheMachineNames(sourceMachineNames, store.storeName),
    logicKeys: normalizeHuntScoreCacheLogicKeys(logicKeys),
    historyReset: normalizeHuntScoreCacheHistoryResetConfig(store.storeName),
    differenceMode: normalizeDifferenceMode(differenceMode),
    settingEstimateMode: normalizeSettingEstimateMode(settingEstimateMode),
    machineEvaluationHistoryWindowDays:
      Number.isFinite(normalizedMachineEvaluationHistoryWindowDays) &&
      normalizedMachineEvaluationHistoryWindowDays > 0
        ? normalizedMachineEvaluationHistoryWindowDays
        : null,
    dateRange: normalizedDateRange
      ? {
          startDate: normalizedDateRange.startDate,
          endDate: normalizedDateRange.endDate,
        }
      : {
          startDate: "",
          endDate: "",
        },
  };
}

function buildHuntScoreCachePath(staticStore, signature, kind = "ranges") {
  const store = readStaticStoreIdentity(staticStore);
  const storeId = store.id || hashText(store.storeName).slice(0, 12);
  const digest = hashJson(signature);
  if (kind === "dates") {
    const date = signature.dateRange.startDate || signature.dateRange.endDate || "all";
    return `${HUNT_SCORE_CACHE_PREFIX}/stores/${storeId}/dates/${date}/${digest}.json`;
  }
  return `${HUNT_SCORE_CACHE_PREFIX}/stores/${storeId}/ranges/${digest}.json`;
}

function cloneHuntScoreSnapshotsForCache(snapshots) {
  if (!Array.isArray(snapshots) || snapshots.length === 0) {
    return null;
  }
  try {
    return JSON.parse(JSON.stringify(snapshots));
  } catch {
    return null;
  }
}

function buildHuntScoreCachePayload(signature, highlight, kind = "range", snapshots = null, options = {}) {
  const cachedSnapshots = options?.alreadyCloned === true
    ? (Array.isArray(snapshots) && snapshots.length > 0 ? snapshots : null)
    : cloneHuntScoreSnapshotsForCache(snapshots);
  return {
    version: HUNT_SCORE_CACHE_VERSION,
    kind,
    signatureHash: hashJson(signature),
    signature,
    createdAt: new Date().toISOString(),
    highlight,
    ...(cachedSnapshots ? { snapshots: cachedSnapshots } : {}),
  };
}

async function readHuntScoreCachePayload(staticStore, signature, kind = "ranges") {
  const path = buildHuntScoreCachePath(staticStore, signature, kind);
  const payload = await readStaticWebDataPayload(path);
  if (
    !payload ||
    payload.version !== HUNT_SCORE_CACHE_VERSION ||
    payload.signatureHash !== hashJson(signature) ||
    !payload.highlight ||
    typeof payload.highlight !== "object"
  ) {
    return null;
  }
  return payload;
}

async function readHuntScoreHighlightCache(staticStore, signature, kind = "ranges") {
  const payload = await readHuntScoreCachePayload(staticStore, signature, kind);
  return payload?.highlight ?? null;
}

async function readHuntScoreSnapshotCache(staticStore, signature, kind = "ranges") {
  const payload = await readHuntScoreCachePayload(staticStore, signature, kind);
  return Array.isArray(payload?.snapshots) && payload.snapshots.length > 0
    ? payload.snapshots
    : null;
}

function mergeHuntScoreHighlightDetails(highlights, storeName, storeMachineNames, machineSlotCounts) {
  const snapshots = (Array.isArray(highlights) ? highlights : [])
    .flatMap((highlight) => (Array.isArray(highlight?.snapshots) ? highlight.snapshots : []))
    .filter((snapshot) => String(snapshot?.date ?? "").trim())
    .sort((left, right) => String(right.date).localeCompare(String(left.date)));
  if (snapshots.length === 0) {
    return null;
  }
  const availableMachineNames = [
    ...new Set(
      highlights
        .flatMap((highlight) =>
          Array.isArray(highlight?.availableMachineNames) ? highlight.availableMachineNames : [],
        )
        .map((machineName) => String(machineName ?? "").trim())
        .filter(Boolean),
    ),
  ];
  const fallbackDetail = buildMachineHuntScoreHighlightDetail(
    storeName,
    [],
    storeMachineNames,
    machineSlotCounts,
  );
  return {
    availableMachineNames: availableMachineNames.length
      ? availableMachineNames
      : fallbackDetail.availableMachineNames,
    machineSlotCounts: fallbackDetail.machineSlotCounts,
    snapshots,
  };
}

async function readDateCacheItemsConcurrently(
  dates,
  reader,
  concurrency = HUNT_SCORE_DATE_CACHE_CONCURRENCY,
) {
  const uniqueDates = [
    ...new Set((Array.isArray(dates) ? dates : []).map(normalizeDateInput).filter(Boolean)),
  ];
  if (uniqueDates.length === 0) {
    return null;
  }

  const items = new Array(uniqueDates.length);
  let nextIndex = 0;
  let missing = false;
  const workerCount = Math.max(1, Math.min(concurrency, uniqueDates.length));

  await Promise.all(
    Array.from({ length: workerCount }, async () => {
      while (!missing && nextIndex < uniqueDates.length) {
        const currentIndex = nextIndex;
        nextIndex += 1;
        const item = await reader(uniqueDates[currentIndex]);
        if (!item) {
          missing = true;
          return;
        }
        items[currentIndex] = item;
      }
    }),
  );

  return missing ? null : items;
}

async function readHuntScoreHighlightDateCaches(
  staticStore,
  signature,
  dates,
  storeName,
  storeMachineNames,
  machineSlotCounts,
) {
  const highlights = await readDateCacheItemsConcurrently(dates, (date) => {
    const dateSignature = {
      ...signature,
      dateRange: {
        startDate: date,
        endDate: date,
      },
    };
    return readHuntScoreHighlightCache(staticStore, dateSignature, "dates");
  });
  if (!highlights) {
    return null;
  }
  return mergeHuntScoreHighlightDetails(
    highlights,
    storeName,
    storeMachineNames,
    machineSlotCounts,
  );
}

function mergeHuntScoreSnapshots(snapshotGroups) {
  const snapshots = (Array.isArray(snapshotGroups) ? snapshotGroups : [])
    .flatMap((group) => (Array.isArray(group) ? group : []))
    .filter((snapshot) => String(snapshot?.baseDate ?? snapshot?.date ?? "").trim())
    .sort((left, right) =>
      String(right.baseDate ?? right.date).localeCompare(String(left.baseDate ?? left.date)),
    );
  return snapshots.length > 0 ? snapshots : null;
}

async function readHuntScoreSnapshotDateCaches(staticStore, signature, dates) {
  const snapshotGroups = await readDateCacheItemsConcurrently(dates, (date) => {
    const dateSignature = {
      ...signature,
      dateRange: {
        startDate: date,
        endDate: date,
      },
    };
    return readHuntScoreSnapshotCache(staticStore, dateSignature, "dates");
  });
  if (!snapshotGroups) {
    return null;
  }
  return mergeHuntScoreSnapshots(snapshotGroups);
}

async function writeHuntScoreHighlightCache(
  staticStore,
  signature,
  highlight,
  snapshots = null,
  options = {},
) {
  if (!highlight || !Array.isArray(highlight.snapshots) || highlight.snapshots.length === 0) {
    return;
  }
  await Promise.resolve();

  const cachedSnapshots = cloneHuntScoreSnapshotsForCache(snapshots);
  const writes = [
    writeJsonToR2(
      buildHuntScoreCachePath(staticStore, signature, "ranges"),
      buildHuntScoreCachePayload(signature, highlight, "range", cachedSnapshots, {
        alreadyCloned: true,
      }),
    ),
  ];

  if (options?.writeDateCaches !== false) {
    const cachedSnapshotByDate = new Map(
      (cachedSnapshots ?? [])
        .map((snapshot) => [
          normalizeDateInput(snapshot?.baseDate ?? snapshot?.date),
          snapshot,
        ])
        .filter(([date]) => Boolean(date)),
    );

    for (const snapshot of highlight.snapshots) {
      const date = normalizeDateInput(snapshot?.date);
      if (!date) {
        continue;
      }
      const dateSignature = {
        ...signature,
        dateRange: {
          startDate: date,
          endDate: date,
        },
      };
      writes.push(
        writeJsonToR2(
          buildHuntScoreCachePath(staticStore, dateSignature, "dates"),
          buildHuntScoreCachePayload(
            dateSignature,
            {
              ...highlight,
              snapshots: [snapshot],
            },
            "date",
            cachedSnapshotByDate.has(date) ? [cachedSnapshotByDate.get(date)] : null,
            { alreadyCloned: true },
          ),
        ),
      );
    }
  }

  await Promise.allSettled(writes);
}

function buildLatestDateRangeFromRows(dateRows, limit = HUNT_SCORE_INITIAL_CACHE_DAYS) {
  const dates = (Array.isArray(dateRows) ? dateRows : [])
    .map((row) => normalizeDateInput(row?.date))
    .filter(Boolean)
    .slice(0, Math.max(1, limit));
  if (dates.length === 0) {
    return null;
  }
  return {
    startDate: dates.at(-1),
    endDate: dates[0],
    dates,
  };
}

function getHuntScoreRecordMachineName(row, storeName) {
  return (
    canonicalHuntScoreTargetMachineName(canonicalMachineName(row?.machine_name), storeName) ??
    canonicalMachineName(row?.machine_name)
  );
}

function buildHuntScoreRecordKey(row, storeName) {
  return [
    String(row?.target_date ?? "").trim(),
    getHuntScoreRecordMachineName(row, storeName),
    String(row?.slot_number ?? "").trim(),
  ].join("\u0000");
}

async function buildStaticHuntScoreSourceRowsForMachineNames(
  staticStore,
  sourceMachineNames,
  dateRange = null,
  options = {},
) {
  const store = readStaticStoreIdentity(staticStore);
  const huntScoreMachineNameSet = new Set(
    (Array.isArray(sourceMachineNames) ? sourceMachineNames : [])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName),
  );
  if (options?.preferMachineRows === true) {
    const targetRows = await readStaticMachineRecords(staticStore, sourceMachineNames, dateRange);
    if (targetRows.length > 0) {
      return {
        targetRows,
        storeRows: targetRows,
      };
    }
  }

  const storeRows = readStaticStoreRecords(staticStore, dateRange);
  if (storeRows.length === 0) {
    const targetRows = await readStaticMachineRecords(staticStore, sourceMachineNames, dateRange);
    return {
      targetRows,
      storeRows: targetRows,
    };
  }

  return {
    targetRows: storeRows.filter((row) =>
      huntScoreMachineNameSet.has(canonicalMachineName(row.machine_name)),
    ),
    storeRows,
  };
}

async function buildStaticHuntScoreSourceRows(staticStore, dateRange = null) {
  const store = readStaticStoreIdentity(staticStore);
  return buildStaticHuntScoreSourceRowsForMachineNames(
    staticStore,
    listHuntScoreSourceMachineNamesForStoreMachines(
      store.storeName,
      readStaticStoreRecentMachineNames(staticStore),
    ),
    dateRange,
  );
}

async function buildStaticMachineHuntScoreHighlight(
  staticStore,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
  dateRange = null,
  sourceMachineNames = null,
  options = {},
) {
  const store = readStaticStoreIdentity(staticStore);
  if (!isHuntScoreTargetStore(store.storeName)) {
    return null;
  }

  const normalizedDateRange = normalizeDateRangeInput(dateRange);
  const sourceDateRange = expandDateRangeForHuntScoreSource(normalizedDateRange);
  const normalizedSourceMachineNames = (Array.isArray(sourceMachineNames) ? sourceMachineNames : [])
    .map((name) => canonicalMachineName(name))
    .filter(Boolean);
  const huntScoreLogic = resolveFixedStoreHuntScoreLogic(store.storeName);
  const cacheSignature = buildHuntScoreCacheSignature(staticStore, {
    sourceMachineNames: normalizedSourceMachineNames.length > 0 ? normalizedSourceMachineNames : null,
    logicKeys: [huntScoreLogic.key],
    differenceMode,
    settingEstimateMode,
    dateRange: normalizedDateRange,
  });
  const storeMachineNames = readStaticStoreRecentMachineNames(staticStore);
  const machineSlotCounts = buildStaticStoreMachineSlotCounts(staticStore);

  if (options.useCache !== false) {
    const cachedHighlight = await readHuntScoreHighlightCache(staticStore, cacheSignature);
    if (cachedHighlight) {
      return cachedHighlight;
    }

    const cachedDateHighlight = await readHuntScoreHighlightDateCaches(
      staticStore,
      cacheSignature,
      options.cacheDates,
      store.storeName,
      storeMachineNames,
      machineSlotCounts,
    );
    if (cachedDateHighlight) {
      return cachedDateHighlight;
    }
  }

  if (options.cacheOnly === true) {
    return null;
  }

  const { targetRows, storeRows } = normalizedSourceMachineNames.length > 0
    ? await buildStaticHuntScoreSourceRowsForMachineNames(
        staticStore,
        normalizedSourceMachineNames,
        sourceDateRange,
      )
    : await buildStaticHuntScoreSourceRows(staticStore, sourceDateRange);
  const snapshots = buildHuntScoreSnapshots(
    targetRows,
    storeRows,
    store.storeName,
    huntScoreLogic.key,
    normalizeDifferenceMode(differenceMode),
    {
      settingEstimateMode: normalizeSettingEstimateMode(settingEstimateMode),
      targetDateRange: normalizedDateRange,
    },
  );
  const highlight = buildMachineHuntScoreHighlightDetail(
    store.storeName,
    snapshots,
    storeMachineNames,
    machineSlotCounts,
  );
  if (options.writeCache !== false) {
    await writeHuntScoreHighlightCache(staticStore, cacheSignature, highlight, snapshots);
  }
  return highlight;
}

async function buildStaticMachineDetail(
  staticStore,
  machineName,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
) {
  const store = readStaticStoreIdentity(staticStore);
  const requestedMachineName = canonicalMachineName(machineName);
  const machines = (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .map((machine) => ({
      machineName: String(machine.machineName ?? "").trim(),
      latestDate: machine.latestDate ? String(machine.latestDate) : null,
    }))
    .filter((machine) => machine.machineName && machine.latestDate);
  const activeMachineNames = readStaticStoreRecentMachineNames(staticStore);
  const activeHuntScoreMachineNameSet = new Set(
    listHuntScoreTargetMachineNamesForStoreMachines(store.storeName, activeMachineNames)
      .flatMap((name) => [name, canonicalMachineName(name)])
      .filter(Boolean),
  );
  const machinesByCanonicalName = buildMachineSummaryByCanonicalName(machines);
  const requestedCombinedGroup = findCombinedMachineGroup(requestedMachineName);
  const combinedChildMachines = requestedCombinedGroup
    ? getAvailableCombinedMachineGroup(requestedCombinedGroup, machinesByCanonicalName)
    : null;
  const detailMachineName = combinedChildMachines ? requestedCombinedGroup.groupName : requestedMachineName;
  const requestedMachineNames = combinedChildMachines
    ? requestedCombinedGroup.machineNames
    : [requestedMachineName];
  const requestedHuntScoreMachineNames = new Set(
    requestedMachineNames
      .map((name) => canonicalHuntScoreTargetMachineName(name, store.storeName) ?? canonicalMachineName(name))
      .filter(Boolean),
  );
  const requestedHuntScoreMachineName =
    canonicalHuntScoreTargetMachineName(requestedMachineName, store.storeName) ?? requestedMachineName;
  const huntScoreEnabled = combinedChildMachines
    ? requestedMachineNames.some((name) =>
        activeHuntScoreMachineNameSet.has(
          canonicalHuntScoreTargetMachineName(name, store.storeName) ?? canonicalMachineName(name),
        ),
      )
    : activeHuntScoreMachineNameSet.has(canonicalMachineName(requestedHuntScoreMachineName));
  let huntScoreHighlight = null;
  let rows = await readStaticMachineRecords(staticStore, requestedMachineNames);

  if (huntScoreEnabled) {
    rows = rows
      .map((row) => ({
        ...row,
        machine_name: combinedChildMachines
          ? getHuntScoreRecordMachineName(row, store.storeName)
          : requestedHuntScoreMachineName,
      }))
      .filter((row) =>
        combinedChildMachines
          ? requestedHuntScoreMachineNames.has(getHuntScoreRecordMachineName(row, store.storeName))
          : true,
      );
  }

  if (rows.length === 0) {
    return null;
  }

  const machineDetail = buildMachineDetail(rows);
  const initialCacheRange = huntScoreEnabled
    ? buildLatestDateRangeFromRows(machineDetail.dateRows, HUNT_SCORE_INITIAL_CACHE_DAYS)
    : null;
  const fixedHuntScoreLogic = isHuntScoreTargetStore(store.storeName)
    ? resolveFixedStoreHuntScoreLogic(store.storeName)
    : null;
  if (initialCacheRange) {
    huntScoreHighlight = await buildStaticMachineHuntScoreHighlight(
      staticStore,
      fixedHuntScoreLogic?.key ?? "",
      differenceMode,
      settingEstimateMode,
      {
        startDate: initialCacheRange.startDate,
        endDate: initialCacheRange.endDate,
      },
      requestedMachineNames,
      {
        cacheOnly: true,
        cacheDates: initialCacheRange.dates,
      },
    );
  }
  return {
    dataSource: "json",
    store: {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
      eventFilters: store.eventFilters,
    },
    huntScoreLogic: fixedHuntScoreLogic,
    differenceMode: normalizeDifferenceMode(differenceMode),
    settingEstimateMode: normalizeSettingEstimateMode(settingEstimateMode),
    machineName: detailMachineName,
    slotNumbers: machineDetail.slotNumbers,
    slotLabels: machineDetail.slotLabels,
    dateRows: machineDetail.dateRows,
    storeDayStatuses: readStaticStoreDayStatuses(staticStore),
    summary: machineDetail.summary,
    isCombinedMachineGroup: Boolean(combinedChildMachines),
    childMachineNames: combinedChildMachines?.map((machine) => machine.machineName) ?? [],
    huntScoreHighlight,
    huntScoreEnabled,
    initialHuntScoreDays: HUNT_SCORE_INITIAL_CACHE_DAYS,
  };
}

export async function registerPendingStoreUrl(storeUrl) {
  const normalizedStoreUrl = normalizeStoreUrl(storeUrl);
  const stores = await getStoreList();
  if (stores.some((store) => normalizeStoreUrl(store.storeUrl) === normalizedStoreUrl)) {
    return { status: "exists", storeUrl: normalizedStoreUrl };
  }
  throw new Error("店舗URLの追加はGUIアプリで行ってください。");
}

export const getStoreDetail = cache(async function getStoreDetail(storeId) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    return buildStaticStoreDetail(staticStore);
  }

  return null;
});

export const getMachineDetail = cache(async function getMachineDetail(
  storeId,
  machineName,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    return await buildStaticMachineDetail(
      staticStore,
      machineName,
      huntScoreLogicKey,
      differenceMode,
      settingEstimateMode,
    );
  }

  return null;
});

export const getMachineHuntScoreHighlight = cache(async function getMachineHuntScoreHighlight(
  storeId,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
  dateRange = null,
  sourceMachineNames = null,
) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    return await buildStaticMachineHuntScoreHighlight(
      staticStore,
      huntScoreLogicKey,
      differenceMode,
      settingEstimateMode,
      dateRange,
      sourceMachineNames,
    );
  }

  return null;
});

export const getHuntScoreInitialPageDetail = cache(async function getHuntScoreInitialPageDetail(
  storeId,
  backtestOptions = {},
  huntScoreLogicKey = "",
) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    return buildInitialHuntScoreDetail(staticStore, backtestOptions, huntScoreLogicKey);
  }

  return null;
});

function selectHuntScoreRankingDate(rankingDates, requestedDate = "", options = {}) {
  const safeRequestedDate = normalizeDateInput(requestedDate);
  const safeRankingDates = [
    ...new Set(
      (Array.isArray(rankingDates) ? rankingDates : [])
        .map((date) => normalizeDateInput(date))
        .filter(Boolean),
    ),
  ].sort((left, right) => right.localeCompare(left));

  if (safeRequestedDate && safeRankingDates.includes(safeRequestedDate)) {
    return safeRequestedDate;
  }

  if (options?.fallbackToPreviousDate === true && safeRequestedDate) {
    return safeRankingDates.find((date) => date < safeRequestedDate) ?? null;
  }

  return safeRankingDates[0] ?? null;
}

export const getHuntScoreRankingDetail = cache(async function getHuntScoreRankingDetail(
  storeId,
  requestedDate = "",
  requestedLimit = 20,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
  machineOptions = {},
) {
  const memoryCacheKey = buildHuntScoreRankingDetailMemoryCacheKey({
    storeId,
    requestedDate,
    requestedLimit,
    huntScoreLogicKey,
    differenceMode,
    settingEstimateMode,
    machineOptions,
  });
  const cachedDetail = readHuntScoreRankingDetailMemoryCache(memoryCacheKey);
  if (cachedDetail !== undefined) {
    return cachedDetail;
  }

  const snapshotDetail = await getHuntScoreSnapshotsForStore(
    storeId,
    huntScoreLogicKey,
    differenceMode,
    settingEstimateMode,
    {
      ...machineOptions,
      requestedDate,
      targetDateOnly: true,
    },
  );

  if (!snapshotDetail) {
    return null;
  }

  const { store, snapshots } = snapshotDetail;
  const availableMachineNames =
    snapshotDetail.availableMachineNames ?? listHuntScoreTargetMachineNames(store.store_name);
  const rankingMachineNames = snapshotDetail.rankingMachineNames ?? availableMachineNames;
  const rankingDateOptions = snapshotDetail.rankingDateOptions ?? snapshots.map((snapshot) => ({
    date: snapshot.baseDate,
    nextBusinessDate: snapshot.nextBusinessDate ?? null,
    hasSite7Data: snapshotUsesSite7Data(snapshot),
  }));
  const rankingDates = snapshotDetail.rankingDates ?? rankingDateOptions.map((option) => option.date);
  const selectedDate = snapshotDetail.selectedDate ?? selectHuntScoreRankingDate(
    rankingDates,
    requestedDate,
    { fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true },
  );
  const snapshot = snapshots.find((entry) => entry.baseDate === selectedDate) ?? null;
  const subSnapshot =
    snapshotDetail.subHuntScoreLogic && Array.isArray(snapshotDetail.subSnapshots)
      ? snapshotDetail.subSnapshots.find((entry) => entry.baseDate === selectedDate) ?? null
      : null;
  const snapshotRows = decorateRowsWithSubHuntScore(
    decorateRowsWithSite7MachineData(
      snapshot?.rows ?? [],
      buildSnapshotSite7MachineNameSet(snapshot),
      buildSnapshotSite7MachineFetchedAtMap(snapshot),
    ),
    subSnapshot,
  );
  const fullRankingGroups = buildSelectedMachineRankingGroups(
    snapshotRows,
    rankingMachineNames,
  );
  const expectedRbOnlyRequested = machineOptions?.expectedRbOnly === true;
  const expectedRbFilteredRankingGroups = expectedRbOnlyRequested
    ? filterRankingGroupsByExpectedRb(fullRankingGroups, store.id, store.store_name)
    : null;
  const fullRankingTotalCount = fullRankingGroups.reduce(
    (maxCount, group) => Math.max(maxCount, group.totalCount),
    0,
  );
  const expectedRbFilteredTotalCount = (expectedRbFilteredRankingGroups ?? []).reduce(
    (maxCount, group) => Math.max(maxCount, group.totalCount),
    0,
  );
  const expectedRbOnlyFallback =
    expectedRbOnlyRequested && fullRankingTotalCount > 0 && expectedRbFilteredTotalCount === 0;
  const filteredRankingGroups =
    expectedRbOnlyRequested && !expectedRbOnlyFallback
      ? expectedRbFilteredRankingGroups
      : fullRankingGroups;
  const rankingLimit = normalizeRankingLimit(requestedLimit);
  const totalCount = filteredRankingGroups.reduce(
    (maxCount, group) => Math.max(maxCount, group.totalCount),
    0,
  );
  const displayLimit = totalCount > 0 ? Math.min(rankingLimit, totalCount) : rankingLimit;
  const rankingGroups = limitRankingGroups(filteredRankingGroups, displayLimit);
  const rankingRows = rankingGroups.flatMap((group) => group.rows);

  const detail = {
    dataSource: snapshotDetail.dataSource ?? "json",
    huntScoreLogic: snapshotDetail.huntScoreLogic,
    huntScoreLogicKeys: snapshotDetail.huntScoreLogics?.map((logic) => logic.key) ?? [snapshotDetail.huntScoreLogic.key],
    huntScoreLogics: snapshotDetail.huntScoreLogics ?? [snapshotDetail.huntScoreLogic],
    subHuntScoreLogic: snapshotDetail.subHuntScoreLogic ?? null,
    usesCombinedHuntScoreLogic: (snapshotDetail.huntScoreLogics?.length ?? 1) > 1,
    differenceMode: snapshotDetail.differenceMode,
    settingEstimateMode: snapshotDetail.settingEstimateMode,
    store: {
      id: store.id,
      storeName: store.store_name,
      storeUrl: store.store_url,
    },
    availableMachineNames,
    allMachineOptions: snapshotDetail.allMachineOptions ?? [],
    storeLatestDate: snapshotDetail.storeLatestDate ?? null,
    rankingDateOptions,
    rankingDates,
    selectedDate,
    requestedDate,
    requestedDateStatus: snapshotDetail.requestedDateStatus ?? null,
    limit: rankingLimit,
    predictionDate: snapshot?.baseDate ?? null,
    nextBusinessDate: snapshot?.nextBusinessDate ?? null,
    machineSlotCounts: snapshotDetail.machineSlotCounts ?? {},
    machineEvaluationSettings: snapshotDetail.machineEvaluationSettings ?? [],
    beamHikariNeoSpatialSelectionEnabled:
      snapshotDetail.beamHikariNeoSpatialSelectionEnabled === true,
    expectedRbOnlyRequested,
    expectedRbOnlyApplied: expectedRbOnlyRequested && expectedRbFilteredTotalCount > 0,
    expectedRbOnlyFallback,
    predictionHasSite7Data: snapshotUsesSite7Data(snapshot),
    rows: rankingRows,
    rankingGroups,
    totalCount,
    hasActualResults: rankingRows.some((row) => row.nextRecord),
  };
  writeHuntScoreRankingDetailMemoryCache(memoryCacheKey, detail);
  return detail;
});

function countSnapshotRows(snapshots) {
  let total = 0;
  for (const snapshot of Array.isArray(snapshots) ? snapshots : []) {
    total += Array.isArray(snapshot?.rows) ? snapshot.rows.length : 0;
  }
  return total;
}

async function readPrecomputedBacktestSnapshotsForStore(
  staticStore,
  {
    logicKeys = [],
    scoreDifferenceMode = undefined,
    settingEstimateMode = undefined,
    targetDateRange = null,
    requireDefaultMachineEvaluation = false,
    expectedMachineEvaluationSignature = "",
  } = {},
) {
  const store = readStaticStoreIdentity(staticStore);
  if (!store.id || !store.storeName) {
    return null;
  }

  const logicDetails = getHuntScoreLogicDetails(logicKeys, store.storeName);
  if (logicDetails.length === 0) {
    return null;
  }

  const normalizedDiffMode = normalizeDifferenceMode(scoreDifferenceMode);
  const normalizedSetMode = normalizeSettingEstimateMode(settingEstimateMode);
  const dataVersion = buildPrecomputedBacktestDataVersion(staticStore);
  const historyReset = buildPrecomputedBacktestHistoryResetSignature(store.storeName);
  const snapshotCache = getSharedMemoryCache("precomputedBacktestSnapshots", {
    maxEntries: PRECOMPUTED_BACKTEST_MEMORY_CACHE_MAX_ENTRIES,
    ttlMs: PRECOMPUTED_BACKTEST_MEMORY_CACHE_TTL_MS,
    maxWeight: PRECOMPUTED_BACKTEST_MEMORY_CACHE_MAX_ROWS,
    getWeight: (entry) => entry?.rowCount ?? 1,
  });

  const resolvedEntries = await Promise.all(
    logicDetails.map(async (logic) => {
      const relativePath = buildPrecomputedBacktestSnapshotPath(
        store.id,
        logic.key,
        normalizedDiffMode,
        normalizedSetMode,
      );
      if (!relativePath) {
        return null;
      }
      const cacheKey = buildPrecomputedSnapshotCacheKey(relativePath, dataVersion, historyReset);
      const cached = cacheKey ? snapshotCache.get(cacheKey) : undefined;
      if (cached !== undefined) {
        return cached;
      }

      const payload = await readStaticWebDataPayload(relativePath);
      if (!payload || typeof payload !== "object" || !payload.packedSnapshots) {
        return null;
      }
      const unpackedSnapshots = unpackPrecomputedBacktestPayload(payload);
      const entry = {
        payloadMeta: {
          ...payload,
          packedSnapshots: true,
        },
        unpackedSnapshots,
        rowCount: Math.max(1, countSnapshotRows(unpackedSnapshots)),
      };
      if (cacheKey) {
        snapshotCache.set(cacheKey, entry);
      }
      return entry;
    }),
  );

  for (let index = 0; index < logicDetails.length; index += 1) {
    const logic = logicDetails[index];
    const entry = resolvedEntries[index];
    const valid = isPrecomputedBacktestPayloadValid(entry?.payloadMeta, {
      staticStore,
      logicKey: logic.key,
      scoreDifferenceMode: normalizedDiffMode,
      settingEstimateMode: normalizedSetMode,
      targetDateRange,
      requireAllTargetMachines: true,
      requireDefaultMachineEvaluation: requireDefaultMachineEvaluation && index === 0,
      expectedMachineEvaluationSignature,
    });
    if (!valid) {
      return null;
    }
  }

  const unpackedGroups = resolvedEntries.map((entry) => entry.unpackedSnapshots);
  const combinedSnapshots = combinePrecomputedLogicSnapshots(
    unpackedGroups,
    logicDetails.map((logic) => logic.key),
    store.storeName,
  );
  if (combinedSnapshots.length === 0) {
    return null;
  }

  return {
    snapshots: combinedSnapshots,
    availableMachineNames: Array.isArray(resolvedEntries[0]?.payloadMeta?.availableMachineNames)
      ? resolvedEntries[0].payloadMeta.availableMachineNames
      : [],
  };
}

function coversAllStoreTargetMachines(staticStore, requestMachineNames) {
  const store = readStaticStoreIdentity(staticStore);
  const allStoreTargetMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    store.storeName,
    readStaticStoreMachineNames(staticStore),
  );
  if (allStoreTargetMachineNames.length === 0) {
    return false;
  }
  const requestCanonicalSet = new Set(
    (Array.isArray(requestMachineNames) ? requestMachineNames : [])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName)
      .filter(Boolean),
  );
  return allStoreTargetMachineNames.every((name) =>
    requestCanonicalSet.has(canonicalMachineName(name)),
  );
}

function readStaticStoreEarliestDateForMachines(staticStore, machineNames = []) {
  const allowedSet = new Set(
    (Array.isArray(machineNames) ? machineNames : [])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName)
      .filter(Boolean),
  );
  let earliest = null;
  for (const entry of readStaticStoreMachinePeriodEntries(staticStore)) {
    if (allowedSet.size > 0 && !allowedSet.has(canonicalMachineName(entry.machineName))) {
      continue;
    }
    const candidate = normalizeDateInput(entry.earliestDate);
    if (candidate && (!earliest || candidate < earliest)) {
      earliest = candidate;
    }
  }
  return earliest;
}

async function writePrecomputedBacktestSnapshotForStore(staticStore, snapshots, options = {}) {
  const store = readStaticStoreIdentity(staticStore);
  if (!store.id || !store.storeName || !Array.isArray(snapshots) || snapshots.length === 0) {
    return false;
  }

  const payload = buildPrecomputedBacktestPayload({
    staticStore,
    snapshots,
    ...options,
  });
  if (!payload) {
    return false;
  }

  const relativePath = buildPrecomputedBacktestSnapshotPath(
    store.id,
    payload.logicKey,
    payload.scoreDifferenceMode,
    payload.settingEstimateMode,
  );
  if (!relativePath) {
    return false;
  }

  return writeJsonToR2(relativePath, payload);
}

async function getHuntScoreSnapshotsForStore(
  storeId,
  huntScoreLogicKey = "",
  differenceMode = undefined,
  settingEstimateMode = undefined,
  machineOptions = {},
) {
  const staticStore = await readStaticStoreById(storeId);
  if (staticStore) {
    const staticIdentity = readStaticStoreIdentity(staticStore);
    if (!isHuntScoreTargetStore(staticIdentity.storeName)) {
      return null;
    }
    const huntScoreLogic = resolveFixedStoreHuntScoreLogic(staticIdentity.storeName);
    const huntScoreLogics = [huntScoreLogic];
    const normalizedDifferenceMode = normalizeDifferenceMode(differenceMode);
    const normalizedSettingEstimateMode = normalizeSettingEstimateMode(settingEstimateMode);
    const storeMachineNames = readStaticStoreMachineNamesForBacktest(staticStore, machineOptions);
    const availableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
      staticIdentity.storeName,
      storeMachineNames,
    );
    const machineEvaluationSettings = buildStoreMachineEvaluationSettings(
      staticIdentity.storeName,
      availableMachineNames,
      machineOptions?.machineEvaluationSettings,
    );
    const beamHikariNeoSpatialSelectionEnabled =
      normalizeBeamHikariNeoSpatialSelectionEnabled(
        machineOptions?.beamHikariNeoSpatialSelection,
      );
    const includeMachineEvaluationMetrics = hasConfiguredMachineEvaluationSettings(
      machineEvaluationSettings,
    );
    const machineEvaluationMachineNames = includeMachineEvaluationMetrics
      ? machineEvaluationSettings
          .filter((setting) => setting.hasDefinition)
          .map((setting) => setting.machineName)
      : [];
    const machineEvaluationHistoryWindowDays = includeMachineEvaluationMetrics
      ? MACHINE_EVALUATION_HISTORY_WINDOW_DAYS
      : undefined;
    const rankingMachineNames = normalizeInitialMachineSelection(availableMachineNames, machineOptions);
    const targetDateOnly = machineOptions?.targetDateOnly === true;
    const requestedDate = String(machineOptions?.requestedDate ?? "").trim();
    const sourceRequestMachineNames = expandCombinedMachineNamesForOptions(
      rankingMachineNames,
      machineOptions,
    );
    const sourceMachineNames = listHuntScoreSourceMachineNamesForStoreMachines(
      staticIdentity.storeName,
      sourceRequestMachineNames,
    );
    const sourceDateRangeOptions = {
      ...machineOptions,
      machineEvaluationHistoryWindowDays,
    };
    const sourceDateRange = targetDateOnly
      ? buildTargetDateOnlySourceDateRange(staticStore, sourceMachineNames, sourceDateRangeOptions)
      : buildCrossStoreSourceDateRange(staticStore, sourceMachineNames, sourceDateRangeOptions);
    const targetDateRange = targetDateOnly
      ? null
      : buildBacktestSnapshotDateRange(staticStore, sourceMachineNames, machineOptions);
    const subHuntScoreLogic = resolveOptionalHuntScoreLogic(
      machineOptions?.subHuntScoreLogicKey,
      staticIdentity.storeName,
    );
    const defaultMachineEvaluationSettings = buildStoreMachineEvaluationSettings(
      staticIdentity.storeName,
      availableMachineNames,
      {},
    );
    const currentMachineEvalSignature = buildMachineEvaluationSettingsSignature(
      machineEvaluationSettings,
    );
    const defaultMachineEvalSignature = buildMachineEvaluationSettingsSignature(
      defaultMachineEvaluationSettings,
    );
    const usesDefaultMachineEvaluationSettings =
      currentMachineEvalSignature === defaultMachineEvalSignature;
    const canUsePrecomputedBacktest =
      machineOptions?.backtestOnly === true &&
      !targetDateOnly &&
      !subHuntScoreLogic &&
      !beamHikariNeoSpatialSelectionEnabled &&
      usesDefaultMachineEvaluationSettings &&
      rankingMachineNames.length > 0 &&
      Boolean(targetDateRange);

    if (canUsePrecomputedBacktest) {
      const precomputed = await readPrecomputedBacktestSnapshotsForStore(staticStore, {
        logicKeys: huntScoreLogics.map((logic) => logic.key),
        scoreDifferenceMode: normalizedDifferenceMode,
        settingEstimateMode: normalizedSettingEstimateMode,
        targetDateRange,
        requireDefaultMachineEvaluation: includeMachineEvaluationMetrics,
        expectedMachineEvaluationSignature: defaultMachineEvalSignature,
      });
      if (precomputed) {
        const filteredSnapshots = filterPrecomputedSnapshotsForRequest(precomputed.snapshots, {
          targetDateRange,
          allowedMachineNames: sourceRequestMachineNames,
        });
        const precomputedRankingDateOptions = filteredSnapshots.map((snapshot) => ({
          date: snapshot.baseDate,
          nextBusinessDate: snapshot.nextBusinessDate ?? null,
        }));
        const precomputedRankingDates = precomputedRankingDateOptions.map((option) => option.date);
        const precomputedSelectedDate = selectHuntScoreRankingDate(
          precomputedRankingDates,
          requestedDate,
          { fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true },
        );
        const snapshotMachineNames = [
          ...new Set(
            filteredSnapshots
              .flatMap((snapshot) => (Array.isArray(snapshot.rows) ? snapshot.rows : []))
              .map((row) => String(row.machineName ?? "").trim())
              .filter(Boolean),
          ),
        ];
        const detailAvailableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
          staticIdentity.storeName,
          [...new Set([...storeMachineNames, ...snapshotMachineNames])],
        );
        const machineSlotCounts = buildStaticStoreMachineSlotCounts(staticStore);
        const allMachineOptions = buildStaticStoreTargetMachinePeriodOptions(
          staticStore,
          machineSlotCounts,
        );
        const storeLatestDate = readStaticStoreLatestDate(staticStore);
        return {
          dataSource: "json",
          huntScoreLogic,
          huntScoreLogics,
          subHuntScoreLogic,
          differenceMode: normalizedDifferenceMode,
          settingEstimateMode: normalizedSettingEstimateMode,
          availableMachineNames: detailAvailableMachineNames,
          allMachineOptions,
          storeLatestDate,
          loadedDateRange:
            targetDateRange ??
            (precomputedRankingDates.length > 0
              ? { startDate: precomputedRankingDates.at(-1), endDate: precomputedRankingDates[0] }
              : null),
          loadedMachineNames: sourceRequestMachineNames,
          rankingMachineNames,
          rankingDateOptions: precomputedRankingDateOptions,
          rankingDates: precomputedRankingDates,
          selectedDate: precomputedSelectedDate,
          requestedDateStatus: findStaticStoreDayStatus(staticStore, requestedDate),
          machineSlotCounts,
          machineEvaluationSettings,
          beamHikariNeoSpatialSelectionEnabled,
          store: {
            id: staticIdentity.id,
            store_name: staticIdentity.storeName,
            store_url: staticIdentity.storeUrl,
            eventFilters: staticIdentity.eventFilters,
          },
          snapshots: filteredSnapshots,
          subSnapshots: [],
        };
      }
    }

    const precheckRangeSignature =
      !targetDateOnly && !subHuntScoreLogic && rankingMachineNames.length > 0 && targetDateRange
        ? buildHuntScoreCacheSignature(staticStore, {
            sourceMachineNames: sourceRequestMachineNames.length > 0 ? sourceRequestMachineNames : null,
            logicKeys: huntScoreLogics.map((logic) => logic.key),
            differenceMode: normalizedDifferenceMode,
            settingEstimateMode: normalizedSettingEstimateMode,
            dateRange: targetDateRange,
            machineEvaluationHistoryWindowDays,
          })
        : null;
    let baseSnapshots = precheckRangeSignature
      ? await readHuntScoreSnapshotCache(staticStore, precheckRangeSignature)
      : null;
    let cacheHitKind = baseSnapshots ? "range" : "none";
    let rankingDateOptions = [];
    let rankingDates = [];
    let selectedDate = null;
    let snapshotTargetRows = [];
    let snapshotStoreRows = [];
    let snapshotOptions = null;
    let cacheSignature = precheckRangeSignature;

    if (baseSnapshots) {
      rankingDateOptions = baseSnapshots.map((snapshot) => ({
        date: snapshot.baseDate,
        nextBusinessDate: snapshot.nextBusinessDate ?? null,
      }));
      rankingDates = rankingDateOptions.map((option) => option.date);
      selectedDate = selectHuntScoreRankingDate(
        rankingDates,
        requestedDate,
        { fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true },
      );
    } else {
      const preferMachineRows =
        rankingMachineNames.length > 0 && rankingMachineNames.length < availableMachineNames.length;
      const { targetRows, storeRows } =
        rankingMachineNames.length > 0
          ? await buildStaticHuntScoreSourceRowsForMachineNames(
              staticStore,
              sourceMachineNames,
              sourceDateRange,
              { preferMachineRows },
            )
          : { targetRows: [], storeRows: [] };
      rankingDateOptions = listHuntScoreRankingDateOptions(targetRows, storeRows);
      rankingDates = rankingDateOptions.map((option) => option.date);
      selectedDate = selectHuntScoreRankingDate(
        rankingDates,
        requestedDate,
        { fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true },
      );
      const snapshotSourceDateRange = targetDateOnly
        ? buildTargetDateOnlySnapshotDateRange(selectedDate, sourceDateRangeOptions)
        : null;
      snapshotTargetRows = targetDateOnly
        ? filterRowsByDateRange(targetRows, snapshotSourceDateRange)
        : targetRows;
      snapshotStoreRows = targetDateOnly
        ? filterRowsByDateRange(storeRows, snapshotSourceDateRange)
        : storeRows;
      snapshotOptions = targetDateOnly
        ? {
            targetDate: selectedDate,
            settingEstimateMode: normalizedSettingEstimateMode,
            machineEvaluationHistoryWindowDays,
            includeMachineEvaluationMetrics,
            machineEvaluationMachineNames,
          }
        : {
            targetDateRange,
            settingEstimateMode: normalizedSettingEstimateMode,
            machineEvaluationHistoryWindowDays,
            includeMachineEvaluationMetrics,
            machineEvaluationMachineNames,
          };
      const cacheDateRange = targetDateOnly && selectedDate
        ? {
            startDate: selectedDate,
            endDate: selectedDate,
          }
        : targetDateRange;
      cacheSignature = cacheDateRange
        ? buildHuntScoreCacheSignature(staticStore, {
            sourceMachineNames: sourceRequestMachineNames.length > 0 ? sourceRequestMachineNames : null,
            logicKeys: huntScoreLogics.map((logic) => logic.key),
            differenceMode: normalizedDifferenceMode,
            settingEstimateMode: normalizedSettingEstimateMode,
            dateRange: cacheDateRange,
            machineEvaluationHistoryWindowDays,
          })
        : null;
      const cacheDates = cacheDateRange
        ? rankingDates.filter((date) =>
            (!cacheDateRange.startDate || date >= cacheDateRange.startDate) &&
            (!cacheDateRange.endDate || date <= cacheDateRange.endDate),
          )
        : [];
      if (!precheckRangeSignature && cacheSignature) {
        baseSnapshots = await readHuntScoreSnapshotCache(staticStore, cacheSignature);
        if (baseSnapshots) {
          cacheHitKind = "range";
        }
      }
      if (!baseSnapshots && cacheSignature) {
        baseSnapshots = await readHuntScoreSnapshotDateCaches(staticStore, cacheSignature, cacheDates);
        if (baseSnapshots) {
          cacheHitKind = "dates";
        }
      }
      if (!baseSnapshots) {
        baseSnapshots = buildCombinedHuntScoreSnapshots(
          snapshotTargetRows,
          snapshotStoreRows,
          staticIdentity.storeName,
          huntScoreLogics.map((logic) => logic.key),
          normalizedDifferenceMode,
          snapshotOptions,
        );
      }
    }
    const snapshots = decorateSnapshotsWithMachineEvaluation(
      baseSnapshots,
      machineEvaluationSettings,
      {
        storeName: staticIdentity.storeName,
        dateSpecificRanking: targetDateOnly,
        machineEvaluationDayMode: normalizeMachineEvaluationDayMode(
          machineOptions?.machineEvaluationDayMode,
        ),
        beamHikariNeoSpatialSelectionEnabled,
        eventFilters: staticIdentity.eventFilters,
      },
    );
    const subSnapshots = subHuntScoreLogic
      ? buildHuntScoreSnapshots(
          snapshotTargetRows,
          snapshotStoreRows,
          staticIdentity.storeName,
          subHuntScoreLogic.key,
          normalizedDifferenceMode,
          {
            ...snapshotOptions,
            includeMachineEvaluationMetrics: false,
          },
        )
      : [];
    if (cacheSignature && baseSnapshots.length > 0 && cacheHitKind !== "range") {
      const cacheHighlight = buildMachineHuntScoreHighlightDetail(
        staticIdentity.storeName,
        baseSnapshots,
        storeMachineNames,
        buildStaticStoreMachineSlotCounts(staticStore),
      );
      void writeHuntScoreHighlightCache(staticStore, cacheSignature, cacheHighlight, baseSnapshots, {
        writeDateCaches: cacheHitKind === "none",
      }).catch(() => {});
    }
    if (
      cacheHitKind === "none" &&
      !targetDateOnly &&
      !beamHikariNeoSpatialSelectionEnabled &&
      usesDefaultMachineEvaluationSettings &&
      huntScoreLogics.length === 1 &&
      snapshots.length > 0 &&
      targetDateRange &&
      coversAllStoreTargetMachines(staticStore, sourceRequestMachineNames)
    ) {
      const storeEarliestDate = readStaticStoreEarliestDateForMachines(
        staticStore,
        sourceMachineNames,
      );
      const coversFullHistory = Boolean(
        storeEarliestDate &&
          targetDateRange.startDate &&
          targetDateRange.startDate <= storeEarliestDate,
      );
      void writePrecomputedBacktestSnapshotForStore(staticStore, snapshots, {
        logicKey: huntScoreLogics[0].key,
        scoreDifferenceMode: normalizedDifferenceMode,
        settingEstimateMode: normalizedSettingEstimateMode,
        coverageStartDate: targetDateRange.startDate,
        coverageEndDate: targetDateRange.endDate,
        coversFullHistory,
        coversAllTargetMachines: true,
        includesDefaultMachineEvaluation: includeMachineEvaluationMetrics,
        machineEvaluationSignature: defaultMachineEvalSignature,
        availableMachineNames: listHuntScoreTargetMachineNamesForStoreMachines(
          staticIdentity.storeName,
          readStaticStoreMachineNames(staticStore),
        ),
      }).catch(() => {});
    }
    const snapshotMachineNames = [
      ...new Set(
        snapshots
          .flatMap((snapshot) => (Array.isArray(snapshot.rows) ? snapshot.rows : []))
          .map((row) => String(row.machineName ?? "").trim())
          .filter(Boolean),
      ),
    ];
    const displayStoreMachineNames =
      targetDateOnly && selectedDate && selectedDate !== normalizeDateInput(requestedDate)
        ? readStaticStoreMachineNamesForPeriod(staticStore, {
            targetDate: selectedDate,
            targetDateOnly: true,
            fallbackToPreviousDate: machineOptions?.fallbackToPreviousDate === true,
          })
        : storeMachineNames;
    const detailAvailableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
      staticIdentity.storeName,
      [...new Set([...displayStoreMachineNames, ...snapshotMachineNames])],
    );
    const machineSlotCounts = buildStaticStoreMachineSlotCounts(staticStore);
    const allMachineOptions = buildStaticStoreTargetMachinePeriodOptions(
      staticStore,
      machineSlotCounts,
    );
    const storeLatestDate = readStaticStoreLatestDate(staticStore);
    return {
      dataSource: "json",
      huntScoreLogic,
      huntScoreLogics,
      subHuntScoreLogic,
      differenceMode: normalizedDifferenceMode,
      settingEstimateMode: normalizedSettingEstimateMode,
      availableMachineNames: detailAvailableMachineNames,
      allMachineOptions,
      storeLatestDate,
      loadedDateRange:
        targetDateRange ??
        (rankingDates.length > 0
          ? { startDate: rankingDates.at(-1), endDate: rankingDates[0] }
          : null),
      loadedMachineNames: sourceRequestMachineNames,
      rankingMachineNames,
      rankingDateOptions,
      rankingDates,
      selectedDate,
      requestedDateStatus: findStaticStoreDayStatus(staticStore, requestedDate),
      machineSlotCounts,
      machineEvaluationSettings,
      beamHikariNeoSpatialSelectionEnabled,
      store: {
        id: staticIdentity.id,
        store_name: staticIdentity.storeName,
        store_url: staticIdentity.storeUrl,
        eventFilters: staticIdentity.eventFilters,
      },
      snapshots,
      subSnapshots,
    };
  }

  return null;
}

function normalizeRankingLimit(requestedLimit) {
  return Number.isInteger(requestedLimit) && requestedLimit >= 1 ? requestedLimit : DEFAULT_HUNT_RANKING_LIMIT;
}

function buildHuntScoreMapByRowKey(snapshot) {
  return new Map(
    (Array.isArray(snapshot?.rows) ? snapshot.rows : [])
      .map((row) => {
        const rowKey = String(row?.rowKey ?? "").trim();
        const huntScore = Number(row?.huntScore);
        return rowKey && Number.isFinite(huntScore) ? [rowKey, huntScore] : null;
      })
      .filter(Boolean),
  );
}

function decorateRowsWithSubHuntScore(rows, subSnapshot) {
  const subHuntScoreByRowKey = buildHuntScoreMapByRowKey(subSnapshot);
  if (subHuntScoreByRowKey.size === 0) {
    return rows;
  }

  return rows.map((row) => {
    const rowKey = String(row?.rowKey ?? "").trim();
    const subHuntScore = subHuntScoreByRowKey.get(rowKey);
    return Number.isFinite(subHuntScore)
      ? {
          ...row,
          subHuntScore,
        }
      : row;
  });
}

function buildSelectedMachineRankingGroups(rows, selectedMachineNames) {
  const safeSelectedMachineNames = (Array.isArray(selectedMachineNames) ? selectedMachineNames : [])
    .map((value) => String(value ?? "").trim())
    .filter(Boolean);
  const selectedMachineNameSet = new Set(
    safeSelectedMachineNames,
  );

  if (selectedMachineNameSet.size === 0) {
    return [];
  }

  const rowsByMachineName = new Map(safeSelectedMachineNames.map((machineName) => [machineName, []]));
  const selectedRows = (Array.isArray(rows) ? rows : [])
    .filter((row) => selectedMachineNameSet.has(String(row.machineName ?? "").trim()));

  selectedRows.forEach((row, index) => {
    const machineName = String(row.machineName ?? "").trim();
    const machineRows = rowsByMachineName.get(machineName);
    if (!machineRows) {
      return;
    }

    const machineRank = machineRows.length + 1;
    machineRows.push({
      ...row,
      overallRank: row.rank,
      selectedRank: index + 1,
      machineRank,
      rank: machineRank,
    });
  });

  return safeSelectedMachineNames
    .map((machineName) => ({
      machineName,
      totalCount: rowsByMachineName.get(machineName)?.length ?? 0,
      rows: rowsByMachineName.get(machineName) ?? [],
    }))
    .filter((group) => group.totalCount > 0);
}

function filterRankingGroupsByExpectedRb(rankingGroups, storeId, storeName) {
  return rankingGroups
    .map((group) => {
      const rows = (Array.isArray(group.rows) ? group.rows : []).filter((row) =>
        hasExpectedRbForHuntRankingRow(storeId, storeName, row),
      );
      return {
        ...group,
        totalCount: rows.length,
        rows,
      };
    })
    .filter((group) => group.totalCount > 0);
}

function limitRankingGroups(rankingGroups, displayLimit) {
  return rankingGroups.map((group) => ({
    ...group,
    limit: Math.min(displayLimit, group.totalCount),
    allRows: group.rows,
    rows: group.rows.slice(0, displayLimit),
  }));
}

function buildBacktestOptionsForStore(store, backtestOptions) {
  const hasRequestedEventFilters =
    backtestOptions?.eventTouched ||
    (Array.isArray(backtestOptions?.dayTails) && backtestOptions.dayTails.length > 0) ||
    Boolean(backtestOptions?.zoro) ||
    (Array.isArray(backtestOptions?.weekdays) && backtestOptions.weekdays.length > 0) ||
    (Array.isArray(backtestOptions?.monthDays) && backtestOptions.monthDays.length > 0);

  if (hasRequestedEventFilters) {
    return {
      ...backtestOptions,
      settingEstimateMode: normalizeSettingEstimateMode(backtestOptions?.settingEstimateMode),
      settingDistribution: normalizeSettingDistribution(backtestOptions?.settingDistribution),
    };
  }

  const storeEventFilters = store?.eventFilters?.isActive ? store.eventFilters : null;
  const defaultEventFilters =
    storeEventFilters ?? HUNT_BACKTEST_DEFAULT_EVENT_FILTERS[String(store?.store_name ?? store?.storeName ?? "").trim()];
  if (!defaultEventFilters) {
    return {
      ...backtestOptions,
      settingEstimateMode: normalizeSettingEstimateMode(backtestOptions?.settingEstimateMode),
      settingDistribution: normalizeSettingDistribution(backtestOptions?.settingDistribution),
    };
  }

  return {
    ...backtestOptions,
    settingEstimateMode: normalizeSettingEstimateMode(backtestOptions?.settingEstimateMode),
    settingDistribution: normalizeSettingDistribution(backtestOptions?.settingDistribution),
    dayTails: defaultEventFilters.dayTails,
    zoro: defaultEventFilters.zoro,
    weekdays: defaultEventFilters.weekdays,
    monthDays: defaultEventFilters.monthDays,
  };
}

function normalizeCrossStoreBacktestLimit(value) {
  return Math.min(
    readPositiveInteger(value, DEFAULT_CROSS_STORE_BACKTEST_LIMIT),
    MAX_CROSS_STORE_BACKTEST_LIMIT,
  );
}

function normalizeCrossStoreRankingMetric(value) {
  return value === "differenceTotal" ? "differenceTotal" : "payoutRate";
}

function normalizeCrossStoreInitialMachineSelection(machineNames, options = {}) {
  const machineTouched = normalizeMachineSelectionTouched(options?.machineTouched);
  if (machineTouched) {
    return normalizeInitialMachineSelection(machineNames, options);
  }

  const machineNameSet = new Set(machineNames);
  const defaultMachineNames = DEFAULT_CROSS_STORE_MACHINE_NAMES.filter((machineName) =>
    machineNameSet.has(machineName),
  );
  return defaultMachineNames.length > 0 ? defaultMachineNames : machineNames;
}

function normalizeLocationFilterValues(value, availableValues) {
  const availableValueSet = new Set(availableValues);
  return [...new Set(splitOptionValues(value))]
    .map((entry) => String(entry ?? "").trim())
    .filter((entry) => entry && availableValueSet.has(entry));
}

function buildCrossStoreLocationDetail(storeEntries, options = {}) {
  const locations = (Array.isArray(storeEntries) ? storeEntries : [])
    .map((storeEntry) => {
      const identity = readStaticStoreEntryIdentity(storeEntry);
      const prefectureName = identity.prefectureName || UNKNOWN_PREFECTURE_LABEL;
      const areaName = identity.areaName || UNKNOWN_AREA_LABEL;
      return {
        prefectureName,
        areaName,
        areaKey: `${prefectureName} / ${areaName}`,
      };
    })
    .filter((location) => location.prefectureName);
  const prefectureCounts = new Map();
  const areaCounts = new Map();

  for (const location of locations) {
    prefectureCounts.set(
      location.prefectureName,
      (prefectureCounts.get(location.prefectureName) ?? 0) + 1,
    );
    if (!areaCounts.has(location.areaKey)) {
      areaCounts.set(location.areaKey, {
        key: location.areaKey,
        prefectureName: location.prefectureName,
        areaName: location.areaName,
        count: 0,
      });
    }
    areaCounts.get(location.areaKey).count += 1;
  }

  const prefectureNames = [...prefectureCounts.keys()].sort((left, right) =>
    left.localeCompare(right, "ja"),
  );
  const areaEntries = [...areaCounts.values()].sort(
    (left, right) =>
      left.prefectureName.localeCompare(right.prefectureName, "ja") ||
      left.areaName.localeCompare(right.areaName, "ja"),
  );
  const selectedPrefectures = normalizeLocationFilterValues(
    options?.prefectures,
    prefectureNames,
  );
  const selectedAreaKeys = normalizeLocationFilterValues(
    options?.areaKeys,
    areaEntries.map((entry) => entry.key),
  );
  const selectedPrefectureSet = new Set(selectedPrefectures);
  const selectedAreaKeySet = new Set(selectedAreaKeys);
  const areaGroupsByPrefecture = new Map();

  for (const areaEntry of areaEntries) {
    if (!areaGroupsByPrefecture.has(areaEntry.prefectureName)) {
      areaGroupsByPrefecture.set(areaEntry.prefectureName, {
        prefectureName: areaEntry.prefectureName,
        options: [],
      });
    }
    areaGroupsByPrefecture.get(areaEntry.prefectureName).options.push({
      ...areaEntry,
      checked: selectedAreaKeySet.has(areaEntry.key),
    });
  }

  return {
    selectedPrefectures,
    selectedAreaKeys,
    selectedPrefectureSet,
    selectedAreaKeySet,
    prefectureOptions: prefectureNames.map((prefectureName) => ({
      name: prefectureName,
      count: prefectureCounts.get(prefectureName) ?? 0,
      checked: selectedPrefectureSet.has(prefectureName),
    })),
    areaOptionGroups: [...areaGroupsByPrefecture.values()],
  };
}

function storeEntryMatchesCrossStoreLocation(storeEntry, locationDetail) {
  const identity = readStaticStoreEntryIdentity(storeEntry);
  const prefectureName = identity.prefectureName || UNKNOWN_PREFECTURE_LABEL;
  const areaName = identity.areaName || UNKNOWN_AREA_LABEL;
  const areaKey = `${prefectureName} / ${areaName}`;

  if (
    locationDetail.selectedPrefectureSet.size > 0 &&
    !locationDetail.selectedPrefectureSet.has(prefectureName)
  ) {
    return false;
  }
  if (
    locationDetail.selectedAreaKeySet.size > 0 &&
    !locationDetail.selectedAreaKeySet.has(areaKey)
  ) {
    return false;
  }
  return true;
}

function buildCrossStoreBacktestOptions(options = {}, availableMachineNames = null) {
  const machineNames = Array.isArray(availableMachineNames) && availableMachineNames.length > 0
    ? availableMachineNames
    : DEFAULT_CROSS_STORE_MACHINE_NAMES;
  const huntScoreLogics = [];
  const huntScoreLogicKeys = [];
  const scoreMaxLimit = calculateBacktestScoreFilterMax("sum", 1);
  const selectedMachineNames = normalizeCrossStoreInitialMachineSelection(machineNames, options);
  const selectedMachineNameSet = new Set(selectedMachineNames);
  const combineAimJuggler = shouldCombineMachineGroupForOptions(
    COMBINED_MACHINE_GROUPS[0],
    options?.machineNames,
    options,
  );
  const combineHanabi = shouldCombineMachineGroupForOptions(
    COMBINED_MACHINE_GROUPS[1],
    options?.machineNames,
    options,
  );
  const hasScopedRankOption =
    hasProvidedOption(options, "machineRankMin") ||
    hasProvidedOption(options, "machineRankMax") ||
    hasProvidedOption(options, "selectedRankMin") ||
    hasProvidedOption(options, "selectedRankMax");
  const defaultRankMin = hasScopedRankOption ? null : 1;
  const defaultRankMax = hasScopedRankOption ? null : 3;
  const scopedRankFilters = buildScopedRankFilters({
    rankMin: readPositiveIntegerOption(options, "rankMin", defaultRankMin),
    rankMax: readPositiveIntegerOption(options, "rankMax", defaultRankMax),
    rankScope: options?.rankScope,
    machineRankMin: readPositiveIntegerOption(options, "machineRankMin", null),
    machineRankMax: readPositiveIntegerOption(options, "machineRankMax", null),
    selectedRankMin: readPositiveIntegerOption(options, "selectedRankMin", null),
    selectedRankMax: readPositiveIntegerOption(options, "selectedRankMax", null),
  });
  const requirementOptions = buildConditionRequirementOptions(options, {
    rankRequired: DEFAULT_HUNT_RANK_REQUIRED,
    machineRankRequired: DEFAULT_HUNT_RANK_REQUIRED,
    selectedRankRequired: DEFAULT_HUNT_RANK_REQUIRED,
    scoreRequired: DEFAULT_HUNT_SCORE_REQUIRED,
    nextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    upperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    machineNextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    selectedNextGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    machineUpperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
    selectedUpperGapRequired: DEFAULT_HUNT_NEXT_GAP_REQUIRED,
  });
  const scoreFilter = buildScoreFilter(
    readNumberOption(options, "scoreMin", 70),
    readNumberOption(options, "scoreMax", null),
    scoreMaxLimit,
  );
  const {
    machineNextGapFilter,
    selectedNextGapFilter,
    machineUpperGapFilter,
    selectedUpperGapFilter,
  } = buildBoundaryGapFilters(options);

  return {
    periodMode: options?.periodMode === "range" ? "range" : "recent",
    recentDays: readPositiveInteger(options?.recentDays, DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS),
    useStoreDefaultLogic: true,
    huntScoreLogicKeys,
    huntScoreLogics,
    scoreMaxLimit,
    startDate: normalizeDateInput(options?.startDate),
    endDate: normalizeDateInput(options?.endDate),
    machineNames,
    machineOptions: machineNames.map((machineName) => ({
      name: machineName,
      checked: selectedMachineNameSet.has(machineName),
    })),
    selectedMachineNames,
    rankMin: scopedRankFilters.rankFilter.rankMin,
    rankMax: scopedRankFilters.rankFilter.rankMax,
    machineRankMin: scopedRankFilters.machineRankFilter.rankMin,
    machineRankMax: scopedRankFilters.machineRankFilter.rankMax,
    selectedRankMin: scopedRankFilters.selectedRankFilter.rankMin,
    selectedRankMax: scopedRankFilters.selectedRankFilter.rankMax,
    scoreMin: scoreFilter.scoreMin,
    scoreMax: scoreFilter.scoreMax,
    machineNextGapMin: machineNextGapFilter.nextGapMin,
    machineNextGapMax: machineNextGapFilter.nextGapMax,
    selectedNextGapMin: selectedNextGapFilter.nextGapMin,
    selectedNextGapMax: selectedNextGapFilter.nextGapMax,
    machineUpperGapMin: machineUpperGapFilter.upperGapMin,
    machineUpperGapMax: machineUpperGapFilter.upperGapMax,
    selectedUpperGapMin: selectedUpperGapFilter.upperGapMin,
    selectedUpperGapMax: selectedUpperGapFilter.upperGapMax,
    rankRequired: requirementOptions.rankRequired,
    machineRankRequired: requirementOptions.machineRankRequired,
    selectedRankRequired: requirementOptions.selectedRankRequired,
    scoreRequired: requirementOptions.scoreRequired,
    machineNextGapRequired: requirementOptions.machineNextGapRequired,
    selectedNextGapRequired: requirementOptions.selectedNextGapRequired,
    machineUpperGapRequired: requirementOptions.machineUpperGapRequired,
    selectedUpperGapRequired: requirementOptions.selectedUpperGapRequired,
    rankScope: scopedRankFilters.rankScope,
    scoreDifferenceMode: normalizeDifferenceMode(options?.scoreDifferenceMode),
    differenceMode: normalizeDifferenceMode(options?.differenceMode),
    settingEstimateMode: normalizeSettingEstimateMode(options?.settingEstimateMode),
    settingDistribution: normalizeSettingDistribution(options?.settingDistribution),
    combineAimJuggler,
    combineHanabi,
    eventFilters: {
      dayTails: normalizeEventDayTails(options?.dayTails),
      zoro: Boolean(options?.zoro),
      weekdays: normalizeEventWeekdays(options?.weekdays),
      monthDays: normalizeEventMonthDays(options?.monthDays),
    },
    minActualRows: readNonNegativeInteger(
      options?.minActualRows,
      DEFAULT_CROSS_STORE_MIN_ACTUAL_ROWS,
    ),
    minMatchedDateCount: readNonNegativeInteger(
      options?.minMatchedDateCount,
      DEFAULT_CROSS_STORE_MIN_MATCHED_DATES,
    ),
    minSlotCount: readOptionalNonNegativeInteger(options?.minSlotCount),
    maxSlotCount: readOptionalNonNegativeInteger(options?.maxSlotCount),
    limit: normalizeCrossStoreBacktestLimit(options?.limit),
    rankingMetric: normalizeCrossStoreRankingMetric(options?.rankingMetric),
  };
}

async function mapWithConcurrency(items, concurrency, mapper) {
  const safeItems = Array.isArray(items) ? items : [];
  const results = new Array(safeItems.length);
  let nextIndex = 0;
  const workerCount = Math.max(1, Math.min(concurrency, safeItems.length));

  await Promise.all(
    Array.from({ length: workerCount }, async () => {
      while (nextIndex < safeItems.length) {
        const currentIndex = nextIndex;
        nextIndex += 1;
        results[currentIndex] = await mapper(safeItems[currentIndex], currentIndex);
      }
    }),
  );

  return results;
}

function sortHuntScoreMachineNamesWithDefaults(machineNames) {
  const names = [...new Set((Array.isArray(machineNames) ? machineNames : [])
    .map((machineName) => String(machineName ?? "").trim())
    .filter(Boolean))];
  const nameSet = new Set(names);
  const defaultNames = DEFAULT_CROSS_STORE_MACHINE_NAMES.filter((machineName) =>
    nameSet.has(machineName),
  );
  const otherNames = names
    .filter((machineName) => !DEFAULT_CROSS_STORE_MACHINE_NAMES.includes(machineName))
    .sort((left, right) => left.localeCompare(right, "ja", { numeric: true }));
  return [...defaultNames, ...otherNames];
}

async function readCrossStoreMachineIndex() {
  const indexCache = getSharedMemoryCache("crossStoreMachineIndex", {
    maxEntries: 2,
    ttlMs: CROSS_STORE_MACHINE_INDEX_MEMORY_CACHE_TTL_MS,
  });
  const cachedIndex = indexCache.get(CROSS_STORE_MACHINE_INDEX_PATH);
  if (cachedIndex !== undefined) {
    return cachedIndex;
  }

  try {
    const payload = await readStaticWebDataPayload(CROSS_STORE_MACHINE_INDEX_PATH);
    if (
      payload &&
      payload.version === CROSS_STORE_MACHINE_INDEX_VERSION &&
      payload.stores &&
      typeof payload.stores === "object"
    ) {
      indexCache.set(CROSS_STORE_MACHINE_INDEX_PATH, payload);
      return payload;
    }
  } catch {
    // 機種インデックス未作成または読込失敗時は各店舗JSONから取得します。
  }
  return null;
}

async function listCrossStoreBacktestMachinePeriodDetail(storeEntries, options = {}) {
  const staticStoreByEntry = new Map();
  const indexStaticStoreByEntry = new Map();
  const existingMachineIndex = await readCrossStoreMachineIndex();
  const indexStoresMap =
    existingMachineIndex?.stores && typeof existingMachineIndex.stores === "object"
      ? existingMachineIndex.stores
      : {};
  const updatedIndexRecords = {};

  const storeMachineResults = await mapWithConcurrency(
    storeEntries,
    CROSS_STORE_BACKTEST_CONCURRENCY,
    async (storeEntry) => {
      try {
        const storeId = String(storeEntry?.id ?? "").trim();
        const existingRecord = storeId ? indexStoresMap[storeId] : null;
        let workingStore = null;

        if (existingRecord && isCrossStoreMachineIndexRecordFresh(existingRecord, storeEntry)) {
          workingStore = buildLightweightStaticStoreFromIndexRecord(
            storeEntry,
            existingRecord,
            existingMachineIndex,
          );
          if (workingStore) {
            indexStaticStoreByEntry.set(storeEntry, workingStore);
          }
        }

        if (!workingStore) {
          const staticStore = await readStaticStoreByEntry(storeEntry);
          if (!staticStore) {
            return null;
          }
          workingStore = staticStore;
          staticStoreByEntry.set(storeEntry, staticStore);
          if (storeId) {
            const freshRecord = buildCrossStoreMachineIndexRecord(staticStore, storeEntry);
            if (freshRecord) {
              updatedIndexRecords[storeId] = freshRecord;
            }
          }
        }

        const store = readStaticStoreIdentity(workingStore);
        if (!isHuntScoreTargetStore(store.storeName)) {
          return null;
        }
        const recentMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
          store.storeName,
          readStaticStoreRecentMachineNames(workingStore),
        );
        const periodMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
          store.storeName,
          readStaticStoreMachineNamesForPeriod(workingStore, options),
        );
        const targetMachineOptions = buildStaticStoreTargetMachinePeriodOptions(workingStore);
        return {
          recentMachineNames,
          periodMachineNames,
          targetMachineOptions,
        };
      } catch {
        return null;
      }
    },
  );

  if (Object.keys(updatedIndexRecords).length > 0) {
    const mergedIndex = mergeCrossStoreMachineIndexPayload(
      existingMachineIndex,
      updatedIndexRecords,
    );
    const indexCache = getSharedMemoryCache("crossStoreMachineIndex", {
      maxEntries: 2,
      ttlMs: CROSS_STORE_MACHINE_INDEX_MEMORY_CACHE_TTL_MS,
    });
    indexCache.set(CROSS_STORE_MACHINE_INDEX_PATH, mergedIndex);
    void writeJsonToR2(CROSS_STORE_MACHINE_INDEX_PATH, mergedIndex, {
      cacheControl: "no-store",
    }).catch(() => {});
  }

  const recentNameSet = new Set();
  const periodNameSet = new Set();
  const optionByName = new Map();

  for (const result of storeMachineResults) {
    if (!result) {
      continue;
    }
    for (const name of result.recentMachineNames) {
      recentNameSet.add(name);
    }
    for (const name of result.periodMachineNames) {
      periodNameSet.add(name);
    }
    for (const option of result.targetMachineOptions) {
      const current = optionByName.get(option.name) ?? {
        name: option.name,
        latestDate: null,
        earliestDate: null,
        isRecentActive: false,
      };
      if (option.latestDate && (!current.latestDate || option.latestDate > current.latestDate)) {
        current.latestDate = option.latestDate;
      }
      if (
        option.earliestDate &&
        (!current.earliestDate || option.earliestDate < current.earliestDate)
      ) {
        current.earliestDate = option.earliestDate;
      }
      optionByName.set(option.name, current);
    }
  }

  for (const name of recentNameSet) {
    const current = optionByName.get(name);
    if (current) {
      current.isRecentActive = true;
    }
  }

  const allMachineNames = sortHuntScoreMachineNamesWithDefaults([...optionByName.keys()]);
  const allMachineOptions = allMachineNames.map((name) => optionByName.get(name));
  const periodMachineNames = sortHuntScoreMachineNamesWithDefaults([...periodNameSet]);

  return {
    periodMachineNames,
    allMachineOptions,
    staticStoreByEntry,
    indexStaticStoreByEntry,
  };
}

function storeEntryHasBacktestData(storeEntry) {
  const identity = readStaticStoreEntryIdentity(storeEntry);
  return Boolean(identity.id && identity.storeName && storeEntry?.dataFile);
}

function calculateStaticStoreSlotCountForMachineNames(staticStore, machineNames, options = {}) {
  const targetMachineNameSet = new Set(
    (Array.isArray(machineNames) ? machineNames : [])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName),
  );
  const activeSlotCountsByCanonicalName =
    buildActiveStaticStoreMachineSlotCountsByCanonicalName(staticStore);
  let total = 0;

  for (const group of COMBINED_MACHINE_GROUPS) {
    const optionKey = String(group.optionKey ?? "").trim();
    if (!optionKey || !normalizeEnabledOption(options?.[optionKey], true)) {
      continue;
    }
    const groupMatches = group.machineNames.some((machineName) =>
      targetMachineNameSet.has(canonicalMachineName(machineName)),
    );
    if (!groupMatches) {
      continue;
    }

    total += readCombinedStaticStoreMachineSlotCount(staticStore, group);
    for (const machineName of group.machineNames) {
      targetMachineNameSet.delete(canonicalMachineName(machineName));
    }
  }

  for (const canonicalName of targetMachineNameSet) {
    const slotCount = Number(activeSlotCountsByCanonicalName.get(canonicalName) ?? 0);
    if (Number.isFinite(slotCount) && slotCount > 0) {
      total += slotCount;
    }
  }

  return total;
}

function slotCountMatchesCrossStoreRange(slotCount, backtestOptions) {
  if (
    backtestOptions.minSlotCount !== null &&
    Number(slotCount ?? 0) < backtestOptions.minSlotCount
  ) {
    return false;
  }
  if (
    backtestOptions.maxSlotCount !== null &&
    Number(slotCount ?? 0) > backtestOptions.maxSlotCount
  ) {
    return false;
  }
  return true;
}

function readStaticStoreLatestDateForMachines(staticStore, machineNames) {
  const machineNameSet = new Set(
    (Array.isArray(machineNames) ? machineNames : [])
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName),
  );
  const machineLatestDates = (Array.isArray(staticStore?.machines) ? staticStore.machines : [])
    .filter((machine) => machineNameSet.has(canonicalMachineName(machine?.machineName)))
    .map((machine) => normalizeDateInput(machine?.latestDate))
    .filter(Boolean)
    .sort((left, right) => right.localeCompare(left));
  return (
    machineLatestDates[0] ??
    normalizeDateInput(staticStore?.summary?.latestDate) ??
    null
  );
}

function buildTargetDateOnlySourceDateRange(staticStore, sourceMachineNames, options = {}) {
  const requestedHistoryWindowDays = Number(options?.machineEvaluationHistoryWindowDays);
  const sourceBufferDays = Math.max(
    CROSS_STORE_BACKTEST_WINDOW_BUFFER_DAYS,
    Number.isFinite(requestedHistoryWindowDays) ? requestedHistoryWindowDays : 0,
  );

  return buildHuntRankingDateLoadRange({
    requestedDate: options?.requestedDate,
    latestDate: readStaticStoreLatestDateForMachines(staticStore, sourceMachineNames),
    historyWindowDays: sourceBufferDays,
    nextResultBufferDays: CROSS_STORE_BACKTEST_NEXT_RESULT_BUFFER_DAYS,
  });
}

function buildTargetDateOnlySnapshotDateRange(selectedDate, options = {}) {
  const requestedHistoryWindowDays = Number(options?.machineEvaluationHistoryWindowDays);
  const sourceBufferDays = Math.max(
    CROSS_STORE_BACKTEST_WINDOW_BUFFER_DAYS,
    Number.isFinite(requestedHistoryWindowDays) ? requestedHistoryWindowDays : 0,
  );

  return buildHuntRankingSnapshotDateRange({
    selectedDate,
    historyWindowDays: sourceBufferDays,
    nextResultBufferDays: CROSS_STORE_BACKTEST_NEXT_RESULT_BUFFER_DAYS,
  });
}

function buildCrossStoreSourceDateRange(staticStore, sourceMachineNames, backtestOptions) {
  const latestDate = readStaticStoreLatestDateForMachines(staticStore, sourceMachineNames);
  if (!latestDate) {
    return null;
  }
  const requestedHistoryWindowDays = Number(backtestOptions?.machineEvaluationHistoryWindowDays);
  const sourceBufferDays = Math.max(
    CROSS_STORE_BACKTEST_WINDOW_BUFFER_DAYS,
    Number.isFinite(requestedHistoryWindowDays) ? requestedHistoryWindowDays : 0,
  );

  if (backtestOptions.periodMode === "range") {
    let startDate = backtestOptions.startDate;
    let endDate = backtestOptions.endDate;

    if (startDate && !endDate) {
      endDate = startDate;
    } else if (!startDate && endDate) {
      startDate = endDate;
    }

    if (startDate && endDate) {
      return {
        startDate: shiftDateInput(
          startDate <= endDate ? startDate : endDate,
          -sourceBufferDays,
        ),
        endDate: shiftDateInput(
          startDate <= endDate ? endDate : startDate,
          CROSS_STORE_BACKTEST_NEXT_RESULT_BUFFER_DAYS,
        ),
      };
    }
  }

  const fallbackStartDate = shiftDateInput(
    latestDate,
    -(backtestOptions.recentDays + sourceBufferDays),
  );
  return {
    startDate: fallbackStartDate,
    endDate: shiftDateInput(latestDate, CROSS_STORE_BACKTEST_NEXT_RESULT_BUFFER_DAYS),
  };
}

function buildBacktestSnapshotDateRange(staticStore, sourceMachineNames, backtestOptions) {
  const latestDate = readStaticStoreLatestDateForMachines(staticStore, sourceMachineNames);
  if (!latestDate) {
    return null;
  }

  if (backtestOptions.periodMode === "range") {
    let startDate = backtestOptions.startDate;
    let endDate = backtestOptions.endDate;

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

  return {
    startDate: shiftDateInput(latestDate, -(backtestOptions.recentDays - 1)),
    endDate: latestDate,
  };
}

function filterRowsByDateRange(rows, dateRange) {
  if (!dateRange?.startDate && !dateRange?.endDate) {
    return rows;
  }

  return (Array.isArray(rows) ? rows : []).filter((row) => {
    const targetDate = normalizeDateInput(row?.target_date);
    if (!targetDate) {
      return false;
    }
    if (dateRange.startDate && targetDate < dateRange.startDate) {
      return false;
    }
    if (dateRange.endDate && targetDate > dateRange.endDate) {
      return false;
    }
    return true;
  });
}

function buildCrossStoreBacktestRow(store, backtest, slotCount, huntScoreLogic = null) {
  const total = backtest.total ?? {};
  const actualRowCount = Number(backtest.actualRowCount ?? total.actualRowCount ?? 0);
  const differenceTotal = readNumber(total.differenceTotal) ?? 0;
  const averageDifference = actualRowCount > 0 ? differenceTotal / actualRowCount : null;
  const nonmatchingSummary = total.nonmatchingSummary ?? null;
  const nonmatchingActualRowCount = Number(nonmatchingSummary?.actualRowCount ?? 0);
  const nonmatchingDifferenceTotal = readNumber(nonmatchingSummary?.differenceTotal) ?? 0;
  const nonmatchingAverageDifference =
    nonmatchingActualRowCount > 0 ? nonmatchingDifferenceTotal / nonmatchingActualRowCount : null;

  return {
    store: {
      id: store.id,
      storeName: store.storeName,
      storeUrl: store.storeUrl,
      prefectureName: store.prefectureName,
      areaName: store.areaName,
    },
    huntScoreLogicKey: huntScoreLogic?.key ?? "",
    huntScoreLogicName: huntScoreLogic?.name ?? "",
    selectedMachineNames: backtest.selectedMachineNames,
    selectedMachineCount: backtest.selectedMachineNames.length,
    slotCount,
    targetDateCount: backtest.targetDateCount,
    matchedDateCount: backtest.matchedDateCount,
    actualRowCount,
    payoutRate: total.payoutRate,
    averageDifference,
    differenceTotal,
    gamesTotal: total.gamesTotal,
    averageGames: total.averageGames,
    averageSetting: total.averageSetting,
    setting35PlusRate: total.setting35PlusRate,
    setting4PlusRate: total.setting4PlusRate,
    setting45PlusRate: total.setting45PlusRate,
    setting5PlusRate: total.setting5PlusRate,
    winRate: total.winRate,
    averageHuntScore: total.averageHuntScore,
    averageUpperGap: total.averageUpperGap,
    averageNextGap: total.averageNextGap,
    nonmatchingSummary: nonmatchingSummary
      ? {
          ...nonmatchingSummary,
          averageDifference: nonmatchingAverageDifference,
        }
      : null,
    bbTotal: total.bbTotal,
    rbTotal: total.rbTotal,
    bbProbability: total.bbProbability,
    rbProbability: total.rbProbability,
    combinedProbability: total.combinedProbability,
    grapeDenominator: total.grapeDenominator,
  };
}

function buildCrossStoreSnapshotTargetDateRange(targetRows, storeRows, backtestOptions) {
  if (backtestOptions.periodMode === "range") {
    let startDate = backtestOptions.startDate;
    let endDate = backtestOptions.endDate;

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

  const latestDate = listHuntScoreRankingDateOptions(targetRows, storeRows)[0]?.date ?? null;
  if (!latestDate) {
    return null;
  }

  const recentDays = readPositiveInteger(
    backtestOptions.recentDays,
    DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS,
  );
  return {
    startDate: shiftDateInput(latestDate, -(recentDays + 1)),
    endDate: latestDate,
  };
}

function buildCrossStorePrecomputeDateRange(staticStore, sourceMachineNames, backtestOptions) {
  if (backtestOptions.periodMode === "range") {
    let startDate = normalizeDateInput(backtestOptions.startDate);
    let endDate = normalizeDateInput(backtestOptions.endDate);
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

  const latestDate = readStaticStoreLatestDateForMachines(staticStore, sourceMachineNames);
  if (!latestDate) {
    return null;
  }

  const recentDays = readPositiveInteger(
    backtestOptions.recentDays,
    DEFAULT_CROSS_STORE_BACKTEST_RECENT_DAYS,
  );
  return {
    startDate: shiftDateInput(latestDate, -(recentDays + 1)),
    endDate: latestDate,
  };
}

async function buildCrossStoreBacktestRowFromEntry(
  storeEntry,
  backtestOptions,
  preloadedStaticStore = null,
  indexStaticStore = null,
) {
  try {
    const sourceRequestMachineNames = expandCombinedMachineNamesForOptions(
      backtestOptions.selectedMachineNames,
      backtestOptions,
    );
    if (!preloadedStaticStore && indexStaticStore) {
      const preliminaryStore = readStaticStoreIdentity(indexStaticStore);
      if (
        !preliminaryStore.id ||
        !preliminaryStore.storeName ||
        !isHuntScoreTargetStore(preliminaryStore.storeName)
      ) {
        return null;
      }
      const preliminarySlotCount = calculateStaticStoreSlotCountForMachineNames(
        indexStaticStore,
        sourceRequestMachineNames,
        backtestOptions,
      );
      if (
        preliminarySlotCount <= 0 ||
        !slotCountMatchesCrossStoreRange(preliminarySlotCount, backtestOptions)
      ) {
        return null;
      }
    }

    const staticStore = preloadedStaticStore ?? (await readStaticStoreByEntry(storeEntry));
    if (!staticStore) {
      return null;
    }

    const store = readStaticStoreIdentity(staticStore);
    if (!store.id || !store.storeName || !isHuntScoreTargetStore(store.storeName)) {
      return null;
    }

    const slotCount = calculateStaticStoreSlotCountForMachineNames(
      staticStore,
      sourceRequestMachineNames,
      backtestOptions,
    );
    if (slotCount <= 0 || !slotCountMatchesCrossStoreRange(slotCount, backtestOptions)) {
      return null;
    }

    const storeMachineNames = readStaticStoreMachineNamesForPeriod(staticStore, backtestOptions);
    const storeHuntScoreMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
      store.storeName,
      storeMachineNames,
    );
    const sourceMachineNames = listHuntScoreSourceMachineNamesForStoreMachines(
      store.storeName,
      sourceRequestMachineNames,
    );
    // 店舗横断バックテストでも各店舗それぞれの現行ベスト既定ロジックを必ず適用する。
    const storeHuntScoreLogic = resolveFixedStoreHuntScoreLogic(store.storeName);
    const storeHuntScoreLogics = [storeHuntScoreLogic];
    const storeHuntScoreLogicKeys = [storeHuntScoreLogic.key];
    const precomputeCheckRange = buildCrossStorePrecomputeDateRange(
      staticStore,
      sourceMachineNames,
      backtestOptions,
    );
    const precomputed = precomputeCheckRange
      ? await readPrecomputedBacktestSnapshotsForStore(staticStore, {
          logicKeys: storeHuntScoreLogicKeys,
          scoreDifferenceMode: backtestOptions.scoreDifferenceMode,
          settingEstimateMode: backtestOptions.settingEstimateMode,
          targetDateRange: precomputeCheckRange,
          requireDefaultMachineEvaluation: false,
        })
      : null;

    let snapshots;
    if (precomputed) {
      snapshots = filterPrecomputedSnapshotsForRequest(precomputed.snapshots, {
        targetDateRange: precomputeCheckRange,
        allowedMachineNames: sourceRequestMachineNames,
      });
      if (snapshots.length === 0) {
        return null;
      }
    } else {
      const sourceDateRange = buildCrossStoreSourceDateRange(
        staticStore,
        sourceMachineNames,
        backtestOptions,
      );
      const { targetRows, storeRows } = await buildStaticHuntScoreSourceRowsForMachineNames(
        staticStore,
        sourceMachineNames,
        sourceDateRange,
        {
          preferMachineRows:
            backtestOptions.selectedMachineNames.length > 0 &&
            backtestOptions.selectedMachineNames.length < storeHuntScoreMachineNames.length,
        },
      );
      const targetRowsInRange = filterRowsByDateRange(targetRows, sourceDateRange);
      const storeRowsInRange = filterRowsByDateRange(storeRows, sourceDateRange);
      if (targetRowsInRange.length === 0 || storeRowsInRange.length === 0) {
        return null;
      }

      const targetDateRange = buildCrossStoreSnapshotTargetDateRange(
        targetRowsInRange,
        storeRowsInRange,
        backtestOptions,
      );
      snapshots = buildCombinedHuntScoreSnapshots(
        targetRowsInRange,
        storeRowsInRange,
        store.storeName,
        storeHuntScoreLogicKeys,
        backtestOptions.scoreDifferenceMode,
        {
          targetDateRange,
          settingEstimateMode: backtestOptions.settingEstimateMode,
          includeMachineEvaluationMetrics: false,
        },
      );
      if (
        snapshots.length > 0 &&
        storeHuntScoreLogicKeys.length === 1 &&
        targetDateRange &&
        coversAllStoreTargetMachines(staticStore, sourceRequestMachineNames)
      ) {
        const storeEarliestDate = readStaticStoreEarliestDateForMachines(
          staticStore,
          sourceMachineNames,
        );
        const coversFullHistory = Boolean(
          storeEarliestDate &&
            targetDateRange.startDate &&
            targetDateRange.startDate <= storeEarliestDate,
        );
        void writePrecomputedBacktestSnapshotForStore(staticStore, snapshots, {
          logicKey: storeHuntScoreLogicKeys[0],
          scoreDifferenceMode: backtestOptions.scoreDifferenceMode,
          settingEstimateMode: backtestOptions.settingEstimateMode,
          coverageStartDate: targetDateRange.startDate,
          coverageEndDate: targetDateRange.endDate,
          coversFullHistory,
          coversAllTargetMachines: true,
          includesDefaultMachineEvaluation: false,
          availableMachineNames: listHuntScoreTargetMachineNamesForStoreMachines(
            store.storeName,
            readStaticStoreMachineNames(staticStore),
          ),
        }).catch(() => {});
      }
    }
    const backtest = buildHuntScoreBacktestDetail(snapshots, {
      periodMode: backtestOptions.periodMode,
      recentDays: backtestOptions.recentDays,
      startDate: backtestOptions.startDate,
      endDate: backtestOptions.endDate,
      machineNames: backtestOptions.selectedMachineNames,
      machineTouched: true,
      rankMin: backtestOptions.rankMin,
      rankMax: backtestOptions.rankMax,
      machineRankMin: backtestOptions.machineRankMin,
      machineRankMax: backtestOptions.machineRankMax,
      selectedRankMin: backtestOptions.selectedRankMin,
      selectedRankMax: backtestOptions.selectedRankMax,
      scoreMin: backtestOptions.scoreMin,
      scoreMax: backtestOptions.scoreMax,
      machineNextGapMin: backtestOptions.machineNextGapMin,
      machineNextGapMax: backtestOptions.machineNextGapMax,
      selectedNextGapMin: backtestOptions.selectedNextGapMin,
      selectedNextGapMax: backtestOptions.selectedNextGapMax,
      machineUpperGapMin: backtestOptions.machineUpperGapMin,
      machineUpperGapMax: backtestOptions.machineUpperGapMax,
      selectedUpperGapMin: backtestOptions.selectedUpperGapMin,
      selectedUpperGapMax: backtestOptions.selectedUpperGapMax,
      rankRequired: backtestOptions.rankRequired,
      machineRankRequired: backtestOptions.machineRankRequired,
      selectedRankRequired: backtestOptions.selectedRankRequired,
      scoreRequired: backtestOptions.scoreRequired,
      machineNextGapRequired: backtestOptions.machineNextGapRequired,
      selectedNextGapRequired: backtestOptions.selectedNextGapRequired,
      machineUpperGapRequired: backtestOptions.machineUpperGapRequired,
      selectedUpperGapRequired: backtestOptions.selectedUpperGapRequired,
      rankScope: backtestOptions.rankScope,
      huntScoreLogicKeys: storeHuntScoreLogicKeys,
      huntScoreLogics: storeHuntScoreLogics,
      logicConditionMode: "sum",
      scoreDifferenceMode: backtestOptions.scoreDifferenceMode,
      differenceMode: backtestOptions.differenceMode,
      settingEstimateMode: backtestOptions.settingEstimateMode,
      settingDistribution: backtestOptions.settingDistribution,
      combineAimJuggler: backtestOptions.combineAimJuggler,
      combineHanabi: backtestOptions.combineHanabi,
      dayTails: backtestOptions.eventFilters.dayTails,
      zoro: backtestOptions.eventFilters.zoro,
      weekdays: backtestOptions.eventFilters.weekdays,
      monthDays: backtestOptions.eventFilters.monthDays,
      machineOrder: storeHuntScoreMachineNames,
      includeBreakdowns: false,
    });
    const payoutRate = readNumber(backtest.total?.payoutRate);
    if (
      backtest.selectedMachineNames.length === 0 ||
      backtest.actualRowCount <= 0 ||
      !Number.isFinite(payoutRate)
    ) {
      return null;
    }

    return buildCrossStoreBacktestRow(store, backtest, slotCount, storeHuntScoreLogic);
  } catch {
    return null;
  }
}

export async function getCrossStoreBacktestDetail(options = {}) {
  const index = await readStaticWebDataIndex();
  const allStoreEntries = (index?.stores ?? []).filter(storeEntryHasBacktestData);
  const locationDetail = buildCrossStoreLocationDetail(allStoreEntries, options);
  const storeEntries = allStoreEntries.filter((storeEntry) =>
    storeEntryMatchesCrossStoreLocation(storeEntry, locationDetail),
  );
  const {
    periodMachineNames,
    allMachineOptions,
    staticStoreByEntry,
    indexStaticStoreByEntry,
  } = await listCrossStoreBacktestMachinePeriodDetail(storeEntries, options);
  const backtestOptions = buildCrossStoreBacktestOptions(options, periodMachineNames);
  let allEvaluatedRows = [];
  let rows = [];

  if (options?.resultRequested) {
    const evaluatedRows = await mapWithConcurrency(
      storeEntries,
      CROSS_STORE_BACKTEST_CONCURRENCY,
      (storeEntry) =>
        buildCrossStoreBacktestRowFromEntry(
          storeEntry,
          backtestOptions,
          staticStoreByEntry.get(storeEntry) ?? null,
          indexStaticStoreByEntry.get(storeEntry) ?? null,
        ),
    );
    allEvaluatedRows = evaluatedRows.filter(Boolean);
    rows = allEvaluatedRows
      .filter(
        (row) =>
          Number(row.actualRowCount ?? 0) >= backtestOptions.minActualRows &&
          Number(row.matchedDateCount ?? 0) >= backtestOptions.minMatchedDateCount,
      )
      .sort((left, right) =>
        compareCrossStoreBacktestRows(left, right, backtestOptions.rankingMetric),
      )
      .slice(0, backtestOptions.limit)
      .map((row, index) => ({
        ...row,
        rank: index + 1,
      }));
  }

  const loadedCrossStoreScope = options?.resultRequested
    ? {
        hasClientRows: true,
        useStoreDefaultLogic: true,
        huntScoreLogicKeys: [],
        periodMode: backtestOptions.periodMode,
        recentDays: backtestOptions.recentDays,
        startDate: backtestOptions.startDate,
        endDate: backtestOptions.endDate,
        availableMachineNames: periodMachineNames,
        selectedMachineNames: backtestOptions.selectedMachineNames,
        combineAimJuggler: backtestOptions.combineAimJuggler,
        combineHanabi: backtestOptions.combineHanabi,
        scoreDifferenceMode: backtestOptions.scoreDifferenceMode,
        differenceMode: backtestOptions.differenceMode,
        settingEstimateMode: backtestOptions.settingEstimateMode,
        settingDistribution: backtestOptions.settingDistribution,
        eventFilters: backtestOptions.eventFilters,
        scoreMaxLimit: backtestOptions.scoreMaxLimit,
        machineRankMin: backtestOptions.machineRankMin,
        machineRankMax: backtestOptions.machineRankMax,
        selectedRankMin: backtestOptions.selectedRankMin,
        selectedRankMax: backtestOptions.selectedRankMax,
        scoreMin: backtestOptions.scoreMin,
        scoreMax: backtestOptions.scoreMax,
        machineUpperGapMin: backtestOptions.machineUpperGapMin,
        machineUpperGapMax: backtestOptions.machineUpperGapMax,
        machineNextGapMin: backtestOptions.machineNextGapMin,
        machineNextGapMax: backtestOptions.machineNextGapMax,
        selectedUpperGapMin: backtestOptions.selectedUpperGapMin,
        selectedUpperGapMax: backtestOptions.selectedUpperGapMax,
        selectedNextGapMin: backtestOptions.selectedNextGapMin,
        selectedNextGapMax: backtestOptions.selectedNextGapMax,
        machineRankRequired: backtestOptions.machineRankRequired,
        selectedRankRequired: backtestOptions.selectedRankRequired,
        scoreRequired: backtestOptions.scoreRequired,
        machineUpperGapRequired: backtestOptions.machineUpperGapRequired,
        machineNextGapRequired: backtestOptions.machineNextGapRequired,
        selectedUpperGapRequired: backtestOptions.selectedUpperGapRequired,
        selectedNextGapRequired: backtestOptions.selectedNextGapRequired,
        loadedMinSlotCount: backtestOptions.minSlotCount,
        loadedMaxSlotCount: backtestOptions.maxSlotCount,
        loadedPrefectures: locationDetail.selectedPrefectures,
        loadedAreaKeys: locationDetail.selectedAreaKeys,
        scannedStoreCount: storeEntries.length,
        scannedStoreLocations: storeEntries.map((storeEntry) => {
          const id = readStaticStoreEntryIdentity(storeEntry);
          return [id.prefectureName, id.areaName];
        }),
      }
    : null;

  return {
    dataSource: "json",
    resultRequested: Boolean(options?.resultRequested),
    useStoreDefaultLogic: true,
    huntScoreLogic: null,
    huntScoreLogicKeys: [],
    huntScoreLogics: [],
    usesCombinedHuntScoreLogic: false,
    logicOptions: [],
    prefectureOptions: locationDetail.prefectureOptions,
    areaOptionGroups: locationDetail.areaOptionGroups,
    selectedPrefectures: locationDetail.selectedPrefectures,
    selectedAreaKeys: locationDetail.selectedAreaKeys,
    periodMode: backtestOptions.periodMode,
    recentDays: backtestOptions.recentDays,
    startDate: backtestOptions.startDate,
    endDate: backtestOptions.endDate,
    machineOptions: backtestOptions.machineOptions,
    allMachineOptions,
    selectedMachineNames: backtestOptions.selectedMachineNames,
    rankMin: backtestOptions.rankMin,
    rankMax: backtestOptions.rankMax,
    machineRankMin: backtestOptions.machineRankMin,
    machineRankMax: backtestOptions.machineRankMax,
    selectedRankMin: backtestOptions.selectedRankMin,
    selectedRankMax: backtestOptions.selectedRankMax,
    scoreMin: backtestOptions.scoreMin,
    scoreMax: backtestOptions.scoreMax,
    scoreMaxLimit: backtestOptions.scoreMaxLimit,
    machineNextGapMin: backtestOptions.machineNextGapMin,
    machineNextGapMax: backtestOptions.machineNextGapMax,
    selectedNextGapMin: backtestOptions.selectedNextGapMin,
    selectedNextGapMax: backtestOptions.selectedNextGapMax,
    machineUpperGapMin: backtestOptions.machineUpperGapMin,
    machineUpperGapMax: backtestOptions.machineUpperGapMax,
    selectedUpperGapMin: backtestOptions.selectedUpperGapMin,
    selectedUpperGapMax: backtestOptions.selectedUpperGapMax,
    rankRequired: backtestOptions.rankRequired,
    machineRankRequired: backtestOptions.machineRankRequired,
    selectedRankRequired: backtestOptions.selectedRankRequired,
    scoreRequired: backtestOptions.scoreRequired,
    machineNextGapRequired: backtestOptions.machineNextGapRequired,
    selectedNextGapRequired: backtestOptions.selectedNextGapRequired,
    machineUpperGapRequired: backtestOptions.machineUpperGapRequired,
    selectedUpperGapRequired: backtestOptions.selectedUpperGapRequired,
    rankScope: backtestOptions.rankScope,
    scoreDifferenceMode: backtestOptions.scoreDifferenceMode,
    differenceMode: backtestOptions.differenceMode,
    settingEstimateMode: backtestOptions.settingEstimateMode,
    settingDistribution: backtestOptions.settingDistribution,
    showSettingDistribution: shouldShowSettingDistribution(backtestOptions.settingDistribution),
    showGrapeColumn: backtestOptions.selectedMachineNames.some(isHuntJugglerMachine),
    combineAimJuggler: backtestOptions.combineAimJuggler,
    combineHanabi: backtestOptions.combineHanabi,
    hasAimJugglerGroupOption: true,
    hasHanabiGroupOption: true,
    eventFilters: backtestOptions.eventFilters,
    minActualRows: backtestOptions.minActualRows,
    minMatchedDateCount: backtestOptions.minMatchedDateCount,
    minSlotCount: backtestOptions.minSlotCount,
    maxSlotCount: backtestOptions.maxSlotCount,
    limit: backtestOptions.limit,
    rankingMetric: backtestOptions.rankingMetric,
    scannedStoreCount: storeEntries.length,
    rankedStoreCount: rows.length,
    rows,
    allEvaluatedRows,
    loadedCrossStoreScope,
  };
}

export async function getHuntScoreAnalysisPageDetail(
  storeId,
  requestedDate = "",
  requestedLimit = 20,
  backtestOptions = {},
  _huntScoreLogicKey = "",
) {
  const normalizedBacktestOptions = {
    ...buildBacktestOptionsForStore(null, backtestOptions),
    huntScoreLogicKeys: [],
    logicConditionMode: "sum",
  };
  const snapshotDetail = await getHuntScoreSnapshotsForStore(
    storeId,
    "",
    normalizedBacktestOptions.scoreDifferenceMode,
    normalizedBacktestOptions.settingEstimateMode,
    {
      ...normalizedBacktestOptions,
      backtestOnly: true,
    },
  );

  if (!snapshotDetail) {
    return null;
  }

  const { store, snapshots } = snapshotDetail;
  const rankingDateOptions = snapshots.map((snapshot) => ({
    date: snapshot.baseDate,
    nextBusinessDate: snapshot.nextBusinessDate ?? null,
    hasSite7Data: snapshotUsesSite7Data(snapshot),
  }));
  const rankingDates = snapshots.map((snapshot) => snapshot.baseDate);
  const selectedDate = rankingDates.includes(requestedDate) ? requestedDate : rankingDates[0] ?? null;
  const snapshot = snapshots.find((entry) => entry.baseDate === selectedDate) ?? null;
  const machineOrder =
    snapshotDetail.availableMachineNames ?? listHuntScoreTargetMachineNames(store.store_name);
  const resolvedHuntScoreLogics = snapshotDetail.huntScoreLogics ?? [snapshotDetail.huntScoreLogic];
  const resolvedHuntScoreLogicKeys = resolvedHuntScoreLogics.map((logic) => logic.key);
  const backtest = {
    ...buildHuntScoreBacktestDetail(snapshots, {
      ...buildBacktestOptionsForStore(store, normalizedBacktestOptions),
      huntScoreLogicKeys: resolvedHuntScoreLogicKeys,
      huntScoreLogics: resolvedHuntScoreLogics,
      scoreDifferenceMode: normalizedBacktestOptions.scoreDifferenceMode,
      settingEstimateMode: normalizedBacktestOptions.settingEstimateMode,
      settingDistribution: normalizedBacktestOptions.settingDistribution,
      machineSlotCounts: snapshotDetail.machineSlotCounts,
      machineOrder,
    }),
    allMachineOptions: snapshotDetail.allMachineOptions ?? [],
    storeLatestDate: snapshotDetail.storeLatestDate ?? null,
    huntScoreLogic: snapshotDetail.huntScoreLogic,
  };
  const rankingLimit = normalizeRankingLimit(requestedLimit);
  const packedBacktestSnapshots = packSnapshotsForClientBacktest(snapshots);
  const loadedBacktestScope = {
    hasCompactSnapshots: Boolean(packedBacktestSnapshots),
    loadedStartDate: snapshotDetail.loadedDateRange?.startDate ?? rankingDates.at(-1) ?? null,
    loadedEndDate: snapshotDetail.loadedDateRange?.endDate ?? rankingDates[0] ?? null,
    storeLatestDate: snapshotDetail.storeLatestDate ?? null,
    loadedMachineNames:
      Array.isArray(snapshotDetail.loadedMachineNames) &&
      snapshotDetail.loadedMachineNames.length > 0
        ? snapshotDetail.loadedMachineNames
        : backtest.selectedMachineNames,
    machineOrder,
    machineSlotCounts: snapshotDetail.machineSlotCounts ?? {},
    allMachineOptions: snapshotDetail.allMachineOptions ?? [],
    huntScoreLogic: snapshotDetail.huntScoreLogic,
    huntScoreLogics: resolvedHuntScoreLogics,
    huntScoreLogicKeys: resolvedHuntScoreLogicKeys,
    scoreDifferenceMode: normalizedBacktestOptions.scoreDifferenceMode,
    settingEstimateMode: normalizedBacktestOptions.settingEstimateMode,
    beamHikariNeoSpatialSelectionEnabled: Boolean(
      snapshotDetail.beamHikariNeoSpatialSelectionEnabled,
    ),
  };

  return {
    dataSource: snapshotDetail.dataSource ?? "json",
    huntScoreLogic: snapshotDetail.huntScoreLogic,
    differenceMode: snapshotDetail.differenceMode,
    settingEstimateMode: snapshotDetail.settingEstimateMode,
    store: {
      id: store.id,
      storeName: store.store_name,
      storeUrl: store.store_url,
    },
    rankingDateOptions,
    rankingDates,
    selectedDate,
    requestedDate,
    limit: rankingLimit,
    predictionDate: snapshot?.baseDate ?? null,
    nextBusinessDate: snapshot?.nextBusinessDate ?? null,
    machineSlotCounts: snapshotDetail.machineSlotCounts ?? {},
    predictionHasSite7Data: snapshotUsesSite7Data(snapshot),
    rows: [],
    rankingGroups: [],
    totalCount: 0,
    hasActualResults: backtest.hasActualResults,
    backtest,
    packedBacktestSnapshots,
    loadedBacktestScope,
  };
}

export async function updateStoreEventSettings(storeId, eventSettings) {
  const dayTails = normalizeEventDayTails(eventSettings?.dayTails);
  const zoro = Boolean(eventSettings?.zoro);
  const weekdays = normalizeEventWeekdays(eventSettings?.weekdays);
  const monthDays = normalizeEventMonthDays(eventSettings?.monthDays);
  return createEventFilters(dayTails, zoro, weekdays, monthDays);
}

export function readRouteSegment(value) {
  if (typeof value !== "string") {
    return "";
  }

  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

export { matchesEventFilters, parseEventFilters } from "./event-filters";
