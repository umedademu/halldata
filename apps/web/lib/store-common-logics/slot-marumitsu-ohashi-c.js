import { getSettingEstimateDefinition } from "../setting-estimates.js";
import { readEffectiveBbCount, readEffectiveRbCount } from "../bonus-counts.js";

export const SLOT_MARUMITSU_OHASHI_C_LOGIC_KEY = "slot-marumitsu-ohashi-c";
export const SLOT_MARUMITSU_OHASHI_C_LOGIC_NAME = "スロットまるみつ大橋式C";
export const SLOT_MARUMITSU_OHASHI_C_WINDOW_DAYS = 7;
export const SLOT_MARUMITSU_OHASHI_C_HISTORY_WINDOW_DAYS = 90;

const HISTORY_GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;
const MIN_BASELINE_SAMPLES = 20;
const DEFAULT_NON_JUGGLER_BASELINE = Object.freeze({
  sigmaDiff: 1300,
  meanCombinedDen: 155,
  sigmaAngle: 250,
});

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;

function normalizeMachineText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, " ")
    .trim();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scaleLinear(value, lo, hi, points) {
  if (hi > lo) {
    return clamp((value - lo) / (hi - lo), 0, 1) * points;
  }
  return clamp((lo - value) / (lo - hi), 0, 1) * points;
}

function readFiniteNumber(value, fallback = 0) {
  if (value === null || value === undefined || value === "") {
    return fallback;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function readDateTimeMs(dateText) {
  const normalized = String(dateText ?? "").trim();
  if (!normalized) {
    return null;
  }
  const time = Date.parse(normalized);
  return Number.isFinite(time) ? time : null;
}

function filterHistoryAfterDateGap(rows, maxGapDays = HISTORY_GAP_RESET_DAYS) {
  if (!Array.isArray(rows) || rows.length <= 1 || !(maxGapDays > 0)) {
    return Array.isArray(rows) ? rows : [];
  }

  let startIndex = 0;
  for (let index = 1; index < rows.length; index += 1) {
    const prevTime = readDateTimeMs(rows[index - 1]?.row?.target_date ?? rows[index - 1]?.target_date);
    const currTime = readDateTimeMs(rows[index]?.row?.target_date ?? rows[index]?.target_date);
    if (!Number.isFinite(prevTime) || !Number.isFinite(currTime)) {
      continue;
    }
    if ((currTime - prevTime) / MS_PER_DAY > maxGapDays) {
      startIndex = index;
    }
  }

  return startIndex > 0 ? rows.slice(startIndex) : rows;
}

function readRowStats(windowRow) {
  const rawRow = windowRow?.row ?? windowRow;
  const games = readFiniteNumber(rawRow?.games_count, 0);
  const bb = readEffectiveBbCount(rawRow) ?? 0;
  const rb = readEffectiveRbCount(rawRow) ?? 0;
  const diff = readFiniteNumber(windowRow?.differenceValue, readFiniteNumber(rawRow?.difference_value, 0));
  return { games, bb, rb, diff };
}

function calculateBonusSettingFiveSixProbability(machineName, games, bbCount, rbCount) {
  if (
    !Number.isFinite(games) ||
    games <= 0 ||
    !Number.isFinite(bbCount) ||
    !Number.isFinite(rbCount) ||
    bbCount < 0 ||
    rbCount < 0 ||
    bbCount > games ||
    rbCount > games
  ) {
    return 0;
  }

  const definition = getSettingEstimateDefinition(machineName);
  const settingRates = definition?.settingRates;
  if (!Array.isArray(settingRates) || settingRates.length === 0) {
    return 0;
  }

  let maxLogValue = Number.NEGATIVE_INFINITY;
  const entries = [];
  for (const rate of settingRates) {
    if (!(rate.bb > 0 && rate.bb < 1 && rate.rb > 0 && rate.rb < 1)) {
      continue;
    }
    const logValue =
      bbCount * Math.log(rate.bb) +
      (games - bbCount) * Math.log(1 - rate.bb) +
      rbCount * Math.log(rate.rb) +
      (games - rbCount) * Math.log(1 - rate.rb);
    if (logValue > maxLogValue) {
      maxLogValue = logValue;
    }
    entries.push({ setting: Number(rate.setting), logValue });
  }

  if (!Number.isFinite(maxLogValue) || entries.length === 0) {
    return 0;
  }

  let totalWeight = 0;
  let highWeight = 0;
  for (const entry of entries) {
    const weight = Math.exp(entry.logValue - maxLogValue);
    totalWeight += weight;
    if (entry.setting >= 5) {
      highWeight += weight;
    }
  }

  return totalWeight > 0 ? highWeight / totalWeight : 0;
}

function calculatePopulationStd(values) {
  const count = values.length;
  if (count === 0) {
    return 0;
  }
  let sum = 0;
  for (let index = 0; index < count; index += 1) {
    sum += values[index];
  }
  const mean = sum / count;
  let sqDiffSum = 0;
  for (let index = 0; index < count; index += 1) {
    const delta = values[index] - mean;
    sqDiffSum += delta * delta;
  }
  return Math.sqrt(sqDiffSum / count);
}

export function isSlotMarumitsuOhashiCJugglerMachine(machineName) {
  const normalized = normalizeMachineText(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function buildSlotMarumitsuOhashiCMetrics(historyWindowRows, currentMachineName) {
  const effectiveRows = filterHistoryAfterDateGap(historyWindowRows, HISTORY_GAP_RESET_DAYS);
  if (effectiveRows.length === 0) {
    return null;
  }

  const isJuggler = isSlotMarumitsuOhashiCJugglerMachine(currentMachineName);
  const stats = effectiveRows.map(readRowStats);
  const current = stats.at(-1);

  let lossStreak = 0;
  for (let index = stats.length - 1; index >= 0; index -= 1) {
    if (stats[index].diff < 0) {
      lossStreak += 1;
    } else {
      break;
    }
  }

  const last3 = stats.slice(-3);
  let diff3 = 0;
  let games3 = 0;
  let bonus3 = 0;
  for (const entry of last3) {
    diff3 += entry.diff;
    games3 += entry.games;
    bonus3 += entry.bb + entry.rb;
  }
  const combined3 = bonus3 > 0 ? games3 / bonus3 : 9999;

  const last4 = stats.slice(-4);
  let diff4 = 0;
  let games4 = 0;
  for (const entry of last4) {
    diff4 += entry.diff;
    games4 += entry.games;
  }
  const angle4 = games4 > 0 ? (diff4 / games4) * 1000 : 0;

  let jugglerDaysSinceCooldown = 99;
  let recentThreeCooldownRows = null;

  if (isJuggler) {
    for (let step = 1; step <= last3.length; step += 1) {
      const entry = stats[stats.length - step];
      const rbDen = entry.rb > 0 ? entry.games / entry.rb : 9999;
      const isRbHit = entry.games >= 3000 && entry.rb > 0 && rbDen <= 290;
      const isHigh =
        !isRbHit &&
        entry.games >= 3500 &&
        calculateBonusSettingFiveSixProbability(
          currentMachineName,
          entry.games,
          entry.bb,
          entry.rb,
        ) >= 0.5;
      if (isRbHit || isHigh) {
        jugglerDaysSinceCooldown = step;
        break;
      }
    }
  } else {
    recentThreeCooldownRows = [];
    for (let step = 1; step <= last3.length; step += 1) {
      const entry = stats[stats.length - step];
      recentThreeCooldownRows.push({
        games: entry.games,
        diff: entry.diff,
      });
    }
  }

  return {
    isJuggler,
    historyRowCount: effectiveRows.length,
    lossStreak,
    diff1: current.diff,
    diff3,
    games3,
    bonus3,
    combined3,
    angle4,
    jugglerDaysSinceCooldown,
    recentThreeCooldownRows,
  };
}

export function buildSlotMarumitsuOhashiCMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  {
    dateIndexes = null,
    windowDays = SLOT_MARUMITSU_OHASHI_C_HISTORY_WINDOW_DAYS,
    normalizeMachineName,
    hasMeaningfulResult,
    readDifferenceValue,
  } = {},
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || SLOT_MARUMITSU_OHASHI_C_HISTORY_WINDOW_DAYS,
  );
  const maxCalendarSpanMs = (normalizedWindowDays - 1) * MS_PER_DAY;
  const targetIndexSet = Array.isArray(dateIndexes) ? new Set(dateIndexes) : null;

  const bucketsByMachine = new Map();

  for (let dateIndex = 0; dateIndex < businessDates.length; dateIndex += 1) {
    const dateText = businessDates[dateIndex];
    const dateMs = readDateTimeMs(dateText);
    if (!Number.isFinite(dateMs)) {
      continue;
    }

    const dailyMap = new Map();
    for (const row of rowsByDate.get(dateText) ?? []) {
      if (typeof hasMeaningfulResult === "function" && !hasMeaningfulResult(row)) {
        continue;
      }
      const machineName =
        typeof normalizeMachineName === "function"
          ? normalizeMachineName(row?.machine_name, config)
          : normalizeMachineText(row?.machine_name);
      if (!machineName || isSlotMarumitsuOhashiCJugglerMachine(machineName)) {
        continue;
      }

      let bucket = dailyMap.get(machineName);
      if (!bucket) {
        bucket = {
          dateMs,
          diffs: [],
          angs: [],
          gamesSum: 0,
          bonusSum: 0,
        };
        dailyMap.set(machineName, bucket);
      }

      const diff =
        typeof readDifferenceValue === "function"
          ? readDifferenceValue(row, config?.differenceMode, machineName)
          : readFiniteNumber(row?.difference_value, 0);
      const games = readFiniteNumber(row?.games_count, 0);
      const bb = readEffectiveBbCount(row) ?? 0;
      const rb = readEffectiveRbCount(row) ?? 0;

      bucket.diffs.push(diff);
      bucket.gamesSum += games;
      bucket.bonusSum += bb + rb;
      if (games >= 1000) {
        bucket.angs.push((diff / games) * 1000);
      }
    }

    for (const [machineName, bucket] of dailyMap.entries()) {
      let machineBuckets = bucketsByMachine.get(machineName);
      if (!machineBuckets) {
        machineBuckets = [];
        bucketsByMachine.set(machineName, machineBuckets);
      }
      machineBuckets.push(bucket);
    }
  }

  const baselinesByDate = new Map();
  const requestedIndexes = targetIndexSet
    ? [...targetIndexSet].sort((left, right) => left - right)
    : businessDates.map((_, index) => index);

  for (const dateIndex of requestedIndexes) {
    const baseDate = businessDates[dateIndex];
    const baseDateMs = readDateTimeMs(baseDate);
    if (!Number.isFinite(baseDateMs)) {
      continue;
    }
    const minDateMs = baseDateMs - maxCalendarSpanMs;
    const dateSnapshot = new Map();

    for (const [machineName, machineBuckets] of bucketsByMachine.entries()) {
      const diffs = [];
      const angs = [];
      let gamesSum = 0;
      let bonusSum = 0;

      for (let index = 0; index < machineBuckets.length; index += 1) {
        const bucket = machineBuckets[index];
        if (bucket.dateMs < minDateMs) {
          continue;
        }
        if (bucket.dateMs > baseDateMs) {
          break;
        }
        for (let diffIndex = 0; diffIndex < bucket.diffs.length; diffIndex += 1) {
          diffs.push(bucket.diffs[diffIndex]);
        }
        for (let angIndex = 0; angIndex < bucket.angs.length; angIndex += 1) {
          angs.push(bucket.angs[angIndex]);
        }
        gamesSum += bucket.gamesSum;
        bonusSum += bucket.bonusSum;
      }

      if (diffs.length >= MIN_BASELINE_SAMPLES) {
        const sigmaDiff = Math.max(800, calculatePopulationStd(diffs));
        const meanCombinedDen = bonusSum > 0 ? gamesSum / bonusSum : 155;
        const sigmaAngle =
          angs.length >= MIN_BASELINE_SAMPLES ? Math.max(140, calculatePopulationStd(angs)) : 250;
        dateSnapshot.set(machineName, {
          sigmaDiff,
          meanCombinedDen,
          sigmaAngle,
        });
      } else if (diffs.length > 0) {
        dateSnapshot.set(machineName, DEFAULT_NON_JUGGLER_BASELINE);
      }
    }

    baselinesByDate.set(baseDate, dateSnapshot);
  }

  return baselinesByDate;
}

export function calculateSlotMarumitsuOhashiCHuntScore(metrics, context = {}) {
  const m = metrics?.slotMarumitsuOhashiC;
  if (!m) {
    return 0;
  }

  const pStreak =
    m.lossStreak >= 5
      ? 40
      : m.lossStreak === 4
        ? 33
        : m.lossStreak === 3
          ? 26
          : m.lossStreak === 2
            ? 13
            : m.lossStreak === 1
              ? 6
              : 0;

  let pDiff3 = 0;
  let pAngle4 = 0;
  let pComb3 = 0;
  let pPrevPos = 0;
  let daysSinceCooldown = 99;

  if (m.isJuggler) {
    pDiff3 = scaleLinear(m.diff3, 0, -4000, 16);
    pAngle4 = scaleLinear(m.angle4, 0, -250, 12);
    pComb3 = scaleLinear(m.combined3, 155, 215, 8);
    pPrevPos = m.diff1 >= 1500 ? -20 : m.diff1 >= 500 ? -14 : m.diff1 >= 0 ? -9 : 0;
    daysSinceCooldown = m.jugglerDaysSinceCooldown;
  } else {
    const baseline =
      context?.slotMarumitsuOhashiCMachineBaselines?.get(metrics?.machineName) ??
      DEFAULT_NON_JUGGLER_BASELINE;
    const { sigmaDiff, meanCombinedDen, sigmaAngle } = baseline;

    pDiff3 = scaleLinear(m.diff3, 0, -3.0 * sigmaDiff, 16);
    pAngle4 = scaleLinear(m.angle4, 0, -1.5 * sigmaAngle, 12);
    pComb3 =
      m.games3 > 0 && m.bonus3 > 0
        ? scaleLinear(m.combined3, meanCombinedDen, meanCombinedDen * 1.4, 8)
        : 0;
    pPrevPos =
      m.diff1 >= 1.2 * sigmaDiff
        ? -20
        : m.diff1 >= 0.4 * sigmaDiff
          ? -14
          : m.diff1 >= 0
            ? -9
            : 0;

    const cooldownThresholdDiff = 1.2 * sigmaDiff;
    const rows = Array.isArray(m.recentThreeCooldownRows) ? m.recentThreeCooldownRows : [];
    for (let index = 0; index < rows.length; index += 1) {
      const entry = rows[index];
      if (entry.games >= 3000 && entry.diff >= cooldownThresholdDiff) {
        daysSinceCooldown = index + 1;
        break;
      }
    }
  }

  const pCool =
    daysSinceCooldown === 1 ? -18 : daysSinceCooldown === 2 ? -12 : daysSinceCooldown === 3 ? -6 : 0;
  const rawScore = 24 + pStreak + pDiff3 + pAngle4 + pComb3 + pPrevPos + pCool;
  return Math.round(clamp(rawScore, 0, 100));
}
