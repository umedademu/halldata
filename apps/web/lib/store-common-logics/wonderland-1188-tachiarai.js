export const WONDERLAND_1188_TACHIARAI_LOGIC_KEY = "wonderland-1188-tachiarai";
export const WONDERLAND_1188_TACHIARAI_LOGIC_NAME = "ワンダーランド1188大刀洗式";
export const WONDERLAND_1188_TACHIARAI_WINDOW_DAYS = 8;
export const WONDERLAND_1188_TACHIARAI_HISTORY_WINDOW_DAYS = 90;
export const WONDERLAND_1188_TACHIARAI_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const BASE_VOL_RMS = 1350.0;
const MIN_VOL_ROWS = 20;
const VOL_MIN = 0.7;
const VOL_MAX = 3.5;
const RELOC_OVERLAP_THRESHOLD = 0.5;

const DELAYED_START_LAG = 2; // 2 business days before prediction (excludes baseDate lag 1)
const DELAYED_END_LAG = 8; // 8 business days before prediction (indices 1..7 in newest-first hist)
const MEDIUM_WINDOW_DAYS = 14;

const WEIGHT_U_DELAYED = 0.5;
const WEIGHT_PR_DELAYED = 0.3;
const WEIGHT_PR_MEDIUM = 0.2;

const PRIOR_ABS_DIFF_DELAYED = 1600.0;
const PRIOR_GAMES_DELAYED = 6000.0;
const SCALE_ANG_DELAYED = 150.0;
const PRIOR_GAMES_MEDIUM = 10000.0;
const SCALE_ANG_MEDIUM = 120.0;

const RAMP_BASE = 0.72;
const RAMP_GAIN = 0.28;
const RAMP_DAYS = 7.0;
const SCORE_MID = 50.0;
const SCORE_GAIN = 44.0;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function roundTenth(value) {
  return Math.floor(value * 10.0 + 0.5) / 10.0;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function parseUtcDayIndex(dateText) {
  const match = String(dateText ?? "").trim().match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  return Math.round(
    Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])) / MS_PER_DAY,
  );
}

export function buildWonderland1188TachiaraiCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function isTrueRelocationBoundary(prevSlotSet, curSlotSet) {
  if (!prevSlotSet || !curSlotSet || prevSlotSet.size === 0 || curSlotSet.size === 0) {
    return false;
  }
  let inter = 0;
  const smaller = prevSlotSet.size <= curSlotSet.size ? prevSlotSet : curSlotSet;
  const larger = prevSlotSet.size <= curSlotSet.size ? curSlotSet : prevSlotSet;
  for (const slot of smaller) {
    if (larger.has(slot)) {
      inter += 1;
    }
  }
  return inter / smaller.size < RELOC_OVERLAP_THRESHOLD;
}

function resolveNormalizedResetDates(config) {
  if (!Array.isArray(config?.resetHistoryDates) || config.resetHistoryDates.length === 0) {
    return [];
  }
  return config.resetHistoryDates
    .map((value) => String(value ?? "").trim())
    .filter((value) => /^\d{4}-\d{2}-\d{2}$/u.test(value))
    .sort();
}

function resolveActiveResetDate(resetDates, baseDate) {
  let latest = null;
  for (const resetDate of resetDates) {
    if (resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

/**
 * Pure slot scoring function.
 * @param {Array<{diff: number, games: number}>} histNewestFirst - newest-first (index 0 = baseDate lag 1)
 * @param {number} volScale - causal machine volatility scale in [0.7, 3.5]
 * @param {Object} [params] - optional parameter override for perturbation robustness tests
 */
export function computeWonderland1188TachiaraiSlotScore(histNewestFirst, volScale, params = null) {
  const len = Array.isArray(histNewestFirst) ? histNewestFirst.length : 0;
  if (len === 0) {
    return SCORE_MID;
  }

  const wU = params?.wU ?? WEIGHT_U_DELAYED;
  const wPrD = params?.wPrD ?? WEIGHT_PR_DELAYED;
  const wPrM = params?.wPrM ?? WEIGHT_PR_MEDIUM;
  const priorAbsD = params?.priorAbsD ?? PRIOR_ABS_DIFF_DELAYED;
  const priorGD = params?.priorGD ?? PRIOR_GAMES_DELAYED;
  const scaleAngD = params?.scaleAngD ?? SCALE_ANG_DELAYED;
  const priorGM = params?.priorGM ?? PRIOR_GAMES_MEDIUM;
  const scaleAngM = params?.scaleAngM ?? SCALE_ANG_MEDIUM;

  const vs = Number.isFinite(volScale) && volScale > 0 ? volScale : 1.0;

  // 1) Delayed 2..8 business days (indices 1..7 in newest-first history)
  let sumDelayedNormDiff = 0.0;
  let sumDelayedAbsNormDiff = 0.0;
  let sumDelayedGames = 0.0;
  const delayedEndIdx = Math.min(DELAYED_END_LAG, len);
  for (let idx = DELAYED_START_LAG - 1; idx < delayedEndIdx; idx += 1) {
    const entry = histNewestFirst[idx];
    const normDiff = entry.diff / vs;
    sumDelayedNormDiff += normDiff;
    sumDelayedAbsNormDiff += Math.abs(normDiff);
    sumDelayedGames += entry.games;
  }

  const uDelayed =
    delayedEndIdx >= DELAYED_START_LAG
      ? -sumDelayedNormDiff / (sumDelayedAbsNormDiff + priorAbsD)
      : 0.0;
  const angDelayed =
    delayedEndIdx >= DELAYED_START_LAG
      ? (sumDelayedNormDiff / (sumDelayedGames + priorGD)) * 1000.0
      : 0.0;
  const prDelayed =
    delayedEndIdx >= DELAYED_START_LAG ? Math.tanh(-angDelayed / scaleAngD) : 0.0;

  // 2) Medium 1..14 business days (indices 0..13 in newest-first history)
  let sumMedNormDiff = 0.0;
  let sumMedGames = 0.0;
  const medEndIdx = Math.min(MEDIUM_WINDOW_DAYS, len);
  for (let idx = 0; idx < medEndIdx; idx += 1) {
    const entry = histNewestFirst[idx];
    sumMedNormDiff += entry.diff / vs;
    sumMedGames += entry.games;
  }
  const angMed = (sumMedNormDiff / (sumMedGames + priorGM)) * 1000.0;
  const prMed = Math.tanh(-angMed / scaleAngM);

  const wSum = wU + wPrD + wPrM;
  const raw = wSum > 0 ? (wU * uDelayed + wPrD * prDelayed + wPrM * prMed) / wSum : 0.0;
  const ramp = RAMP_BASE + RAMP_GAIN * Math.min(1.0, len / RAMP_DAYS);
  return roundTenth(clamp(SCORE_MID + raw * ramp * SCORE_GAIN, 0.0, 99.0));
}

export function buildWonderland1188TachiaraiScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = WONDERLAND_1188_TACHIARAI_HISTORY_WINDOW_DAYS,
) {
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[dateIndex];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const normalizeName =
    typeof helpers.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readSelectedDiff =
    typeof helpers.readSelectedDifferenceValue === "function"
      ? helpers.readSelectedDifferenceValue
      : typeof helpers.readDifferenceValue === "function"
        ? helpers.readDifferenceValue
        : (row) => readNum(row?.difference_value);
  const hasMeaningful =
    typeof helpers.hasMeaningfulResult === "function"
      ? helpers.hasMeaningfulResult
      : (row) => readNum(row?.difference_value) !== null;

  const spanDays = Math.max(1, Math.trunc(windowDays)) - 1;
  const configuredGap = Number(config?.resetHistoryGapDays);
  const maxGapDays =
    Number.isFinite(configuredGap) && configuredGap > 0
      ? configuredGap
      : WONDERLAND_1188_TACHIARAI_GAP_RESET_DAYS;
  const resetDates = resolveNormalizedResetDates(config);
  const paramsOverride = config?._paramsOverride ?? null;

  // Organize rows by normalized machineName -> date -> rows
  const byMachine = new Map();
  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) {
      break;
    }
    const dayRows = rowsByDate.get(dt) ?? [];
    for (const r of dayRows) {
      if (!hasMeaningful(r)) {
        continue;
      }
      const slot = String(r?.slot_number ?? "").trim();
      if (!/^\d+$/u.test(slot)) {
        continue;
      }
      const mn = normalizeName(r?.machine_name);
      if (!mn) {
        continue;
      }
      let dm = byMachine.get(mn);
      if (!dm) {
        dm = new Map();
        byMachine.set(mn, dm);
      }
      let list = dm.get(dt);
      if (!list) {
        list = [];
        dm.set(dt, list);
      }
      list.push(r);
    }
  }

  const scoreByDate = new Map();

  for (const [mn, dm] of byMachine.entries()) {
    const mDates = [...dm.keys()].sort();
    const dayEntries = [];

    for (const dt of mDates) {
      const di = parseUtcDayIndex(dt);
      if (di === null) {
        continue;
      }
      const rs = dm.get(dt) ?? [];
      const slotSet = new Set();
      const slotRowMap = new Map();
      let sumD2 = 0.0;

      for (const r of rs) {
        const slot = String(r.slot_number).trim();
        const g = readNum(r?.games_count) ?? 0.0;
        const selDiff = readNum(readSelectedDiff(r, mn));
        const d = selDiff ?? readNum(r?.difference_value) ?? 0.0;
        slotSet.add(slot);
        slotRowMap.set(slot, { diff: d, games: g });
        sumD2 += d * d;
      }

      dayEntries.push({
        dt,
        di,
        slotSet,
        slotRowMap,
        n: rs.length,
        sumD2,
      });
    }

    // Score each requested baseDate strictly from [baseDi - spanDays .. baseDi]
    // Guarantees 100.000% invariance under single-day 90-calendar-day slicing.
    for (let baseIdx = 0; baseIdx < dayEntries.length; baseIdx += 1) {
      const baseEntry = dayEntries[baseIdx];
      if (!targetDates.has(baseEntry.dt)) {
        continue;
      }

      const baseDi = baseEntry.di;
      const minDi = baseDi - spanDays;
      const activeReset = resolveActiveResetDate(resetDates, baseEntry.dt);

      let winStartIdx = baseIdx;
      for (let k = baseIdx; k > 0; k -= 1) {
        const curE = dayEntries[k];
        const prevE = dayEntries[k - 1];
        if (prevE.di < minDi) {
          break;
        }
        if (activeReset && prevE.dt < activeReset) {
          break;
        }
        if (curE.di - prevE.di > maxGapDays) {
          break;
        }
        if (isTrueRelocationBoundary(prevE.slotSet, curE.slotSet)) {
          break;
        }
        winStartIdx = k - 1;
      }

      // Causal machine volatility scale strictly inside [winStartIdx .. baseIdx]
      let sumD2Win = 0.0;
      let cntWin = 0;
      for (let k = winStartIdx; k <= baseIdx; k += 1) {
        sumD2Win += dayEntries[k].sumD2;
        cntWin += dayEntries[k].n;
      }
      const volScale =
        cntWin >= MIN_VOL_ROWS
          ? clamp(Math.sqrt(sumD2Win / cntWin) / BASE_VOL_RMS, VOL_MIN, VOL_MAX)
          : 1.0;

      let dayMap = scoreByDate.get(baseEntry.dt);
      if (!dayMap) {
        dayMap = new Map();
        scoreByDate.set(baseEntry.dt, dayMap);
      }

      for (const slot of baseEntry.slotSet) {
        // Build newest-first history up to MEDIUM_WINDOW_DAYS (14) inside [winStartIdx .. baseIdx]
        // Stop on per-slot gap > maxGapDays as extra safety
        const hist = [];
        let prevSlotDi = null;
        for (let k = baseIdx; k >= winStartIdx && hist.length < MEDIUM_WINDOW_DAYS; k -= 1) {
          const entry = dayEntries[k];
          const rowInfo = entry.slotRowMap.get(slot);
          if (!rowInfo) {
            continue;
          }
          if (prevSlotDi !== null && prevSlotDi - entry.di > maxGapDays) {
            break;
          }
          hist.push(rowInfo);
          prevSlotDi = entry.di;
        }
        const score = computeWonderland1188TachiaraiSlotScore(hist, volScale, paramsOverride);
        dayMap.set(buildWonderland1188TachiaraiCandidateKey(mn, slot), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateWonderland1188TachiaraiHuntScore(metrics, context = {}) {
  const scoreMap =
    context?.wonderland1188TachiaraiScoreByCandidateKey ??
    context?.wonderland1188TachiaraiScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const candidateKey = buildWonderland1188TachiaraiCandidateKey(
    metrics?.machineName,
    metrics?.slotNumber,
  );
  const score = scoreMap.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
