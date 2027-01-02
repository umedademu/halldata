export const ESPACE_SASAGURI_LOGIC_KEY = "espace-sasaguri";
export const ESPACE_SASAGURI_LOGIC_NAME = "Eスペース篠栗式";
export const ESPACE_SASAGURI_WINDOW_DAYS = 7;
export const ESPACE_SASAGURI_HISTORY_WINDOW_DAYS = 90;
export const ESPACE_SASAGURI_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const BASE_VOL_RMS = 1350.0;
const MIN_VOL_ROWS = 20;
const VOL_MIN = 0.7;
const VOL_MAX = 3.5;
const RELOC_OVERLAP_THRESHOLD = 0.5;

const MAX_LOOKBACK_DAYS = 14;
const SHORT1_WINDOW_DAYS = 1;
const SHORT3_WINDOW_DAYS = 3;
const SHORT7_WINDOW_DAYS = 7;
const DSW_CAP_DAYS = 7.0;

const WEIGHT_PR1 = 0.25;
const WEIGHT_PR3 = 0.4;
const WEIGHT_PR7 = 0.15;
const WEIGHT_DSW = 0.2;

const PRIOR_GAMES_1 = 1500.0;
const SCALE_ANG_1 = 220.0;
const PRIOR_GAMES_3 = 3000.0;
const SCALE_ANG_3 = 180.0;
const PRIOR_GAMES_7 = 6000.0;
const SCALE_ANG_7 = 150.0;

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

export function buildEspaceSasaguriCandidateKey(machineName, slotNumber) {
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
 * Pure slot scoring function (zero category branches, strictly causal).
 * @param {Array<{diff: number, games: number}>} histNewestFirst - newest-first (index 0 = baseDate lag 1)
 * @param {number} volScale - causal machine volatility scale in [0.7, 3.5]
 * @param {Object} [params] - optional parameter override for perturbation robustness tests
 */
export function computeEspaceSasaguriSlotScore(histNewestFirst, volScale, params = null) {
  const len = Array.isArray(histNewestFirst) ? histNewestFirst.length : 0;
  if (len === 0) {
    return SCORE_MID;
  }

  const w1 = params?.w1 ?? WEIGHT_PR1;
  const w3 = params?.w3 ?? WEIGHT_PR3;
  const w7 = params?.w7 ?? WEIGHT_PR7;
  const wDsw = params?.wDsw ?? WEIGHT_DSW;
  const p1 = params?.p1 ?? PRIOR_GAMES_1;
  const s1 = params?.s1 ?? SCALE_ANG_1;
  const p3 = params?.p3 ?? PRIOR_GAMES_3;
  const s3 = params?.s3 ?? SCALE_ANG_3;
  const p7 = params?.p7 ?? PRIOR_GAMES_7;
  const s7 = params?.s7 ?? SCALE_ANG_7;
  const dswCap = params?.dswCap ?? DSW_CAP_DAYS;

  const vs = Number.isFinite(volScale) && volScale > 0 ? volScale : 1.0;

  // 1) Lag-1 Bayesian smoothed loss rate
  const d1 = histNewestFirst[0].diff / vs;
  const g1 = histNewestFirst[0].games;
  const pr1 = Math.tanh(-((d1 / (g1 + p1)) * 1000.0) / s1);

  // 2) Short 1..3 business days Bayesian smoothed loss rate
  let sumD3 = 0.0;
  let sumG3 = 0.0;
  const end3 = Math.min(SHORT3_WINDOW_DAYS, len);
  for (let i = 0; i < end3; i += 1) {
    sumD3 += histNewestFirst[i].diff / vs;
    sumG3 += histNewestFirst[i].games;
  }
  const pr3 = Math.tanh(-((sumD3 / (sumG3 + p3)) * 1000.0) / s3);

  // 3) Medium 1..7 business days Bayesian smoothed loss rate
  let sumD7 = 0.0;
  let sumG7 = 0.0;
  const end7 = Math.min(SHORT7_WINDOW_DAYS, len);
  for (let i = 0; i < end7; i += 1) {
    sumD7 += histNewestFirst[i].diff / vs;
    sumG7 += histNewestFirst[i].games;
  }
  const pr7 = Math.tanh(-((sumD7 / (sumG7 + p7)) * 1000.0) / s7);

  // 4) Consecutive days without a positive finish (days since win, capped at 7)
  let dsw = 0;
  const maxDswIdx = Math.min(MAX_LOOKBACK_DAYS, len);
  for (let i = 0; i < maxDswIdx; i += 1) {
    if (histNewestFirst[i].diff > 0) {
      break;
    }
    dsw += 1;
  }
  const dswNorm = (Math.min(dsw, dswCap) / dswCap) * 2.0 - 1.0;

  const wSum = w1 + w3 + w7 + wDsw;
  const raw = wSum > 0 ? (w1 * pr1 + w3 * pr3 + w7 * pr7 + wDsw * dswNorm) / wSum : 0.0;
  const ramp = RAMP_BASE + RAMP_GAIN * Math.min(1.0, len / RAMP_DAYS);
  return roundTenth(clamp(SCORE_MID + raw * ramp * SCORE_GAIN, 0.0, 99.0));
}

export function buildEspaceSasaguriScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = ESPACE_SASAGURI_HISTORY_WINDOW_DAYS,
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
      : ESPACE_SASAGURI_GAP_RESET_DAYS;
  const resetDates = resolveNormalizedResetDates(config);
  const paramsOverride = config?._paramsOverride ?? null;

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
        const hist = [];
        let prevSlotDi = null;
        for (let k = baseIdx; k >= winStartIdx && hist.length < MAX_LOOKBACK_DAYS; k -= 1) {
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
        const score = computeEspaceSasaguriSlotScore(hist, volScale, paramsOverride);
        dayMap.set(buildEspaceSasaguriCandidateKey(mn, slot), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateEspaceSasaguriHuntScore(metrics, context = {}) {
  const scoreMap =
    context?.espaceSasaguriScoreByCandidateKey ??
    context?.espaceSasaguriScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const candidateKey = buildEspaceSasaguriCandidateKey(
    metrics?.machineName,
    metrics?.slotNumber,
  );
  const score = scoreMap.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
