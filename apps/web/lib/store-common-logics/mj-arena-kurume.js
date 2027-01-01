export const MJ_ARENA_KURUME_LOGIC_KEY = "mj-arena-kurume";
export const MJ_ARENA_KURUME_LOGIC_NAME = "MJアリーナ久留米式";
export const MJ_ARENA_KURUME_WINDOW_DAYS = 7;
export const MJ_ARENA_KURUME_HISTORY_WINDOW_DAYS = 90;
export const MJ_ARENA_KURUME_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const BASE_VOL_RMS = 1350.0;
const MAX_SLOT_HISTORY_DAYS = 35;
const CORE_CALENDAR_WINDOW_SPAN = 27; // baseDate - 27 days .. baseDate = 28 calendar days (exact 4 weeks)
const MED_BUSINESS_WINDOW_DAYS = 14;
const RELOC_JACCARD_THRESHOLD = 0.5;

const WEIGHT_D28 = 28.0;
const SCALE_D28 = 9000.0;
const WEIGHT_A28 = 16.0;
const SCALE_A28 = 90.0;
const PRIOR_G_28 = 15000.0;
const WEIGHT_A14 = 10.0;
const SCALE_A14 = 120.0;
const PRIOR_G_14 = 8000.0;
const WEIGHT_LD28 = 5.0;
const WEIGHT_STREAK = 5.0;
const STREAK_CAP = 6.0;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function roundTenth(value) {
  return Math.floor(value * 10 + 0.5) / 10;
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoDateUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(laterDate, earlierDate) {
  const a = parseIsoDateUtcMs(laterDate);
  const b = parseIsoDateUtcMs(earlierDate);
  if (a === null || b === null) {
    return null;
  }
  return Math.round((a - b) / MS_PER_DAY);
}

export function buildMjArenaKurumeCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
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

function isRelocationBoundary(prevSlotMap, curSlotMap) {
  if (!prevSlotMap || !curSlotMap || prevSlotMap.size === 0 || curSlotMap.size === 0) {
    return false;
  }
  let inter = 0;
  for (const slot of curSlotMap.keys()) {
    if (prevSlotMap.has(slot)) {
      inter += 1;
    }
  }
  const union = prevSlotMap.size + curSlotMap.size - inter;
  return union > 0 && inter / union < RELOC_JACCARD_THRESHOLD;
}

export function computeMjArenaKurumeSlotScore(hist, baseDate, vs) {
  const totalLen = hist.length;
  if (totalLen === 0) {
    return 46.0;
  }

  const baseMs = parseIsoDateUtcMs(baseDate);
  const cutoff28Ms = baseMs !== null ? baseMs - CORE_CALENDAR_WINDOW_SPAN * MS_PER_DAY : -Infinity;

  let n28 = 0;
  let g28 = 0.0;
  let d28 = 0.0;
  let loss28 = 0;
  let g14 = 0.0;
  let d14 = 0.0;
  let streak = 0;
  let streakActive = true;

  for (let i = 0; i < totalLen; i += 1) {
    const item = hist[i];
    if (item.dateMs >= cutoff28Ms) {
      n28 += 1;
      g28 += item.games;
      d28 += item.diff;
      if (item.diff < 0) {
        loss28 += 1;
      }
    }
    if (i < MED_BUSINESS_WINDOW_DAYS) {
      g14 += item.games;
      d14 += item.diff;
    }
    if (streakActive) {
      if (item.diff < 0) {
        streak += 1;
      } else {
        streakActive = false;
      }
    }
  }

  const d28s = d28 / vs;
  const a28s = ((d28 / (g28 + PRIOR_G_28)) * 1000.0) / vs;
  const a14s = ((d14 / (g14 + PRIOR_G_14)) * 1000.0) / vs;
  const ld28 = n28 > 0 ? loss28 / n28 : 0.5;
  const st = Math.min(streak, STREAK_CAP) / STREAK_CAP;

  const z =
    WEIGHT_D28 * Math.tanh(-d28s / SCALE_D28) +
    WEIGHT_A28 * Math.tanh(-a28s / SCALE_A28) +
    WEIGHT_A14 * Math.tanh(-a14s / SCALE_A14) +
    WEIGHT_LD28 * (2.0 * ld28 - 1.0) +
    WEIGHT_STREAK * st;

  const ramp = 0.7 + 0.3 * Math.min(1.0, n28 / 10.0);
  const raw = 46.0 + z * ramp * 0.72;
  return roundTenth(clamp(raw, 0.0, 99.0));
}

export function buildMjArenaKurumeScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = MJ_ARENA_KURUME_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || MJ_ARENA_KURUME_HISTORY_WINDOW_DAYS,
  );
  const gapResetDays =
    Number.isFinite(Number(config?.resetHistoryGapDays)) &&
    Number(config.resetHistoryGapDays) > 0
      ? Number(config.resetHistoryGapDays)
      : MJ_ARENA_KURUME_GAP_RESET_DAYS;
  const resetDates = resolveNormalizedResetDates(config);

  const targetDates = new Set();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[idx];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }

  const scoreByDate = new Map();
  for (const dt of targetDates) {
    scoreByDate.set(dt, new Map());
  }
  if (targetDates.size === 0) {
    return scoreByDate;
  }

  const hasMeaningful =
    typeof helpers?.hasMeaningfulResult === "function"
      ? helpers.hasMeaningfulResult
      : () => true;
  const normalizeName =
    typeof helpers?.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers?.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => Number(row?.difference_value);

  const machineDataByName = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateMs = parseIsoDateUtcMs(date);
    const dayRows = rowsByDate.get(date) ?? [];
    for (const row of dayRows) {
      if (!hasMeaningful(row)) {
        continue;
      }
      const machineName = normalizeName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      const diff = readDiff(row, machineName);
      if (!Number.isFinite(diff)) {
        continue;
      }
      const games = Number(row?.games_count);
      const safeGames = Number.isFinite(games) && games > 0 ? games : 0.0;

      let mData = machineDataByName.get(machineName);
      if (!mData) {
        mData = {
          dates: [],
          dateMsList: [],
          slotMaps: [],
          dailyStats: [],
        };
        machineDataByName.set(machineName, mData);
      }
      const lastIdx = mData.dates.length - 1;
      let slotMap;
      let dStat;
      if (lastIdx >= 0 && mData.dates[lastIdx] === date) {
        slotMap = mData.slotMaps[lastIdx];
        dStat = mData.dailyStats[lastIdx];
      } else {
        slotMap = new Map();
        dStat = { count: 0, diffSqSum: 0.0 };
        mData.dates.push(date);
        mData.dateMsList.push(dateMs);
        mData.slotMaps.push(slotMap);
        mData.dailyStats.push(dStat);
      }
      if (!slotMap.has(slotNumber)) {
        slotMap.set(slotNumber, {
          dateMs,
          games: safeGames,
          diff,
        });
        dStat.count += 1;
        dStat.diffSqSum += diff * diff;
      }
    }
  }

  for (const [machineName, mData] of machineDataByName.entries()) {
    const { dates, slotMaps, dailyStats } = mData;
    const nDates = dates.length;
    const relocBoundary = new Array(nDates).fill(false);
    for (let i = 1; i < nDates; i += 1) {
      if (isRelocationBoundary(slotMaps[i - 1], slotMaps[i])) {
        relocBoundary[i] = true;
      }
    }

    for (let i = 0; i < nDates; i += 1) {
      const baseDate = dates[i];
      if (!targetDates.has(baseDate)) {
        continue;
      }
      const dayScoreMap = scoreByDate.get(baseDate);
      const minCalDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
      const activeResetDate = resolveActiveResetDate(resetDates, baseDate);

      // Causal 90-calendar-day machine RMS volatility baseline (independent of gap reset)
      let accCount = 0;
      let accDiffSq = 0.0;
      for (let j = i; j >= 0; j -= 1) {
        const dt = dates[j];
        if (minCalDate && dt < minCalDate) {
          break;
        }
        if (activeResetDate && dt < activeResetDate) {
          break;
        }
        const st = dailyStats[j];
        accCount += st.count;
        accDiffSq += st.diffSqSum;
      }
      const rms = accCount >= 10 ? Math.sqrt(accDiffSq / accCount) : BASE_VOL_RMS;
      const vs = clamp(rms / BASE_VOL_RMS, 1.0, 3.5);

      // Machine history window start (90 cal days, explicit reset, relocation Jaccard<0.5, gap>14 cal days)
      let winStartIdx = i;
      while (winStartIdx > 0) {
        const prevDate = dates[winStartIdx - 1];
        if (minCalDate && prevDate < minCalDate) {
          break;
        }
        if (activeResetDate && prevDate < activeResetDate) {
          break;
        }
        if (relocBoundary[winStartIdx]) {
          break;
        }
        const gapDays = diffCalendarDays(dates[winStartIdx], prevDate);
        if (gapDays !== null && gapDays > gapResetDays) {
          break;
        }
        winStartIdx -= 1;
      }

      const curSlotMap = slotMaps[i];
      for (const slotNumber of curSlotMap.keys()) {
        const hist = [];
        for (let j = i; j >= winStartIdx; j -= 1) {
          const rec = slotMaps[j].get(slotNumber);
          if (!rec) {
            break;
          }
          hist.push(rec);
          if (hist.length >= MAX_SLOT_HISTORY_DAYS) {
            break;
          }
        }
        const score = computeMjArenaKurumeSlotScore(hist, baseDate, vs);
        dayScoreMap.set(buildMjArenaKurumeCandidateKey(machineName, slotNumber), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateMjArenaKurumeHuntScore(metrics, context = {}) {
  const scoreMap =
    context?.mjArenaKurumeScoreByCandidateKey ??
    context?.mjArenaKurumeScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildMjArenaKurumeCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
