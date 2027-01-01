export const CAROL96_TSUBUKU_LOGIC_KEY = "carol96-tsubuku";
export const CAROL96_TSUBUKU_LOGIC_NAME = "キャロル96津福式";
export const CAROL96_TSUBUKU_WINDOW_DAYS = 7;
export const CAROL96_TSUBUKU_HISTORY_WINDOW_DAYS = 90;
export const CAROL96_TSUBUKU_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const BASE_VOL_RMS = 1350.0;
const MAX_SLOT_HISTORY_DAYS = 35;
const DELAYED_WINDOW_END = 8; // indices 1..7 => 2..8 business days before prediction (excluding baseDate lag 1)
const MEDIUM_WINDOW_DAYS = 14; // indices 0..13 => 14 business days
const SHORT_UNREPAID_DAYS = 8; // indices 0..7 => 8 business days
const RELOC_JACCARD_THRESHOLD = 0.5;

const WEIGHT_DD = 20.0;
const SCALE_DD = 3800.0;
const WEIGHT_ANGD = 12.0;
const SCALE_ANGD = 140.0;
const PRIOR_G_D = 4500.0;

const WEIGHT_DM = 10.0;
const SCALE_DM = 6500.0;
const WEIGHT_ANGM = 8.0;
const SCALE_ANGM = 120.0;
const PRIOR_G_M = 8000.0;

const WEIGHT_MW = 8.0;
const MID_MW = 800.0;
const SCALE_MW = 1000.0;

const WEIGHT_COMP = 6.0;
const COMP_PRIOR = 500.0;
const COMP_MID = 0.55;

const WEIGHT_STREAK = 6.0;
const STREAK_CAP = 6.0;

const WEIGHT_POSD1 = 12.0;
const POSD1_LO = 300.0;
const SCALE_POSD1 = 1200.0;

const WEIGHT_AVGG = 10.0;
const AVGG_MID = 2500.0;
const AVGG_SCALE = 2000.0;

const WEIGHT_RB1 = 6.0;
const RB1_MIN_G = 1000.0;

const SCORE_OFFSET = 44.0;
const SCORE_GAIN = 0.48;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ|ハナハナ|マタドール|ハナビ|花火|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shake|シェイク|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー|エウレカセブン.*type-?art|ひぐらし|マッピー|ゲッターマウス|^lbパチスロ/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function roundTenth(value) {
  return Math.floor(value * 10.0 + 0.5) / 10.0;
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

export function isCarol96TsubukuRbMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "");
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

export function buildCarol96TsubukuCandidateKey(machineName, slotNumber) {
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

export function computeCarol96TsubukuSlotScore(hist, machineStats) {
  const totalLen = hist.length;
  if (totalLen === 0) {
    return SCORE_OFFSET;
  }

  const vs = machineStats.vs;
  const isRb = Boolean(machineStats.isRb);
  const pRb = machineStats.pRb;

  // 1) Delayed 2..8 business days (hist[1..7])
  let ddRaw = 0.0;
  let gd = 0.0;
  const limDelayed = Math.min(DELAYED_WINDOW_END, totalLen);
  for (let i = 1; i < limDelayed; i += 1) {
    ddRaw += hist[i].diff;
    gd += hist[i].games;
  }
  const dd = ddRaw / vs;
  const angD = (dd / (gd + PRIOR_G_D)) * 1000.0;

  // 2) Medium 1..14 business days (hist[0..13])
  let dmRaw = 0.0;
  let gm = 0.0;
  const limMed = Math.min(MEDIUM_WINDOW_DAYS, totalLen);
  for (let i = 0; i < limMed; i += 1) {
    dmRaw += hist[i].diff;
    gm += hist[i].games;
  }
  const dm = dmRaw / vs;
  const angM = (dm / (gm + PRIOR_G_M)) * 1000.0;

  // 3) 1..8 business days unrepaid diagnostics & activity (hist[0..7])
  let lossAbs = 0.0;
  let winAbs = 0.0;
  let maxWin = 0.0;
  let gShort = 0.0;
  const limShort = Math.min(SHORT_UNREPAID_DAYS, totalLen);
  for (let i = 0; i < limShort; i += 1) {
    const item = hist[i];
    gShort += item.games;
    const rv = item.diff / vs;
    if (rv < 0.0) {
      lossAbs += -rv;
    } else if (rv > 0.0) {
      winAbs += rv;
      if (rv > maxWin) {
        maxWin = rv;
      }
    }
  }
  const avgG8 = limShort > 0 ? gShort / limShort : 0.0;
  const compU = winAbs / (lossAbs + COMP_PRIOR);

  // 4) Trailing losing streak
  let streak = 0;
  for (let i = 0; i < totalLen; i += 1) {
    if (hist[i].diff < 0.0) {
      streak += 1;
    } else {
      break;
    }
  }

  // 5) Day-1 one-sided repayment penalty
  const d1 = hist[0].diff / vs;
  const posD1 = Math.max(0.0, d1 - POSD1_LO);

  // 6) Day-1 RB z-score (RB machines only, games >= 1000)
  let zRb1 = 0.0;
  if (isRb && hist[0].games >= RB1_MIN_G && pRb > 0.0 && pRb < 1.0) {
    const g1 = hist[0].games;
    const rb1 = hist[0].rb;
    zRb1 = (rb1 - g1 * pRb) / Math.sqrt(Math.max(1.0, g1 * pRb * (1.0 - pRb)));
  }

  const z =
    WEIGHT_DD * Math.tanh(-dd / SCALE_DD) +
    WEIGHT_ANGD * Math.tanh(-angD / SCALE_ANGD) +
    WEIGHT_DM * Math.tanh(-dm / SCALE_DM) +
    WEIGHT_ANGM * Math.tanh(-angM / SCALE_ANGM) +
    WEIGHT_MW * Math.tanh((MID_MW - maxWin) / SCALE_MW) +
    WEIGHT_COMP * Math.tanh((COMP_MID - compU) / COMP_MID) +
    WEIGHT_STREAK * (Math.min(streak, STREAK_CAP) / STREAK_CAP) -
    WEIGHT_POSD1 * Math.tanh(posD1 / SCALE_POSD1) +
    WEIGHT_AVGG * Math.tanh((avgG8 - AVGG_MID) / AVGG_SCALE) +
    WEIGHT_RB1 * Math.tanh(zRb1 / 2.0);

  const ramp = 0.72 + 0.28 * Math.min(1.0, totalLen / 7.0);
  const raw = SCORE_OFFSET + z * ramp * SCORE_GAIN;
  return roundTenth(clamp(raw, 0.0, 99.0));
}

export function buildCarol96TsubukuScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = CAROL96_TSUBUKU_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || CAROL96_TSUBUKU_HISTORY_WINDOW_DAYS,
  );
  const gapResetDays =
    Number.isFinite(Number(config?.resetHistoryGapDays)) &&
    Number(config.resetHistoryGapDays) > 0
      ? Number(config.resetHistoryGapDays)
      : CAROL96_TSUBUKU_GAP_RESET_DAYS;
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
      const rb = Number(row?.rb_count);
      const safeRb = Number.isFinite(rb) && rb > 0 ? rb : 0.0;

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
        dStat = { count: 0, diffSqSum: 0.0, gamesSum: 0.0, rbSum: 0.0 };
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
          rb: safeRb,
        });
        dStat.count += 1;
        dStat.diffSqSum += diff * diff;
        dStat.gamesSum += safeGames;
        dStat.rbSum += safeRb;
      }
    }
  }

  for (const [machineName, mData] of machineDataByName.entries()) {
    const { dates, slotMaps, dailyStats } = mData;
    const nDates = dates.length;
    const isRb = isCarol96TsubukuRbMachine(machineName);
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

      // Causal 90-calendar-day machine RMS volatility & RB baseline (independent of gap reset)
      let accCount = 0;
      let accDiffSq = 0.0;
      let accGames = 0.0;
      let accRb = 0.0;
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
        accGames += st.gamesSum;
        accRb += st.rbSum;
      }
      const rms = accCount >= 10 ? Math.sqrt(accDiffSq / accCount) : BASE_VOL_RMS;
      const vs = clamp(rms / BASE_VOL_RMS, 1.0, 3.5);
      const pRb = accGames > 0.0 ? accRb / accGames : 0.0;
      const machineStats = { vs, isRb, pRb };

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
        const score = computeCarol96TsubukuSlotScore(hist, machineStats);
        dayScoreMap.set(buildCarol96TsubukuCandidateKey(machineName, slotNumber), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateCarol96TsubukuHuntScore(metrics, context = {}) {
  const scoreMap =
    context?.carol96TsubukuScoreByCandidateKey ??
    context?.carol96TsubukuScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCarol96TsubukuCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
