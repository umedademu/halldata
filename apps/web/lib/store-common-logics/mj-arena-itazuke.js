export const MJ_ARENA_ITAZUKE_LOGIC_KEY = "mj-arena-itazuke";
export const MJ_ARENA_ITAZUKE_LOGIC_NAME = "MJアリーナ板付式";
export const MJ_ARENA_ITAZUKE_WINDOW_DAYS = 7;
export const MJ_ARENA_ITAZUKE_HISTORY_WINDOW_DAYS = 90;

const SLOT_GAP_RESET_CALENDAR_DAYS = 14;
const MS_PER_DAY = 86400000;
const BASE_SCORE = 32;
const WIDE_SCALE = 0.88;
const WARMUP_FULL_DAYS = 14;
const DEFAULT_BASE_BB_PER_1K_G = 3.77;
const DEFAULT_BASE_RB_PER_1K_G = 2.86;
const AT_PURE_SINK_FALLBACK_MULT = 1.2;
const AT_RB_MIN_DAYS = 14;
const AT_RB_MIN_MACHINE_GAMES = 30000;
const AT_RB_MIN_CORR_SAMPLES = 30;
const AT_RB_MIN_BASE_PER_1K_G = 1.5;
const AT_RB_MAX_DIFF_CORR = 0.1;
const BONUS_BB_MIN_MACHINE_GAMES = 20000;
const BONUS_BB_MIN_BASE_PER_1K_G = 1.0;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const OKISLO_PATTERN = /沖ドキ|ハナハナ|南国育ち|チバリヨ|シオサイ/u;
const OTHER_ATYPE_PATTERN =
  /ハナビ|花火|ニューパルサー|ディスクアップ|クレアの秘宝伝|サンダーV|バーサス|クランキー|SHAKE\s*BONUS\s*TRIGGER|異世界かるてっとBT|約束の扉|マタドール|ボーナストリガー|ハイパーラッシュ|ドルアーガ|アレックス|ケロット|ファミスタ|不二子BT|タコスロ|^LBパチスロ/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function normalizeMachineLabel(machineName) {
  return String(machineName ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, " ")
    .trim();
}

function parseDateMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!text) {
    return NaN;
  }
  return Date.parse(`${text}T00:00:00.000Z`);
}

export function classifyMjArenaItazukeMachineCategory(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  if (!normalized) {
    return "at_smaslo";
  }
  if (JUGGLER_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (OKISLO_PATTERN.test(normalized)) {
    return "okislo";
  }
  if (OTHER_ATYPE_PATTERN.test(normalized)) {
    return "other_a";
  }
  return "at_smaslo";
}

export function isMjArenaItazukeStandardBonusMachine(machineName) {
  const cat = classifyMjArenaItazukeMachineCategory(machineName);
  return cat === "juggler" || cat === "other_a";
}

function trimHistoryRowsAfterLargeSlotGap(historyWindowRows) {
  const len = historyWindowRows.length;
  if (len <= 1) {
    return historyWindowRows;
  }

  let segmentStart = 0;
  for (let index = len - 1; index >= 1; index -= 1) {
    const curMs = parseDateMs(historyWindowRows[index]?.row?.target_date);
    const prevMs = parseDateMs(historyWindowRows[index - 1]?.row?.target_date);
    if (
      Number.isFinite(curMs) &&
      Number.isFinite(prevMs) &&
      (curMs - prevMs) / MS_PER_DAY > SLOT_GAP_RESET_CALENDAR_DAYS
    ) {
      segmentStart = index;
      break;
    }
  }

  return segmentStart > 0 ? historyWindowRows.slice(segmentStart) : historyWindowRows;
}

export function buildMjArenaItazukeMetrics(
  historyWindowRows,
  currentMachineName,
  readWindowField,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const rows = trimHistoryRowsAfterLargeSlotGap(historyWindowRows);
  const len = rows.length;
  if (len === 0) {
    return null;
  }

  const category = classifyMjArenaItazukeMachineCategory(currentMachineName);
  const isBonusMode = category === "juggler" || category === "other_a";

  const diffArr = new Array(len);
  const gamesArr = new Array(len);
  const bbArr = new Array(len);
  const rbArr = new Array(len);
  for (let i = 0; i < len; i += 1) {
    const windowRow = rows[i];
    diffArr[i] = Number(windowRow?.differenceValue) || 0;
    gamesArr[i] = readWindowField(windowRow, "games");
    bbArr[i] = readWindowField(windowRow, "bbCount");
    rbArr[i] = readWindowField(windowRow, "rbCount");
  }

  const sumTail = (windowSize) => {
    const startIdx = Math.max(0, len - windowSize);
    let diff = 0;
    let games = 0;
    let bb = 0;
    let rb = 0;
    let lossAbs = 0;
    let winAbs = 0;
    let highAtCount = 0;
    for (let j = startIdx; j < len; j += 1) {
      const d = diffArr[j];
      diff += d;
      games += gamesArr[j];
      bb += bbArr[j];
      rb += rbArr[j];
      if (d < 0) {
        lossAbs += -d;
      } else if (d > 0) {
        winAbs += d;
      }
      if (d >= 2000) {
        highAtCount += 1;
      }
    }
    return {
      cnt: len - startIdx,
      diff,
      games,
      bb,
      rb,
      lossAbs,
      winAbs,
      highAtCount,
    };
  };

  const w28 = sumTail(28);
  const w14 = sumTail(14);
  const w7 = sumTail(7);
  const w3 = sumTail(3);
  const d1 = diffArr[len - 1];

  let losingStreak = 0;
  for (let i = len - 1; i >= 0; i -= 1) {
    if (diffArr[i] < 0) {
      losingStreak += 1;
    } else {
      break;
    }
  }

  const ang28 = (w28.diff / (w28.games + 15000)) * 1000;
  const ang14 = (w14.diff / (w14.games + 6000)) * 1000;
  const ang7 = (w7.diff / (w7.games + 3000)) * 1000;
  const comp14 = w14.lossAbs > 0 ? w14.winAbs / w14.lossAbs : w14.winAbs > 0 ? 2.0 : 0.5;

  return {
    category,
    isBonusMode,
    historyDays: len,
    ang28,
    ang14,
    ang7,
    diff7: w7.diff,
    games7: w7.games,
    bb7: w7.bb,
    games14: w14.games,
    rb14: w14.rb,
    comp14,
    losingStreak,
    d1,
    highAtCount3: w3.highAtCount,
  };
}

export function buildMjArenaItazukeMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowCalendarDays = MJ_ARENA_ITAZUKE_HISTORY_WINDOW_DAYS,
) {
  const {
    hasMeaningfulResult,
    normalizeHuntScoreMachineName,
    readHuntScoreDifferenceValue,
    readNumber,
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
  } = helpers;
  const normalizedWindowDays = Math.max(
    1,
    Number(windowCalendarDays) || MJ_ARENA_ITAZUKE_HISTORY_WINDOW_DAYS,
  );
  const windowSpanMs = (normalizedWindowDays - 1) * MS_PER_DAY;
  const machineQueues = new Map();
  const baselinesByDate = new Map();

  for (const date of businessDates) {
    const dateMs = parseDateMs(date);
    const cutoffMs = Number.isFinite(dateMs) ? dateMs - windowSpanMs : -Infinity;
    const dailyMachineTotals = new Map();

    for (const row of rowsByDate.get(date) ?? []) {
      if (!hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!machineName) {
        continue;
      }
      const g = readNumber(row?.games_count) ?? 0;
      const bb = readRawRowEffectiveBbCount(row);
      const rb = readRawRowEffectiveRbCount(row);
      const diff = readHuntScoreDifferenceValue(row, config.differenceMode, machineName);

      let bucket = dailyMachineTotals.get(machineName);
      if (!bucket) {
        bucket = { g: 0, bb: 0, rb: 0, cntC: 0, sx: 0, sy: 0, sxx: 0, syy: 0, sxy: 0 };
        dailyMachineTotals.set(machineName, bucket);
      }
      if (g > 0) {
        bucket.g += g;
        bucket.bb += bb;
        bucket.rb += rb;
        if (g >= 500 && Number.isFinite(diff)) {
          const x = (rb / g) * 1000;
          const y = diff;
          bucket.cntC += 1;
          bucket.sx += x;
          bucket.sy += y;
          bucket.sxx += x * x;
          bucket.syy += y * y;
          bucket.sxy += x * y;
        }
      }
    }

    if (dailyMachineTotals.size === 0) {
      continue;
    }

    const dateSnapshot = new Map();
    for (const [machineName, daily] of dailyMachineTotals.entries()) {
      let queue = machineQueues.get(machineName);
      if (!queue) {
        queue = {
          entries: [],
          head: 0,
          sumG: 0,
          sumBb: 0,
          sumRb: 0,
          sumCntC: 0,
          sumSx: 0,
          sumSy: 0,
          sumSxx: 0,
          sumSyy: 0,
          sumSxy: 0,
        };
        machineQueues.set(machineName, queue);
      }
      queue.entries.push({ dateMs, ...daily });
      queue.sumG += daily.g;
      queue.sumBb += daily.bb;
      queue.sumRb += daily.rb;
      queue.sumCntC += daily.cntC;
      queue.sumSx += daily.sx;
      queue.sumSy += daily.sy;
      queue.sumSxx += daily.sxx;
      queue.sumSyy += daily.syy;
      queue.sumSxy += daily.sxy;

      while (queue.head < queue.entries.length && queue.entries[queue.head].dateMs < cutoffMs) {
        const expired = queue.entries[queue.head];
        queue.sumG -= expired.g;
        queue.sumBb -= expired.bb;
        queue.sumRb -= expired.rb;
        queue.sumCntC -= expired.cntC;
        queue.sumSx -= expired.sx;
        queue.sumSy -= expired.sy;
        queue.sumSxx -= expired.sxx;
        queue.sumSyy -= expired.syy;
        queue.sumSxy -= expired.sxy;
        queue.head += 1;
      }

      const activeDays = queue.entries.length - queue.head;
      const baseBbPer1kG =
        queue.sumG > 0 ? (queue.sumBb / queue.sumG) * 1000 : DEFAULT_BASE_BB_PER_1K_G;
      const baseRbPer1kG =
        queue.sumG > 0 ? (queue.sumRb / queue.sumG) * 1000 : DEFAULT_BASE_RB_PER_1K_G;

      let rbDiffCorr = 0;
      const n = queue.sumCntC;
      if (n >= 20) {
        const vx = n * queue.sumSxx - queue.sumSx * queue.sumSx;
        const vy = n * queue.sumSyy - queue.sumSy * queue.sumSy;
        if (vx > 1e-9 && vy > 1e-9) {
          rbDiffCorr = (n * queue.sumSxy - queue.sumSx * queue.sumSy) / Math.sqrt(vx * vy);
        }
      }

      dateSnapshot.set(machineName, {
        activeDays,
        totalGames: queue.sumG,
        baseBbPer1kG,
        baseRbPer1kG,
        corrSampleCount: n,
        rbDiffCorr,
      });
    }

    baselinesByDate.set(date, dateSnapshot);
  }

  return baselinesByDate;
}

export function calculateMjArenaItazukeHuntScore(metrics, context = {}) {
  const m = metrics?.mjArenaItazuke;
  if (!m) {
    return 0;
  }

  const baseline = context?.mjArenaItazukeMachineBaselines?.get(metrics?.machineName) ?? {
    activeDays: 0,
    totalGames: 0,
    baseBbPer1kG: DEFAULT_BASE_BB_PER_1K_G,
    baseRbPer1kG: DEFAULT_BASE_RB_PER_1K_G,
    corrSampleCount: 0,
    rbDiffCorr: 0,
  };

  const wf14 = 0.5 + 0.5 * Math.min(m.historyDays / WARMUP_FULL_DAYS, 1.0);

  if (m.isBonusMode) {
    const baseBb = Number.isFinite(baseline.baseBbPer1kG)
      ? baseline.baseBbPer1kG
      : DEFAULT_BASE_BB_PER_1K_G;
    const bbReady =
      baseline.totalGames >= BONUS_BB_MIN_MACHINE_GAMES && baseBb >= BONUS_BB_MIN_BASE_PER_1K_G;
    const bb7Adj = (m.bb7 + baseBb * 3.0) / (m.games7 / 1000 + 3.0);
    const relBb7 = bbReady ? bb7Adj / baseBb : 1.0;
    const wf7 = Math.min(m.historyDays / 7.0, 1.0);

    const lsPts = m.losingStreak >= 5 ? 5 : m.losingStreak >= 3 ? 3 : m.losingStreak === 2 ? 1 : 0;
    const prevPen = m.d1 >= 1500 ? -10 : m.d1 >= 700 ? -5 : 0;

    const delta =
      clamp(-m.ang28 / 110, -0.8, 1.5) * 34 +
      clamp(-m.ang14 / 160, -0.8, 1.4) * 10 +
      clamp(-m.ang7 / 220, -0.8, 1.4) * 10 +
      clamp((1 - relBb7) / 0.3, -0.6, 1.3) * 8 * wf7 +
      clamp(1 - Math.min(m.comp14, 1.5), -0.5, 1.0) * 6 * wf7 +
      lsPts +
      prevPen;

    return clamp((BASE_SCORE + delta * wf14) * WIDE_SCALE, 0, 100);
  }

  const baseRb = Number.isFinite(baseline.baseRbPer1kG) ? baseline.baseRbPer1kG : 0;
  const useRelRb14 =
    m.category === "at_smaslo" &&
    baseline.activeDays >= AT_RB_MIN_DAYS &&
    baseline.totalGames >= AT_RB_MIN_MACHINE_GAMES &&
    baseline.corrSampleCount >= AT_RB_MIN_CORR_SAMPLES &&
    baseRb >= AT_RB_MIN_BASE_PER_1K_G &&
    baseline.rbDiffCorr <= AT_RB_MAX_DIFF_CORR;

  const sinkBase =
    clamp(-m.ang28 / 300, -0.8, 1.4) * 12 +
    clamp(-m.ang14 / 420, -0.8, 1.4) * 10 +
    clamp(-m.ang7 / 520, -0.8, 1.4) * 14 +
    clamp(-m.diff7 / 8500, -0.6, 1.4) * 10;

  const prevPen = m.d1 >= 2000 ? -14 : m.d1 >= 1000 ? -6 : 0;
  const hi3Pen = m.highAtCount3 >= 2 ? -6 : 0;

  let delta;
  if (useRelRb14) {
    const rb14Adj = (m.rb14 + baseRb * 5.0) / (m.games14 / 1000 + 5.0);
    const relRb14 = rb14Adj / baseRb;
    const rbTerm = clamp((relRb14 - 1.0) / 0.28, -0.8, 1.5) * 20;
    delta = sinkBase + rbTerm + prevPen + hi3Pen;
  } else {
    delta = sinkBase * AT_PURE_SINK_FALLBACK_MULT + prevPen + hi3Pen;
  }

  return clamp((BASE_SCORE + delta * wf14) * WIDE_SCALE, 0, 100);
}
