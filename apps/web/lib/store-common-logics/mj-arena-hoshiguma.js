export const MJ_ARENA_HOSHIGUMA_LOGIC_KEY = "mj-arena-hoshiguma";
export const MJ_ARENA_HOSHIGUMA_LOGIC_NAME = "MJアリーナ干隈式";
export const MJ_ARENA_HOSHIGUMA_HISTORY_WINDOW_DAYS = 90;

const MJ_ARENA_HOSHIGUMA_SLOT_GAP_RESET_CALENDAR_DAYS = 30;
const MJ_ARENA_HOSHIGUMA_SINK_STAY_MAX_DAYS = 14;
const MJ_ARENA_HOSHIGUMA_DEFAULT_BASE_HITS_PER_1K_G = 10.0;
const MS_PER_DAY = 86400000;

const MJ_ARENA_HOSHIGUMA_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const MJ_ARENA_HOSHIGUMA_ATYPE_PATTERN =
  /ハナハナ|ハナビ|ニューパルサー|ディスクアップ|クレアの秘宝伝|サンダーv|バーサスリヴァイズ|クランキークレスト|shake\s*bonus\s*trigger|異世界かるてっとbt|約束の扉|マタドール|ボーナストリガー|^lbパチスロ/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function rampUp(x, lo, hi, pts) {
  return clamp((x - lo) / (hi - lo), 0, 1) * pts;
}

function rampDown(x, hiZero, loFull, pts) {
  return clamp((hiZero - x) / (hiZero - loFull), 0, 1) * pts;
}

function round1(value) {
  return Math.floor(value * 10 + 0.5) / 10;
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

export function isMjArenaHoshigumaStandardBonusMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  if (!normalized) {
    return false;
  }
  return (
    MJ_ARENA_HOSHIGUMA_JUGGLER_PATTERN.test(normalized) ||
    MJ_ARENA_HOSHIGUMA_ATYPE_PATTERN.test(normalized)
  );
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
      (curMs - prevMs) / MS_PER_DAY > MJ_ARENA_HOSHIGUMA_SLOT_GAP_RESET_CALENDAR_DAYS
    ) {
      segmentStart = index;
      break;
    }
  }

  return segmentStart > 0 ? historyWindowRows.slice(segmentStart) : historyWindowRows;
}

export function buildMjArenaHoshigumaMetrics(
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

  const sumWindowEndingAt = (endIdx, windowSize) => {
    const startIdx = Math.max(0, endIdx - windowSize + 1);
    const cnt = endIdx + 1 - startIdx;
    let diff = 0;
    let games = 0;
    let bb = 0;
    let rb = 0;
    for (let j = startIdx; j <= endIdx; j += 1) {
      diff += diffArr[j];
      games += gamesArr[j];
      bb += bbArr[j];
      rb += rbArr[j];
    }
    return { cnt, diff, games, bb, rb };
  };

  const lastIdx = len - 1;
  const w28 = sumWindowEndingAt(lastIdx, 28);
  const w14 = sumWindowEndingAt(lastIdx, 14);
  const w7 = sumWindowEndingAt(lastIdx, 7);
  const d1 = diffArr[lastIdx];
  const g1 = gamesArr[lastIdx];
  const bb1 = bbArr[lastIdx];
  const rb1 = rbArr[lastIdx];

  const isStandardBonusMachine = isMjArenaHoshigumaStandardBonusMachine(currentMachineName);
  const ang28 = w28.games > 0 ? (w28.diff / w28.games) * 1000 : 0;
  const avgg28 = w28.cnt > 0 ? w28.games / w28.cnt : 0;
  const ang28Adj = (w28.diff / (w28.games + 15000)) * 1000;
  const avgd28Adj = w28.diff / Math.max(w28.cnt, 10);
  const ang14Adj = (w14.diff / (w14.games + 10000)) * 1000;
  const avgd14Adj = w14.diff / Math.max(w14.cnt, 7);

  const sinkThreshold = isStandardBonusMachine ? -100 : -300;
  let sink28Stay = 0;
  for (
    let offset = 0;
    offset < MJ_ARENA_HOSHIGUMA_SINK_STAY_MAX_DAYS && lastIdx - offset >= 0;
    offset += 1
  ) {
    const w = sumWindowEndingAt(lastIdx - offset, 28);
    if (w.cnt > 0 && w.diff / w.cnt <= sinkThreshold) {
      sink28Stay += 1;
    } else {
      break;
    }
  }

  if (isStandardBonusMachine) {
    const rbPer1kG1 = g1 > 0 ? (rb1 / g1) * 1000 : 0;
    const rb1Adj = (rb1 + 2.86 * 2.0) / (g1 / 1000 + 2.0);
    const rbPer1kG7 = w7.games > 0 ? (w7.rb / w7.games) * 1000 : 2.86;
    const bbPer1kG7 = w7.games > 0 ? (w7.bb / w7.games) * 1000 : 3.77;
    const rbGap7 = (rbPer1kG7 - 2.86) - (bbPer1kG7 - 3.77);

    return {
      isStandardBonusMachine: true,
      ang28,
      avgg28,
      ang28Adj,
      avgd28Adj,
      ang14Adj,
      avgd14Adj,
      diff7: w7.diff,
      d1,
      g1,
      rbPer1kG1,
      rb1Adj,
      rbGap7,
      sink28Stay,
    };
  }

  return {
    isStandardBonusMachine: false,
    ang28,
    avgg28,
    ang28Adj,
    avgd28Adj,
    ang14Adj,
    avgd14Adj,
    diff7: w7.diff,
    d1,
    g1,
    g7: w7.games,
    hits1: bb1 + rb1,
    hits7: w7.bb + w7.rb,
    sink28Stay,
  };
}

export function buildMjArenaHoshigumaMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowCalendarDays = MJ_ARENA_HOSHIGUMA_HISTORY_WINDOW_DAYS,
) {
  const {
    hasMeaningfulResult,
    normalizeHuntScoreMachineName,
    readNumber,
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
  } = helpers;
  const normalizedWindowDays = Math.max(
    1,
    Number(windowCalendarDays) || MJ_ARENA_HOSHIGUMA_HISTORY_WINDOW_DAYS,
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
      if (!machineName || isMjArenaHoshigumaStandardBonusMachine(machineName)) {
        continue;
      }
      let bucket = dailyMachineTotals.get(machineName);
      if (!bucket) {
        bucket = { g: 0, hits: 0 };
        dailyMachineTotals.set(machineName, bucket);
      }
      bucket.g += readNumber(row?.games_count) ?? 0;
      bucket.hits += readRawRowEffectiveBbCount(row) + readRawRowEffectiveRbCount(row);
    }

    if (dailyMachineTotals.size === 0) {
      continue;
    }

    const dateSnapshot = new Map();
    for (const [machineName, daily] of dailyMachineTotals.entries()) {
      let queue = machineQueues.get(machineName);
      if (!queue) {
        queue = { entries: [], head: 0, sumG: 0, sumHits: 0 };
        machineQueues.set(machineName, queue);
      }
      queue.entries.push({ dateMs, g: daily.g, hits: daily.hits });
      queue.sumG += daily.g;
      queue.sumHits += daily.hits;

      while (queue.head < queue.entries.length && queue.entries[queue.head].dateMs < cutoffMs) {
        const expired = queue.entries[queue.head];
        queue.sumG -= expired.g;
        queue.sumHits -= expired.hits;
        queue.head += 1;
      }

      dateSnapshot.set(machineName, {
        baseHitsPer1kG:
          queue.sumG > 0
            ? (queue.sumHits / queue.sumG) * 1000
            : MJ_ARENA_HOSHIGUMA_DEFAULT_BASE_HITS_PER_1K_G,
      });
    }

    baselinesByDate.set(date, dateSnapshot);
  }

  return baselinesByDate;
}

export function calculateMjArenaHoshigumaHuntScore(metrics, context = {}) {
  const m = metrics?.mjArenaHoshiguma;
  if (!m) {
    return 0;
  }

  if (m.isStandardBonusMachine) {
    const dOverheat = m.ang28 >= 30;
    const dMildPos = !dOverheat && m.ang28 >= 0;
    const dRepaid7 = m.diff7 >= 1500;
    const dBbWin1 = m.d1 >= 1000 && m.rbPer1kG1 < 2.5;
    const dHighGWin1 = m.g1 >= 6500 && m.d1 > 0;

    const plus =
      rampDown(m.ang28Adj, 50, -95, 33) +
      rampDown(m.avgd28Adj, 280, -420, 21) +
      rampDown(m.avgd14Adj, 350, -550, 10) +
      rampDown(m.ang14Adj, 90, -135, 6) +
      rampUp(m.avgg28, 3200, 6200, 13) +
      rampUp(m.rb1Adj, 1.8, 4.0, 6) +
      rampUp(m.rbGap7, -1.0, 1.0, 6) +
      rampUp(m.sink28Stay, 0, 14, 5);
    const penalty =
      (dOverheat ? 8 : dMildPos ? 3 : 0) +
      (dRepaid7 ? 4 : 0) +
      (dBbWin1 ? 4 : 0) +
      (dHighGWin1 ? 2 : 0);

    return round1(clamp(plus - penalty, 0, 100));
  }

  const baseline =
    context?.mjArenaHoshigumaMachineBaselines?.get(metrics?.machineName) ?? {
      baseHitsPer1kG: MJ_ARENA_HOSHIGUMA_DEFAULT_BASE_HITS_PER_1K_G,
    };
  const baseHitsPk = Number.isFinite(baseline.baseHitsPer1kG)
    ? baseline.baseHitsPer1kG
    : MJ_ARENA_HOSHIGUMA_DEFAULT_BASE_HITS_PER_1K_G;
  const denom = Math.max(0.5, baseHitsPk);
  const h1Adj = (m.hits1 + baseHitsPk * 2.0) / (m.g1 / 1000 + 2.0);
  const h7Adj = (m.hits7 + baseHitsPk * 5.0) / (m.g7 / 1000 + 5.0);
  const relH1 = h1Adj / denom;
  const relH7 = h7Adj / denom;

  const dOverheat = m.ang28 >= 90;
  const dMildPos = !dOverheat && m.ang28 >= 0;
  const dRepaid7 = m.diff7 >= 4500;
  const dBigWin1 = m.d1 >= 3000;
  const dHighGWin1 = m.g1 >= 6500 && m.d1 > 0;

  const plus =
    rampDown(m.ang28Adj, 150, -285, 33) +
    rampDown(m.avgd28Adj, 840, -1260, 21) +
    rampDown(m.avgd14Adj, 1050, -1650, 10) +
    rampDown(m.ang14Adj, 270, -405, 6) +
    rampUp(m.avgg28, 2000, 6500, 13) +
    rampUp(relH1, 0.7, 1.35, 6) +
    rampUp(relH7, 0.8, 1.25, 6) +
    rampUp(m.sink28Stay, 0, 14, 5);
  const penalty =
    (dOverheat ? 8 : dMildPos ? 3 : 0) +
    (dRepaid7 ? 4 : 0) +
    (dBigWin1 ? 4 : 0) +
    (dHighGWin1 ? 2 : 0);

  return round1(clamp(plus - penalty, 0, 100));
}
