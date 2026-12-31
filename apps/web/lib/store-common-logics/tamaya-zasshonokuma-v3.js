const DAY_MS = 86400000;
const SLOT_HISTORY_RESET_GAP_DAYS = 7;

export const TAMAYA_ZASSHONOKUMA_V3_LOGIC_KEY = "tamaya-zasshonokuma-v3";
export const TAMAYA_ZASSHONOKUMA_V3_LOGIC_NAME = "玉屋雑餉隈式v3";
export const TAMAYA_ZASSHONOKUMA_V3_WINDOW_DAYS = 7;
export const TAMAYA_ZASSHONOKUMA_V3_HISTORY_WINDOW_DAYS = 90;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイムジャグラー|マイジャグ|ファンキー|ゴーゴージャグラー|ゴージャグ|ハッピージャグラー|ミスタージャグラー|ウルトラミラクル/u;
const NON_JUGGLER_ATYPE_MACHINE_PATTERN =
  /ハナハナ|ハナビ|タコスロ|アレックス|ディスクアップ|クレアの秘宝伝|サンダーv|バーサス|クランキー|ニューパルサー|ガメラ|ヱヴァンゲリヲン.*約束の扉|エヴァンゲリオン.*約束の扉|ハイパーラッシュ|アオハル|ファミスタ|ワードオブライツ|ドンちゃん|ゲッターマウス|マッピー|ひぐらし.*祭|shake\s*bonus\s*trigger|シェイク.*bt|1000ちゃんa|ハーレムエース|異世界かるてっとbt|ボーナストリガー/iu;

const DEFAULT_NON_JUGGLER_BASELINE = {
  hasBaseBon: false,
  baseComb: 155,
  hasBaseBb: false,
  baseBb: 268,
  hasBaseRb: false,
  baseRb: 360,
};

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeMachineLabel(machineName) {
  return String(machineName ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, "")
    .trim();
}

export function isTamayaZasshonokumaV3JugglerMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isTamayaZasshonokumaV3AtypeMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    NON_JUGGLER_ATYPE_MACHINE_PATTERN.test(normalized)
  );
}

export function classifyTamayaZasshonokumaV3Machine(machineName) {
  if (isTamayaZasshonokumaV3JugglerMachine(machineName)) {
    return "juggler";
  }
  if (isTamayaZasshonokumaV3AtypeMachine(machineName)) {
    return "atype";
  }
  return "at";
}

function parseDateTextUtcMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!text) {
    return null;
  }
  const time = Date.parse(`${text}T00:00:00Z`);
  return Number.isFinite(time) ? time : null;
}

function sliceContinuousRecentSegment(historyWindowRows, maxGapDays = SLOT_HISTORY_RESET_GAP_DAYS) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return [];
  }
  let startIndex = 0;
  for (let index = 1; index < historyWindowRows.length; index += 1) {
    const prevDate =
      historyWindowRows[index - 1]?.row?.target_date ?? historyWindowRows[index - 1]?.target_date;
    const curDate =
      historyWindowRows[index]?.row?.target_date ?? historyWindowRows[index]?.target_date;
    const prevMs = parseDateTextUtcMs(prevDate);
    const curMs = parseDateTextUtcMs(curDate);
    if (Number.isFinite(prevMs) && Number.isFinite(curMs)) {
      if ((curMs - prevMs) / DAY_MS > maxGapDays) {
        startIndex = index;
      }
    }
  }
  return startIndex > 0 ? historyWindowRows.slice(startIndex) : historyWindowRows;
}

export function buildTamayaZasshonokumaV3MachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowDays = TAMAYA_ZASSHONOKUMA_V3_HISTORY_WINDOW_DAYS,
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
    Math.trunc(Number(windowDays) || TAMAYA_ZASSHONOKUMA_V3_HISTORY_WINDOW_DAYS),
  );
  const maxSpanMs = (normalizedWindowDays - 1) * DAY_MS;
  const dateTimes = businessDates.map((date) => parseDateTextUtcMs(date));
  const dailyMachineTotals = businessDates.map((date) => {
    const machineTotals = new Map();
    for (const row of rowsByDate.get(date) ?? []) {
      if (!hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!machineName || isTamayaZasshonokumaV3JugglerMachine(machineName)) {
        continue;
      }
      let bucket = machineTotals.get(machineName);
      if (!bucket) {
        bucket = { g: 0, bb: 0, rb: 0, n: 0 };
        machineTotals.set(machineName, bucket);
      }
      bucket.g += readNumber(row?.games_count) ?? 0;
      bucket.bb += readRawRowEffectiveBbCount(row);
      bucket.rb += readRawRowEffectiveRbCount(row);
      bucket.n += 1;
    }
    return machineTotals;
  });

  const rollingTotals = new Map();
  const baselinesByDate = new Map();
  let leftIndex = 0;

  for (let dateIndex = 0; dateIndex < businessDates.length; dateIndex += 1) {
    for (const [machineName, daily] of dailyMachineTotals[dateIndex].entries()) {
      let acc = rollingTotals.get(machineName);
      if (!acc) {
        acc = { g: 0, bb: 0, rb: 0, n: 0 };
        rollingTotals.set(machineName, acc);
      }
      acc.g += daily.g;
      acc.bb += daily.bb;
      acc.rb += daily.rb;
      acc.n += daily.n;
    }
    const currentMs = dateTimes[dateIndex];
    while (
      leftIndex <= dateIndex &&
      ((Number.isFinite(currentMs) &&
        Number.isFinite(dateTimes[leftIndex]) &&
        currentMs - dateTimes[leftIndex] > maxSpanMs) ||
        dateIndex - leftIndex >= normalizedWindowDays)
    ) {
      for (const [machineName, expired] of dailyMachineTotals[leftIndex].entries()) {
        const acc = rollingTotals.get(machineName);
        if (!acc) {
          continue;
        }
        acc.g -= expired.g;
        acc.bb -= expired.bb;
        acc.rb -= expired.rb;
        acc.n -= expired.n;
        if (acc.n <= 0) {
          rollingTotals.delete(machineName);
        }
      }
      leftIndex += 1;
    }
    const dateSnapshot = new Map();
    for (const [machineName, acc] of rollingTotals.entries()) {
      if (acc.n <= 0) {
        continue;
      }
      const g = Math.max(0, acc.g);
      const bb = Math.max(0, acc.bb);
      const rb = Math.max(0, acc.rb);
      const bon = bb + rb;
      const hasBaseBon = g >= 10000 && bon >= 30;
      const hasBaseBb = g >= 10000 && bb >= 20;
      const hasBaseRb = g >= 10000 && rb >= 20;
      dateSnapshot.set(machineName, {
        hasBaseBon,
        baseComb: hasBaseBon ? g / bon : 155,
        hasBaseBb,
        baseBb: hasBaseBb ? g / bb : 268,
        hasBaseRb,
        baseRb: hasBaseRb ? g / rb : 360,
      });
    }
    baselinesByDate.set(businessDates[dateIndex], dateSnapshot);
  }
  return baselinesByDate;
}

export function buildTamayaZasshonokumaV3Metrics(historyWindowRows, currentMachineName, helpers) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }
  const { readWindowField } = helpers;
  const continuousRows = sliceContinuousRecentSegment(
    historyWindowRows,
    SLOT_HISTORY_RESET_GAP_DAYS,
  );
  if (continuousRows.length === 0) {
    return null;
  }
  const recentRows = continuousRows.slice(-TAMAYA_ZASSHONOKUMA_V3_WINDOW_DAYS).map((windowRow) => ({
    games: readWindowField(windowRow, "games"),
    bb: readWindowField(windowRow, "bbCount"),
    rb: readWindowField(windowRow, "rbCount"),
    diff: Number.isFinite(windowRow?.differenceValue) ? windowRow.differenceValue : 0,
  }));
  return {
    category: classifyTamayaZasshonokumaV3Machine(currentMachineName),
    histDays: continuousRows.length,
    recentRows,
  };
}

function isHighContentDayV3(dayRow, category, baseline) {
  const { games: g, bb, rb, diff } = dayRow;
  const bon = bb + rb;
  if (category === "juggler") {
    return g >= 3000 && rb > 0 && g / rb <= 300 && bon > 0 && g / bon <= 150;
  }
  if (category === "atype") {
    if (baseline.hasBaseRb && baseline.hasBaseBon) {
      return (
        g >= 3000 &&
        rb > 0 &&
        g / rb <= baseline.baseRb * 0.85 &&
        bon > 0 &&
        g / bon <= baseline.baseComb * 0.96
      );
    }
    return g >= 3000 && diff >= 1000;
  }
  const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 0;
  return g >= 3000 && (payout >= 108 || diff >= 2000);
}

export function calculateTamayaZasshonokumaV3HuntScore(metrics, context = {}) {
  const m = metrics?.tamayaZasshonokumaV3;
  if (!m || !Array.isArray(m.recentRows) || m.recentRows.length === 0) {
    return 0;
  }

  const rows = m.recentRows;
  const n = rows.length;
  const category = m.category;
  const isAt = category === "at";
  const baseline =
    category === "juggler"
      ? DEFAULT_NON_JUGGLER_BASELINE
      : (context?.tamayaZasshonokumaV3MachineBaselines?.get(metrics?.machineName) ??
          DEFAULT_NON_JUGGLER_BASELINE);

  const cur = rows[n - 1];
  const g1 = cur.games;
  const d1 = cur.diff;

  const start3 = Math.max(0, n - 3);
  let g3 = 0;
  let d3 = 0;
  let bb3 = 0;
  let rb3 = 0;
  for (let i = start3; i < n; i += 1) {
    g3 += rows[i].games;
    d3 += rows[i].diff;
    bb3 += rows[i].bb;
    rb3 += rows[i].rb;
  }
  const bon3 = bb3 + rb3;

  let g7 = 0;
  let d7 = 0;
  let winAbs7 = 0;
  let lossAbs7 = 0;
  let winG7 = 0;
  let maxWin7 = Number.NEGATIVE_INFINITY;
  for (let i = 0; i < n; i += 1) {
    const r = rows[i];
    g7 += r.games;
    d7 += r.diff;
    if (r.diff < 0) {
      lossAbs7 += -r.diff;
    } else if (r.diff > 0) {
      winAbs7 += r.diff;
      winG7 += r.games;
    }
    if (r.diff > maxWin7) {
      maxWin7 = r.diff;
    }
  }
  if (!Number.isFinite(maxWin7)) {
    maxWin7 = 0;
  }

  let lossStreak = 0;
  let streakDiff = 0;
  for (let i = n - 1; i >= 0; i -= 1) {
    if (rows[i].diff < 0) {
      lossStreak += 1;
      streakDiff += rows[i].diff;
    } else {
      break;
    }
  }

  const comp7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : 1;
  const winGRatio7 = g7 > 0 ? winG7 / g7 : 1;

  const hiFlags = rows.map((dayRow) => isHighContentDayV3(dayRow, category, baseline));
  let daysSinceHc = 99;
  for (let step = 0; step < n; step += 1) {
    if (hiFlags[n - 1 - step]) {
      daysSinceHc = step + 1;
      break;
    }
  }
  let hc3 = 0;
  for (let i = start3; i < n; i += 1) {
    if (hiFlags[i]) {
      hc3 += 1;
    }
  }

  const sa1 = (d1 / (g1 + 1500)) * 1000;
  const sa3 = (d3 / (g3 + 2500)) * 1000;
  const sa7 = (d7 / (g7 + 5000)) * 1000;

  const fSa3 = isAt ? clamp((-sa3 - 30) / 500, 0, 1) : clamp((-sa3 - 20) / 280, 0, 1);
  const fD3 = isAt ? clamp((-d3 - 500) / 6000, 0, 1) : clamp((-d3 - 300) / 3200, 0, 1);
  const fSa1 = isAt ? clamp((-sa1 - 50) / 600, 0, 1) : 0;

  let fBon3 = 0;
  if (category === "juggler") {
    const sc3 = (g3 + 2500) / (bon3 + 2500 / 155);
    const sbb3 = (g3 + 2500) / (bb3 + 2500 / 268);
    fBon3 =
      0.5 * clamp((sc3 / 155 - 1) / 0.38, 0, 1) +
      0.5 * clamp((sbb3 / 268 - 1.02) / 0.45, 0, 1);
  } else if (category === "atype") {
    if (baseline.hasBaseBon && baseline.hasBaseBb) {
      const sc3 = (g3 + 2500) / (bon3 + 2500 / baseline.baseComb);
      const sbb3 = (g3 + 2500) / (bb3 + 2500 / baseline.baseBb);
      fBon3 =
        0.5 * clamp((sc3 / baseline.baseComb - 1) / 0.38, 0, 1) +
        0.5 * clamp((sbb3 / baseline.baseBb - 1.02) / 0.45, 0, 1);
    }
  } else if (baseline.hasBaseBon) {
    const sc3 = (g3 + 2500) / (bon3 + 2500 / baseline.baseComb);
    fBon3 = clamp((sc3 / baseline.baseComb - 1) / 0.4, 0, 1);
  }

  const fStreak =
    0.5 * clamp(lossStreak / 5, 0, 1) +
    0.5 * clamp(-streakDiff / (isAt ? 7000 : 4000), 0, 1);
  const fSa7 = isAt ? clamp((-sa7 - 25) / 320, 0, 1) : clamp((-sa7 - 15) / 170, 0, 1);
  const fMid7 =
    0.45 * fSa7 +
    0.3 * clamp(1 - Math.min(comp7, 1), 0, 1) +
    0.25 * clamp(1 - clamp(winGRatio7, 0, 1), 0, 1);
  const fMw7 = maxWin7 <= 0 ? 1 : maxWin7 <= 500 ? 0.4 : maxWin7 >= 2000 ? -0.5 : 0;

  const pHc = (daysSinceHc <= 2 ? 1 : daysSinceHc === 3 ? 0.4 : 0) + (hc3 >= 2 ? 1 : 0);
  const pD1 = isAt ? (d1 >= 1500 ? 1 : d1 >= 500 ? 0.5 : 0) : (d1 >= 800 ? 1 : d1 >= 300 ? 0.5 : 0);
  const pD3 = isAt ? (d3 >= 1500 ? 1 : d3 >= 0 ? 0.35 : 0) : (d3 >= 800 ? 1 : d3 >= 0 ? 0.4 : 0);
  const pLowG = g3 < 1800 ? 1 : 0;

  let raw = isAt
    ? 16 +
      22 * fSa3 +
      16 * fD3 +
      10 * fSa1 +
      12 * fBon3 +
      12 * fStreak +
      8 * fMid7 +
      4 * fMw7 -
      8 * pHc -
      10 * pD1 -
      8 * pD3 -
      6 * pLowG
    : 20 +
      22 * fSa3 +
      14 * fD3 +
      14 * fBon3 +
      14 * fStreak +
      12 * fMid7 +
      4 * fMw7 -
      10 * pHc -
      10 * pD1 -
      8 * pD3 -
      6 * pLowG;

  if (m.histDays < 3) {
    raw = Math.min(raw, 50);
  }
  return Math.round(clamp(raw, 0, 100));
}
