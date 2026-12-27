const DAY_MS = 86400000;
const SLOT_HISTORY_RESET_GAP_DAYS = 7;

export const TAMAYA_ZASSHONOKUMA_V2_LOGIC_KEY = "tamaya-zasshonokuma-v2";
export const TAMAYA_ZASSHONOKUMA_V2_LOGIC_NAME = "玉屋雑餉隈式v2";
export const TAMAYA_ZASSHONOKUMA_V2_WINDOW_DAYS = 7;
export const TAMAYA_ZASSHONOKUMA_V2_HISTORY_WINDOW_DAYS = 90;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const NON_JUGGLER_ATYPE_MACHINE_PATTERN =
  /ハナハナ|ハナビ|ディスクアップ|クレアの秘宝伝|サンダーv|バーサスリヴァイズ|クランキークレスト|ニューパルサー|ガメラ|ヱヴァンゲリヲン.*約束の扉|エヴァンゲリオン.*約束の扉|ハイパーラッシュ|アオハル|ファミスタ|ワードオブライツ|ドンちゃん/iu;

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

export function isTamayaZasshonokumaV2JugglerMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isTamayaZasshonokumaV2AtypeMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    NON_JUGGLER_ATYPE_MACHINE_PATTERN.test(normalized)
  );
}

export function classifyTamayaZasshonokumaV2Machine(machineName) {
  if (isTamayaZasshonokumaV2JugglerMachine(machineName)) {
    return "juggler";
  }
  if (isTamayaZasshonokumaV2AtypeMachine(machineName)) {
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
    const prevDate = historyWindowRows[index - 1]?.row?.target_date ?? historyWindowRows[index - 1]?.target_date;
    const curDate = historyWindowRows[index]?.row?.target_date ?? historyWindowRows[index]?.target_date;
    const prevMs = parseDateTextUtcMs(prevDate);
    const curMs = parseDateTextUtcMs(curDate);
    if (Number.isFinite(prevMs) && Number.isFinite(curMs)) {
      const gapDays = (curMs - prevMs) / DAY_MS;
      if (gapDays > maxGapDays) {
        startIndex = index;
      }
    }
  }

  return startIndex > 0 ? historyWindowRows.slice(startIndex) : historyWindowRows;
}

/**
 * 非ジャグラー機種について、各基準日(baseDate)を含む過去 windowDays 暦日以内
 * （baseDate - (windowDays - 1)暦日 <= date <= baseDate）の実績のみから
 * 機種別の過去平均当たり確率（合算・BB・RB）を構築する。
 *
 * 暦日窓で区切ることで、全期間バックテスト・直近90暦日切り出し・直近90営業日切り出し
 * および単機種／複数機種混在呼び出しのすべてで点数が完全一致する。
 */
export function buildTamayaZasshonokumaV2MachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowDays = TAMAYA_ZASSHONOKUMA_V2_HISTORY_WINDOW_DAYS,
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
    Math.trunc(Number(windowDays) || TAMAYA_ZASSHONOKUMA_V2_HISTORY_WINDOW_DAYS),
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
      if (!machineName || isTamayaZasshonokumaV2JugglerMachine(machineName)) {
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

export function buildTamayaZasshonokumaV2Metrics(
  historyWindowRows,
  currentMachineName,
  helpers,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const { readWindowField } = helpers;
  const continuousRows = sliceContinuousRecentSegment(historyWindowRows, SLOT_HISTORY_RESET_GAP_DAYS);
  if (continuousRows.length === 0) {
    return null;
  }

  const recentRows = continuousRows.slice(-TAMAYA_ZASSHONOKUMA_V2_WINDOW_DAYS).map((windowRow) => ({
    games: readWindowField(windowRow, "games"),
    bb: readWindowField(windowRow, "bbCount"),
    rb: readWindowField(windowRow, "rbCount"),
    diff: Number.isFinite(windowRow?.differenceValue) ? windowRow.differenceValue : 0,
  }));

  return {
    category: classifyTamayaZasshonokumaV2Machine(currentMachineName),
    histDays: continuousRows.length,
    recentRows,
  };
}

function isHighContentDay(dayRow, category, baseline) {
  const g = dayRow.games;
  const bb = dayRow.bb;
  const rb = dayRow.rb;
  const diff = dayRow.diff;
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

export function calculateTamayaZasshonokumaV2HuntScore(metrics, context = {}) {
  const m = metrics?.tamayaZasshonokumaV2;
  if (!m || !Array.isArray(m.recentRows) || m.recentRows.length === 0) {
    return 0;
  }

  const rows = m.recentRows;
  const n = rows.length;
  const category = m.category;
  const baseline =
    category === "juggler"
      ? DEFAULT_NON_JUGGLER_BASELINE
      : (context?.tamayaZasshonokumaV2MachineBaselines?.get(metrics?.machineName) ??
          DEFAULT_NON_JUGGLER_BASELINE);

  const cur = rows[n - 1];
  const g1 = cur.games;
  const d1 = cur.diff;
  const bb1 = cur.bb;
  const rb1 = cur.rb;
  const bon1 = bb1 + rb1;
  const rbRate1 = g1 > 0 && rb1 > 0 ? g1 / rb1 : 9999;
  const combRate1 = g1 > 0 && bon1 > 0 ? g1 / bon1 : 9999;

  const start3 = Math.max(0, n - 3);
  let g3 = 0;
  let d3 = 0;
  let bb3 = 0;
  let rb3 = 0;
  for (let index = start3; index < n; index += 1) {
    g3 += rows[index].games;
    d3 += rows[index].diff;
    bb3 += rows[index].bb;
    rb3 += rows[index].rb;
  }
  const bon3 = bb3 + rb3;
  const g23 = g3 - g1;
  const d23 = d3 - d1;

  const start4 = Math.max(0, n - 4);
  let g4 = 0;
  let d4 = 0;
  for (let index = start4; index < n; index += 1) {
    g4 += rows[index].games;
    d4 += rows[index].diff;
  }

  let g7 = 0;
  let d7 = 0;
  let lossDays7 = 0;
  let maxWin7 = -Infinity;
  for (let index = 0; index < n; index += 1) {
    const r = rows[index];
    g7 += r.games;
    d7 += r.diff;
    if (r.diff < 0) {
      lossDays7 += 1;
    }
    if (r.diff > maxWin7) {
      maxWin7 = r.diff;
    }
  }
  if (!Number.isFinite(maxWin7)) {
    maxWin7 = 0;
  }

  let lossStreak = 0;
  for (let index = n - 1; index >= 0; index -= 1) {
    if (rows[index].diff < 0) {
      lossStreak += 1;
    } else {
      break;
    }
  }

  const hiFlags = rows.map((dayRow) => isHighContentDay(dayRow, category, baseline));

  let daysSinceHigh = 999;
  for (let step = 0; step < n; step += 1) {
    if (hiFlags[n - 1 - step]) {
      daysSinceHigh = step + 1;
      break;
    }
  }

  let daysSinceBigWin1500 = 999;
  for (let step = 0; step < n; step += 1) {
    if (rows[n - 1 - step].diff >= 1500) {
      daysSinceBigWin1500 = step + 1;
      break;
    }
  }

  let hc3 = 0;
  for (let index = start3; index < n; index += 1) {
    if (hiFlags[index]) {
      hc3 += 1;
    }
  }
  const hi4 = n >= 4 && hiFlags[n - 4] ? 1 : 0;

  const sa23 = (d23 / (g23 + 2000)) * 1000;
  const sa3 = (d3 / (g3 + 2500)) * 1000;
  const sa4 = (d4 / (g4 + 3500)) * 1000;
  const sa7 = (d7 / (g7 + 5000)) * 1000;

  const fSa23 = clamp((-sa23 - 30) / 300, 0, 1);
  const fSa4 = clamp((-sa4 - 20) / 240, 0, 1);

  let fBon3 = 0;
  if (category === "juggler") {
    const sc3 = (g3 + 2500) / (bon3 + 2500 / 155);
    const sbb3 = (g3 + 2500) / (bb3 + 2500 / 268);
    fBon3 = 0.5 * clamp((sc3 - 155) / 60, 0, 1) + 0.5 * clamp((sbb3 - 275) / 120, 0, 1);
  } else if (category === "atype") {
    if (baseline.hasBaseBon && baseline.hasBaseBb) {
      const sc3 = (g3 + 2500) / (bon3 + 2500 / baseline.baseComb);
      const sbb3 = (g3 + 2500) / (bb3 + 2500 / baseline.baseBb);
      fBon3 =
        0.5 * clamp((sc3 / baseline.baseComb - 1.0) / 0.39, 0, 1) +
        0.5 * clamp((sbb3 / baseline.baseBb - 1.03) / 0.45, 0, 1);
    }
  } else if (baseline.hasBaseBon) {
    const sc3 = (g3 + 2500) / (bon3 + 2500 / baseline.baseComb);
    fBon3 = clamp((sc3 / baseline.baseComb - 1.0) / 0.4, 0, 1);
  }

  const fLll = lossStreak >= 3 ? 1 : 0;
  const fHi4 = lossStreak === 3 && hi4 === 1 ? 1 : 0;
  const fMid7 =
    0.6 * clamp((-sa7 - 15) / 165, 0, 1) + 0.4 * clamp((lossDays7 - 3) / 3, 0, 1);
  const fG3s = g3 >= 3500 && g3 <= 7000 ? 1 : g3 < 2500 ? -1.5 : 0;
  const sunkenAct = (sa23 <= -180 || sa3 <= -180) && g3 >= 3500 && d1 < 0;

  let fUnf = 0;
  if (category === "juggler") {
    fUnf = sunkenAct && g1 >= 1000 && rbRate1 <= 320 ? 1 : 0;
  } else if (category === "atype") {
    fUnf = sunkenAct && g1 >= 1000 && baseline.hasBaseRb && rbRate1 <= baseline.baseRb * 0.9 ? 1 : 0;
  } else {
    fUnf =
      sunkenAct && g1 >= 1000 && baseline.hasBaseBon && combRate1 <= baseline.baseComb * 0.9 ? 1 : 0;
  }

  const fMw7 = maxWin7 <= 0 ? 1 : maxWin7 <= 500 ? 0.4 : maxWin7 >= 2000 ? -0.8 : 0;

  const pG1 = g1 >= 4500 ? 1 : g1 >= 3500 ? 0.45 : 0;
  const pG3hi = g3 >= 11000 ? 1 : g3 >= 9000 ? 0.5 : 0;
  const pHi =
    (daysSinceHigh <= 2 ? 1 : daysSinceHigh === 3 ? 0.4 : 0) + (hc3 >= 2 ? 1 : 0);
  const pBw = daysSinceBigWin1500 <= 3 ? 1 : 0;
  const pD1 = d1 >= 800 ? 1 : d1 >= 300 ? 0.5 : 0;
  const pD3 = d3 >= 800 ? 1 : d3 >= 0 ? 0.4 : 0;

  let raw =
    20 +
    24 * fSa23 +
    15 * fSa4 +
    12 * fBon3 +
    10 * fLll +
    4 * fHi4 +
    8 * fMid7 +
    4 * fG3s +
    5 * fUnf +
    4 * fMw7 -
    8 * pG1 -
    6 * pG3hi -
    10 * pHi -
    8 * pBw -
    10 * pD1 -
    8 * pD3;

  if (m.histDays < 3) {
    raw = Math.min(raw, 50);
  }

  return Math.round(clamp(raw, 0, 100));
}
