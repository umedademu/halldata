export const GOGO_V2_LOGIC_KEY = "gogo-v2";
export const GOGO_V2_LOGIC_NAME = "GOGO式v2";
export const GOGO_V2_WINDOW_DAYS = 7;
export const GOGO_V2_HISTORY_WINDOW_DAYS = 90;

const GOGO_V2_NON_JUGGLER_GAP_RESET_BUSINESS_DAYS = 5;
const GOGO_V2_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const GOGO_V2_A_TYPE_PATTERN =
  /ハナビ|花火|エウレカセブン.*TYPE-ART|クレアの秘宝伝|バーサスリヴァイズ|サンダーv|クランキー|ニューパルサー|ハナハナ|ディスクアップ|マッピー|ひぐらし|ファミスタ|ワードオブライツ|ドンちゃん|ゲッターマウス|アレックス/iu;

function normalizeText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .trim();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function lin(x, x0, x1, y0, y1) {
  if (x1 === x0) {
    return y0;
  }
  const t = clamp((x - x0) / (x1 - x0), 0, 1);
  return y0 + t * (y1 - y0);
}

function shiftDateText(dateText, offsetDays) {
  const normalized = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(normalized)) {
    return "";
  }
  const date = new Date(`${normalized}T00:00:00.000Z`);
  if (Number.isNaN(date.getTime())) {
    return "";
  }
  date.setUTCDate(date.getUTCDate() + offsetDays);
  return date.toISOString().slice(0, 10);
}

export function isGogoV2JugglerMachine(machineName) {
  const normalizedName = normalizeText(machineName);
  return Boolean(normalizedName) && GOGO_V2_JUGGLER_PATTERN.test(normalizedName);
}

export function isGogoV2ATypeMachine(machineName) {
  const normalizedName = normalizeText(machineName);
  if (!normalizedName || GOGO_V2_JUGGLER_PATTERN.test(normalizedName)) {
    return false;
  }
  return GOGO_V2_A_TYPE_PATTERN.test(normalizedName);
}

function isGogoV2HighContentJuggler(row) {
  if (!row) {
    return false;
  }
  const g = row.games;
  const bb = row.bb;
  const rb = row.rb;
  const bonusTotal = bb + rb;
  if (g < 3000 || rb <= 0 || bonusTotal <= 0) {
    return false;
  }
  return g / bonusTotal <= 150 && g / rb <= 300;
}

function isGogoV2HighContentNonJuggler(row, isAType, avgHitRatePer1000g) {
  if (!row || row.games < 3000) {
    return false;
  }
  if (isAType) {
    const hitRatePer1000g = ((row.bb + row.rb) / row.games) * 1000;
    return (
      row.diff >= 1000 ||
      (avgHitRatePer1000g > 0 && hitRatePer1000g >= avgHitRatePer1000g * 1.15)
    );
  }
  return row.diff >= 1500;
}

export function buildGogoV2MachineContextByDate(
  businessDates,
  rowsByDate,
  config,
  helpers = {},
  windowDays = GOGO_V2_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(1, Number(windowDays) || GOGO_V2_HISTORY_WINDOW_DAYS);
  const {
    hasMeaningfulResult,
    normalizeMachineName,
    readNumber,
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
  } = helpers;

  const dailyEntriesByMachine = new Map();
  const machineDateIndexByMachine = new Map();

  for (const date of Array.isArray(businessDates) ? businessDates : []) {
    const dateRows = rowsByDate?.get(date) ?? [];
    if (dateRows.length === 0) {
      continue;
    }

    const dailyTotalsByMachine = new Map();
    for (const row of dateRows) {
      if (typeof hasMeaningfulResult === "function" && !hasMeaningfulResult(row)) {
        continue;
      }
      const machineName =
        typeof normalizeMachineName === "function"
          ? normalizeMachineName(row?.machine_name, config)
          : String(row?.machine_name ?? "").trim();
      if (!machineName || isGogoV2JugglerMachine(machineName)) {
        continue;
      }

      let bucket = dailyTotalsByMachine.get(machineName);
      if (!bucket) {
        bucket = { date, games: 0, hits: 0 };
        dailyTotalsByMachine.set(machineName, bucket);
      }
      const games =
        typeof readNumber === "function"
          ? (readNumber(row?.games_count) ?? 0)
          : (Number(row?.games_count) || 0);
      const bb =
        typeof readRawRowEffectiveBbCount === "function"
          ? readRawRowEffectiveBbCount(row)
          : (Number(row?.bb_count) || 0);
      const rb =
        typeof readRawRowEffectiveRbCount === "function"
          ? readRawRowEffectiveRbCount(row)
          : (Number(row?.rb_count) || 0);
      bucket.games += games;
      bucket.hits += bb + rb;
    }

    for (const [machineName, bucket] of dailyTotalsByMachine.entries()) {
      let entries = dailyEntriesByMachine.get(machineName);
      if (!entries) {
        entries = [];
        dailyEntriesByMachine.set(machineName, entries);
      }
      let dateIndexMap = machineDateIndexByMachine.get(machineName);
      if (!dateIndexMap) {
        dateIndexMap = new Map();
        machineDateIndexByMachine.set(machineName, dateIndexMap);
      }
      dateIndexMap.set(date, entries.length);
      entries.push(bucket);
    }
  }

  const baselinesByDate = new Map();
  const maxCalendarSpanDays = normalizedWindowDays - 1;

  for (const [machineName, entries] of dailyEntriesByMachine.entries()) {
    let left = 0;
    let rollingGames = 0;
    let rollingHits = 0;

    for (let right = 0; right < entries.length; right += 1) {
      const current = entries[right];
      rollingGames += current.games;
      rollingHits += current.hits;

      const cutoffDate = shiftDateText(current.date, -maxCalendarSpanDays);
      while (left < right && cutoffDate && entries[left].date < cutoffDate) {
        rollingGames -= entries[left].games;
        rollingHits -= entries[left].hits;
        left += 1;
      }

      const avgHitRatePer1000g = rollingGames > 0 ? (rollingHits / rollingGames) * 1000 : 0;
      let dateSnapshot = baselinesByDate.get(current.date);
      if (!dateSnapshot) {
        dateSnapshot = new Map();
        baselinesByDate.set(current.date, dateSnapshot);
      }
      dateSnapshot.set(machineName, { avgHitRatePer1000g });
    }
  }

  return {
    baselinesByDate,
    machineDateIndexByMachine,
  };
}

export function buildGogoV2Metrics(
  historyWindowRows,
  currentMachineName,
  baseDate,
  helpers = {},
  windowDays = GOGO_V2_HISTORY_WINDOW_DAYS,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const normalizedWindowDays = Math.max(1, Number(windowDays) || GOGO_V2_HISTORY_WINDOW_DAYS);
  const cutoffDate = shiftDateText(baseDate, -(normalizedWindowDays - 1));
  const readWindowField = helpers?.readWindowField;
  const rows = [];

  for (const windowRow of historyWindowRows) {
    const rowDate = String(windowRow?.row?.target_date ?? windowRow?.target_date ?? "").trim();
    if (cutoffDate && rowDate && rowDate < cutoffDate) {
      continue;
    }
    const games =
      typeof readWindowField === "function"
        ? readWindowField(windowRow, "games")
        : (Number(windowRow?.games ?? windowRow?.row?.games_count) || 0);
    const bb =
      typeof readWindowField === "function"
        ? readWindowField(windowRow, "bbCount")
        : (Number(windowRow?.bbCount ?? windowRow?.row?.bb_count) || 0);
    const rb =
      typeof readWindowField === "function"
        ? readWindowField(windowRow, "rbCount")
        : (Number(windowRow?.rbCount ?? windowRow?.row?.rb_count) || 0);
    const diff = Number(windowRow?.differenceValue) || 0;

    rows.push({
      date: rowDate,
      games,
      bb,
      rb,
      diff,
    });
  }

  if (rows.length === 0) {
    return null;
  }

  const isJuggler = isGogoV2JugglerMachine(currentMachineName);
  const isAType = !isJuggler && isGogoV2ATypeMachine(currentMachineName);

  return {
    machineName: currentMachineName,
    baseDate: String(baseDate ?? "").trim(),
    isJuggler,
    isAType,
    rows,
  };
}

function sliceAfterNonJugglerGapReset(rows, machineDateIndexMap) {
  if (!Array.isArray(rows) || rows.length <= 1 || !(machineDateIndexMap instanceof Map)) {
    return rows;
  }
  let startIndex = 0;
  for (let index = rows.length - 1; index >= 1; index -= 1) {
    const currentIdx = machineDateIndexMap.get(rows[index].date);
    const previousIdx = machineDateIndexMap.get(rows[index - 1].date);
    if (
      Number.isInteger(currentIdx) &&
      Number.isInteger(previousIdx) &&
      currentIdx - previousIdx >= GOGO_V2_NON_JUGGLER_GAP_RESET_BUSINESS_DAYS
    ) {
      startIndex = index;
      break;
    }
  }
  return startIndex > 0 ? rows.slice(startIndex) : rows;
}

export function calculateGogoV2HuntScore(metrics, context = {}) {
  const m = metrics?.gogoV2;
  if (!m || !Array.isArray(m.rows) || m.rows.length === 0) {
    return 0;
  }

  const activeRows = m.isJuggler
    ? m.rows
    : sliceAfterNonJugglerGapReset(
        m.rows,
        context?.gogoV2MachineDateIndexByMachine?.get(m.machineName),
      );
  if (activeRows.length === 0) {
    return 0;
  }

  const w30 = activeRows.slice(-30);
  const w28 = activeRows.slice(-28);
  const w14 = activeRows.slice(-14);
  const w3 = activeRows.slice(-3);
  const r1 = activeRows[activeRows.length - 1];

  const eff30 = w30.length;
  const eff28 = w28.length;
  const eff14 = w14.length;
  const eff3 = w3.length;

  let g30 = 0;
  let d30 = 0;
  for (const row of w30) {
    g30 += row.games;
    d30 += row.diff;
  }

  let g28 = 0;
  let d28 = 0;
  for (const row of w28) {
    g28 += row.games;
    d28 += row.diff;
  }

  let g14 = 0;
  for (const row of w14) {
    g14 += row.games;
  }

  let g3 = 0;
  let d3 = 0;
  for (const row of w3) {
    g3 += row.games;
    d3 += row.diff;
  }

  const g1 = r1.games;
  const d1 = r1.diff;

  const ang30 = g30 > 0 ? (d30 / g30) * 1000 : 0;
  const ang28 = g28 > 0 ? (d28 / g28) * 1000 : 0;
  const angM = 0.5 * ang30 + 0.5 * ang28;
  const dMEq = 0.5 * (d30 * (30 / eff30)) + 0.5 * (d28 * (28 / eff28));

  const avgG3 = g3 / eff3;
  const avgG14 = g14 / eff14;
  const ang3 = g3 > 0 ? (d3 / g3) * 1000 : 0;

  let hc14 = 0;
  let unfired1 = 0;

  if (m.isJuggler) {
    for (const row of w14) {
      if (isGogoV2HighContentJuggler(row)) {
        hc14 += 1;
      }
    }
    unfired1 = isGogoV2HighContentJuggler(r1) && d1 < 0 ? 1 : 0;
  } else {
    const avgHitRatePer1000g =
      context?.gogoV2MachineBaselines?.get(m.machineName)?.avgHitRatePer1000g ?? 0;
    for (const row of w14) {
      if (isGogoV2HighContentNonJuggler(row, m.isAType, avgHitRatePer1000g)) {
        hc14 += 1;
      }
    }
    const hr1 = g1 > 0 ? ((r1.bb + r1.rb) / g1) * 1000 : 0;
    unfired1 = g1 >= 3000 && avgHitRatePer1000g > 0 && hr1 >= avgHitRatePer1000g && d1 < 0 ? 1 : 0;
  }

  const hc14Eq = hc14 * (14 / eff14);

  const pAng =
    (lin(-angM, 0, 55, 0, 32) + lin(-angM, 55, 95, 0, 10) - lin(angM, 0, 50, 0, 30)) * (38 / 42);
  const pDiff = lin(-dMEq, 0, 8000, 0, 14) - lin(dMEq, 2000, 8000, 0, 12);
  const sinkGate = lin(-angM, 0, 25, 0, 1);

  const lowgPlus =
    lin(4500 - avgG3, 0, 2800, 0, 8) +
    lin(4500 - g1, 0, 3500, 0, 4) +
    lin(4400 - avgG14, 0, 1600, 0, 4);
  const highgMinus =
    lin(avgG3 - 4500, 0, 2500, 0, 5) +
    lin(g1 - 4500, 0, 3000, 0, 4) +
    lin(avgG14 - 4400, 0, 1400, 0, 3);
  const pLowg = (lowgPlus * sinkGate - highgMinus) * (20 / 16);

  const shortPlus = lin(-ang3, 0, 180, 0, 5) * sinkGate;
  const shortMinus = lin(ang3, 50, 200, 0, 5) + lin(d1, 1200, 3000, 0, 4);
  const pShort = shortPlus - shortMinus;

  const hcPlus = lin(3 - hc14Eq, 0, 3, 0, 5) * sinkGate;
  const hcMinus = lin(hc14Eq - 3, 0, 4, 0, 5);
  const pHc = hcPlus - hcMinus;

  const pUnf = unfired1 * sinkGate * 4;
  const rawScore = 32 + pAng + pDiff + pLowg + pShort + pHc + pUnf;
  return Math.round(clamp(rawScore, 0, 100));
}
