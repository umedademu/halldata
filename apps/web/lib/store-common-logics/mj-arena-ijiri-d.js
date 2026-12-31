export const MJ_ARENA_IJIRI_D_LOGIC_KEY = "mj-arena-ijiri-d";
export const MJ_ARENA_IJIRI_D_LOGIC_NAME = "MJアリーナ井尻式D";
export const MJ_ARENA_IJIRI_D_WINDOW_DAYS = 7;
export const MJ_ARENA_IJIRI_D_HISTORY_WINDOW_DAYS = 14;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function readFiniteNumber(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function readWindowRowDate(windowRow) {
  return String(windowRow?.row?.target_date ?? windowRow?.target_date ?? "").trim();
}

function readWindowRowGames(windowRow) {
  const direct = readFiniteNumber(windowRow?.games);
  if (direct !== null) {
    return direct;
  }
  return readFiniteNumber(windowRow?.row?.games_count) ?? 0;
}

function readWindowRowDifference(windowRow) {
  return readFiniteNumber(windowRow?.differenceValue) ?? 0;
}

export function isMjArenaIjiriDJugglerMachine(machineName) {
  const normalized = String(machineName ?? "").normalize("NFKC").trim();
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function buildMjArenaIjiriDMetrics(
  historyWindowRows,
  windowRows,
  todayDifference,
  currentMachineName = "",
  minHistoryDate = "",
) {
  const normalizedMinHistoryDate = String(minHistoryDate ?? "").trim();
  const safeHistoryRows = Array.isArray(historyWindowRows) ? historyWindowRows : [];
  const scopedHistoryRows = normalizedMinHistoryDate
    ? safeHistoryRows.filter((windowRow) => {
        const rowDate = readWindowRowDate(windowRow);
        return !rowDate || rowDate >= normalizedMinHistoryDate;
      })
    : safeHistoryRows;

  const historyDays = scopedHistoryRows.length;
  const recent14Rows = scopedHistoryRows.slice(-14);
  const recent10Rows = scopedHistoryRows.slice(-10);
  const recent7Rows = scopedHistoryRows.slice(-7);

  let d14 = 0;
  let g14 = 0;
  let lossDays14 = 0;
  let lossAbs14 = 0;
  let winAbs14 = 0;
  let maxWin14 = 0;
  for (const r of recent14Rows) {
    const d = readWindowRowDifference(r);
    const g = readWindowRowGames(r);
    d14 += d;
    g14 += g;
    if (d < 0) {
      lossDays14 += 1;
      lossAbs14 += -d;
    } else if (d > 0) {
      winAbs14 += d;
      if (d > maxWin14) {
        maxWin14 = d;
      }
    }
  }

  let d10 = 0;
  let g10 = 0;
  for (const r of recent10Rows) {
    d10 += readWindowRowDifference(r);
    g10 += readWindowRowGames(r);
  }

  let d7 = 0;
  let lossDays7 = 0;
  for (const r of recent7Rows) {
    const d = readWindowRowDifference(r);
    d7 += d;
    if (d < 0) {
      lossDays7 += 1;
    }
  }

  let losingStreak = 0;
  for (let i = scopedHistoryRows.length - 1; i >= 0; i -= 1) {
    if (readWindowRowDifference(scopedHistoryRows[i]) >= 0) {
      break;
    }
    losingStreak += 1;
  }

  const safeWindowRows = Array.isArray(windowRows) ? windowRows : recent7Rows;
  let lossAbs7 = 0;
  let winAbs7 = 0;
  let maxWin7 = 0;
  for (const r of safeWindowRows) {
    const d = readWindowRowDifference(r);
    if (d < 0) {
      lossAbs7 += -d;
    } else if (d > 0) {
      winAbs7 += d;
      if (d > maxWin7) {
        maxWin7 = d;
      }
    }
  }

  const window7Days = Math.min(historyDays, 7);
  const lossRate7 = window7Days > 0 ? lossDays7 / window7Days : 0;
  const compensationRate7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : winAbs7 > 0 ? 999 : 0;
  const lossRate14 = recent14Rows.length > 0 ? lossDays14 / recent14Rows.length : 0;
  const compensationRate14 = lossAbs14 > 0 ? winAbs14 / lossAbs14 : winAbs14 > 0 ? 999 : 0;

  return {
    isJuggler: isMjArenaIjiriDJugglerMachine(currentMachineName),
    historyDays,
    d14,
    g14,
    d10,
    g10,
    d7,
    lossRate7,
    losingStreak,
    compensationRate7,
    maxWin7,
    lossRate14,
    compensationRate14,
    maxWin14,
    todayDifference: readFiniteNumber(todayDifference) ?? 0,
  };
}

export function calculateMjArenaIjiriDHuntScore(metrics) {
  const m = metrics?.mjArenaIjiriD;
  if (!m) {
    return null;
  }

  const as14 = (m.d14 / (m.g14 + 3000)) * 1000;
  const ls = m.losingStreak;
  const d1 = m.todayDifference;

  if (m.isJuggler) {
    const as10 = (m.d10 / (m.g10 + 3000)) * 1000;
    const lr7 = m.lossRate7;
    const c7 = m.compensationRate7;
    const mw7 = m.maxWin7;
    const rawScore =
      25 +
      clamp(-as14 / 180, -0.8, 1.2) * 15 +
      clamp(-as10 / 200, -0.8, 1.2) * 12.5 +
      clamp(-m.d14 / 5000, -0.6, 1.2) * 10 +
      clamp(-m.d7 / 3500, -0.6, 1.2) * 10 +
      (ls >= 5 ? 10 : ls === 4 ? 8 : ls === 3 ? 6 : ls === 2 ? 3 : 0) +
      (lr7 >= 0.85 ? 5 : lr7 >= 0.7 ? 3 : lr7 <= 0.3 ? -3 : 0) +
      (c7 <= 0.3 ? 5 : c7 <= 0.5 ? 2.5 : c7 >= 1.2 ? -3 : 0) +
      (mw7 <= 300 ? 5 : mw7 <= 800 ? 2.5 : mw7 >= 2000 ? -3 : 0) +
      (d1 >= 1500 ? -14 : d1 >= 1000 ? -10 : d1 >= 500 ? -5 : d1 <= -1000 ? 4 : 0);
    return Math.round(clamp(rawScore, 0, 100));
  }

  const histScale14 = Math.min(m.historyDays, 14) / 14;
  const rawAt =
    22 +
    clamp(-as14 / 450, -0.8, 1.3) * 20 +
    clamp(-m.d14 / 12000, -0.6, 1.3) * 18 +
    clamp(-m.d7 / 8500, -0.6, 1.2) * 8 +
    clamp(1 - Math.min(m.compensationRate14, 1.5), -0.5, 1.0) * 10 * histScale14 +
    clamp((m.lossRate14 - 0.5) / 0.35, -0.6, 1.0) * 6 * histScale14 +
    clamp((4500 - m.maxWin14) / 4000, -0.5, 1.0) * 8 * histScale14 +
    (ls >= 5 ? 6 : ls === 4 ? 4.8 : ls === 3 ? 3.6 : ls === 2 ? 1.8 : 0) +
    (d1 >= 3500 ? -8 : d1 >= 2000 ? -4.8 : d1 <= -2000 ? 2 : 0);

  if (m.historyDays < 5) {
    return clamp(22 + (rawAt - 22) * (m.historyDays / 5), 0, 55);
  }
  return clamp(rawAt, 0, 100);
}
