export const MJ_ARENA_IJIRI_C_LOGIC_KEY = "mj-arena-ijiri-c";
export const MJ_ARENA_IJIRI_C_LOGIC_NAME = "MJアリーナ井尻式C";
export const MJ_ARENA_IJIRI_C_WINDOW_DAYS = 7;
export const MJ_ARENA_IJIRI_C_HISTORY_WINDOW_DAYS = 14;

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

function sumDifference(rows) {
  let total = 0;
  for (const row of rows) {
    total += readWindowRowDifference(row);
  }
  return total;
}

function sumGames(rows) {
  let total = 0;
  for (const row of rows) {
    total += readWindowRowGames(row);
  }
  return total;
}

function countTrailingLosingStreak(rows) {
  let streak = 0;
  for (let index = rows.length - 1; index >= 0; index -= 1) {
    if (readWindowRowDifference(rows[index]) >= 0) {
      break;
    }
    streak += 1;
  }
  return streak;
}

export function buildMjArenaIjiriCMetrics(
  historyWindowRows,
  windowRows,
  todayDifference,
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
  const window7Days = Math.min(historyDays, 7);
  const recent14Rows = scopedHistoryRows.slice(-14);
  const recent10Rows = scopedHistoryRows.slice(-10);
  const recent7Rows = scopedHistoryRows.slice(-7);

  const d14 = sumDifference(recent14Rows);
  const g14 = sumGames(recent14Rows);
  const d10 = sumDifference(recent10Rows);
  const g10 = sumGames(recent10Rows);
  const d7 = sumDifference(recent7Rows);

  let lossDays7 = 0;
  for (const windowRow of recent7Rows) {
    if (readWindowRowDifference(windowRow) < 0) {
      lossDays7 += 1;
    }
  }
  const lossRate7 = window7Days > 0 ? lossDays7 / window7Days : 0;
  const losingStreak = countTrailingLosingStreak(scopedHistoryRows);

  const safeWindowRows = Array.isArray(windowRows) ? windowRows : recent7Rows;
  let lossAbs7 = 0;
  let winAbs7 = 0;
  let maxWin7 = 0;
  for (const windowRow of safeWindowRows) {
    const diff = readWindowRowDifference(windowRow);
    if (diff < 0) {
      lossAbs7 += Math.abs(diff);
    } else if (diff > 0) {
      winAbs7 += diff;
      if (diff > maxWin7) {
        maxWin7 = diff;
      }
    }
  }
  const compensationRate7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : winAbs7 > 0 ? 999 : 0;

  return {
    historyDays,
    d14,
    g14,
    d10,
    g10,
    d7,
    lossDays7,
    lossRate7,
    losingStreak,
    lossAbs7,
    winAbs7,
    compensationRate7,
    maxWin7,
    todayDifference: readFiniteNumber(todayDifference) ?? 0,
  };
}

export function calculateMjArenaIjiriCHuntScore(metrics) {
  const m = metrics?.mjArenaIjiriC;
  if (!m) {
    return null;
  }

  const as14 = (m.d14 / (m.g14 + 3000)) * 1000;
  const as10 = (m.d10 / (m.g10 + 3000)) * 1000;
  const ls = m.losingStreak;
  const lr7 = m.lossRate7;
  const c7 = m.compensationRate7;
  const mw7 = m.maxWin7;
  const d1 = m.todayDifference;

  const rawScore =
    25 +
    clamp(-as14 / 180, -0.8, 1.2) * 15 +
    clamp(-as10 / 200, -0.8, 1.2) * 12.5 +
    clamp(-m.d14 / 5000, -0.6, 1.2) * 10 +
    clamp(-m.d7 / 3500, -0.6, 1.2) * 10 +
    (ls >= 5 ? 10 : ls === 4 ? 8 : ls === 3 ? 6 : ls === 2 ? 3 : 0) +
    (lr7 >= 0.85 ? 5 : lr7 >= 0.70 ? 3 : lr7 <= 0.30 ? -3 : 0) +
    (c7 <= 0.30 ? 5 : c7 <= 0.50 ? 2.5 : c7 >= 1.20 ? -3 : 0) +
    (mw7 <= 300 ? 5 : mw7 <= 800 ? 2.5 : mw7 >= 2000 ? -3 : 0) +
    (d1 >= 1500 ? -14 : d1 >= 1000 ? -10 : d1 >= 500 ? -5 : d1 <= -1000 ? 4 : 0);

  return Math.round(clamp(rawScore, 0, 100));
}
