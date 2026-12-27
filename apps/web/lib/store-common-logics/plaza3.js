import { getSettingEstimateDefinition } from "../setting-estimates.js";
import { readEffectiveBbCount, readEffectiveRbCount } from "../bonus-counts.js";

export const PLAZA3_LOGIC_KEY = "plaza3";
export const PLAZA3_LOGIC_NAME = "プラザ3式";
export const PLAZA3_WINDOW_DAYS = 7;
export const PLAZA3_HISTORY_WINDOW_DAYS = 90;

const PLAZA3_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const PLAZA3_NORMAL_ATYPE_PATTERN =
  /ハナハナ|ハナビ|クレアの秘宝伝|ディスクアップ|サンダーv|バーサスリヴァイズ|クランキークレスト|ニューパルサー|アレックス|ケロット|ハイパーラッシュ|不二子bt|エヴァ.*約束|ヱヴァ.*約束|shakebonustrigger|ボーナストリガー|a-slot\+.*bt/iu;
const PLAZA3_HIGH_CONTENT_LOOKBACK_LIMIT = 20;
const PLAZA3_SETTING_FIVE_PLUS_CACHE = new WeakMap();

function normalizeText(value) {
  if (value === null || value === undefined || value === "") {
    return "";
  }
  return String(value).normalize("NFKC").replace(/\s+/gu, "").trim();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale(value, low, high, points) {
  if (!Number.isFinite(value) || high <= low) {
    return 0;
  }
  return clamp((value - low) / (high - low), 0, 1) * points;
}

function rateDenominator(games, count) {
  return games > 0 && count > 0 ? games / count : 9999;
}

function readFiniteNumber(value, fallback = 0) {
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : fallback;
}

export function isPlaza3JugglerMachine(machineName) {
  const normalizedName = normalizeText(machineName);
  return Boolean(normalizedName) && PLAZA3_JUGGLER_PATTERN.test(normalizedName);
}

export function isPlaza3NormalATypeMachine(machineName) {
  const normalizedName = normalizeText(machineName);
  return Boolean(normalizedName) && PLAZA3_NORMAL_ATYPE_PATTERN.test(normalizedName);
}

export function isPlaza3FixedScaleMachine(machineName) {
  return isPlaza3JugglerMachine(machineName) || isPlaza3NormalATypeMachine(machineName);
}

function calculateLogBinomial(successCount, totalCount, probability) {
  if (
    totalCount <= 0 ||
    successCount < 0 ||
    successCount > totalCount ||
    probability <= 0 ||
    probability >= 1
  ) {
    return Number.NEGATIVE_INFINITY;
  }
  return (
    successCount * Math.log(probability) +
    (totalCount - successCount) * Math.log(1 - probability)
  );
}

export function calculatePlaza3SettingFivePlusProbability(
  machineName,
  rawRow,
  games,
  bbCount,
  rbCount,
) {
  const definition = getSettingEstimateDefinition(machineName);
  if (!definition || !Array.isArray(definition.settingRates) || definition.settingRates.length === 0) {
    return null;
  }

  const g = Math.round(readFiniteNumber(games));
  const bb = Math.round(readFiniteNumber(bbCount));
  const rb = Math.round(readFiniteNumber(rbCount));
  if (g <= 0 || bb < 0 || rb < 0 || bb > g || rb > g) {
    return null;
  }

  const defKey = String(definition.key ?? "");
  if (rawRow && typeof rawRow === "object") {
    const cached = PLAZA3_SETTING_FIVE_PLUS_CACHE.get(rawRow);
    if (
      cached &&
      cached.defKey === defKey &&
      cached.g === g &&
      cached.bb === bb &&
      cached.rb === rb
    ) {
      return cached.value;
    }
  }

  const logRows = [];
  for (const rate of definition.settingRates) {
    if (!Number.isFinite(rate?.bb) || !Number.isFinite(rate?.rb)) {
      continue;
    }
    logRows.push({
      setting: rate.setting,
      logValue:
        calculateLogBinomial(bb, g, rate.bb) +
        calculateLogBinomial(rb, g, rate.rb),
    });
  }
  if (logRows.length === 0) {
    return null;
  }

  const maxLog = Math.max(...logRows.map((entry) => entry.logValue));
  if (!Number.isFinite(maxLog)) {
    return null;
  }

  let totalWeight = 0;
  let settingFivePlusWeight = 0;
  for (const entry of logRows) {
    const weight = Math.exp(entry.logValue - maxLog);
    totalWeight += weight;
    if (Number(entry.setting) >= 5) {
      settingFivePlusWeight += weight;
    }
  }
  const value = totalWeight > 0 ? settingFivePlusWeight / totalWeight : null;

  if (rawRow && typeof rawRow === "object") {
    PLAZA3_SETTING_FIVE_PLUS_CACHE.set(rawRow, {
      defKey,
      g,
      bb,
      rb,
      value,
    });
  }
  return value;
}

function readWindowRowNumbers(entry, readWindowField) {
  if (typeof readWindowField === "function") {
    const games = readFiniteNumber(readWindowField(entry, "games"));
    const bb = readFiniteNumber(readWindowField(entry, "bbCount"));
    const rb = readFiniteNumber(readWindowField(entry, "rbCount"));
    const diff = readFiniteNumber(entry?.differenceValue);
    return { games, bb, rb, bonus: bb + rb, diff };
  }
  const rawRow = entry?.row;
  const games = readFiniteNumber(rawRow?.games_count);
  const bb = readFiniteNumber(readEffectiveBbCount(rawRow));
  const rb = readFiniteNumber(readEffectiveRbCount(rawRow));
  const diff = readFiniteNumber(entry?.differenceValue);
  return { games, bb, rb, bonus: bb + rb, diff };
}

export function buildPlaza3MachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers = {},
) {
  const {
    hasMeaningfulResult,
    normalizeHuntScoreMachineName,
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
    windowDays = PLAZA3_HISTORY_WINDOW_DAYS,
  } = helpers;
  const normalizedWindowDays = Math.max(1, Number(windowDays) || PLAZA3_HISTORY_WINDOW_DAYS);
  const dailyMachineTotals = businessDates.map((date) => {
    const machineTotals = new Map();
    for (const row of rowsByDate.get(date) ?? []) {
      if (typeof hasMeaningfulResult === "function" && !hasMeaningfulResult(row)) {
        continue;
      }
      const machineName =
        typeof normalizeHuntScoreMachineName === "function"
          ? normalizeHuntScoreMachineName(row?.machine_name, config)
          : String(row?.machine_name ?? "").trim();
      if (!machineName || isPlaza3FixedScaleMachine(machineName)) {
        continue;
      }
      let bucket = machineTotals.get(machineName);
      if (!bucket) {
        bucket = { g: 0, hits: 0, n: 0 };
        machineTotals.set(machineName, bucket);
      }
      const g = readFiniteNumber(row?.games_count);
      const bb =
        typeof readRawRowEffectiveBbCount === "function"
          ? readFiniteNumber(readRawRowEffectiveBbCount(row))
          : readFiniteNumber(readEffectiveBbCount(row));
      const rb =
        typeof readRawRowEffectiveRbCount === "function"
          ? readFiniteNumber(readRawRowEffectiveRbCount(row))
          : readFiniteNumber(readEffectiveRbCount(row));
      bucket.g += g;
      bucket.hits += bb + rb;
      bucket.n += 1;
    }
    return machineTotals;
  });

  const rollingTotals = new Map();
  const baselinesByDate = new Map();

  for (let dateIndex = 0; dateIndex < businessDates.length; dateIndex += 1) {
    for (const [machineName, daily] of dailyMachineTotals[dateIndex].entries()) {
      let acc = rollingTotals.get(machineName);
      if (!acc) {
        acc = { g: 0, hits: 0, n: 0 };
        rollingTotals.set(machineName, acc);
      }
      acc.g += daily.g;
      acc.hits += daily.hits;
      acc.n += daily.n;
    }

    const expireIndex = dateIndex - normalizedWindowDays;
    if (expireIndex >= 0) {
      for (const [machineName, expired] of dailyMachineTotals[expireIndex].entries()) {
        const acc = rollingTotals.get(machineName);
        if (!acc) {
          continue;
        }
        acc.g -= expired.g;
        acc.hits -= expired.hits;
        acc.n -= expired.n;
        if (acc.n <= 0) {
          rollingTotals.delete(machineName);
        }
      }
    }

    const dateSnapshot = new Map();
    for (const [machineName, acc] of rollingTotals.entries()) {
      if (acc.n <= 0) {
        continue;
      }
      const avgHitDen =
        acc.g > 0 && acc.hits > 0 && acc.g / acc.hits < 2500
          ? acc.g / acc.hits
          : null;
      dateSnapshot.set(machineName, { avgHitDen });
    }
    baselinesByDate.set(businessDates[dateIndex], dateSnapshot);
  }

  return baselinesByDate;
}

export function buildPlaza3Metrics(
  historyWindowRows,
  row,
  currentMachineName,
  helpers = {},
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const { readWindowField, minWindowDate = "" } = helpers;
  const scopedRows = minWindowDate
    ? historyWindowRows.filter((entry) => {
        const dateText = String(entry?.row?.target_date ?? "").trim();
        return !dateText || dateText >= minWindowDate;
      })
    : historyWindowRows;
  const slotHistoryRows =
    scopedRows.length > PLAZA3_HISTORY_WINDOW_DAYS
      ? scopedRows.slice(-PLAZA3_HISTORY_WINDOW_DAYS)
      : scopedRows;
  if (slotHistoryRows.length === 0) {
    return null;
  }

  const historyRowCount = slotHistoryRows.length;
  const curEntry = slotHistoryRows.at(-1);
  const cur = readWindowRowNumbers(curEntry, readWindowField);

  let recentTwoNetTotal = 0;
  for (let i = Math.max(0, historyRowCount - 2); i < historyRowCount; i += 1) {
    recentTwoNetTotal += readFiniteNumber(slotHistoryRows[i]?.differenceValue);
  }
  let recentSevenNetTotal = 0;
  for (let i = Math.max(0, historyRowCount - 7); i < historyRowCount; i += 1) {
    recentSevenNetTotal += readFiniteNumber(slotHistoryRows[i]?.differenceValue);
  }

  const isFixedScale = isPlaza3FixedScaleMachine(currentMachineName);

  if (isFixedScale) {
    const curP56 = calculatePlaza3SettingFivePlusProbability(
      currentMachineName,
      curEntry?.row ?? row,
      cur.games,
      cur.bb,
      cur.rb,
    );
    let daysSinceHigh = null;
    for (let offset = 1; offset <= historyRowCount; offset += 1) {
      const entry = slotHistoryRows[historyRowCount - offset];
      const values = offset === 1 ? cur : readWindowRowNumbers(entry, readWindowField);
      const p56 =
        offset === 1
          ? curP56
          : calculatePlaza3SettingFivePlusProbability(
              currentMachineName,
              entry?.row,
              values.games,
              values.bb,
              values.rb,
            );
      const isHigh = Number.isFinite(p56)
        ? values.games >= 3000 && p56 >= 0.5
        : values.games >= 3000 &&
          rateDenominator(values.games, values.bonus) <= 145 &&
          rateDenominator(values.games, values.rb) <= 330;
      if (isHigh) {
        daysSinceHigh = offset;
        break;
      }
    }

    return {
      isFixedScale: true,
      historyRowCount,
      curGames: cur.games,
      curBb: cur.bb,
      curRb: cur.rb,
      curBonus: cur.bonus,
      curDiff: cur.diff,
      curP56,
      recentTwoNetTotal,
      recentSevenNetTotal,
      daysSinceHigh,
    };
  }

  const lookbackStart = Math.max(0, historyRowCount - PLAZA3_HIGH_CONTENT_LOOKBACK_LIMIT);
  const recentHistory = [];
  for (let i = lookbackStart; i < historyRowCount; i += 1) {
    const values =
      i === historyRowCount - 1
        ? cur
        : readWindowRowNumbers(slotHistoryRows[i], readWindowField);
    recentHistory.push({
      games: values.games,
      bonus: values.bonus,
      diff: values.diff,
    });
  }

  return {
    isFixedScale: false,
    historyRowCount,
    curGames: cur.games,
    curBb: cur.bb,
    curRb: cur.rb,
    curBonus: cur.bonus,
    curDiff: cur.diff,
    curP56: null,
    recentTwoNetTotal,
    recentSevenNetTotal,
    recentHistory,
  };
}

export function calculatePlaza3HuntScore(metrics, context = {}) {
  const m = metrics?.plaza3;
  if (!m) {
    return 0;
  }

  const g1Trust = clamp(m.curGames / 3000, 0, 1);
  let raw = 16;

  if (m.isFixedScale) {
    const combDen = rateDenominator(m.curGames, m.curBonus);
    const bbDen = rateDenominator(m.curGames, m.curBb);
    const rbDen = rateDenominator(m.curGames, m.curRb);

    raw += scale(-m.curDiff, 0, 1500, 14);
    raw += scale(-m.curDiff, 1500, 3200, 34);
    raw += (scale(combDen, 165, 265, 16) + scale(bbDen, 300, 500, 8)) * g1Trust;

    const isUnpaidHigh = Number.isFinite(m.curP56)
      ? m.curP56 >= 0.5 && m.curGames >= 3000
      : m.curGames >= 3000 && combDen <= 145 && rbDen <= 330;
    if (isUnpaidHigh) {
      if (m.curDiff < 0) {
        raw += 16;
      } else if (m.curDiff < 500) {
        raw += 5;
      }
    }

    raw += scale(-m.recentTwoNetTotal, 2000, 4500, 4);
    raw += scale(-m.recentSevenNetTotal, 2000, 6000, 4);

    const effectiveDaysSinceHigh = Number.isFinite(m.daysSinceHigh)
      ? m.daysSinceHigh
      : m.historyRowCount >= 21
        ? m.historyRowCount
        : null;
    if (effectiveDaysSinceHigh === 2) {
      raw -= 8;
    }
    if (Number.isFinite(effectiveDaysSinceHigh) && effectiveDaysSinceHigh >= 21) {
      raw -= 3;
    }
    raw -= scale(m.curDiff, 1500, 3500, 8);
    if (m.recentSevenNetTotal >= 4500) {
      raw -= 3;
    }
    if (m.curGames < 1000) {
      raw -= 6;
    }
  } else {
    const mult = 2;
    const baseline = context?.plaza3MachineBaselines?.get(metrics?.machineName) ?? null;
    const avgHitDen =
      Number.isFinite(baseline?.avgHitDen) && baseline.avgHitDen > 0
        ? baseline.avgHitDen
        : null;

    raw += scale(-m.curDiff, 0, 1500 * mult, 14);
    raw += scale(-m.curDiff, 1500 * mult, 3200 * mult, 34);

    if (avgHitDen !== null) {
      const hitRatio = rateDenominator(m.curGames, m.curBonus) / avgHitDen;
      raw += scale(hitRatio, 1.08, 1.75, 24) * g1Trust;
      if (m.curGames >= 3000 && m.curBonus > 0 && hitRatio <= 0.85) {
        if (m.curDiff < 0) {
          raw += 16;
        } else if (m.curDiff < 500 * mult) {
          raw += 5;
        }
      }
    }

    raw += scale(-m.recentTwoNetTotal, 2000 * mult, 4500 * mult, 4);
    raw += scale(-m.recentSevenNetTotal, 2000 * mult, 6000 * mult, 4);

    let daysSinceHigh = null;
    const recentHistory = Array.isArray(m.recentHistory) ? m.recentHistory : [];
    for (let offset = 1; offset <= recentHistory.length; offset += 1) {
      const entry = recentHistory[recentHistory.length - offset];
      const goodHit =
        avgHitDen !== null &&
        entry.bonus > 0 &&
        rateDenominator(entry.games, entry.bonus) <= avgHitDen * 0.85;
      const isHigh =
        (entry.games >= 3000 && entry.diff >= 3000) ||
        (entry.games >= 3000 && goodHit && entry.diff >= 0);
      if (isHigh) {
        daysSinceHigh = offset;
        break;
      }
    }
    const effectiveDaysSinceHigh = Number.isFinite(daysSinceHigh)
      ? daysSinceHigh
      : m.historyRowCount >= 21
        ? m.historyRowCount
        : null;
    if (effectiveDaysSinceHigh === 2) {
      raw -= 8;
    }
    if (Number.isFinite(effectiveDaysSinceHigh) && effectiveDaysSinceHigh >= 21) {
      raw -= 3;
    }
    raw -= scale(m.curDiff, 1500 * mult, 3500 * mult, 8);
    if (m.recentSevenNetTotal >= 4500 * mult) {
      raw -= 3;
    }
    if (m.curGames < 1000) {
      raw -= 6;
    }
  }

  return Math.round(clamp(raw, 0, 100));
}
