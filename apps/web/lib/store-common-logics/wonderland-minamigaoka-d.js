import { getSettingEstimateDefinition } from "../setting-estimates.js";

export const WONDERLAND_MINAMIGAOKA_D_LOGIC_KEY = "wonderland-minamigaoka-d";
export const WONDERLAND_MINAMIGAOKA_D_LOGIC_NAME = "ワンダーランド南ヶ丘式D";
export const WONDERLAND_MINAMIGAOKA_D_WINDOW_DAYS = 7;
export const WONDERLAND_MINAMIGAOKA_D_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;

const DEFAULT_AVG_GAMES = 2800.0;
const DEFAULT_AT_MEAN_ABS_ANG = 350.0;
const DEFAULT_ATYPE_MEAN_ABS_ANG = 300.0;
const DEFAULT_JUGGLER_S1_COMB_DEN = 168.5;
const DEFAULT_JUGGLER_S4_COMB_DEN = 142.0;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function clamp01(value) {
  return clamp(value, 0, 1);
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function normalizeMachineText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000]+/gu, "")
    .trim()
    .toLowerCase();
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function parseSlotInt(slotNumber) {
  const text = String(slotNumber ?? "").trim();
  if (!/^\d+$/u.test(text)) {
    return null;
  }
  const parsed = Number.parseInt(text, 10);
  return Number.isFinite(parsed) ? parsed : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function rateDen(games, count) {
  return games > 0 && count > 0 ? games / count : 9999;
}

function extractValidSettingRates(settingDefinition) {
  const rawRates = Array.isArray(settingDefinition?.settingRates)
    ? settingDefinition.settingRates
    : [];
  const rates = [];
  for (const entry of rawRates) {
    const setting = Number(entry?.setting);
    const bb = Number(entry?.bb);
    const rb = Number(entry?.rb);
    if (
      Number.isFinite(setting) &&
      Number.isFinite(bb) &&
      bb > 0 &&
      bb < 1 &&
      Number.isFinite(rb) &&
      rb > 0 &&
      rb < 1
    ) {
      rates.push({
        setting,
        bb,
        rb,
        bbDen: 1 / bb,
        rbDen: 1 / rb,
        combDen: 1 / (bb + rb),
      });
    }
  }
  rates.sort((left, right) => left.setting - right.setting);
  return rates;
}

function calcSettingFiveSixProbability(games, bbCount, rbCount, rates) {
  if (!Array.isArray(rates) || rates.length === 0) {
    return null;
  }
  const g = Math.round(Number(games) || 0);
  const bb = Math.round(Number(bbCount) || 0);
  const rb = Math.round(Number(rbCount) || 0);
  if (g <= 0 || bb < 0 || rb < 0 || bb > g || rb > g) {
    return null;
  }

  let maxLogValue = Number.NEGATIVE_INFINITY;
  const logValues = new Array(rates.length);
  for (let index = 0; index < rates.length; index += 1) {
    const rate = rates[index];
    const lv =
      bb * Math.log(rate.bb) +
      (g - bb) * Math.log(1 - rate.bb) +
      rb * Math.log(rate.rb) +
      (g - rb) * Math.log(1 - rate.rb);
    logValues[index] = lv;
    if (lv > maxLogValue) {
      maxLogValue = lv;
    }
  }
  if (!Number.isFinite(maxLogValue)) {
    return null;
  }

  let totalWeight = 0;
  let highWeight = 0;
  for (let index = 0; index < rates.length; index += 1) {
    const weight = Math.exp(logValues[index] - maxLogValue);
    totalWeight += weight;
    if (rates[index].setting >= 5) {
      highWeight += weight;
    }
  }
  if (!Number.isFinite(totalWeight) || totalWeight <= 0) {
    return null;
  }
  return highWeight / totalWeight;
}

export function isWonderlandMinamigaokaDJugglerMachine(machineName) {
  const normalizedName = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000]+/gu, "")
    .trim();
  return Boolean(normalizedName) && JUGGLER_MACHINE_PATTERN.test(normalizedName);
}

export function getWonderlandMinamigaokaDMachineMode(machineName, settingDefinition = null) {
  if (isWonderlandMinamigaokaDJugglerMachine(machineName)) {
    return "juggler";
  }
  const resolvedDef = settingDefinition ?? getSettingEstimateDefinition(machineName);
  const rates = extractValidSettingRates(resolvedDef);
  return rates.length > 0 ? "atype" : "at";
}

function matchesSlotRule(machineName, slotNumber, rule) {
  const ruleMachineName = String(rule?.machineName ?? "").trim();
  if (ruleMachineName && normalizeMachineText(ruleMachineName) !== normalizeMachineText(machineName)) {
    return false;
  }
  const slotText = String(slotNumber ?? "").trim();
  const slotNumbers = Array.isArray(rule?.slotNumbers)
    ? rule.slotNumbers.map((value) => String(value).trim())
    : [];
  if (slotNumbers.length > 0) {
    return slotNumbers.includes(slotText);
  }
  const slotNum = Number(slotText);
  const minSlot = Number(rule?.slotNumberMin);
  const maxSlot = Number(rule?.slotNumberMax);
  if (Number.isFinite(minSlot) && Number.isFinite(maxSlot)) {
    return Number.isFinite(slotNum) && slotNum >= minSlot && slotNum <= maxSlot;
  }
  return false;
}

function resolveSlotStartDate(machineName, slotNumber, config) {
  const rules = Array.isArray(config?.slotHistoryStartDates) ? config.slotHistoryStartDates : [];
  let latest = null;
  for (const rule of rules) {
    if (!matchesSlotRule(machineName, slotNumber, rule)) {
      continue;
    }
    const startDate = String(rule?.startDate ?? "").trim();
    if (/^\d{4}-\d{2}-\d{2}$/u.test(startDate) && (!latest || startDate > latest)) {
      latest = startDate;
    }
  }
  return latest;
}

function resolveActiveSlotResetDate(machineName, slotNumber, baseDate, config) {
  const rules = Array.isArray(config?.slotHistoryResetDates) ? config.slotHistoryResetDates : [];
  let latest = null;
  for (const rule of rules) {
    if (!matchesSlotRule(machineName, slotNumber, rule)) {
      continue;
    }
    const resetDate = String(rule?.resetDate ?? "").trim();
    if (/^\d{4}-\d{2}-\d{2}$/u.test(resetDate) && resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

function resolveActiveGlobalResetDate(baseDate, config) {
  const dates = Array.isArray(config?.resetHistoryDates) ? config.resetHistoryDates : [];
  let latest = null;
  for (const value of dates) {
    const resetDate = String(value ?? "").trim();
    if (/^\d{4}-\d{2}-\d{2}$/u.test(resetDate) && resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

function resolveEffectiveGapResetDays(machineName, config) {
  const gapDays = Number(config?.resetHistoryGapDays);
  if (!Number.isFinite(gapDays) || gapDays <= 0) {
    return null;
  }
  const excluded = Array.isArray(config?.resetHistoryGapExcludedMachines)
    ? config.resetHistoryGapExcludedMachines
    : [];
  const normName = normalizeMachineText(machineName);
  if (excluded.some((name) => normalizeMachineText(name) === normName)) {
    return null;
  }
  return gapDays;
}

function sliceEffectiveSlotHistory(rawHist, baseDate, cutoffMs, activeResetDate, gapResetDays) {
  if (!Array.isArray(rawHist) || rawHist.length === 0) {
    return [];
  }
  if (rawHist[rawHist.length - 1].date !== baseDate) {
    return [];
  }

  let startIdx = rawHist.length - 1;
  while (startIdx > 0) {
    const prev = rawHist[startIdx - 1];
    const curr = rawHist[startIdx];
    if (prev.ms < cutoffMs) {
      break;
    }
    if (activeResetDate && prev.date < activeResetDate) {
      break;
    }
    if (gapResetDays !== null) {
      const gapDays = (curr.ms - prev.ms) / MS_PER_DAY;
      if (gapDays > gapResetDays) {
        break;
      }
    }
    startIdx -= 1;
  }

  return rawHist.slice(startIdx);
}

function summarizeSlice(entries, count) {
  const start = Math.max(0, entries.length - count);
  const n = entries.length - start;
  let g = 0;
  let bb = 0;
  let rb = 0;
  let diff = 0;
  let ld = 0;
  let labs = 0;
  let wsum = 0;
  let mwin = n > 0 ? entries[start].diff : 0;

  for (let index = start; index < entries.length; index += 1) {
    const entry = entries[index];
    g += entry.g;
    bb += entry.bb;
    rb += entry.rb;
    diff += entry.diff;
    if (entry.diff < 0) {
      ld += 1;
      labs += -entry.diff;
    } else if (entry.diff > 0) {
      wsum += entry.diff;
    }
    if (entry.diff > mwin) {
      mwin = entry.diff;
    }
  }

  return {
    n,
    g,
    bb,
    rb,
    diff,
    avgG: n > 0 ? g / n : 0,
    ld,
    labs,
    wsum,
    mwin,
    comp: labs > 0 ? wsum / labs : 9.9,
    angle: g > 0 ? (diff / g) * 1000 : 0,
    rbDen: rateDen(g, rb),
    combDen: rateDen(g, bb + rb),
  };
}

function isJugglerHighContent(entry, rates) {
  const { g, bb, rb } = entry;
  const rbDen = rateDen(g, rb);
  const combDen = rateDen(g, bb + rb);
  if (rates.length > 0) {
    const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
    if (Number.isFinite(p56)) {
      return (g >= 3000 && p56 >= 0.5) || (g >= 4000 && rbDen <= 300 && combDen <= 145);
    }
  }
  return (g >= 3000 && rbDen <= 310 && combDen <= 140) || (g >= 4000 && rbDen <= 300 && combDen <= 145);
}

function isAtypeHighContent(entry, rates, s4Rate, avgG) {
  const { g, bb, rb, diff } = entry;
  if (rates.length > 0) {
    const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
    if (Number.isFinite(p56)) {
      const rbDen = rateDen(g, rb);
      const combDen = rateDen(g, bb + rb);
      const rbCut = s4Rate ? s4Rate.rbDen * 0.96 : 300;
      const cCut = s4Rate ? s4Rate.combDen * 1.02 : 145;
      const minG = Math.max(2000, Math.min(3500, avgG));
      return (g >= minG && p56 >= 0.5) || (g >= minG + 1000 && rbDen <= rbCut && combDen <= cCut);
    }
  }
  const minG = Math.max(2000, avgG * 0.9);
  const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 100;
  return g >= minG && (diff >= 1500 || payout >= 106.0);
}

function isAtHighContent(entry) {
  const { g, diff } = entry;
  if (g < 2500) {
    return false;
  }
  const payout = ((g * 3 + diff) / (g * 3)) * 100;
  return diff >= 1500 || payout >= 106.0;
}

function calcLossStreak(entries) {
  let ls = 0;
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    if (entries[index].diff < 0) {
      ls += 1;
    } else {
      break;
    }
  }
  return ls;
}

function calcSink7Days(entries, sinkCut = -1000.0) {
  const hLen = entries.length;
  let sink7 = 0;
  const maxBack = Math.min(30, hLen);
  for (let back = 0; back < maxBack; back += 1) {
    const end = hLen - back;
    const start = Math.max(0, end - 7);
    if (end - start < 5) {
      break;
    }
    let sumDiff = 0;
    for (let index = start; index < end; index += 1) {
      sumDiff += entries[index].diff;
    }
    if (sumDiff <= sinkCut) {
      sink7 += 1;
    } else {
      break;
    }
  }
  return sink7;
}

function scoreJugglerCandidate(entries, avgG, rates, adj1Hc) {
  const hLen = entries.length;
  const s1Comb = rates.length > 0 ? rates[0].combDen : DEFAULT_JUGGLER_S1_COMB_DEN;
  const s4Comb =
    rates.length >= 4
      ? rates[rates.length - 3].combDen
      : rates.length > 0
        ? rates[Math.floor((rates.length - 1) / 2)].combDen
        : DEFAULT_JUGGLER_S4_COMB_DEN;

  const w1 = summarizeSlice(entries, 1);
  const w7 = summarizeSlice(entries, 7);
  const w10 = summarizeSlice(entries, 10);
  const w14 = summarizeSlice(entries, 14);
  const w30 = summarizeSlice(entries, 30);

  const ls = calcLossStreak(entries);
  const sink7 = calcSink7Days(entries, -1000.0);

  let dsHc = 999;
  for (let k = 1; k <= hLen; k += 1) {
    if (isJugglerHighContent(entries[hLen - k], rates)) {
      dsHc = k;
      break;
    }
  }
  const hc1 = dsHc === 1;
  const g30Ratio = avgG > 0 && w30.n > 0 ? w30.avgG / avgG : 1.0;

  let score = 36.0;
  score += 14.0 * clamp01((w7.ld / Math.max(1, w7.n) - 2 / 7) / (5 / 7));
  if (w7.n >= 3) {
    score += 12.0 * clamp01((1.0 - w7.comp) / 0.8);
  }
  score += 8.0 * clamp01((1800.0 - w7.mwin) / 1600.0);
  if (w7.g >= avgG * 2.5) {
    score += 12.0 * clamp01(-w7.angle / 260.0);
  }
  score += 10.0 * clamp01(sink7 / 6.0);
  if (w10.g >= avgG * 3.5) {
    score += 10.0 * clamp01((w10.combDen / s1Comb - 0.94) / 0.14);
  }
  if (ls >= 3 && ls <= 6) {
    score += 6.0;
  } else if (ls >= 7) {
    score += 3.6;
  } else if (ls === 2) {
    score += 2.4;
  }
  if (hLen >= 21 && dsHc >= 21) {
    score += 6.0;
  } else if (hc1 && w1.diff < 1200) {
    score += 4.8;
  } else if (hLen >= 10 && dsHc >= 10) {
    score += 2.4;
  }
  if (adj1Hc && !hc1) {
    score += 2.0;
  }
  if (hLen >= 7 && g30Ratio > 1.06) {
    score -= 10.0 * clamp01((g30Ratio - 1.06) / 0.16);
  }
  if (w7.diff >= 500) {
    score -= 16.0 * clamp01(w7.diff / 3000.0);
  }
  if (w7.g >= avgG * 2.5 && w7.combDen <= s4Comb * 1.04) {
    score -= 12.0 * clamp01((s4Comb * 1.04 - w7.combDen) / (s4Comb * 0.12));
  }
  if (hLen >= 10 && w14.diff >= 1500) {
    score -= 8.0 * clamp01(w14.diff / 4000.0);
  }

  if (hLen < 5) {
    return clamp(score, 0.0, 55.0);
  }
  return Math.max(0.0, score);
}

function scoreAtCandidate(entries, avgG, volScale) {
  const hLen = entries.length;
  const w1 = summarizeSlice(entries, 1);
  const w7 = summarizeSlice(entries, 7);
  const w14 = summarizeSlice(entries, 14);

  const ls = calcLossStreak(entries);
  let dsHc = 999;
  for (let k = 1; k <= hLen; k += 1) {
    if (isAtHighContent(entries[hLen - k])) {
      dsHc = k;
      break;
    }
  }
  const hc1 = dsHc === 1;
  const g1Ratio = avgG > 0 ? w1.g / avgG : 1.0;
  const vs = volScale;

  let score = 32.0;
  score += 18.0 * clamp01((w7.ld / Math.max(1, w7.n) - 2 / 7) / (5 / 7));
  if (w7.n >= 3) {
    score += 14.0 * clamp01((1.0 - w7.comp) / 0.8);
  }
  score += 10.0 * clamp01((2000.0 * vs - w7.mwin) / (1800.0 * vs));
  score += 10.0 * clamp01(-w7.diff / (4500.0 * vs));
  score += 8.0 * clamp01((w7.labs - 1500.0 * vs) / (5500.0 * vs));
  if (hLen >= 7) {
    score += 8.0 * clamp01(-w14.diff / (6000.0 * vs));
  }
  if (ls >= 4 && ls <= 6) {
    score += 8.0;
  } else if (ls === 3) {
    score += 5.6;
  } else if (ls >= 7) {
    score += 4.0;
  } else if (ls === 2) {
    score += 2.8;
  }
  score += 10.0 * clamp01((0.95 - g1Ratio) / 0.65);
  if (hLen >= 14 && dsHc >= 14) {
    score += 6.0;
  } else if (hLen >= 8 && dsHc >= 8) {
    score += 3.0;
  }
  if (g1Ratio > 1.35) {
    score -= 10.0 * clamp01((g1Ratio - 1.2) / 0.8);
  }
  if (hc1) {
    score -= 8.0;
  }
  if (w7.diff >= 1000.0 * vs) {
    score -= 12.0 * clamp01(w7.diff / (3000.0 * vs));
  }
  if (hLen >= 10 && w14.diff >= 2000.0 * vs) {
    score -= 6.0 * clamp01(w14.diff / (5000.0 * vs));
  }

  if (hLen < 5) {
    return clamp(score, 0.0, 55.0);
  }
  return Math.max(0.0, score);
}

function scoreAtypeCandidate(entries, avgG, avgHitDen, rates) {
  const hLen = entries.length;
  const s1Rate = rates.length > 0 ? rates[0] : null;
  const s2Rate = rates.length >= 2 ? rates[1] : s1Rate;
  const s3Rate = rates.length >= 3 ? rates[Math.floor((rates.length - 1) / 2)] : s1Rate;
  const s4Rate = rates.length >= 4 ? rates[rates.length - 3] : s3Rate;

  const w1 = summarizeSlice(entries, 1);
  const w3 = summarizeSlice(entries, 3);
  const w5 = summarizeSlice(entries, 5);
  const w7 = summarizeSlice(entries, 7);
  const w10 = summarizeSlice(entries, 10);
  const w14 = summarizeSlice(entries, 14);
  const w21 = summarizeSlice(entries, 21);
  const w30 = summarizeSlice(entries, 30);

  const lossStreak = calcLossStreak(entries);
  const sink7 = calcSink7Days(entries, -1000.0);

  let dsHc = 999;
  for (let k = 1; k <= hLen; k += 1) {
    if (isAtypeHighContent(entries[hLen - k], rates, s4Rate, avgG)) {
      dsHc = k;
      break;
    }
  }
  const p56_1 = rates.length > 0 ? calcSettingFiveSixProbability(w1.g, w1.bb, w1.rb, rates) : null;

  const refG = avgG;
  const g7Min = Math.max(5000, refG * 7 * 0.48);
  const g10Min = Math.max(7000, refG * 10 * 0.48);
  const g7Low = Math.max(4000, refG * 7 * 0.38);

  let score = 42;
  if (w7.g >= g7Min) {
    if (w7.angle >= -250 && w7.angle <= -50) {
      score += 16;
    } else if (w7.angle >= -400 && w7.angle < -250) {
      score += 8;
    } else if (w7.angle > -50 && w7.angle <= 0) {
      score += 6;
    }
  }
  score += Math.min(12, sink7 * 2);

  const cRefBad = s1Rate?.combDen ?? (avgHitDen ? avgHitDen * 1.1 : 168.5);
  if (w10.g >= g10Min && w10.combDen >= cRefBad * 1.01) {
    score += 10;
  } else if (w10.g >= g10Min && w10.combDen >= cRefBad * 0.95) {
    score += 7;
  } else if (w10.g >= g10Min * 0.85 && w10.combDen >= cRefBad * 0.92) {
    score += 4;
  }

  if (lossStreak >= 5 && lossStreak <= 6) {
    score += 9;
  } else if (lossStreak >= 3 && lossStreak <= 4) {
    score += 6;
  } else if (lossStreak >= 1) {
    score += 2;
  }

  if (hLen >= 21 && dsHc >= 21) {
    score += 8;
  } else if (hLen >= 10 && dsHc >= 10) {
    score += 4;
  } else if (dsHc === 1) {
    score += 4;
  }
  if (
    w1.g >= Math.max(2500, refG * 1.1) &&
    Number.isFinite(p56_1) &&
    p56_1 >= 0.5 &&
    w1.diff < 1000
  ) {
    score += 4;
  }

  if (hLen >= 7) {
    if (w30.avgG >= refG * 1.15) {
      score -= 8;
    } else if (w30.avgG >= refG * 1.06) {
      score -= 4;
    }
  }

  if (w7.diff >= 3000) {
    score -= 18;
  } else if (w7.diff >= 1000) {
    score -= 12;
  }
  if (w5.diff >= 2000) {
    score -= 6;
  }

  const cRefGood = s4Rate?.combDen ?? (avgHitDen ? avgHitDen * 0.9 : 142.2);
  const cRefMid = s3Rate?.combDen ?? (avgHitDen ? avgHitDen * 0.96 : 148.6);
  if (w7.g >= g7Low && w7.combDen <= cRefGood * 0.985) {
    score -= 14;
  } else if (w7.g >= g7Low && w7.combDen <= cRefMid * 1.01) {
    score -= 8;
  }
  if (hLen >= 21 && w21.combDen <= cRefGood * 0.985) {
    score -= 8;
  } else if (w14.g >= g10Min && w14.combDen <= cRefGood * 0.985) {
    score -= 8;
  }

  if (w3.diff <= -3000) {
    score -= 10;
  } else if (w3.diff <= -2000) {
    score -= 5;
  }
  if (w1.diff <= -2000) {
    score -= 4;
  }

  const rbRefBad = s2Rate?.rbDen ?? 400;
  if (w1.g >= Math.max(2000, refG * 1.0) && w1.rbDen > rbRefBad) {
    score -= 5;
  }
  if (hLen >= 7 && w7.g < g7Low) {
    score -= 16;
  }

  const cap = hLen < 7 ? 55 : 100;
  return Math.round(clamp(score, 0, cap));
}

export function buildWonderlandMinamigaokaDScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = WONDERLAND_MINAMIGAOKA_D_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || WONDERLAND_MINAMIGAOKA_D_HISTORY_WINDOW_DAYS,
  );
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const date = businessDates[dateIndex];
    if (date) {
      targetDates.add(date);
      if (!maxTargetDate || date > maxTargetDate) {
        maxTargetDate = date;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const byMachineDate = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateMs = parseIsoDateUtcMs(date);
    if (dateMs === null) {
      continue;
    }
    const dateRows = rowsByDate.get(date);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }

    for (const row of dateRows) {
      if (typeof helpers?.hasMeaningfulResult === "function" && !helpers.hasMeaningfulResult(row)) {
        continue;
      }
      const machineName =
        typeof helpers?.normalizeMachineName === "function"
          ? helpers.normalizeMachineName(row?.machine_name)
          : String(row?.machine_name ?? "").trim();
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }

      const startDate = resolveSlotStartDate(machineName, slotNumber, config);
      if (startDate && date < startDate) {
        continue;
      }

      const g = readNum(row?.games_count) ?? 0;
      const diff =
        typeof helpers?.readDifferenceValue === "function"
          ? readNum(helpers.readDifferenceValue(row, machineName)) ?? 0
          : readNum(row?.difference_value) ?? 0;
      const bbRaw =
        typeof helpers?.readEffectiveBbCount === "function"
          ? helpers.readEffectiveBbCount(row)
          : readNum(row?.bb_count);
      const rbRaw =
        typeof helpers?.readEffectiveRbCount === "function"
          ? helpers.readEffectiveRbCount(row)
          : readNum(row?.rb_count);
      const bb = Number.isFinite(bbRaw) ? bbRaw : 0;
      const rb = Number.isFinite(rbRaw) ? rbRaw : 0;

      let dateMap = byMachineDate.get(machineName);
      if (!dateMap) {
        dateMap = new Map();
        byMachineDate.set(machineName, dateMap);
      }
      let slotMap = dateMap.get(date);
      if (!slotMap) {
        slotMap = new Map();
        dateMap.set(date, slotMap);
      }
      slotMap.set(slotNumber, {
        date,
        ms: dateMs,
        slotNumber,
        slotInt: parseSlotInt(slotNumber),
        g,
        bb,
        rb,
        diff,
      });
    }
  }

  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, dateMap] of byMachineDate.entries()) {
    const settingDefinition = getSettingEstimateDefinition(machineName);
    const rates = extractValidSettingRates(settingDefinition);
    const mode = getWonderlandMinamigaokaDMachineMode(machineName, settingDefinition);
    const gapResetDays = resolveEffectiveGapResetDays(machineName, config);

    const machineDates = [...dateMap.keys()].sort();
    const machineMs = machineDates.map(parseIsoDateUtcMs);

    const buckets = new Array(machineDates.length);
    for (let i = 0; i < machineDates.length; i += 1) {
      const slotMap = dateMap.get(machineDates[i]);
      let g = 0;
      let rows = 0;
      let hits = 0;
      let hitRows = 0;
      let absAngSum = 0;
      let absAngCount = 0;
      for (const rec of slotMap.values()) {
        if (rec.g > 0) {
          g += rec.g;
          rows += 1;
          if (rec.bb + rec.rb > 0) {
            hits += rec.bb + rec.rb;
            hitRows += 1;
          }
          if (rec.g >= 1500) {
            absAngSum += Math.abs((rec.diff / rec.g) * 1000.0);
            absAngCount += 1;
          }
        }
      }
      buckets[i] = {
        ms: machineMs[i],
        g,
        rows,
        hits,
        hitRows,
        absAngSum,
        absAngCount,
      };
    }

    const slotHist = new Map();
    let head = 0;
    for (let i = 0; i < machineDates.length; i += 1) {
      const curDate = machineDates[i];
      const curMs = machineMs[i];
      const cutoffMs = curMs - (normalizedWindowDays - 1) * MS_PER_DAY;
      while (head <= i && buckets[head].ms < cutoffMs) {
        head += 1;
      }

      const slotMap = dateMap.get(curDate);
      const curJugglerHcSlotInts = mode === "juggler" ? new Set() : null;
      for (const [slotNumber, rec] of slotMap.entries()) {
        if (rec.g > 0 || rec.diff !== 0) {
          let hist = slotHist.get(slotNumber);
          if (!hist) {
            hist = [];
            slotHist.set(slotNumber, hist);
          }
          hist.push(rec);
          while (hist.length > 0 && hist[0].ms < cutoffMs) {
            hist.shift();
          }
          if (curJugglerHcSlotInts && rec.slotInt !== null && isJugglerHighContent(rec, rates)) {
            curJugglerHcSlotInts.add(rec.slotInt);
          }
        }
      }

      if (!targetDates.has(curDate)) {
        continue;
      }

      let cumG = 0;
      let cumRows = 0;
      let cumHits = 0;
      let cumHitRows = 0;
      let absAngSum = 0;
      let absAngCount = 0;
      for (let j = head; j <= i; j += 1) {
        const bucket = buckets[j];
        cumG += bucket.g;
        cumRows += bucket.rows;
        cumHits += bucket.hits;
        cumHitRows += bucket.hitRows;
        absAngSum += bucket.absAngSum;
        absAngCount += bucket.absAngCount;
      }

      const avgG = cumRows > 0 ? cumG / cumRows : DEFAULT_AVG_GAMES;
      const hasHitSignal = cumRows > 0 && cumHitRows / cumRows >= 0.5 && cumHits > 0;
      const avgHitDen = hasHitSignal ? cumG / cumHits : null;
      const defaultMeanAbsAng =
        mode === "atype" ? DEFAULT_ATYPE_MEAN_ABS_ANG : DEFAULT_AT_MEAN_ABS_ANG;
      const meanAbsAng = absAngCount >= 20 ? absAngSum / absAngCount : defaultMeanAbsAng;
      const volScale = mode === "at" ? clamp(meanAbsAng / 350.0, 1.0, 2.5) : 1.0;

      const globalResetDate = resolveActiveGlobalResetDate(curDate, config);
      const targetDateMap = scoreByDate.get(curDate);

      for (const [slotNumber, rec] of slotMap.entries()) {
        if (!(rec.g > 0 || rec.diff !== 0)) {
          continue;
        }
        const rawHist = slotHist.get(slotNumber);
        const slotResetDate = resolveActiveSlotResetDate(machineName, slotNumber, curDate, config);
        const activeResetDate =
          globalResetDate && slotResetDate
            ? globalResetDate > slotResetDate
              ? globalResetDate
              : slotResetDate
            : globalResetDate || slotResetDate || null;

        const entries = sliceEffectiveSlotHistory(
          rawHist,
          curDate,
          cutoffMs,
          activeResetDate,
          gapResetDays,
        );
        if (entries.length === 0) {
          continue;
        }

        let score;
        if (mode === "juggler") {
          const adj1Hc =
            rec.slotInt !== null &&
            (curJugglerHcSlotInts.has(rec.slotInt - 1) || curJugglerHcSlotInts.has(rec.slotInt + 1));
          score = scoreJugglerCandidate(entries, avgG, rates, adj1Hc);
        } else if (mode === "atype") {
          score = scoreAtypeCandidate(entries, avgG, avgHitDen, rates);
        } else {
          score = scoreAtCandidate(entries, avgG, volScale);
        }

        targetDateMap.set(buildCandidateKey(machineName, slotNumber), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateWonderlandMinamigaokaDHuntScore(metrics, context = {}) {
  const scoreMap = context?.wonderlandMinamigaokaDScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
