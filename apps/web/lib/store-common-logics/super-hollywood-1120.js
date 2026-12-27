import { getSettingEstimateDefinition } from "../setting-estimates.js";

export const SUPER_HOLLYWOOD_1120_LOGIC_KEY = "super-hollywood-1120";
export const SUPER_HOLLYWOOD_1120_LOGIC_NAME = "スーパーハリウッド1120式";
export const SUPER_HOLLYWOOD_1120_WINDOW_DAYS = 7;
export const SUPER_HOLLYWOOD_1120_HISTORY_WINDOW_DAYS = 90;

const GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;
const BASE_SCORE = 42;
const NEO_AIM_PRIOR_RB_DEN = 345.0;
const NEO_AIM_FALLBACK_RATES = [
  { setting: 1, bb: 1 / 273.1, rb: 1 / 439.8 },
  { setting: 2, bb: 1 / 269.7, rb: 1 / 399.6 },
  { setting: 3, bb: 1 / 269.7, rb: 1 / 331.0 },
  { setting: 4, bb: 1 / 259.0, rb: 1 / 315.1 },
  { setting: 5, bb: 1 / 259.0, rb: 1 / 255.0 },
  { setting: 6, bb: 1 / 255.0, rb: 1 / 255.0 },
];

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const NEO_AIM_MACHINE_PATTERN = /ネオアイム/u;
const ATYPE_BT_MACHINE_PATTERN =
  /ニューパルサー|ディスクアップ|クランキー|ハナハナ|ハナビ|花火|アレックス|バーサス|サンダーV|クレアの秘宝伝|ヱヴァンゲリヲン.*約束|エヴァンゲリオン.*約束|異世界かるてっとBT|SHAKEBONUSTRIGGER|ボーナストリガー|ケロット|^LBパチスロ/iu;

function normalizeMachineKey(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "")
    .toUpperCase();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, days) {
  const ms = parseIsoDateUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + days * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(laterDateText, earlierDateText) {
  const laterMs = parseIsoDateUtcMs(laterDateText);
  const earlierMs = parseIsoDateUtcMs(earlierDateText);
  if (laterMs === null || earlierMs === null) {
    return null;
  }
  return Math.round((laterMs - earlierMs) / MS_PER_DAY);
}

function compareSlotNumbers(leftSlot, rightSlot) {
  const leftNum = Number(leftSlot);
  const rightNum = Number(rightSlot);
  if (Number.isFinite(leftNum) && Number.isFinite(rightNum) && leftNum !== rightNum) {
    return leftNum - rightNum;
  }
  return String(leftSlot).localeCompare(String(rightSlot), "ja", { numeric: true });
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

export function isSuperHollywood1120JugglerMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isSuperHollywood1120NeoAimMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return Boolean(normalized) && NEO_AIM_MACHINE_PATTERN.test(normalized);
}

export function isSuperHollywood1120ATypeOrBtMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    ATYPE_BT_MACHINE_PATTERN.test(normalized)
  );
}

function computeMeanS234RbDen(settingRates) {
  if (!Array.isArray(settingRates) || settingRates.length === 0) {
    return null;
  }
  const midRates = settingRates.filter(
    (row) => row && row.setting >= 2 && row.setting <= 4 && row.rb > 0,
  );
  const source = midRates.length > 0 ? midRates : settingRates.filter((row) => row && row.rb > 0);
  if (source.length === 0) {
    return null;
  }
  const sumDen = source.reduce((acc, row) => acc + 1 / row.rb, 0);
  return sumDen / source.length;
}

const NEO_AIM_REF_S234_RB_DEN = (() => {
  const definition = getSettingEstimateDefinition("ネオアイムジャグラーEX");
  const rates =
    Array.isArray(definition?.settingRates) && definition.settingRates.length > 0
      ? definition.settingRates
      : NEO_AIM_FALLBACK_RATES;
  return computeMeanS234RbDen(rates) ?? (399.6 + 331.0 + 315.1) / 3;
})();

function calculateP56FromRates(games, bbCount, rbCount, settingRates) {
  if (!Array.isArray(settingRates) || settingRates.length === 0 || !(games > 0)) {
    return null;
  }
  const g = Math.max(0, games);
  const bb = Math.max(0, bbCount);
  const rb = Math.max(0, rbCount);

  let maxLogValue = -Infinity;
  const logValues = new Array(settingRates.length);
  for (let index = 0; index < settingRates.length; index += 1) {
    const rate = settingRates[index];
    const pb = rate?.bb;
    const pr = rate?.rb;
    if (!(pb > 0 && pb < 1 && pr > 0 && pr < 1)) {
      return null;
    }
    const logValue =
      bb * Math.log(pb) +
      Math.max(0, g - bb) * Math.log(1 - pb) +
      rb * Math.log(pr) +
      Math.max(0, g - rb) * Math.log(1 - pr);
    logValues[index] = logValue;
    if (logValue > maxLogValue) {
      maxLogValue = logValue;
    }
  }

  let totalWeight = 0;
  let weight56 = 0;
  for (let index = 0; index < settingRates.length; index += 1) {
    const weight = Math.exp(logValues[index] - maxLogValue);
    totalWeight += weight;
    if (Number(settingRates[index]?.setting) >= 5) {
      weight56 += weight;
    }
  }

  return totalWeight > 0 ? weight56 / totalWeight : null;
}

function resolveSettingRates(machineName, fallbackToNeoAim = false) {
  const definition = getSettingEstimateDefinition(machineName);
  if (Array.isArray(definition?.settingRates) && definition.settingRates.length > 0) {
    return definition.settingRates;
  }
  if (!fallbackToNeoAim) {
    return null;
  }
  const neoDefinition = getSettingEstimateDefinition("ネオアイムジャグラーEX");
  return Array.isArray(neoDefinition?.settingRates) && neoDefinition.settingRates.length > 0
    ? neoDefinition.settingRates
    : NEO_AIM_FALLBACK_RATES;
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
  if (!Array.isArray(resetDates) || resetDates.length === 0) {
    return null;
  }
  let latest = null;
  for (const resetDate of resetDates) {
    if (resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

function resolveEpochWindowStartIndex(machineDates, dateIndex, activeResetDate, windowDays) {
  const baseDate = machineDates[dateIndex];
  const rawWindowStart = shiftIsoDate(baseDate, -(windowDays - 1));
  const minDate =
    activeResetDate && (!rawWindowStart || activeResetDate > rawWindowStart)
      ? activeResetDate
      : rawWindowStart;

  let startIndex = dateIndex;
  while (startIndex > 0) {
    const prevDate = machineDates[startIndex - 1];
    if (minDate && prevDate < minDate) {
      break;
    }
    const currDate = machineDates[startIndex];
    const gapDays = diffCalendarDays(currDate, prevDate);
    if (gapDays !== null && gapDays > GAP_RESET_DAYS) {
      break;
    }
    startIndex -= 1;
  }

  return startIndex;
}

function collectSlotHistory(machineDates, startIndex, dateIndex, slotsByDate, slotNumber) {
  const hist = [];
  let newerDate = null;
  for (let index = dateIndex; index >= startIndex && hist.length < 14; index -= 1) {
    const date = machineDates[index];
    const record = slotsByDate.get(date)?.get(slotNumber);
    if (!record) {
      continue;
    }
    if (newerDate !== null) {
      const gapDays = diffCalendarDays(newerDate, date);
      if (gapDays !== null && gapDays > GAP_RESET_DAYS) {
        break;
      }
    }
    hist.push(record);
    newerDate = date;
  }
  return hist;
}

function buildPhysicalBlocks(activeSlots) {
  const blocks = [];
  let currentBlock = [];
  let prevInt = null;

  for (const slot of activeSlots) {
    const slotInt = parseSlotInt(slot);
    if (
      currentBlock.length > 0 &&
      prevInt !== null &&
      slotInt !== null &&
      slotInt - prevInt > 2
    ) {
      blocks.push(currentBlock);
      currentBlock = [];
    }
    currentBlock.push(slot);
    prevInt = slotInt;
  }
  if (currentBlock.length > 0) {
    blocks.push(currentBlock);
  }
  return blocks;
}

function buildNeighborHighCounts(activeSlots, isHighBySlot) {
  const blocks = buildPhysicalBlocks(activeSlots);
  const nb1BySlot = new Map();
  const nb2BySlot = new Map();

  for (const blockSlots of blocks) {
    const blockLen = blockSlots.length;
    for (let pos = 0; pos < blockLen; pos += 1) {
      let nb1High = 0;
      let nb2High = 0;
      if (pos - 1 >= 0 && isHighBySlot.get(blockSlots[pos - 1])) {
        nb1High += 1;
        nb2High += 1;
      }
      if (pos + 1 < blockLen && isHighBySlot.get(blockSlots[pos + 1])) {
        nb1High += 1;
        nb2High += 1;
      }
      if (pos - 2 >= 0 && isHighBySlot.get(blockSlots[pos - 2])) {
        nb2High += 1;
      }
      if (pos + 2 < blockLen && isHighBySlot.get(blockSlots[pos + 2])) {
        nb2High += 1;
      }
      nb1BySlot.set(blockSlots[pos], nb1High);
      nb2BySlot.set(blockSlots[pos], nb2High);
    }
  }

  return { nb1BySlot, nb2BySlot };
}

function countLeadingStreak(hist, predicate) {
  let count = 0;
  for (let index = 0; index < hist.length; index += 1) {
    if (predicate(hist[index])) {
      count += 1;
    } else {
      break;
    }
  }
  return count;
}

function sumGamesAndRb(hist, limit) {
  const end = Math.min(limit, hist.length);
  let games = 0;
  let rb = 0;
  for (let index = 0; index < end; index += 1) {
    games += hist[index].games;
    rb += hist[index].rb;
  }
  return { count: end, games, rb };
}

function scoreNeoAimDate(
  machineName,
  rates,
  machineDates,
  dateIndex,
  slotsByDate,
  activeResetDate,
  windowDays,
  targetDateMap,
) {
  const baseDate = machineDates[dateIndex];
  const baseSlotMap = slotsByDate.get(baseDate);
  if (!baseSlotMap || baseSlotMap.size === 0) {
    return;
  }

  const startIndex = resolveEpochWindowStartIndex(
    machineDates,
    dateIndex,
    activeResetDate,
    windowDays,
  );
  const activeSlots = [...baseSlotMap.keys()].sort(compareSlotNumbers);
  const priorRb = NEO_AIM_PRIOR_RB_DEN;
  const priorRate = 1 / priorRb;

  const isHighRecord = (record) => {
    if (!record || record.games < 3000) {
      return false;
    }
    const p56 = calculateP56FromRates(record.games, record.bb, record.rb, rates);
    return p56 !== null && p56 >= 0.5;
  };
  const isGoodRecord = (record) => {
    if (!record || record.games < 2500) {
      return false;
    }
    const p56 = calculateP56FromRates(record.games, record.bb, record.rb, rates);
    return p56 !== null && p56 >= 0.3;
  };
  const isRb300Record = (record) =>
    Boolean(record) && record.games >= 2500 && record.rb > 0 && record.games / record.rb <= 300;
  const isRb320Record = (record) =>
    Boolean(record) && record.games >= 2500 && record.rb > 0 && record.games / record.rb <= 320;
  const isLowRecord = (record) => {
    if (!record || record.games < 3000) {
      return false;
    }
    const p56 = calculateP56FromRates(record.games, record.bb, record.rb, rates);
    return p56 !== null && p56 < 0.3;
  };
  const isLossRecord = (record) => Boolean(record) && record.hasDiff && record.diff < 0;

  const isHighBySlot = new Map();
  for (const slot of activeSlots) {
    isHighBySlot.set(slot, isHighRecord(baseSlotMap.get(slot)));
  }
  const { nb1BySlot, nb2BySlot } = buildNeighborHighCounts(activeSlots, isHighBySlot);

  for (const slot of activeSlots) {
    const hist = collectSlotHistory(machineDates, startIndex, dateIndex, slotsByDate, slot);
    if (hist.length === 0) {
      continue;
    }

    const r1 = hist[0];
    const r2 = hist.length >= 2 ? hist[1] : null;
    const h7 = hist.length >= 7;

    const rb300St = countLeadingStreak(hist, isRb300Record);
    const rb320St = countLeadingStreak(hist, isRb320Record);
    const goodSt = countLeadingStreak(hist, isGoodRecord);
    const lowSt = countLeadingStreak(hist, isLowRecord);
    const lossSt = countLeadingStreak(hist, isLossRecord);

    const r1Eb = (r1.games + 2500) / (r1.rb + 2500 * priorRate);
    const r2Eb = r2 ? (r2.games + 2500) / (r2.rb + 2500 * priorRate) : priorRb;
    const p2MinEb = Math.max(r1Eb, r2Eb);

    const w2 = sumGamesAndRb(hist, 2);
    const p2Eb = (w2.games + 2500) / (w2.rb + 2500 * priorRate);

    const w3 = sumGamesAndRb(hist, 3);
    const p3Eb = (w3.games + 3500) / (w3.rb + 3500 * priorRate);
    const rbDen3 = w3.rb > 0 ? w3.games / w3.rb : 9999.0;

    const w7 = sumGamesAndRb(hist, 7);
    const rbDen7 = w7.rb > 0 ? w7.games / w7.rb : 9999.0;

    const w14 = sumGamesAndRb(hist, 14);
    const p14Eb = (w14.games + 10000) / (w14.rb + 10000 * priorRate);
    const rbDen14 = w14.rb > 0 ? w14.games / w14.rb : 9999.0;
    const avgG14 = w14.count > 0 ? w14.games / w14.count : 0;

    const r1RbDen = r1.rb > 0 ? r1.games / r1.rb : 9999.0;

    const cStreak =
      rb300St === 2
        ? 18
        : rb300St === 3
          ? 12
          : rb320St === 2 || rb320St === 3
            ? 11
            : goodSt === 2 || goodSt === 3
              ? 7
              : 0;
    const cP2Min = clamp(((priorRb - p2MinEb) / 45.0) * 12.0, -4.0, 12.0);
    const cP23 =
      clamp(((priorRb - p2Eb) / 55.0) * 12.0, -6.0, 12.0) +
      clamp(((priorRb - p3Eb) / 55.0) * 8.0, -5.0, 8.0);
    const cLongRb = h7 ? clamp(((priorRb - p14Eb) / 35.0) * 6.0, -6.0, 6.0) : 0.0;
    const cGBlend =
      (h7 && avgG14 > 4400 ? -clamp(((avgG14 - 4400.0) / 400.0) * 6.0, 0.0, 6.0) : 0.0) +
      (h7 && avgG14 > 4400 && rbDen14 > 360 ? -6.0 : 0.0);

    let cDanger = 0.0;
    if (w3.games >= 7500 && rbDen3 > 420) {
      cDanger -= 6.0;
    }
    if (h7 && rbDen7 > 400) {
      cDanger -= 5.0;
    }
    if (lowSt >= 3) {
      cDanger -= 5.0;
    } else if (lowSt === 2) {
      cDanger -= 2.0;
    }
    if (lossSt >= 5) {
      cDanger -= 4.0;
    }
    if (r1.hasDiff && r1.diff >= 1000 && r1RbDen > 360) {
      cDanger -= 4.0;
    }

    const cCycleEnd = rb300St >= 4 ? -8.0 : rb320St >= 4 ? -4.0 : 0.0;
    const nb1High = nb1BySlot.get(slot) ?? 0;
    const nb2High = nb2BySlot.get(slot) ?? 0;
    const cNbMild =
      nb1High >= 2
        ? 4.0
        : nb1High >= 1 && (rb320St === 2 || rb320St === 3)
          ? 3.0
          : nb2High >= 2
            ? 2.0
            : 0.0;

    const rawScore =
      BASE_SCORE + cStreak + cP2Min + cP23 + cLongRb + cGBlend + cDanger + cCycleEnd + cNbMild;
    const score = Math.round(clamp(rawScore, 0, 100));
    targetDateMap.set(buildCandidateKey(machineName, slot), score);
  }
}

function scoreRbBasedMachineDate(
  machineName,
  isJuggler,
  rates,
  fixedScaleK,
  machineDates,
  dailyBuckets,
  dateIndex,
  slotsByDate,
  activeResetDate,
  windowDays,
  targetDateMap,
) {
  const baseDate = machineDates[dateIndex];
  const baseSlotMap = slotsByDate.get(baseDate);
  if (!baseSlotMap || baseSlotMap.size === 0) {
    return;
  }

  const startIndex = resolveEpochWindowStartIndex(
    machineDates,
    dateIndex,
    activeResetDate,
    windowDays,
  );
  const windowDateCount = dateIndex - startIndex + 1;

  let cumG = 0;
  let cumRb = 0;
  let cumN = 0;
  let sumDailyAvgG = 0;
  for (let index = startIndex; index <= dateIndex; index += 1) {
    const bucket = dailyBuckets[index];
    cumG += bucket.g;
    cumRb += bucket.rb;
    cumN += bucket.n;
    sumDailyAvgG += bucket.avgG;
  }

  let scaleK = fixedScaleK;
  if (scaleK === null) {
    const pastRbDen =
      windowDateCount >= 3 && cumRb > 0 ? clamp(cumG / cumRb, 220.0, 650.0) : NEO_AIM_PRIOR_RB_DEN;
    scaleK = pastRbDen / NEO_AIM_PRIOR_RB_DEN;
  }

  const priorRb = NEO_AIM_PRIOR_RB_DEN * scaleK;
  const priorRate = 1.0 / priorRb;
  const thRb300 = 300.0 * scaleK;
  const thRb320 = 320.0 * scaleK;
  const thRb360 = 360.0 * scaleK;
  const thRb400 = 400.0 * scaleK;
  const thRb420 = 420.0 * scaleK;
  const sP2Min = 45.0 * scaleK;
  const sP23 = 55.0 * scaleK;
  const sP14 = 35.0 * scaleK;

  let overGTh;
  let overGSpan;
  if (isJuggler) {
    overGTh = windowDateCount >= 3 ? (sumDailyAvgG / windowDateCount) * 1.08 : 4400.0;
    overGSpan = 400.0 * (overGTh / 4400.0);
  } else {
    const pastAvgG = windowDateCount >= 3 && cumN > 0 ? cumG / cumN : 3000.0;
    overGTh = pastAvgG * 1.08;
    overGSpan = Math.max(300.0, overGTh * 0.09);
  }

  const isHighRecord = (record) => {
    if (!record || record.games < 3000) {
      return false;
    }
    const rbDen = record.rb > 0 ? record.games / record.rb : 9999.0;
    const p56 = rates ? calculateP56FromRates(record.games, record.bb, record.rb, rates) : null;
    if (p56 !== null) {
      return p56 >= 0.5 && rbDen <= thRb300;
    }
    return rbDen <= thRb300 * 0.92;
  };
  const isGoodRecord = (record) => {
    if (!record || record.games < 2500) {
      return false;
    }
    const rbDen = record.rb > 0 ? record.games / record.rb : 9999.0;
    const p56 = rates ? calculateP56FromRates(record.games, record.bb, record.rb, rates) : null;
    if (p56 !== null) {
      return p56 >= 0.4 || rbDen <= thRb300;
    }
    return rbDen <= thRb300;
  };
  const isRb300Record = (record) =>
    Boolean(record) && record.games >= 2500 && record.rb > 0 && record.games / record.rb <= thRb300;
  const isRb320Record = (record) =>
    Boolean(record) && record.games >= 2500 && record.rb > 0 && record.games / record.rb <= thRb320;
  const isLowRecord = (record) => {
    if (!record || record.games < 3000) {
      return false;
    }
    const rbDen = record.rb > 0 ? record.games / record.rb : 9999.0;
    const p56 = rates ? calculateP56FromRates(record.games, record.bb, record.rb, rates) : null;
    if (p56 !== null) {
      return p56 < 0.25 && rbDen > thRb360;
    }
    return rbDen > thRb360;
  };
  const isLossRecord = (record) => Boolean(record) && record.hasDiff && record.diff < 0;

  const activeSlots = [...baseSlotMap.keys()].sort(compareSlotNumbers);
  const isHighBySlot = new Map();
  for (const slot of activeSlots) {
    isHighBySlot.set(slot, isHighRecord(baseSlotMap.get(slot)));
  }
  const { nb1BySlot, nb2BySlot } = buildNeighborHighCounts(activeSlots, isHighBySlot);

  for (const slot of activeSlots) {
    const hist = collectSlotHistory(machineDates, startIndex, dateIndex, slotsByDate, slot);
    if (hist.length === 0) {
      continue;
    }

    const r1 = hist[0];
    const h7 = hist.length >= 7;

    const rb300St = countLeadingStreak(hist, isRb300Record);
    const rb320St = countLeadingStreak(hist, isRb320Record);
    const goodSt = countLeadingStreak(hist, isGoodRecord);
    const lowSt = countLeadingStreak(hist, isLowRecord);
    const lossSt = countLeadingStreak(hist, isLossRecord);

    const r1Eb = (r1.games + 2500.0) / (r1.rb + 2500.0 * priorRate);
    let p2MinEb = priorRb;
    if (hist.length >= 2) {
      const r2 = hist[1];
      const r2Eb = (r2.games + 2500.0) / (r2.rb + 2500.0 * priorRate);
      p2MinEb = Math.max(r1Eb, r2Eb);
    }

    const w2 = sumGamesAndRb(hist, 2);
    const p2Eb = (w2.games + 2500.0) / (w2.rb + 2500.0 * priorRate);

    const w3 = sumGamesAndRb(hist, 3);
    const p3Eb = (w3.games + 3500.0) / (w3.rb + 3500.0 * priorRate);
    const rbDen3 = w3.rb > 0 ? w3.games / w3.rb : 9999.0;

    const w7 = sumGamesAndRb(hist, 7);
    const rbDen7 = w7.rb > 0 ? w7.games / w7.rb : 9999.0;

    const w14 = sumGamesAndRb(hist, 14);
    const p14Eb = (w14.games + 10000.0) / (w14.rb + 10000.0 * priorRate);
    const rbDen14 = w14.rb > 0 ? w14.games / w14.rb : 9999.0;
    const avgG14 = w14.count > 0 ? w14.games / w14.count : 0;

    const r1RbDen = r1.rb > 0 ? r1.games / r1.rb : 9999.0;

    const cStreak =
      rb300St === 2
        ? 18.0
        : rb300St === 3
          ? 12.0
          : rb320St === 2 || rb320St === 3
            ? 11.0
            : goodSt === 2 || goodSt === 3
              ? 7.0
              : 0.0;
    const cP2Min = clamp(((priorRb - p2MinEb) / sP2Min) * 12.0, -4.0, 12.0);
    const cP23 =
      clamp(((priorRb - p2Eb) / sP23) * 12.0, -6.0, 12.0) +
      clamp(((priorRb - p3Eb) / sP23) * 8.0, -5.0, 8.0);
    const cLongRb = h7 ? clamp(((priorRb - p14Eb) / sP14) * 6.0, -6.0, 6.0) : 0.0;

    let cGBlend = 0.0;
    if (h7 && avgG14 > overGTh) {
      cGBlend -= clamp(((avgG14 - overGTh) / overGSpan) * 6.0, 0.0, 6.0);
      if (rbDen14 > thRb360) {
        cGBlend -= 6.0;
      }
    }

    let cDanger = 0.0;
    if (w3.games >= 7500 && rbDen3 > thRb420) {
      cDanger -= 6.0;
    }
    if (h7 && rbDen7 > thRb400) {
      cDanger -= 5.0;
    }
    if (lowSt >= 3) {
      cDanger -= 5.0;
    } else if (lowSt === 2) {
      cDanger -= 2.0;
    }
    if (lossSt >= 5) {
      cDanger -= 4.0;
    }
    if (r1.hasDiff && r1.diff >= 1000 && r1RbDen > thRb360) {
      cDanger -= 4.0;
    }

    const cCycleEnd = rb300St >= 4 ? -8.0 : rb320St >= 4 ? -4.0 : 0.0;
    const nb1High = nb1BySlot.get(slot) ?? 0;
    const nb2High = nb2BySlot.get(slot) ?? 0;
    const cNbMild =
      nb1High >= 2
        ? 4.0
        : nb1High >= 1 && (rb320St === 2 || rb320St === 3)
          ? 3.0
          : nb2High >= 2
            ? 2.0
            : 0.0;

    const rawScore =
      BASE_SCORE + cStreak + cP2Min + cP23 + cLongRb + cGBlend + cDanger + cCycleEnd + cNbMild;
    const score = Math.round(clamp(rawScore, 0, 100));
    targetDateMap.set(buildCandidateKey(machineName, slot), score);
  }
}

function sumGamesAndDiff(hist, limit) {
  const end = Math.min(limit, hist.length);
  let games = 0;
  let diff = 0;
  for (let index = 0; index < end; index += 1) {
    games += hist[index].games;
    diff += hist[index].diff;
  }
  return { count: end, games, diff };
}

function scorePayoutBasedMachineDate(
  machineName,
  machineDates,
  dailyBuckets,
  dateIndex,
  slotsByDate,
  activeResetDate,
  windowDays,
  targetDateMap,
) {
  const baseDate = machineDates[dateIndex];
  const baseSlotMap = slotsByDate.get(baseDate);
  if (!baseSlotMap || baseSlotMap.size === 0) {
    return;
  }

  const startIndex = resolveEpochWindowStartIndex(
    machineDates,
    dateIndex,
    activeResetDate,
    windowDays,
  );
  const windowDateCount = dateIndex - startIndex + 1;

  let cumG = 0;
  let cumN = 0;
  let cumDiffG = 0;
  let cumDiff = 0;
  let cumDiffN = 0;
  for (let index = startIndex; index <= dateIndex; index += 1) {
    const bucket = dailyBuckets[index];
    cumG += bucket.g;
    cumN += bucket.n;
    cumDiffG += bucket.diffG;
    cumDiff += bucket.diff;
    cumDiffN += bucket.diffN;
  }

  let priorPay = 98.5;
  let pastAvgG = 3500.0;
  if (windowDateCount >= 3 && cumDiffG > 0 && cumDiffN > 0) {
    priorPay = clamp(100.0 + (cumDiff / (cumDiffG * 3.0)) * 100.0, 94.0, 102.0);
    pastAvgG = cumDiffG / cumDiffN;
  } else if (windowDateCount >= 3 && cumN > 0) {
    pastAvgG = cumG / cumN;
  }

  const overGTh = pastAvgG * 1.08;
  const overGSpan = Math.max(300.0, overGTh * 0.09);

  const ebPay = (sumDiff, sumGames, priorGames) => {
    const priorDiff = ((priorPay - 100.0) / 100.0) * (priorGames * 3.0);
    return 100.0 + ((sumDiff + priorDiff) / ((sumGames + priorGames) * 3.0)) * 100.0;
  };
  const calcPay = (record) =>
    record.games > 0 ? 100.0 + (record.diff / (record.games * 3.0)) * 100.0 : 100.0;

  const isStrongRecord = (record) =>
    Boolean(record) && record.games >= 2500.0 && calcPay(record) >= priorPay + 4.5;
  const isMidRecord = (record) =>
    Boolean(record) && record.games >= 2500.0 && calcPay(record) >= priorPay + 2.0;
  const isGoodRecord = (record) =>
    Boolean(record) && record.games >= 2000.0 && record.diff > 0.0;
  const isHighRecord = (record) =>
    Boolean(record) && record.games >= 3000.0 && calcPay(record) >= priorPay + 6.0;
  const isLowRecord = (record) =>
    Boolean(record) && record.games >= 3000.0 && calcPay(record) < priorPay - 2.0;
  const isLossRecord = (record) => Boolean(record) && record.hasDiff && record.diff < 0.0;

  const activeSlots = [...baseSlotMap.keys()].sort(compareSlotNumbers);
  const isHighBySlot = new Map();
  for (const slot of activeSlots) {
    isHighBySlot.set(slot, isHighRecord(baseSlotMap.get(slot)));
  }
  const { nb1BySlot, nb2BySlot } = buildNeighborHighCounts(activeSlots, isHighBySlot);

  for (const slot of activeSlots) {
    const hist = collectSlotHistory(machineDates, startIndex, dateIndex, slotsByDate, slot);
    if (hist.length === 0) {
      continue;
    }

    const r1 = hist[0];
    const h7 = hist.length >= 7;

    const stStrong = countLeadingStreak(hist, isStrongRecord);
    const stMid = countLeadingStreak(hist, isMidRecord);
    const stGood = countLeadingStreak(hist, isGoodRecord);
    const stLow = countLeadingStreak(hist, isLowRecord);
    const stLoss = countLeadingStreak(hist, isLossRecord);

    const r1Eb = ebPay(r1.diff, r1.games, 2500.0);
    let p2MinEb = priorPay;
    if (hist.length >= 2) {
      const r2 = hist[1];
      const r2Eb = ebPay(r2.diff, r2.games, 2500.0);
      p2MinEb = Math.min(r1Eb, r2Eb);
    }

    const w2 = sumGamesAndDiff(hist, 2);
    const p2Eb = ebPay(w2.diff, w2.games, 2500.0);

    const w3 = sumGamesAndDiff(hist, 3);
    const p3Eb = ebPay(w3.diff, w3.games, 3500.0);
    const pay3 = w3.games > 0 ? 100.0 + (w3.diff / (w3.games * 3.0)) * 100.0 : priorPay;

    const w7 = sumGamesAndDiff(hist, 7);
    const pay7 = w7.games > 0 ? 100.0 + (w7.diff / (w7.games * 3.0)) * 100.0 : priorPay;

    const w14 = sumGamesAndDiff(hist, 14);
    const p14Eb = ebPay(w14.diff, w14.games, 10000.0);
    const pay14 = w14.games > 0 ? 100.0 + (w14.diff / (w14.games * 3.0)) * 100.0 : priorPay;
    const avgG14 = w14.count > 0 ? w14.games / w14.count : 0;

    const cStreak =
      stStrong === 2
        ? 18.0
        : stStrong === 3
          ? 12.0
          : stMid === 2 || stMid === 3
            ? 11.0
            : stGood === 2 || stGood === 3
              ? 7.0
              : 0.0;
    const cP2Min = clamp(((p2MinEb - priorPay) / 4.5) * 12.0, -4.0, 12.0);
    const cP23 =
      clamp(((p2Eb - priorPay) / 5.5) * 12.0, -6.0, 12.0) +
      clamp(((p3Eb - priorPay) / 5.5) * 8.0, -5.0, 8.0);
    const cLong = h7 ? clamp(((p14Eb - priorPay) / 3.5) * 6.0, -6.0, 6.0) : 0.0;

    let cGBlend = 0.0;
    if (h7 && avgG14 > overGTh) {
      cGBlend -= clamp(((avgG14 - overGTh) / overGSpan) * 6.0, 0.0, 6.0);
      if (pay14 < priorPay - 1.5) {
        cGBlend -= 6.0;
      }
    }

    let cDanger = 0.0;
    if (w3.games >= 7500 && pay3 < priorPay - 5.0) {
      cDanger -= 6.0;
    }
    if (h7 && pay7 < priorPay - 3.5) {
      cDanger -= 5.0;
    }
    if (stLow >= 3) {
      cDanger -= 5.0;
    } else if (stLow === 2) {
      cDanger -= 2.0;
    }
    if (stLoss >= 5) {
      cDanger -= 4.0;
    }
    if (r1.hasDiff && r1.diff >= 2000 && r1.games < pastAvgG * 0.7) {
      cDanger -= 4.0;
    }

    const cCycleEnd = stStrong >= 4 ? -8.0 : stMid >= 4 ? -4.0 : 0.0;
    const nb1High = nb1BySlot.get(slot) ?? 0;
    const nb2High = nb2BySlot.get(slot) ?? 0;
    const cNbMild =
      nb1High >= 2
        ? 4.0
        : nb1High >= 1 && (stMid === 2 || stMid === 3)
          ? 3.0
          : nb2High >= 2
            ? 2.0
            : 0.0;

    const rawScore =
      BASE_SCORE + cStreak + cP2Min + cP23 + cLong + cGBlend + cDanger + cCycleEnd + cNbMild;
    const score = Math.round(clamp(rawScore, 0, 100));
    targetDateMap.set(buildCandidateKey(machineName, slot), score);
  }
}

export function buildSuperHollywood1120ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = SUPER_HOLLYWOOD_1120_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || SUPER_HOLLYWOOD_1120_HISTORY_WINDOW_DAYS,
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

  const machineDataByName = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateRows = rowsByDate.get(date);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }

    for (const row of dateRows) {
      if (!helpers.hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = helpers.normalizeMachineName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }

      let machineEntry = machineDataByName.get(machineName);
      if (!machineEntry) {
        machineEntry = {
          dates: [],
          slotsByDate: new Map(),
        };
        machineDataByName.set(machineName, machineEntry);
      }

      let slotMap = machineEntry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        machineEntry.slotsByDate.set(date, slotMap);
        machineEntry.dates.push(date);
      }

      const games = Number(row?.games_count);
      const rawDiff =
        typeof helpers.readNullableDifferenceValue === "function"
          ? helpers.readNullableDifferenceValue(row, machineName)
          : helpers.readDifferenceValue(row, machineName);
      const hasDiff = rawDiff !== null && rawDiff !== undefined && Number.isFinite(Number(rawDiff));
      slotMap.set(slotNumber, {
        games: Number.isFinite(games) ? games : 0,
        bb: helpers.readEffectiveBbCount(row),
        rb: helpers.readEffectiveRbCount(row),
        diff: hasDiff ? Number(rawDiff) : 0,
        hasDiff,
      });
    }
  }

  const resetDates = resolveNormalizedResetDates(config);
  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, machineEntry] of machineDataByName.entries()) {
    const { dates: machineDates, slotsByDate } = machineEntry;

    if (isSuperHollywood1120NeoAimMachine(machineName)) {
      const neoRates = resolveSettingRates("ネオアイムジャグラーEX", true);
      for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
        const baseDate = machineDates[dateIndex];
        if (!targetDates.has(baseDate)) {
          continue;
        }
        scoreNeoAimDate(
          machineName,
          neoRates,
          machineDates,
          dateIndex,
          slotsByDate,
          resolveActiveResetDate(resetDates, baseDate),
          normalizedWindowDays,
          scoreByDate.get(baseDate),
        );
      }
      continue;
    }

    const isJuggler = isSuperHollywood1120JugglerMachine(machineName);
    const isATypeOrBt = !isJuggler && isSuperHollywood1120ATypeOrBtMachine(machineName);

    const dailyBuckets = machineDates.map((date) => {
      const slotMap = slotsByDate.get(date);
      let n = 0;
      let g = 0;
      let rb = 0;
      let diffG = 0;
      let diff = 0;
      let diffN = 0;
      for (const record of slotMap.values()) {
        n += 1;
        g += record.games;
        rb += record.rb;
        if (record.hasDiff) {
          diffN += 1;
          diffG += record.games;
          diff += record.diff;
        }
      }
      return {
        n,
        g,
        rb,
        avgG: n > 0 ? g / n : 0,
        diffG,
        diff,
        diffN,
      };
    });

    if (isJuggler || isATypeOrBt) {
      const rates = resolveSettingRates(machineName, isJuggler);
      const meanS234 = rates ? computeMeanS234RbDen(rates) : null;
      const fixedScaleK =
        meanS234 !== null
          ? meanS234 / NEO_AIM_REF_S234_RB_DEN
          : isJuggler
            ? 1.0
            : null;

      for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
        const baseDate = machineDates[dateIndex];
        if (!targetDates.has(baseDate)) {
          continue;
        }
        scoreRbBasedMachineDate(
          machineName,
          isJuggler,
          rates,
          fixedScaleK,
          machineDates,
          dailyBuckets,
          dateIndex,
          slotsByDate,
          resolveActiveResetDate(resetDates, baseDate),
          normalizedWindowDays,
          scoreByDate.get(baseDate),
        );
      }
      continue;
    }

    for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
      const baseDate = machineDates[dateIndex];
      if (!targetDates.has(baseDate)) {
        continue;
      }
      scorePayoutBasedMachineDate(
        machineName,
        machineDates,
        dailyBuckets,
        dateIndex,
        slotsByDate,
        resolveActiveResetDate(resetDates, baseDate),
        normalizedWindowDays,
        scoreByDate.get(baseDate),
      );
    }
  }

  return scoreByDate;
}

export function calculateSuperHollywood1120HuntScore(metrics, context = {}) {
  const scoreMap = context?.superHollywood1120ScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
