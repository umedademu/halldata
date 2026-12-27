import { getSettingEstimateDefinition } from "../setting-estimates.js";

export const PLAZA_TENJIN_LOGIC_KEY = "plaza-tenjin";
export const PLAZA_TENJIN_LOGIC_NAME = "プラザ天神式";
export const PLAZA_TENJIN_HISTORY_WINDOW_DAYS = 90;

const NEO_AIM_PB_MID = 1 / 266;
const NEO_AIM_RB_HIT_DENOM = 290;
const NEO_AIM_VOL_RMS = 1350;
const RAW_SCORE_BASE = 45;
const RAW_SCORE_SCALE_MAX = 110;
const NEIGHBOR_COMPETITION_THRESHOLD = 65;
const NEIGHBOR_COMPETITION_WEIGHT = 0.25;
const NEIGHBOR_RB_HIT_PENALTY = 3;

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
  /ハナビ|ディスクアップ|アレックス|ヱヴァンゲリヲン.*約束|エヴァンゲリオン.*約束|異世界かるてっとBT|ニューパルサー|ハナハナ|サンダーV|バーサス|クランキー|クレアの秘宝伝|SHAKEBONUSTRIGGER|ボーナストリガー|^LBパチスロ/iu;

function normalizeMachineKey(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "")
    .toUpperCase();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scaleValue(value, lo, hi, points) {
  if (!Number.isFinite(value) || hi <= lo) {
    return 0;
  }
  return clamp((value - lo) / (hi - lo), 0, 1) * points;
}

function zBinomial(count, games, probability) {
  if (!(games > 0) || !(probability > 0) || !(probability < 1)) {
    return 0;
  }
  return (count - games * probability) / Math.sqrt(Math.max(games * probability * (1 - probability), 1));
}

function shiftIsoDate(dateText, days) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function compareSlotNumbers(leftSlot, rightSlot) {
  const leftNum = Number(leftSlot);
  const rightNum = Number(rightSlot);
  if (Number.isFinite(leftNum) && Number.isFinite(rightNum) && leftNum !== rightNum) {
    return leftNum - rightNum;
  }
  return String(leftSlot).localeCompare(String(rightSlot), "ja", { numeric: true });
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function isPlazaTenjinJugglerMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isPlazaTenjinATypeOrBtMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    ATYPE_BT_MACHINE_PATTERN.test(normalized)
  );
}

function isNeoAimMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return Boolean(normalized) && NEO_AIM_MACHINE_PATTERN.test(normalized);
}

function calculateP56FromRates(games, bbCount, rbCount, settingRates) {
  if (
    !Array.isArray(settingRates) ||
    settingRates.length === 0 ||
    !(games > 0) ||
    bbCount < 0 ||
    rbCount < 0 ||
    bbCount > games ||
    rbCount > games
  ) {
    return null;
  }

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
      bbCount * Math.log(pb) +
      (games - bbCount) * Math.log(1 - pb) +
      rbCount * Math.log(pr) +
      (games - rbCount) * Math.log(1 - pr);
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

function resolveJugglerSpec(machineName) {
  if (isNeoAimMachine(machineName)) {
    const definition = getSettingEstimateDefinition("ネオアイムジャグラーEX");
    const rates =
      Array.isArray(definition?.settingRates) && definition.settingRates.length > 0
        ? definition.settingRates
        : NEO_AIM_FALLBACK_RATES;
    return {
      rates,
      pbMid: NEO_AIM_PB_MID,
      rbHitDenom: NEO_AIM_RB_HIT_DENOM,
    };
  }

  const definition = getSettingEstimateDefinition(machineName);
  const rates =
    Array.isArray(definition?.settingRates) && definition.settingRates.length > 0
      ? definition.settingRates
      : null;
  if (!rates) {
    return {
      rates: NEO_AIM_FALLBACK_RATES,
      pbMid: NEO_AIM_PB_MID,
      rbHitDenom: NEO_AIM_RB_HIT_DENOM,
    };
  }

  const midRates = rates.filter((row) => row.setting === 2 || row.setting === 3 || row.setting === 4);
  const bbSource = midRates.length > 0 ? midRates : rates;
  const pbMid =
    bbSource.reduce((sum, row) => sum + (Number(row.bb) || 0), 0) / bbSource.length || NEO_AIM_PB_MID;
  const rate4 = rates.find((row) => row.setting === 4);
  const rate5 = rates.find((row) => row.setting === 5);
  const rbHitDenom =
    rate4 && rate5 && rate4.rb > 0 && rate5.rb > 0
      ? (1 / rate4.rb + 1 / rate5.rb) / 2
      : NEO_AIM_RB_HIT_DENOM;

  return {
    rates,
    pbMid,
    rbHitDenom,
  };
}

function resolveATypeSpec(machineName) {
  const definition = getSettingEstimateDefinition(machineName);
  const rates =
    Array.isArray(definition?.settingRates) && definition.settingRates.length >= 2
      ? definition.settingRates
      : null;
  if (!rates) {
    return null;
  }

  const pbMid = rates.reduce((sum, row) => sum + (Number(row.bb) || 0), 0) / rates.length;
  const rbDenoms = rates
    .map((row) => (row.rb > 0 ? 1 / row.rb : Infinity))
    .filter(Number.isFinite)
    .sort((left, right) => left - right);
  const rbHitDenom = rbDenoms.length >= 2 ? (rbDenoms[0] + rbDenoms[1]) / 2 : 0;

  return {
    rates,
    pbMid,
    rbHitDenom,
  };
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

function resolveNormalizedResetDates(config) {
  if (!Array.isArray(config?.resetHistoryDates) || config.resetHistoryDates.length === 0) {
    return [];
  }
  return config.resetHistoryDates
    .map((value) => String(value ?? "").trim())
    .filter((value) => /^\d{4}-\d{2}-\d{2}$/u.test(value))
    .sort();
}

function finalizeScoresWithNeighbors(machineName, activeSlots, rawSelfList, nbHitFlags, targetDateMap) {
  const slotCount = activeSlots.length;
  for (let index = 0; index < slotCount; index += 1) {
    let prevNbHitCount = 0;
    let penSameNb = 0;
    if (index > 0) {
      if (nbHitFlags[index - 1]) {
        prevNbHitCount += 1;
      }
      penSameNb += NEIGHBOR_COMPETITION_WEIGHT * Math.max(0, rawSelfList[index - 1] - NEIGHBOR_COMPETITION_THRESHOLD);
    }
    if (index + 1 < slotCount) {
      if (nbHitFlags[index + 1]) {
        prevNbHitCount += 1;
      }
      penSameNb += NEIGHBOR_COMPETITION_WEIGHT * Math.max(0, rawSelfList[index + 1] - NEIGHBOR_COMPETITION_THRESHOLD);
    }

    const rawPos = rawSelfList[index] - NEIGHBOR_RB_HIT_PENALTY * prevNbHitCount - penSameNb;
    const score = Math.round(clamp((rawPos / RAW_SCORE_SCALE_MAX) * 100, 0, 100));
    targetDateMap.set(buildCandidateKey(machineName, activeSlots[index]), score);
  }
}

function scoreJugglerMachineDate(
  machineName,
  jugglerSpec,
  machineDates,
  dateIndex,
  slotsByDate,
  activeResetDate,
  targetDateMap,
) {
  const baseDate = machineDates[dateIndex];
  const baseSlotMap = slotsByDate.get(baseDate);
  if (!baseSlotMap || baseSlotMap.size === 0) {
    return;
  }

  const rawLag2Date = dateIndex >= 1 ? machineDates[dateIndex - 1] : null;
  const lag2Date = rawLag2Date && (!activeResetDate || rawLag2Date >= activeResetDate) ? rawLag2Date : null;
  const rawLag3Date = lag2Date && dateIndex >= 2 ? machineDates[dateIndex - 2] : null;
  const lag3Date = rawLag3Date && (!activeResetDate || rawLag3Date >= activeResetDate) ? rawLag3Date : null;

  const lag2SlotMap = lag2Date ? slotsByDate.get(lag2Date) : null;
  const lag3SlotMap = lag3Date ? slotsByDate.get(lag3Date) : null;
  const activeSlots = [...baseSlotMap.keys()].sort(compareSlotNumbers);

  const { rates, pbMid, rbHitDenom } = jugglerSpec;
  const rawSelfList = new Array(activeSlots.length);
  const nbHitFlags = new Array(activeSlots.length);

  for (let index = 0; index < activeSlots.length; index += 1) {
    const slotNumber = activeSlots[index];
    const r1 = baseSlotMap.get(slotNumber);
    const r2 = lag2SlotMap?.get(slotNumber) ?? null;
    const r3 = r2 ? lag3SlotMap?.get(slotNumber) ?? null : null;
    const has2d = Boolean(r2);
    const has3d = has2d && Boolean(r3);

    const g1 = r1.games;
    const bb1 = r1.bb;
    const rb1 = r1.rb;
    const d1 = r1.diff;
    const p56_1 = calculateP56FromRates(g1, bb1, rb1, rates);

    const g2 = has2d ? g1 + r2.games : g1;
    const bb2 = has2d ? bb1 + r2.bb : bb1;
    const d2 = has2d ? d1 + r2.diff : d1;
    const a2 = g2 > 0 ? (d2 / g2) * 1000 : 0;

    const zBb1 = zBinomial(bb1, g1, pbMid);
    const zBb2 = zBinomial(bb2, g2, pbMid);

    const high1 = g1 >= 4000 && p56_1 !== null && p56_1 >= 0.5;
    const p56_2 = has2d ? calculateP56FromRates(r2.games, r2.bb, r2.rb, rates) : null;
    const high2 = has2d && r2.games >= 4000 && p56_2 !== null && p56_2 >= 0.5;
    const dsh2 = !high1 && high2;
    const dLag3 = has3d ? r3.diff : 0;

    const cZbb1 = scaleValue(-zBb1, 0, 2.5, 14) - scaleValue(zBb1, 0, 2.0, 8);
    const cZbb2 = has2d ? scaleValue(-zBb2, 0, 2.5, 10) - scaleValue(zBb2, 0, 2.0, 6) : 0;
    const cAngle2 = has2d ? scaleValue(-a2, 0, 450, 14) - scaleValue(a2, 0, 250, 6) : 0;
    const cDiff1 =
      scaleValue(-d1, 0, 2500, 8) + scaleValue(-d1, 1000, 2500, 5) - scaleValue(d1, 500, 2500, 8);
    const cDiff2 = has2d ? scaleValue(-d2, 0, 3500, 6) - scaleValue(d2, 1000, 3500, 4) : 0;
    const cUnfire =
      p56_1 !== null
        ? (p56_1 >= 0.5 && d1 <= -500
            ? 6
            : p56_1 >= 0.5 && d1 <= 0
              ? 4
              : p56_1 >= 0.3 && d1 <= -1000
                ? 2
                : 0) - (p56_1 < 0.3 && d1 >= 1500 ? 4 : 0)
        : 0;
    const cRhythm =
      (has3d && dLag3 >= 0 && d2 <= -1000 ? 3 : 0) -
      (has3d && dLag3 <= -1500 ? 2 : 0) -
      (dsh2 ? 5 : 0);
    const cG2 = has2d ? scaleValue(12000 - g2, 0, 8000, 3) - scaleValue(g2, 12000, 17000, 3) : 0;

    rawSelfList[index] = RAW_SCORE_BASE + cZbb1 + cZbb2 + cAngle2 + cDiff1 + cDiff2 + cUnfire + cRhythm + cG2;
    nbHitFlags[index] = g1 >= 3000 && rb1 > 0 && g1 / rb1 <= rbHitDenom;
  }

  finalizeScoresWithNeighbors(machineName, activeSlots, rawSelfList, nbHitFlags, targetDateMap);
}

function computeNonJugglerBaseline(dailyBuckets, machineDates, dateIndex, activeResetDate, windowDays) {
  const baseDate = machineDates[dateIndex];
  const rawWindowStart = shiftIsoDate(baseDate, -(windowDays - 1));
  const minDate =
    activeResetDate && (!rawWindowStart || activeResetDate > rawWindowStart)
      ? activeResetDate
      : rawWindowStart;

  let startIndex = dateIndex;
  while (startIndex > 0 && (!minDate || machineDates[startIndex - 1] >= minDate)) {
    startIndex -= 1;
  }

  let accN = 0;
  let accG = 0;
  let accD2 = 0;
  let accBb = 0;
  let accRb = 0;
  let accBbPos = 0;
  let accRbPos = 0;

  for (let index = startIndex; index <= dateIndex; index += 1) {
    const bucket = dailyBuckets[index];
    accN += bucket.n;
    accG += bucket.g;
    accD2 += bucket.d2;
    accBb += bucket.bb;
    accRb += bucket.rb;
    accBbPos += bucket.bbPos;
    accRbPos += bucket.rbPos;
  }

  const pastRms = accN >= 10 ? Math.sqrt(accD2 / accN) : NEO_AIM_VOL_RMS;
  const volScale = Math.max(1.0, pastRms / NEO_AIM_VOL_RMS);
  const pastAvgG = accN >= 10 ? accG / accN : 5000;
  const g2Ref = Math.max(6000, 2 * pastAvgG * 1.15);
  const g2Span = Math.max(4000, g2Ref * 0.65);

  return {
    accN,
    volScale,
    g2Ref,
    g2Span,
    bbRatio: accN > 0 ? accBbPos / accN : 0,
    rbRatio: accN > 0 ? accRbPos / accN : 0,
    pBbHist: accG > 0 ? accBb / accG : 0,
    pRbHist: accG > 0 ? accRb / accG : 0,
  };
}

function scoreNonJugglerMachineDate(
  machineName,
  isATypeOrBt,
  aTypeSpec,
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

  const baseline = computeNonJugglerBaseline(
    dailyBuckets,
    machineDates,
    dateIndex,
    activeResetDate,
    windowDays,
  );
  const { volScale, g2Ref, g2Span, bbRatio, rbRatio, pBbHist, pRbHist } = baseline;

  let hitMode = "none";
  if (isATypeOrBt) {
    hitMode = "bb_rb_atype";
  } else if (bbRatio >= 0.65 && rbRatio >= 0.65) {
    hitMode = "bb_out_rb_cnt";
  } else if (rbRatio >= 0.5) {
    hitMode = "rb_only";
  } else if (bbRatio >= 0.5) {
    hitMode = "bb_only";
  }

  const rates = aTypeSpec?.rates ?? null;
  const pbMid = aTypeSpec ? aTypeSpec.pbMid : pBbHist;
  const rbHitDenom = aTypeSpec
    ? aTypeSpec.rbHitDenom
    : pRbHist > 0
      ? (1 / pRbHist) * 0.85
      : 0;

  const getHits = (record) => {
    if (hitMode === "bb_rb_atype") {
      return [record.bb, record.rb, pbMid, pRbHist];
    }
    if (hitMode === "bb_out_rb_cnt") {
      return [record.bb, record.rb, pBbHist, pRbHist];
    }
    if (hitMode === "rb_only") {
      return [record.rb, record.rb, pRbHist, pRbHist];
    }
    if (hitMode === "bb_only") {
      return [record.bb, record.bb, pBbHist, pBbHist];
    }
    return [0, 0, 0, 0];
  };

  const isHighContent = (record) => {
    if (!record) {
      return false;
    }
    if (rates) {
      const p56 = calculateP56FromRates(record.games, record.bb, record.rb, rates);
      return record.games >= 4000 && p56 !== null && p56 >= 0.5;
    }
    if (isATypeOrBt) {
      const zRb = zBinomial(record.rb, record.games, pRbHist);
      return record.games >= 3000 && zRb >= 1.0;
    }
    const [, hCnt, , pCnt] = getHits(record);
    const zCnt = hitMode !== "none" ? zBinomial(hCnt, record.games, pCnt) : 0;
    return record.games >= 3000 && (record.diff >= 1500 * volScale || zCnt >= 1.2);
  };

  const isNeighborHit = (record) => {
    if (!record) {
      return false;
    }
    if (rates) {
      return record.games >= 3000 && record.rb > 0 && rbHitDenom > 0 && record.games / record.rb <= rbHitDenom;
    }
    if (isATypeOrBt) {
      const zRb = zBinomial(record.rb, record.games, pRbHist);
      return record.games >= 2500 && zRb >= 0.8;
    }
    const [, hCnt, , pCnt] = getHits(record);
    const zCnt = hitMode !== "none" ? zBinomial(hCnt, record.games, pCnt) : 0;
    return record.games >= 2500 && (record.diff >= 1500 * volScale || zCnt >= 1.0);
  };

  const rawLag2Date = dateIndex >= 1 ? machineDates[dateIndex - 1] : null;
  const lag2Date = rawLag2Date && (!activeResetDate || rawLag2Date >= activeResetDate) ? rawLag2Date : null;
  const rawLag3Date = lag2Date && dateIndex >= 2 ? machineDates[dateIndex - 2] : null;
  const lag3Date = rawLag3Date && (!activeResetDate || rawLag3Date >= activeResetDate) ? rawLag3Date : null;

  const lag2SlotMap = lag2Date ? slotsByDate.get(lag2Date) : null;
  const lag3SlotMap = lag3Date ? slotsByDate.get(lag3Date) : null;
  const activeSlots = [...baseSlotMap.keys()].sort(compareSlotNumbers);

  const rawSelfList = new Array(activeSlots.length);
  const nbHitFlags = new Array(activeSlots.length);

  for (let index = 0; index < activeSlots.length; index += 1) {
    const slotNumber = activeSlots[index];
    const r1 = baseSlotMap.get(slotNumber);
    const r2 = lag2SlotMap?.get(slotNumber) ?? null;
    const r3 = r2 ? lag3SlotMap?.get(slotNumber) ?? null : null;
    const has2d = Boolean(r2);
    const has3d = has2d && Boolean(r3);

    const g1 = r1.games;
    const d1 = r1.diff;
    const g2 = has2d ? g1 + r2.games : g1;
    const d2 = has2d ? d1 + r2.diff : d1;
    const a2 = g2 > 0 ? (d2 / g2) * 1000 : 0;

    const d1s = d1 / volScale;
    const d2s = d2 / volScale;
    const a2s = a2 / volScale;
    const dLag3s = has3d ? r3.diff / volScale : 0;

    let cHit1 = 0;
    let cHit2 = 0;
    let zCnt1 = 0;
    if (hitMode !== "none") {
      const [h1Out, h1Cnt, pOut, pCnt] = getHits(r1);
      const h2Out = has2d ? h1Out + getHits(r2)[0] : h1Out;
      const z1 = zBinomial(h1Out, g1, pOut);
      const z2 = zBinomial(h2Out, g2, pOut);
      cHit1 = scaleValue(-z1, 0, 2.5, 14) - scaleValue(z1, 0, 2.0, 8);
      cHit2 = has2d ? scaleValue(-z2, 0, 2.5, 10) - scaleValue(z2, 0, 2.0, 6) : 0;
      zCnt1 = zBinomial(h1Cnt, g1, pCnt);
    }

    const cAngle2 = has2d ? scaleValue(-a2s, 0, 450, 14) - scaleValue(a2s, 0, 250, 6) : 0;
    const cDiff1 =
      scaleValue(-d1s, 0, 2500, 8) + scaleValue(-d1s, 1000, 2500, 5) - scaleValue(d1s, 500, 2500, 8);
    const cDiff2 = has2d ? scaleValue(-d2s, 0, 3500, 6) - scaleValue(d2s, 1000, 3500, 4) : 0;

    let cUnfire = 0;
    if (rates) {
      const p56_1 = calculateP56FromRates(g1, r1.bb, r1.rb, rates);
      if (p56_1 !== null) {
        cUnfire =
          (p56_1 >= 0.5 && d1s <= -500
            ? 6
            : p56_1 >= 0.5 && d1s <= 0
              ? 4
              : p56_1 >= 0.3 && d1s <= -1000
                ? 2
                : 0) - (p56_1 < 0.3 && d1s >= 1500 ? 4 : 0);
      }
    } else if (hitMode !== "none") {
      cUnfire =
        (g1 >= 2500 && zCnt1 >= 0.8 && d1s <= -500
          ? 6
          : g1 >= 2500 && zCnt1 >= 0.8 && d1s <= 0
            ? 4
            : g1 >= 2500 && zCnt1 >= 0.3 && d1s <= -1000
              ? 2
              : 0) - (zCnt1 <= -0.3 && d1s >= 1500 ? 4 : 0);
    }

    const hi1 = isHighContent(r1);
    const hi2 = has2d ? isHighContent(r2) : false;
    const dsh2 = !hi1 && hi2;
    const cRhythm =
      (has3d && dLag3s >= 0 && d2s <= -1000 ? 3 : 0) -
      (has3d && dLag3s <= -1500 ? 2 : 0) -
      (dsh2 ? 5 : 0);
    const cG2 = has2d
      ? scaleValue(g2Ref - g2, 0, g2Span, 3) - scaleValue(g2, g2Ref, g2Ref + 5000, 3)
      : 0;

    rawSelfList[index] = RAW_SCORE_BASE + cHit1 + cHit2 + cAngle2 + cDiff1 + cDiff2 + cUnfire + cRhythm + cG2;
    nbHitFlags[index] = isNeighborHit(r1);
  }

  finalizeScoresWithNeighbors(machineName, activeSlots, rawSelfList, nbHitFlags, targetDateMap);
}

export function buildPlazaTenjinScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = PLAZA_TENJIN_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(1, Number(windowDays) || PLAZA_TENJIN_HISTORY_WINDOW_DAYS);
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
      const diff = helpers.readDifferenceValue(row, machineName);
      slotMap.set(slotNumber, {
        games: Number.isFinite(games) ? games : 0,
        bb: helpers.readEffectiveBbCount(row),
        rb: helpers.readEffectiveRbCount(row),
        diff: Number.isFinite(diff) ? diff : 0,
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
    const isJuggler = isPlazaTenjinJugglerMachine(machineName);

    if (isJuggler) {
      const jugglerSpec = resolveJugglerSpec(machineName);
      for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
        const baseDate = machineDates[dateIndex];
        if (!targetDates.has(baseDate)) {
          continue;
        }
        scoreJugglerMachineDate(
          machineName,
          jugglerSpec,
          machineDates,
          dateIndex,
          slotsByDate,
          resolveActiveResetDate(resetDates, baseDate),
          scoreByDate.get(baseDate),
        );
      }
      continue;
    }

    const isATypeOrBt = isPlazaTenjinATypeOrBtMachine(machineName);
    const aTypeSpec = isATypeOrBt ? resolveATypeSpec(machineName) : null;
    const dailyBuckets = machineDates.map((date) => {
      const slotMap = slotsByDate.get(date);
      let n = 0;
      let g = 0;
      let d2 = 0;
      let bb = 0;
      let rb = 0;
      let bbPos = 0;
      let rbPos = 0;
      for (const record of slotMap.values()) {
        n += 1;
        g += record.games;
        d2 += record.diff * record.diff;
        bb += record.bb;
        rb += record.rb;
        if (record.bb > 0) {
          bbPos += 1;
        }
        if (record.rb > 0) {
          rbPos += 1;
        }
      }
      return { n, g, d2, bb, rb, bbPos, rbPos };
    });

    for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
      const baseDate = machineDates[dateIndex];
      if (!targetDates.has(baseDate)) {
        continue;
      }
      scoreNonJugglerMachineDate(
        machineName,
        isATypeOrBt,
        aTypeSpec,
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

export function calculatePlazaTenjinHuntScore(metrics, context = {}) {
  const scoreMap = context?.plazaTenjinScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
