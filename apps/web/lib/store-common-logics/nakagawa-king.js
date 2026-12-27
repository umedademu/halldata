import { getSettingEstimateDefinition } from "../setting-estimates.js";

export const NAKAGAWA_KING_LOGIC_KEY = "nakagawa-king";
export const NAKAGAWA_KING_LOGIC_NAME = "那珂川キング本店式";
export const NAKAGAWA_KING_WINDOW_DAYS = 7;
export const NAKAGAWA_KING_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;

const A_TYPE_MACHINE_PATTERN =
  /ハナハナ|ハナビ|花火|ニューパルサー|ディスクアップ|アレックス|クレアの秘宝伝|サンダーv|バーサス|クランキー|マッピー|ひぐらし|ファミスタ|ワードオブライツ|ドンちゃん|ゲッターマウス|ケロット|ボーナストリガー|bonus\s*trigger|約束の扉|異世界かるてっとbt|^lbパチスロ/iu;

const NEO_AIM_BONUS_SETTING_RATES = [
  { setting: 1, bb: 1 / 273.1, rb: 1 / 439.8 },
  { setting: 2, bb: 1 / 269.7, rb: 1 / 399.6 },
  { setting: 3, bb: 1 / 269.7, rb: 1 / 331.0 },
  { setting: 4, bb: 1 / 259.0, rb: 1 / 315.1 },
  { setting: 5, bb: 1 / 259.0, rb: 1 / 255.0 },
  { setting: 6, bb: 1 / 255.0, rb: 1 / 255.0 },
];

const GO_GO_JUGGLER_BONUS_SETTING_RATES = [
  { setting: 1, bb: 1 / 259.0, rb: 1 / 354.2 },
  { setting: 2, bb: 1 / 258.0, rb: 1 / 332.7 },
  { setting: 3, bb: 1 / 257.0, rb: 1 / 306.2 },
  { setting: 4, bb: 1 / 254.0, rb: 1 / 268.6 },
  { setting: 5, bb: 1 / 247.3, rb: 1 / 247.3 },
  { setting: 6, bb: 1 / 234.9, rb: 1 / 234.9 },
];

const FUNKY_JUGGLER_BONUS_SETTING_RATES = [
  { setting: 1, bb: 1 / 266.4, rb: 1 / 439.8 },
  { setting: 2, bb: 1 / 259.0, rb: 1 / 407.1 },
  { setting: 3, bb: 1 / 256.0, rb: 1 / 366.1 },
  { setting: 4, bb: 1 / 249.2, rb: 1 / 322.8 },
  { setting: 5, bb: 1 / 240.1, rb: 1 / 299.3 },
  { setting: 6, bb: 1 / 219.9, rb: 1 / 262.1 },
];

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeMachineText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, "")
    .trim();
}

function normalizeMachineLabel(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, " ")
    .trim();
}

function parseIsoDateMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return NaN;
  }
  return Date.parse(`${text}T00:00:00.000Z`);
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoDateMs(dateText);
  if (!Number.isFinite(ms)) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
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

export function isNakagawaKingJugglerMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isNakagawaKingATypeMachine(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    A_TYPE_MACHINE_PATTERN.test(normalized)
  );
}

function calculateLogBinomial(successCount, totalCount, probability) {
  if (
    totalCount < 0 ||
    successCount < 0 ||
    successCount > totalCount ||
    probability < 0 ||
    probability > 1
  ) {
    return Number.NEGATIVE_INFINITY;
  }
  if (totalCount === 0) {
    return successCount === 0 ? 0 : Number.NEGATIVE_INFINITY;
  }
  if (probability === 0) {
    return successCount === 0 ? 0 : Number.NEGATIVE_INFINITY;
  }
  if (probability === 1) {
    return successCount === totalCount ? 0 : Number.NEGATIVE_INFINITY;
  }
  return (
    successCount * Math.log(probability) +
    (totalCount - successCount) * Math.log(1 - probability)
  );
}

function calculateSettingFivePlusProbability(games, bbCount, rbCount, settingRates, allowZeroGamesPrior = false) {
  if (!Array.isArray(settingRates) || settingRates.length === 0) {
    return null;
  }
  const g = Math.round(Number(games));
  const bb = Math.round(Number(bbCount));
  const rb = Math.round(Number(rbCount));
  if (
    !Number.isInteger(g) ||
    !Number.isInteger(bb) ||
    !Number.isInteger(rb) ||
    g < 0 ||
    bb < 0 ||
    rb < 0 ||
    bb > g ||
    rb > g
  ) {
    return null;
  }
  if (g === 0) {
    if (!allowZeroGamesPrior) {
      return null;
    }
    const fivePlusCount = settingRates.filter((rate) => Number(rate?.setting) >= 5).length;
    return bb === 0 && rb === 0 ? fivePlusCount / settingRates.length : null;
  }

  let maxLogValue = Number.NEGATIVE_INFINITY;
  const logValues = new Array(settingRates.length);
  for (let index = 0; index < settingRates.length; index += 1) {
    const rate = settingRates[index];
    const logValue =
      calculateLogBinomial(bb, g, rate.bb) + calculateLogBinomial(rb, g, rate.rb);
    logValues[index] = logValue;
    if (logValue > maxLogValue) {
      maxLogValue = logValue;
    }
  }
  if (!Number.isFinite(maxLogValue)) {
    return null;
  }

  let totalWeight = 0;
  let weightFivePlus = 0;
  for (let index = 0; index < settingRates.length; index += 1) {
    const weight = Math.exp(logValues[index] - maxLogValue);
    totalWeight += weight;
    if (Number(settingRates[index]?.setting) >= 5) {
      weightFivePlus += weight;
    }
  }

  return Number.isFinite(totalWeight) && totalWeight > 0 ? weightFivePlus / totalWeight : null;
}

function resolveJugglerProfile(machineName) {
  const normalized = normalizeMachineText(machineName);
  if (normalized === normalizeMachineText("ネオアイムジャグラーEX")) {
    return { kind: "neo-aim", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("SアイムジャグラーＥＸ") ||
    normalized === normalizeMachineText("SアイムジャグラーEX") ||
    normalized === normalizeMachineText("アイムジャグラーEX")
  ) {
    return { kind: "s-aim", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("ゴーゴージャグラー３") ||
    normalized === normalizeMachineText("ゴーゴージャグラー3") ||
    normalized === normalizeMachineText("ゴーゴージャグラー")
  ) {
    return { kind: "gogo", p56Rates: GO_GO_JUGGLER_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("マイジャグラーV") ||
    normalized === normalizeMachineText("マイジャグラーⅤ") ||
    normalized === normalizeMachineText("マイジャグラー")
  ) {
    return { kind: "my", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("ファンキージャグラー２ＫＴ") ||
    normalized === normalizeMachineText("ファンキージャグラー２") ||
    normalized === normalizeMachineText("ファンキージャグラー2") ||
    normalized === normalizeMachineText("ファンキージャグラー")
  ) {
    return { kind: "funky", p56Rates: FUNKY_JUGGLER_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("ハッピージャグラーＶＩＩＩ") ||
    normalized === normalizeMachineText("ハッピージャグラーVIII") ||
    normalized === normalizeMachineText("ハッピージャグラーＶ") ||
    normalized === normalizeMachineText("ハッピージャグラーV") ||
    normalized === normalizeMachineText("ハッピージャグラー")
  ) {
    return { kind: "happy", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (normalized === normalizeMachineText("ウルトラミラクルジャグラー")) {
    return { kind: "ultra-miracle", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (
    normalized === normalizeMachineText("ジャグラーガールズSS") ||
    normalized === normalizeMachineText("ジャグラーガールズ")
  ) {
    return { kind: "girls", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  if (normalized === normalizeMachineText("ミスタージャグラー")) {
    return { kind: "mister", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
  }
  return { kind: "other-juggler", p56Rates: NEO_AIM_BONUS_SETTING_RATES };
}

function isJugglerHighContentRecord(record, profile) {
  const g = record.games;
  const bb = record.bb;
  const rb = record.rb;
  const bonusTotal = bb + rb;
  const rbDenom = g > 0 && rb > 0 ? g / rb : Number.POSITIVE_INFINITY;
  const combDenom = g > 0 && bonusTotal > 0 ? g / bonusTotal : Number.POSITIVE_INFINITY;

  switch (profile.kind) {
    case "neo-aim": {
      if (Number.isFinite(record.p56)) {
        return g >= 3000 && record.p56 >= 0.5;
      }
      return g >= 3000 && rbDenom <= 300 && combDenom <= 140;
    }
    case "s-aim":
      return g >= 4000 && rbDenom <= 270 && combDenom <= 130;
    case "gogo":
      return g >= 3000 && rb >= 15 && rbDenom <= 240 && combDenom <= 130;
    case "my":
      return g >= 6000 && rbDenom <= 270 && combDenom <= 135;
    case "funky":
      return g >= 4000 && rb >= 20 && rbDenom <= 300 && combDenom <= 133;
    case "happy":
    case "ultra-miracle":
      return g >= 5000 && combDenom <= 145 && rbDenom <= 315;
    case "girls":
      return g >= 4000 && rb >= 25 && rbDenom <= 281 && combDenom <= 128;
    case "mister":
      return g >= 5000 && rbDenom <= 290 && combDenom <= 135;
    default:
      return g >= 3000 && Number.isFinite(record.p56) && record.p56 >= 0.5;
  }
}

function resolveNonJugglerSettingRates(machineName) {
  const definition = getSettingEstimateDefinition(machineName);
  const rawRates = Array.isArray(definition?.settingRates) ? definition.settingRates : [];
  const validRates = rawRates.filter(
    (entry) =>
      Number.isFinite(Number(entry?.setting)) &&
      Number.isFinite(Number(entry?.bb)) &&
      Number(entry.bb) > 0 &&
      Number(entry.bb) < 1 &&
      Number.isFinite(Number(entry?.rb)) &&
      Number(entry.rb) > 0 &&
      Number(entry.rb) < 1,
  );
  return validRates.length > 0 ? validRates : null;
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
  let latest = null;
  for (const resetDate of resetDates) {
    if (resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

function trimSlotHistoryForGap(records, resetHistoryGapDays) {
  const normalizedGapDays = Number(resetHistoryGapDays);
  if (
    !Array.isArray(records) ||
    records.length <= 1 ||
    !Number.isFinite(normalizedGapDays) ||
    normalizedGapDays <= 0
  ) {
    return records;
  }

  let startIndex = 0;
  for (let index = 1; index < records.length; index += 1) {
    const prevMs = records[index - 1].dateMs;
    const curMs = records[index].dateMs;
    if (
      Number.isFinite(prevMs) &&
      Number.isFinite(curMs) &&
      (curMs - prevMs) / MS_PER_DAY > normalizedGapDays
    ) {
      startIndex = index;
    }
  }

  return startIndex > 0 ? records.slice(startIndex) : records;
}

function scoreJugglerMachine(
  machineName,
  machineEntry,
  targetDates,
  resetDates,
  resetHistoryGapDays,
  normalizedWindowDays,
  scoreByDate,
) {
  const { dates: machineDates, slotsByDate } = machineEntry;
  const profile = resolveJugglerProfile(machineName);
  const slotHistoryBySlot = new Map();
  const sortedDateEntries = new Array(machineDates.length);

  for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
    const baseDate = machineDates[dateIndex];
    const baseDateMs = parseIsoDateMs(baseDate);
    const slotMap = slotsByDate.get(baseDate);
    const sortedSlots = [...slotMap.keys()].sort(compareSlotNumbers);
    const indexBySlot = new Map();
    const isHiByIndex = new Array(sortedSlots.length);

    for (let index = 0; index < sortedSlots.length; index += 1) {
      const slotNumber = sortedSlots[index];
      const raw = slotMap.get(slotNumber);
      const p56 = calculateSettingFivePlusProbability(
        raw.games,
        raw.bb,
        raw.rb,
        profile.p56Rates,
        true,
      );
      const enriched = {
        date: baseDate,
        dateMs: baseDateMs,
        slotNumber,
        games: raw.games,
        bb: raw.bb,
        rb: raw.rb,
        diff: raw.diff,
        p56,
        isHi: false,
      };
      enriched.isHi = isJugglerHighContentRecord(enriched, profile);

      indexBySlot.set(slotNumber, index);
      isHiByIndex[index] = enriched.isHi;

      let history = slotHistoryBySlot.get(slotNumber);
      if (!history) {
        history = [];
        slotHistoryBySlot.set(slotNumber, history);
      }
      history.push(enriched);
    }

    sortedDateEntries[dateIndex] = {
      date: baseDate,
      sortedSlots,
      indexBySlot,
      isHiByIndex,
    };

    if (!targetDates.has(baseDate)) {
      continue;
    }

    const targetDateMap = scoreByDate.get(baseDate);
    const windowStartDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
    const activeResetDate = resolveActiveResetDate(resetDates, baseDate);
    const effectiveStartDate =
      activeResetDate && (!windowStartDate || activeResetDate > windowStartDate)
        ? activeResetDate
        : windowStartDate;
    const adjStartIndex = Math.max(0, dateIndex - (NAKAGAWA_KING_WINDOW_DAYS - 1));

    for (let slotIdx = 0; slotIdx < sortedSlots.length; slotIdx += 1) {
      const slotNumber = sortedSlots[slotIdx];
      const fullHist = slotHistoryBySlot.get(slotNumber) ?? [];
      let windowHist = effectiveStartDate
        ? fullHist.filter((entry) => entry.date >= effectiveStartDate)
        : fullHist;
      windowHist = trimSlotHistoryForGap(windowHist, resetHistoryGapDays);

      const histDays = windowHist.length;
      if (histDays === 0) {
        continue;
      }

      const last7 = windowHist.slice(-7);
      const last14 = windowHist.slice(-14);
      const last21 = windowHist.slice(-21);
      const current = windowHist[histDays - 1];

      let g7 = 0;
      let bb7 = 0;
      let rb7 = 0;
      let diff7 = 0;
      let maxWin7 = 0;
      let hiCnt7 = 0;
      for (const entry of last7) {
        g7 += entry.games;
        bb7 += entry.bb;
        rb7 += entry.rb;
        diff7 += entry.diff;
        if (entry.diff > maxWin7) {
          maxWin7 = entry.diff;
        }
        if (entry.isHi) {
          hiCnt7 += 1;
        }
      }

      let diff14 = 0;
      for (const entry of last14) {
        diff14 += entry.diff;
      }

      let p56Sum21 = 0;
      let p56Count21 = 0;
      for (const entry of last21) {
        if (Number.isFinite(entry.p56)) {
          p56Sum21 += entry.p56;
          p56Count21 += 1;
        }
      }
      const p56Avg21 = p56Count21 > 0 ? p56Sum21 / p56Count21 : null;

      let dsHi = null;
      for (let offset = 1; offset <= histDays; offset += 1) {
        if (windowHist[histDays - offset].isHi) {
          dsHi = offset;
          break;
        }
      }

      let adj1PrevHi = 0;
      if (slotIdx > 0 && isHiByIndex[slotIdx - 1]) {
        adj1PrevHi += 1;
      }
      if (slotIdx + 1 < sortedSlots.length && isHiByIndex[slotIdx + 1]) {
        adj1PrevHi += 1;
      }

      let adj2Hi7 = 0;
      for (let dayIdx = adjStartIndex; dayIdx <= dateIndex; dayIdx += 1) {
        const dayEntry = sortedDateEntries[dayIdx];
        if (!dayEntry || (effectiveStartDate && dayEntry.date < effectiveStartDate)) {
          continue;
        }
        const daySlotIdx = dayEntry.indexBySlot.get(slotNumber);
        if (daySlotIdx === undefined) {
          continue;
        }
        const startSlot = Math.max(0, daySlotIdx - 2);
        const endSlot = Math.min(dayEntry.sortedSlots.length - 1, daySlotIdx + 2);
        for (let neighborIdx = startSlot; neighborIdx <= endSlot; neighborIdx += 1) {
          if (neighborIdx !== daySlotIdx && dayEntry.isHiByIndex[neighborIdx]) {
            adj2Hi7 += 1;
          }
        }
      }

      const angle7 = g7 > 0 ? (diff7 / g7) * 1000 : 0;
      const comb7 = g7 > 0 && bb7 + rb7 > 0 ? g7 / (bb7 + rb7) : 9999;
      const bbDenom7 = g7 > 0 && bb7 > 0 ? g7 / bb7 : 9999;
      const rbDenom7 = g7 > 0 && rb7 > 0 ? g7 / rb7 : 9999;
      const prevDiff = current.diff;
      const prevGames = current.games;
      const avgG7 = g7 / Math.min(7, histDays);

      let sc = 40;
      // 1. 7日・14日スイートスポット沈み＆処遇済み除外
      if (diff7 >= -4000 && diff7 <= -2000) sc += 12;
      else if (diff7 < -4000) sc += 8;
      else if (diff7 <= -1000) sc += 5;
      else if (diff7 >= 1500) sc -= 10;
      else if (diff7 >= 500) sc -= 5;

      if (histDays >= 14) {
        if (diff14 <= -3000) sc += 6;
        else if (diff14 >= 2000) sc -= 6;
      }
      if (maxWin7 >= 1500) sc -= 4;
      if (angle7 >= 50) sc -= 4;

      // 2. 真の合算冷え＆BB好調・偽RB冷え除外
      if (comb7 >= 170 && comb7 < 190) sc += 12;
      else if (comb7 >= 190) sc += 6;
      else if (comb7 >= 165) sc += 3;
      else if (comb7 <= 148) sc -= 7;

      if (bbDenom7 <= 245) sc -= 8;
      else if (rbDenom7 >= 430 && bbDenom7 < 260) sc -= 6;

      // 3. ローテーション周期・21日実績・処遇直後回避
      if (dsHi !== null && dsHi >= 11 && dsHi <= 14) sc += 12;
      else if (dsHi !== null && dsHi >= 8 && dsHi <= 10) sc += 7;
      else if (dsHi !== null && dsHi >= 2 && dsHi <= 4) sc -= 10;
      else if (dsHi !== null && dsHi >= 5 && dsHi <= 7) sc -= 6;
      else if (dsHi === 1 && prevDiff <= 0) sc += 5;

      if (hiCnt7 >= 2) sc -= 6;
      if (p56Avg21 !== null && p56Avg21 >= 0.23 && hiCnt7 === 0 && diff7 <= -1500) sc += 5;

      // 4. 隣接1台スライド＆周辺バランス
      if (adj1PrevHi >= 1) {
        sc += diff7 <= -1000 ? 10 : 4;
      }
      if (adj2Hi7 >= 3) sc -= 5;

      // 5. 稼働信頼度
      if (prevGames >= 2500 && (diff7 <= -1500 || comb7 >= 170)) sc += 6;
      if (prevGames < 1500) sc -= 5;
      if (histDays >= 7 && avgG7 < 2000) sc -= 4;

      const score = Math.round(clamp(sc, 0, 100));
      targetDateMap.set(buildCandidateKey(machineName, slotNumber), score);
    }
  }
}

function scoreNonJugglerMachine(
  machineName,
  machineEntry,
  targetDates,
  resetDates,
  resetHistoryGapDays,
  normalizedWindowDays,
  scoreByDate,
) {
  const { dates: machineDates, slotsByDate } = machineEntry;
  const isAType = isNakagawaKingATypeMachine(machineName);
  const settingRates = resolveNonJugglerSettingRates(machineName);
  const hasSettingEst = settingRates !== null;
  const slotHistoryBySlot = new Map();
  const dailyTotals = new Array(machineDates.length);
  const enrichedRowsByDateIndex = new Array(machineDates.length);

  for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
    const baseDate = machineDates[dateIndex];
    const baseDateMs = parseIsoDateMs(baseDate);
    const slotMap = slotsByDate.get(baseDate);
    const dayRows = [];
    let dayG = 0;
    let dayHits = 0;
    let dayBb = 0;
    let dayRb = 0;

    for (const [slotNumber, raw] of slotMap.entries()) {
      const hits = raw.bb + raw.rb;
      const diffSign = Math.sign(raw.diff);
      const p56 = hasSettingEst
        ? calculateSettingFivePlusProbability(raw.games, raw.bb, raw.rb, settingRates, false)
        : null;
      const record = {
        date: baseDate,
        dateMs: baseDateMs,
        slotNumber,
        slotNum: Number(slotNumber),
        games: raw.games,
        bb: raw.bb,
        rb: raw.rb,
        hits,
        diffSign,
        p56,
      };
      dayRows.push(record);
      dayG += raw.games;
      dayHits += hits;
      dayBb += raw.bb;
      dayRb += raw.rb;

      let history = slotHistoryBySlot.get(slotNumber);
      if (!history) {
        history = [];
        slotHistoryBySlot.set(slotNumber, history);
      }
      history.push(record);
    }

    dailyTotals[dateIndex] = { date: baseDate, g: dayG, hits: dayHits, bb: dayBb, rb: dayRb };
    enrichedRowsByDateIndex[dateIndex] = dayRows;

    if (!targetDates.has(baseDate)) {
      continue;
    }

    const targetDateMap = scoreByDate.get(baseDate);
    const windowStartDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
    const activeResetDate = resolveActiveResetDate(resetDates, baseDate);
    const effectiveStartDate =
      activeResetDate && (!windowStartDate || activeResetDate > windowStartDate)
        ? activeResetDate
        : windowStartDate;

    // 過去のみ・直近90暦日の機種ベースライン（単日切出しと全期間で完全一致）
    let windowG = 0;
    let windowHits = 0;
    let windowBb = 0;
    let windowRb = 0;
    for (let k = dateIndex; k >= 0; k -= 1) {
      const bucket = dailyTotals[k];
      if (effectiveStartDate && bucket.date < effectiveStartDate) {
        break;
      }
      windowG += bucket.g;
      windowHits += bucket.hits;
      windowBb += bucket.bb;
      windowRb += bucket.rb;
    }
    const baseHitD = windowHits > 0 ? windowG / windowHits : null;
    const baseBbD = windowBb > 0 ? windowG / windowBb : null;
    const baseRbD = windowRb > 0 ? windowG / windowRb : null;
    const hasBothBbRb = windowBb > 0 && windowRb > 0;

    const isHighContentAtBaseDate = (record) => {
      if (hasSettingEst) {
        return record.games >= 3000 && Number.isFinite(record.p56) && record.p56 >= 0.5;
      }
      const hitD = record.hits > 0 ? record.games / record.hits : 99999;
      return (
        record.games >= 3000 &&
        record.diffSign > 0 &&
        baseHitD !== null &&
        hitD <= baseHitD * 0.9
      );
    };

    const hiSlotNumsByDateIndex = new Map();
    const adjStartIndex = Math.max(0, dateIndex - (NAKAGAWA_KING_WINDOW_DAYS - 1));
    for (let k = adjStartIndex; k <= dateIndex; k += 1) {
      if (effectiveStartDate && dailyTotals[k].date < effectiveStartDate) {
        continue;
      }
      const hiSet = new Set();
      for (const rec of enrichedRowsByDateIndex[k]) {
        if (Number.isFinite(rec.slotNum) && isHighContentAtBaseDate(rec)) {
          hiSet.add(rec.slotNum);
        }
      }
      hiSlotNumsByDateIndex.set(k, hiSet);
    }
    const prevHiSlotNums = hiSlotNumsByDateIndex.get(dateIndex) ?? new Set();

    for (const current of dayRows) {
      const fullHist = slotHistoryBySlot.get(current.slotNumber) ?? [];
      let windowHist = effectiveStartDate
        ? fullHist.filter((entry) => entry.date >= effectiveStartDate)
        : fullHist;
      windowHist = trimSlotHistoryForGap(windowHist, resetHistoryGapDays);

      const histDays = windowHist.length;
      if (histDays === 0) {
        continue;
      }

      const last3 = windowHist.slice(-3);
      const last7 = windowHist.slice(-7);
      const last14 = windowHist.slice(-14);
      const last21 = windowHist.slice(-21);

      let g7 = 0;
      let hits7 = 0;
      let bb7 = 0;
      let rb7 = 0;
      let netWin7 = 0;
      let winCount7 = 0;
      let hiCnt7 = 0;
      for (const entry of last7) {
        g7 += entry.games;
        hits7 += entry.hits;
        bb7 += entry.bb;
        rb7 += entry.rb;
        netWin7 += entry.diffSign;
        if (entry.diffSign > 0) {
          winCount7 += 1;
        }
        if (isHighContentAtBaseDate(entry)) {
          hiCnt7 += 1;
        }
      }

      let netWin14 = 0;
      for (const entry of last14) {
        netWin14 += entry.diffSign;
      }

      let win3 = 0;
      for (const entry of last3) {
        if (entry.diffSign > 0) {
          win3 += 1;
        }
      }

      let hiCnt21 = 0;
      for (const entry of last21) {
        if (isHighContentAtBaseDate(entry)) {
          hiCnt21 += 1;
        }
      }

      const winRate7 = last7.length > 0 ? winCount7 / last7.length : 0;
      const avgG7 = last7.length > 0 ? g7 / last7.length : 0;
      const hiRate21 = last21.length > 0 ? hiCnt21 / last21.length : 0;

      const hitD7 = hits7 > 0 ? g7 / hits7 : 99999;
      const hitRatio7 = baseHitD && g7 > 0 ? hitD7 / baseHitD : 1.0;
      const bbRatio7 =
        hasBothBbRb && baseBbD && g7 > 0 && bb7 > 0 ? g7 / bb7 / baseBbD : null;
      const rbRatio7 =
        hasBothBbRb && baseRbD && g7 > 0 && rb7 > 0 ? g7 / rb7 / baseRbD : null;

      let dsHi = null;
      for (let offset = 1; offset <= histDays; offset += 1) {
        if (isHighContentAtBaseDate(windowHist[histDays - offset])) {
          dsHi = offset;
          break;
        }
      }

      let adj1PrevHi = 0;
      let adj2Hi7 = 0;
      if (Number.isFinite(current.slotNum)) {
        if (prevHiSlotNums.has(current.slotNum - 1)) adj1PrevHi += 1;
        if (prevHiSlotNums.has(current.slotNum + 1)) adj1PrevHi += 1;
        for (const hiSet of hiSlotNumsByDateIndex.values()) {
          if (hiSet.has(current.slotNum - 2)) adj2Hi7 += 1;
          if (hiSet.has(current.slotNum - 1)) adj2Hi7 += 1;
          if (hiSet.has(current.slotNum + 1)) adj2Hi7 += 1;
          if (hiSet.has(current.slotNum + 2)) adj2Hi7 += 1;
        }
      }

      let sc = 40;
      // 1. 7日・14日勝敗収支沈み＆処遇済み除外
      if (netWin7 >= -5 && netWin7 <= -3) sc += 12;
      else if (netWin7 < -5) sc += 8;
      else if (netWin7 === -2) sc += 5;
      else if (netWin7 >= 3) sc -= 10;
      else if (netWin7 >= 1) sc -= 5;

      if (histDays >= 14) {
        if (netWin14 <= -5) sc += 6;
        else if (netWin14 >= 3) sc -= 6;
      }
      if (win3 >= 2) sc -= 4;
      if (histDays >= 4 && winRate7 >= 0.65) sc -= 4;

      // 2. 初当たり・合算の相対冷え＆好調台除外
      if (hitRatio7 >= 1.05 && hitRatio7 < 1.25) sc += 12;
      else if (hitRatio7 >= 1.25) sc += 6;
      else if (hitRatio7 >= 1.0) sc += 3;
      else if (hitRatio7 <= 0.9) sc -= 7;

      if (isAType && hasBothBbRb && bbRatio7 !== null && rbRatio7 !== null) {
        if (bbRatio7 <= 0.9) sc -= 8;
        else if (rbRatio7 >= 1.0 && bbRatio7 < 0.95) sc -= 6;
      }

      // 3. ローテーション周期・21日実績・処遇直後回避
      if (dsHi !== null && dsHi >= 11 && dsHi <= 14) sc += 12;
      else if (dsHi !== null && dsHi >= 8 && dsHi <= 10) sc += 7;
      else if (dsHi !== null && dsHi >= 2 && dsHi <= 4) sc -= 10;
      else if (dsHi !== null && dsHi >= 5 && dsHi <= 7) sc -= 6;
      else if (dsHi === 1 && current.diffSign <= 0) sc += 5;

      if (hiCnt7 >= 2) sc -= 6;
      if (hiRate21 >= 0.15 && hiCnt7 === 0 && netWin7 <= -2) sc += 5;

      // 4. 隣接1台スライド＆周辺過密回避
      if (adj1PrevHi >= 1) {
        sc += netWin7 <= -2 ? 10 : 4;
      }
      if (adj2Hi7 >= 3) sc -= 5;

      // 5. 稼働信頼度
      if (current.games >= 2500 && (netWin7 <= -3 || hitRatio7 >= 1.05)) sc += 6;
      if (current.games < 1500) sc -= 5;
      if (histDays >= 7 && avgG7 < 2000) sc -= 4;

      const score = Math.round(clamp(sc, 0, 100));
      targetDateMap.set(buildCandidateKey(machineName, current.slotNumber), score);
    }
  }
}

export function buildNakagawaKingScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = NAKAGAWA_KING_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || NAKAGAWA_KING_HISTORY_WINDOW_DAYS,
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
  const resetHistoryGapDays = Number(config?.resetHistoryGapDays);
  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, machineEntry] of machineDataByName.entries()) {
    if (isNakagawaKingJugglerMachine(machineName)) {
      scoreJugglerMachine(
        machineName,
        machineEntry,
        targetDates,
        resetDates,
        resetHistoryGapDays,
        normalizedWindowDays,
        scoreByDate,
      );
    } else {
      scoreNonJugglerMachine(
        machineName,
        machineEntry,
        targetDates,
        resetDates,
        resetHistoryGapDays,
        normalizedWindowDays,
        scoreByDate,
      );
    }
  }

  return scoreByDate;
}

export function calculateNakagawaKingHuntScore(metrics, context = {}) {
  const scoreMap = context?.nakagawaKingScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
