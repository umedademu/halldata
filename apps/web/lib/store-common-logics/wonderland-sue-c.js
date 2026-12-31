import { getSettingEstimateDefinition } from "../setting-estimates.js";

export const WONDERLAND_SUE_C_LOGIC_KEY = "wonderland-sue-c";
export const WONDERLAND_SUE_C_LOGIC_NAME = "ワンダーランド須恵式C";
export const WONDERLAND_SUE_C_WINDOW_DAYS = 7;
export const WONDERLAND_SUE_C_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const GAP_RESET_DAYS = 14;
const VOL_WINDOW_DAYS = 60;
const MIN_VOL_SAMPLES = 30;
const DEFAULT_VOL_SCALE = 1500.0;
const MIN_VOL_SCALE = 800.0;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイムジャグ|マイジャグ|ファンキージャグ|ゴーゴージャグ|ハッピージャグ|ウルトラミラクル|ミスタージャグ/u;
const OKISLO_MACHINE_PATTERN = /沖ドキ|ハナハナ|チバリヨ|ヤバチバ|南国育ち|花笠/u;
const ATYPE_MACHINE_PATTERN =
  /ハナビ|花火|サンダーV|タコスロ|クレアの秘宝伝|クランキー|バーサス|ディスクアップ|ニューパルサー|アレックス|ケロット|ドルアーガの塔|ハーレムエース|ガメラ|マタドール|ハイパーラッシュ|ファミスタ|マッピー|ボーナストリガー|BONUSTRIGGER|約束の扉|異世界かるてっとBT|^LBパチスロ|BT$/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function clamp01(value) {
  return clamp(value, 0, 1);
}

function smoothPos(value, halfPoint) {
  return value > 0 && halfPoint > 0 ? value / (value + halfPoint) : 0;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function normalizeMachineKey(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_\-]+/gu, "")
    .toUpperCase();
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function getWonderlandSueCMachineCategory(machineName) {
  const normalized = normalizeMachineKey(machineName);
  if (!normalized) {
    return "at";
  }
  if (JUGGLER_MACHINE_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (OKISLO_MACHINE_PATTERN.test(normalized)) {
    return "okislo";
  }
  if (ATYPE_MACHINE_PATTERN.test(normalized)) {
    return "atype";
  }
  return "at";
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
      rates.push({ setting, bb, rb });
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
  for (let i = 0; i < rates.length; i += 1) {
    const r = rates[i];
    const lv =
      bb * Math.log(r.bb) +
      (g - bb) * Math.log(1 - r.bb) +
      rb * Math.log(r.rb) +
      (g - rb) * Math.log(1 - r.rb);
    logValues[i] = lv;
    if (lv > maxLogValue) {
      maxLogValue = lv;
    }
  }
  if (!Number.isFinite(maxLogValue)) {
    return null;
  }

  let totalWeight = 0;
  let highWeight = 0;
  for (let i = 0; i < rates.length; i += 1) {
    const w = Math.exp(logValues[i] - maxLogValue);
    totalWeight += w;
    if (rates[i].setting >= 5) {
      highWeight += w;
    }
  }
  return Number.isFinite(totalWeight) && totalWeight > 0 ? highWeight / totalWeight : null;
}

function isHighContentRecord(entry, category, rates) {
  const { g, bb, rb, diff } = entry;
  if (category === "juggler") {
    if (g < 3000) {
      return false;
    }
    const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
    if (Number.isFinite(p56)) {
      return p56 >= 0.5;
    }
    const rbDen = rb > 0 ? g / rb : 9999;
    const combDen = bb + rb > 0 ? g / (bb + rb) : 9999;
    return rbDen <= 310 && combDen <= 145;
  }
  if (category === "atype") {
    if (g < 2500) {
      return false;
    }
    if (rates.length > 0) {
      const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
      return Number.isFinite(p56) && p56 >= 0.5;
    }
    const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 100;
    return diff >= 1500 || payout >= 106.0;
  }
  if (g < 2500) {
    return false;
  }
  const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 100;
  return diff >= 1500 || payout >= 106.0;
}

function sliceEffectiveHistory(rawHist, baseDateMs, cutoffMs, activeResetDate) {
  if (!Array.isArray(rawHist) || rawHist.length === 0) {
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
    if ((curr.ms - prev.ms) / MS_PER_DAY > GAP_RESET_DAYS) {
      break;
    }
    startIdx -= 1;
  }
  return rawHist.slice(startIdx);
}

function scoreWonderlandSueCCandidate(eff, category, volScale) {
  const hlen = eff.length;
  if (hlen === 0) {
    return 0;
  }

  const w1 = eff[hlen - 1];
  const s3Start = Math.max(0, hlen - 3);
  const s7Start = Math.max(0, hlen - 7);

  let d3 = 0;
  for (let i = s3Start; i < hlen; i += 1) {
    d3 += eff[i].diff;
  }

  let d7 = 0;
  let ld7 = 0;
  const n7 = hlen - s7Start;
  for (let i = s7Start; i < hlen; i += 1) {
    d7 += eff[i].diff;
    if (eff[i].diff < 0) {
      ld7 += 1;
    }
  }
  const ld7Rate = ld7 / Math.max(1, n7);

  let ls = 0;
  for (let i = hlen - 1; i >= 0; i -= 1) {
    if (eff[i].diff < 0) {
      ls += 1;
    } else {
      break;
    }
  }

  let ws = 0;
  for (let i = hlen - 1; i >= 0; i -= 1) {
    if (eff[i].diff > 0) {
      ws += 1;
    } else {
      break;
    }
  }

  let dsHc = 99;
  for (let k = 1; k <= hlen; k += 1) {
    if (eff[hlen - k].hc) {
      dsHc = k;
      break;
    }
  }
  const hc1 = w1.hc ? 1.0 : 0.0;
  const g1Hi = w1.g >= 6000 ? 1.0 : 0.0;

  if (category === "juggler") {
    let score =
      36.0 +
      28.0 * clamp01((ls - 1) / 4.0) +
      12.0 * clamp01((ld7Rate - 2 / 7) / (5 / 7)) +
      14.0 * clamp01(-d3 / 3000.0) +
      10.0 * smoothPos(-d7, 2500.0) -
      14.0 * clamp01((ws - 1) / 2.0) -
      8.0 * smoothPos(d7, 2500.0);
    if (hlen < 5) {
      score = 36.0 + (score - 36.0) * (hlen / 5.0) * 0.5;
    }
    return clamp(score, 0.0, 100.0);
  }

  if (category === "atype") {
    let score =
      38.0 +
      25.0 * clamp01((ls - 1) / 4.0) +
      12.0 * hc1 +
      8.0 * smoothPos(-d7, 2500.0) +
      4.0 * clamp01((ld7Rate - 2 / 7) / (5 / 7)) -
      10.0 * clamp01((ws - 1) / 2.0) -
      4.0 * smoothPos(d7, 2500.0);
    if (hlen < 5) {
      score = 38.0 + (score - 38.0) * (hlen / 5.0) * 0.5;
    }
    return clamp(score, 0.0, 100.0);
  }

  if (category === "okislo") {
    let score =
      24.0 +
      14.0 * clamp01((ls - 1) / 4.0) +
      8.0 * clamp01((ld7Rate - 2 / 7) / (5 / 7)) +
      8.0 * smoothPos(-d7, 2.0 * volScale) -
      8.0 * clamp01((ws - 1) / 2.0) -
      4.0 * hc1 -
      2.0 * smoothPos(d7, 2.5 * volScale);
    if (hlen < 5) {
      score = 24.0 + (score - 24.0) * (hlen / 5.0) * 0.5;
    }
    return clamp(score, 5.0, 54.0);
  }

  const rawAt =
    32.0 +
    40.0 * clamp01((ls - 1) / 6.0) +
    18.0 * clamp01((ld7Rate - 2 / 7) / (5 / 7)) +
    10.0 * smoothPos(-d7, 2.0 * volScale) +
    6.0 * clamp01((dsHc - 2) / 6.0) -
    12.0 * clamp01((ws - 1) / 2.0) -
    10.0 * hc1 -
    6.0 * g1Hi -
    2.0 * smoothPos(d7, 2.5 * volScale);
  let score = rawAt * (100.0 / 106.0);
  if (hlen < 5) {
    score = 30.0 + (score - 30.0) * (hlen / 5.0) * 0.5;
  }
  return clamp(score, 0.0, 100.0);
}

export function buildWonderlandSueCScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = WONDERLAND_SUE_C_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || WONDERLAND_SUE_C_HISTORY_WINDOW_DAYS,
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

  const resetDates = Array.isArray(config?.resetHistoryDates)
    ? config.resetHistoryDates
        .map((v) => String(v ?? "").trim())
        .filter((v) => /^\d{4}-\d{2}-\d{2}$/u.test(v))
        .sort()
    : [];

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
      slotMap.set(slotNumber, { date, ms: dateMs, slotNumber, g, bb, rb, diff });
    }
  }

  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, dateMap] of byMachineDate.entries()) {
    const category = getWonderlandSueCMachineCategory(machineName);
    const rates = extractValidSettingRates(getSettingEstimateDefinition(machineName));
    const machineDates = [...dateMap.keys()].sort();
    const machineMs = machineDates.map(parseIsoDateUtcMs);

    const slotHist = new Map();
    const dayVolBuckets = new Array(machineDates.length);
    for (let i = 0; i < machineDates.length; i += 1) {
      const slotMap = dateMap.get(machineDates[i]);
      let absDiffSum = 0;
      let count = 0;
      for (const rec of slotMap.values()) {
        absDiffSum += Math.abs(rec.diff);
        count += 1;
      }
      dayVolBuckets[i] = { ms: machineMs[i], absDiffSum, count };
    }

    let volHead = 0;
    let rollAbsSum = 0;
    let rollCount = 0;

    for (let i = 0; i < machineDates.length; i += 1) {
      const baseDate = machineDates[i];
      const baseMs = machineMs[i];
      const cutoffMs = baseMs - (normalizedWindowDays - 1) * MS_PER_DAY;
      const volCutoffMs = baseMs - (VOL_WINDOW_DAYS - 1) * MS_PER_DAY;

      rollAbsSum += dayVolBuckets[i].absDiffSum;
      rollCount += dayVolBuckets[i].count;
      while (volHead <= i && dayVolBuckets[volHead].ms < volCutoffMs) {
        rollAbsSum -= dayVolBuckets[volHead].absDiffSum;
        rollCount -= dayVolBuckets[volHead].count;
        volHead += 1;
      }
      const volScale =
        rollCount >= MIN_VOL_SAMPLES
          ? Math.max(MIN_VOL_SCALE, rollAbsSum / rollCount)
          : DEFAULT_VOL_SCALE;

      let activeResetDate = null;
      for (const rd of resetDates) {
        if (rd <= baseDate) {
          activeResetDate = rd;
        }
      }

      const slotMap = dateMap.get(baseDate);
      for (const [slotNumber, rec] of slotMap.entries()) {
        const enriched = {
          ...rec,
          hc: isHighContentRecord(rec, category, rates),
        };
        let hist = slotHist.get(slotNumber);
        if (!hist) {
          hist = [];
          slotHist.set(slotNumber, hist);
        }
        hist.push(enriched);
        while (hist.length > 0 && hist[0].ms < cutoffMs) {
          hist.shift();
        }
      }

      if (!targetDates.has(baseDate)) {
        continue;
      }

      const targetDateMap = scoreByDate.get(baseDate);
      for (const slotNumber of slotMap.keys()) {
        const rawHist = slotHist.get(slotNumber);
        const eff = sliceEffectiveHistory(rawHist, baseMs, cutoffMs, activeResetDate);
        if (eff.length === 0) {
          continue;
        }
        const score = scoreWonderlandSueCCandidate(eff, category, volScale);
        targetDateMap.set(buildCandidateKey(machineName, slotNumber), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateWonderlandSueCHuntScore(metrics, context = {}) {
  const scoreMap = context?.wonderlandSueCScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
