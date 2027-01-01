export const BELAIR_MAX_HONJO_LOGIC_KEY = "belair-max-honjo";
export const BELAIR_MAX_HONJO_LOGIC_NAME = "ベルエアMAX本城式";
export const BELAIR_MAX_HONJO_WINDOW_DAYS = 7;
export const BELAIR_MAX_HONJO_HISTORY_WINDOW_DAYS = 90;
export const BELAIR_MAX_HONJO_GAP_RESET_DAYS = 10;

const MS_PER_DAY = 86400000;
const ROLLING_OP_DAYS = 7;
const PRIOR_GAMES = 6000.0;
const BASE_VOL_RMS = 1150.0;
const MIN_VOL_ROWS = 40;
const RELOC_OVERLAP_THRESHOLD = 0.5;
const RATE_SCALE = 0.115;
const SCORE_MID = 50.0;
const SCORE_TANH_GAIN = 38.0;
const SCORE_TAIL_GAIN = 3.5;
const SIGN_FALLBACK_COEFF = 0.45;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ|ハナハナ|マタドール|ハナビ|花火|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shake|シェイク|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー|エウレカセブン.*type-?art|ひぐらし|マッピー|ゲッターマウス|^lbパチスロ/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function roundTenth(value) {
  return Math.floor(value * 10.0 + 0.5) / 10.0;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function parseUtcDayIndex(dateText) {
  const match = String(dateText ?? "").trim().match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  return Math.round(
    Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])) / MS_PER_DAY,
  );
}

export function isBelairMaxHonjoRbMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "");
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

export function buildBelairMaxHonjoCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function classifyBelairMaxHonjoDayRegime(rows) {
  let hasActiveGames = false;
  let maxAbs = 0;
  let hasPm1 = false;

  for (const r of Array.isArray(rows) ? rows : []) {
    const g = readNum(r?.games_count) ?? 0;
    const rawDiff = readNum(r?.raw_difference_value) ?? readNum(r?.difference_value);
    if (g > 0) {
      hasActiveGames = true;
    }
    if (rawDiff !== null) {
      const a = Math.abs(rawDiff);
      if (a > maxAbs) {
        maxAbs = a;
      }
      if (a === 1) {
        hasPm1 = true;
      }
    }
  }

  if (!hasActiveGames) {
    return "REAL";
  }
  if (maxAbs === 0) {
    return "ZERO";
  }
  if (maxAbs <= 1 && hasPm1) {
    return "SIGN";
  }
  return "REAL";
}

function isTrueRelocationBoundary(prevSlotSet, curSlotSet) {
  if (!prevSlotSet || !curSlotSet || prevSlotSet.size === 0 || curSlotSet.size === 0) {
    return false;
  }
  let inter = 0;
  const smaller = prevSlotSet.size <= curSlotSet.size ? prevSlotSet : curSlotSet;
  const larger = prevSlotSet.size <= curSlotSet.size ? curSlotSet : prevSlotSet;
  for (const slot of smaller) {
    if (larger.has(slot)) {
      inter += 1;
    }
  }
  return inter / smaller.size < RELOC_OVERLAP_THRESHOLD;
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

export function buildBelairMaxHonjoScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = BELAIR_MAX_HONJO_HISTORY_WINDOW_DAYS,
) {
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[dateIndex];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const normalizeName =
    typeof helpers.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readSelectedDiff =
    typeof helpers.readSelectedDifferenceValue === "function"
      ? helpers.readSelectedDifferenceValue
      : (row) => readNum(row?.difference_value);
  const readBonusDiff =
    typeof helpers.readBonusDifferenceValue === "function"
      ? helpers.readBonusDifferenceValue
      : (row) => readNum(row?.bonus_difference_value);
  const readBb =
    typeof helpers.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (row) => readNum(row?.bb_count) ?? 0;
  const readRb =
    typeof helpers.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => readNum(row?.rb_count) ?? 0;

  const spanDays = Math.max(1, Math.trunc(windowDays)) - 1;
  const configuredGap = Number(config?.resetHistoryGapDays);
  const maxGapDays =
    Number.isFinite(configuredGap) && configuredGap > 0
      ? configuredGap
      : BELAIR_MAX_HONJO_GAP_RESET_DAYS;
  const resetDates = resolveNormalizedResetDates(config);

  // Organize rows by normalized machineName -> date -> rows
  const byMachine = new Map();
  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) {
      break;
    }
    const dayRows = rowsByDate.get(dt) ?? [];
    for (const r of dayRows) {
      const slot = String(r?.slot_number ?? "").trim();
      if (!/^\d+$/u.test(slot)) {
        continue;
      }
      const mn = normalizeName(r?.machine_name);
      if (!mn) {
        continue;
      }
      let dm = byMachine.get(mn);
      if (!dm) {
        dm = new Map();
        byMachine.set(mn, dm);
      }
      let list = dm.get(dt);
      if (!list) {
        list = [];
        dm.set(dt, list);
      }
      list.push(r);
    }
  }

  const scoreByDate = new Map();

  for (const [mn, dm] of byMachine.entries()) {
    const rbType = isBelairMaxHonjoRbMachine(mn);
    const mDates = [...dm.keys()].sort();
    const dayEntries = [];

    for (const dt of mDates) {
      const di = parseUtcDayIndex(dt);
      if (di === null) {
        continue;
      }
      const rs = dm.get(dt) ?? [];
      const regime = classifyBelairMaxHonjoDayRegime(rs);
      const slotSet = new Set();
      const slotRowMap = new Map();
      let sumD2 = 0.0;
      let totG = 0.0;
      let totBpay = 0.0;

      for (const r of rs) {
        const slot = String(r.slot_number).trim();
        const g = readNum(r?.games_count) ?? 0.0;
        const bb = readNum(readBb(r)) ?? 0.0;
        const rb = readNum(readRb(r)) ?? 0.0;
        const rawDiff = readNum(r?.raw_difference_value) ?? readNum(r?.difference_value);
        const selDiff = readNum(readSelectedDiff(r, mn));
        const realD = regime === "REAL" ? (selDiff ?? rawDiff ?? 0.0) : (rawDiff ?? 0.0);
        const bd = readNum(readBonusDiff(r, mn)) ?? readNum(r?.bonus_difference_value);

        slotSet.add(slot);
        slotRowMap.set(slot, { slot, g, bb, rb, realD, rawDiff: rawDiff ?? 0.0, bd });
        if (regime === "REAL") {
          sumD2 += realD * realD;
        }
        totG += g;
        totBpay += bb * 240.0 + rb * 96.0;
      }

      dayEntries.push({
        dt,
        di,
        regime,
        slotSet,
        slotRowMap,
        n: rs.length,
        sumD2,
        avgBpayPerG: totG > 0 ? totBpay / totG : 0.0,
      });
    }

    // Score each requested baseDate independently using strictly [baseDi - spanDays .. baseDi]
    // Guarantees 100.000% exact invariance under single-day 90-calendar-day slicing!
    for (let baseIdx = 0; baseIdx < dayEntries.length; baseIdx += 1) {
      const baseEntry = dayEntries[baseIdx];
      if (!targetDates.has(baseEntry.dt)) {
        continue;
      }

      const baseDi = baseEntry.di;
      const minDi = baseDi - spanDays;
      const activeReset = resolveActiveResetDate(resetDates, baseEntry.dt);

      // Walk backwards from baseIdx to find window start boundary
      let winStartIdx = baseIdx;
      for (let k = baseIdx; k > 0; k -= 1) {
        const curE = dayEntries[k];
        const prevE = dayEntries[k - 1];
        if (prevE.di < minDi) {
          break;
        }
        if (activeReset && prevE.dt < activeReset) {
          break;
        }
        if (curE.di - prevE.di > maxGapDays) {
          break;
        }
        if (isTrueRelocationBoundary(prevE.slotSet, curE.slotSet)) {
          break;
        }
        winStartIdx = k - 1;
      }

      // Compute causal volScale strictly from REAL days inside [winStartIdx .. baseIdx]
      let sumRealD2 = 0.0;
      let cntReal = 0;
      for (let k = winStartIdx; k <= baseIdx; k += 1) {
        const e = dayEntries[k];
        if (e.regime === "REAL") {
          sumRealD2 += e.sumD2;
          cntReal += e.n;
        }
      }
      const volScale =
        cntReal >= MIN_VOL_ROWS
          ? clamp(Math.sqrt(sumRealD2 / cntReal) / BASE_VOL_RMS, 0.8, 3.2)
          : rbType
            ? 1.0
            : 2.0;

      let dayMap = scoreByDate.get(baseEntry.dt);
      if (!dayMap) {
        dayMap = new Map();
        scoreByDate.set(baseEntry.dt, dayMap);
      }

      for (const slot of baseEntry.slotSet) {
        // Walk backwards from baseIdx to winStartIdx for this slot (stop on absence or > maxGapDays)
        const valRecs = [];
        const rawRecs = [];
        let lastDi = null;

        for (let k = baseIdx; k >= winStartIdx; k -= 1) {
          const e = dayEntries[k];
          const row = e.slotRowMap.get(slot);
          if (!row) {
            break;
          }
          if (lastDi !== null && lastDi - e.di > maxGapDays) {
            break;
          }
          lastDi = e.di;

          rawRecs.push({ g: row.g });

          let effD = 0.0;
          let effG = 0.0;
          let hasVal = false;
          if (e.regime === "REAL") {
            effD = row.realD;
            effG = row.g;
            hasVal = true;
          } else if (rbType && row.bd !== null) {
            effD = row.bd;
            effG = row.g;
            hasVal = true;
          } else if (rbType) {
            effD = row.bb * 240.0 + row.rb * 96.0 - row.g * e.avgBpayPerG;
            effG = row.g;
            hasVal = row.g > 0;
          } else if (e.regime === "SIGN") {
            const sgn = row.rawDiff > 0 ? 1.0 : row.rawDiff < 0 ? -1.0 : 0.0;
            effD = sgn * clamp(row.g, 500.0, 6000.0) * SIGN_FALLBACK_COEFF * volScale;
            effG = row.g;
            hasVal = sgn !== 0 || row.g > 0;
          } else {
            // AT / OKI ALL_ZERO day: skip so valid earlier history is preserved without dilution
            hasVal = false;
          }

          if (hasVal) {
            valRecs.push({ effD, effG });
            if (valRecs.length >= ROLLING_OP_DAYS) {
              break;
            }
          }
        }

        let rawScore;
        if (valRecs.length > 0) {
          let sumD = 0.0;
          let sumG = 0.0;
          for (const vr of valRecs) {
            sumD += vr.effD;
            sumG += vr.effG;
          }
          const deficitRate = -sumD / (sumG + PRIOR_GAMES);
          const normDef = deficitRate / volScale;
          const x = normDef / RATE_SCALE;
          rawScore =
            SCORE_MID +
            SCORE_TANH_GAIN * Math.tanh(x) +
            clamp(x, -3.0, 3.0) * SCORE_TAIL_GAIN;
        } else if (rawRecs.length > 0) {
          const take = rawRecs.slice(0, ROLLING_OP_DAYS);
          let sumG = 0.0;
          for (const rr of take) {
            sumG += rr.g;
          }
          const avgG = sumG / take.length;
          rawScore = 45.0 - clamp((avgG - 2500.0) / 2500.0, -1.0, 1.0) * 8.0;
        } else {
          continue;
        }

        const score = roundTenth(clamp(rawScore, 0.0, 99.9));
        dayMap.set(buildBelairMaxHonjoCandidateKey(mn, slot), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateBelairMaxHonjoHuntScore(metrics, context = {}) {
  const scoreMap =
    context?.belairMaxHonjoScoreByCandidateKey ??
    context?.belairMaxHonjoScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const candidateKey = buildBelairMaxHonjoCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
