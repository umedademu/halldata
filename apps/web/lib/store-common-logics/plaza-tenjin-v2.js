export const PLAZA_TENJIN_V2_LOGIC_KEY = "plaza-tenjin-v2";
export const PLAZA_TENJIN_V2_LOGIC_NAME = "プラザ天神式v2";
export const PLAZA_TENJIN_V2_WINDOW_DAYS = 7;
export const PLAZA_TENJIN_V2_HISTORY_WINDOW_DAYS = 90;
export const PLAZA_TENJIN_V2_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const NEO_AIM_VOL_RMS = 1350.0;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const REAL_RB_PATTERN =
  /ハナハナ|マタドール|ハナビ|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|shakebonustrigger|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|タコスロ|ボーナストリガー|^lbパチスロ/iu;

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
  return (
    (count - games * probability) /
    Math.sqrt(Math.max(1.0, games * probability * (1.0 - probability)))
  );
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
}

export function isPlazaTenjinV2RbMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "");
  return (
    Boolean(normalized) &&
    (JUGGLER_PATTERN.test(normalized) || REAL_RB_PATTERN.test(normalized))
  );
}

export function buildPlazaTenjinV2CandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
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

function computeCausalBaseline(
  dailyBuckets,
  machineDates,
  machineDateMs,
  dateIndex,
  activeResetDate,
  windowDays,
) {
  const baseMs = machineDateMs[dateIndex];
  const maxSpanMs = (windowDays - 1) * MS_PER_DAY;
  let accN = 0;
  let accG = 0;
  let accD2 = 0;
  let accBb = 0;
  let accRb = 0;
  let accBbPos = 0;
  let accRbPos = 0;

  for (let j = dateIndex; j >= 0; j -= 1) {
    if (baseMs - machineDateMs[j] > maxSpanMs) {
      break;
    }
    if (activeResetDate && machineDates[j] < activeResetDate) {
      break;
    }
    const b = dailyBuckets[j];
    accN += b.n;
    accG += b.g;
    accD2 += b.d2;
    accBb += b.bb;
    accRb += b.rb;
    accBbPos += b.bbPos;
    accRbPos += b.rbPos;
  }

  const rms = accN >= 10 ? Math.sqrt(accD2 / accN) : NEO_AIM_VOL_RMS;
  const volRms = clamp(rms / NEO_AIM_VOL_RMS, 1.0, 3.0);
  const pBb = accG > 0 ? accBb / accG : 0;
  const pRb = accG > 0 ? accRb / accG : 0;
  const bbRatio = accN > 0 ? accBbPos / accN : 0;
  const rbRatio = accN > 0 ? accRbPos / accN : 0;

  return { volRms, pBb, pRb, bbRatio, rbRatio };
}

function scoreMachineDate(machineName, rbMode, baseline, slotMap, targetDateMap) {
  const pBb = baseline.pBb > 0 ? baseline.pBb : 0.0038;
  const pRb = baseline.pRb > 0 ? baseline.pRb : 0.0030;
  const vs = rbMode ? 1.0 : baseline.volRms;

  let hitMode = "none";
  if (!rbMode) {
    if (baseline.bbRatio >= 0.65 && baseline.rbRatio >= 0.65) {
      hitMode = "bb_out_rb_cnt";
    } else if (baseline.rbRatio >= 0.5) {
      hitMode = "rb_only";
    } else if (baseline.bbRatio >= 0.5) {
      hitMode = "bb_only";
    }
  }

  for (const [slotNumber, rec] of slotMap.entries()) {
    const g1 = rec.games;
    const d1 = rec.diff;
    const bb1 = rec.bb;
    const rb1 = rec.rb;
    let rawVal = 45.0;

    if (rbMode) {
      const a1 = (d1 / (g1 + 800.0)) * 1000.0;
      const cD1 =
        44.0 *
        (scaleValue(-d1, 0.0, 3000.0, 1.0) - 0.38 * scaleValue(d1, 200.0, 2200.0, 1.0));
      const cA1 =
        22.0 *
        (scaleValue(-a1, 0.0, 580.0, 1.0) - 0.38 * scaleValue(a1, 0.0, 380.0, 1.0));
      const zBb1 = zBinomial(bb1, g1, pBb);
      const zRb1 = zBinomial(rb1, g1, pRb);
      const cBb1 = 16.0 * Math.tanh(-zBb1 / 1.8);
      const g1Tr = clamp(g1 / 3000.0, 0.0, 1.0);
      const unf =
        clamp((600.0 - d1) / 1400.0, 0.0, 1.0) *
        Math.tanh(Math.max(0.0, zRb1) / 1.4) *
        g1Tr;
      const fired =
        clamp((d1 - 200.0) / 1800.0, 0.0, 1.0) *
        Math.tanh(Math.max(0.0, -zRb1) / 1.2) *
        g1Tr;
      const cUnf = 16.0 * (unf - 0.75 * fired);
      let z = cD1 + cA1 + cBb1 + cUnf;
      if (g1 === 0) {
        z -= 10.0;
      }
      rawVal = 45.0 + z * 0.48;
    } else {
      const d1s = d1 / vs;
      const a1s = ((d1 / (g1 + 1600.0)) * 1000.0) / vs;
      const cD1 =
        46.0 *
        (scaleValue(-d1s, 0.0, 3200.0, 1.0) - 0.35 * scaleValue(d1s, 400.0, 2500.0, 1.0));
      const cDeep = 8.0 * scaleValue(-d1s, 1000.0, 3200.0, 1.0);
      const cA1 =
        24.0 *
        (scaleValue(-a1s, 0.0, 580.0, 1.0) - 0.35 * scaleValue(a1s, 0.0, 380.0, 1.0));
      let cHit = 0.0;
      let cUnf = 0.0;
      if (hitMode !== "none") {
        let h1o = 0;
        let po = 0;
        let h1c = 0;
        let pc = 0;
        if (hitMode === "bb_out_rb_cnt") {
          h1o = bb1;
          po = pBb;
          h1c = rb1;
          pc = pRb;
        } else if (hitMode === "rb_only") {
          h1o = rb1;
          po = pRb;
          h1c = rb1;
          pc = pRb;
        } else {
          h1o = bb1;
          po = pBb;
          h1c = bb1;
          pc = pBb;
        }
        const z1 = zBinomial(h1o, g1, po);
        const zCnt1 = zBinomial(h1c, g1, pc);
        cHit = 12.0 * Math.tanh(-z1 / 1.8);
        const g1Tr = clamp(g1 / 2500.0, 0.0, 1.0);
        const unf =
          clamp((500.0 - d1s) / 1500.0, 0.0, 1.0) *
          Math.tanh(Math.max(0.0, zCnt1) / 1.5) *
          g1Tr;
        const fired =
          clamp((d1s - 1000.0) / 1800.0, 0.0, 1.0) *
          Math.tanh(Math.max(0.0, -zCnt1) / 1.2) *
          g1Tr;
        cUnf = 5.0 * (unf - 0.6 * fired);
      }
      let z = cD1 + cDeep + cA1 + cHit + cUnf;
      if (g1 === 0) {
        z -= 10.0;
      }
      rawVal = 45.0 + z * 0.45;
    }

    const finalScore = Math.round(clamp(rawVal, 0.0, 99.0) * 10) / 10;
    targetDateMap.set(buildPlazaTenjinV2CandidateKey(machineName, slotNumber), finalScore);
  }
}

export function buildPlazaTenjinV2ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = PLAZA_TENJIN_V2_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || PLAZA_TENJIN_V2_HISTORY_WINDOW_DAYS,
  );
  const resetDates = resolveNormalizedResetDates(config);

  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const d = businessDates[dateIndex];
    if (d) {
      targetDates.add(d);
      if (!maxTargetDate || d > maxTargetDate) {
        maxTargetDate = d;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const hasMeaningful =
    typeof helpers?.hasMeaningfulResult === "function" ? helpers.hasMeaningfulResult : () => true;
  const normMachine =
    typeof helpers?.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (v) => String(v ?? "").trim();
  const readDiff =
    typeof helpers?.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (r) => Number(r?.difference_value);
  const readBb =
    typeof helpers?.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (r) => Number(r?.bb_count || 0);
  const readRb =
    typeof helpers?.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (r) => Number(r?.rb_count || 0);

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
      if (!hasMeaningful(row)) {
        continue;
      }
      const machineName = normMachine(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      let entry = machineDataByName.get(machineName);
      if (!entry) {
        entry = { dates: [], dateMs: [], slotsByDate: new Map() };
        machineDataByName.set(machineName, entry);
      }
      let slotMap = entry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        entry.slotsByDate.set(date, slotMap);
        entry.dates.push(date);
        entry.dateMs.push(parseIsoDateUtcMs(date));
      }
      const g = Number(row?.games_count);
      const d = readDiff(row, machineName);
      const bb = Number(readBb(row));
      const rb = Number(readRb(row));
      slotMap.set(slotNumber, {
        games: Number.isFinite(g) ? g : 0,
        diff: Number.isFinite(d) ? d : 0,
        bb: Number.isFinite(bb) ? bb : 0,
        rb: Number.isFinite(rb) ? rb : 0,
      });
    }
  }

  const scoreByDate = new Map();
  for (const d of targetDates) {
    scoreByDate.set(d, new Map());
  }

  // 台採点自体は前日1日完結のため空白またぎ・移設による過去台履歴汚染が構造上ゼロ。
  // 機種固有スペック推定（因果90暦日ベースライン）は90暦日窓を維持し、店舗設定側へ resetHistoryGapDays=14 を付与する。
  for (const [machineName, entry] of machineDataByName.entries()) {
    const { dates: machineDates, dateMs: machineDateMs, slotsByDate } = entry;
    const rbMode = isPlazaTenjinV2RbMachine(machineName);
    const dailyBuckets = machineDates.map((d) => {
      const slotMap = slotsByDate.get(d);
      let n = 0;
      let g = 0;
      let d2 = 0;
      let bb = 0;
      let rb = 0;
      let bbPos = 0;
      let rbPos = 0;
      for (const rec of slotMap.values()) {
        n += 1;
        g += rec.games;
        d2 += rec.diff * rec.diff;
        bb += rec.bb;
        rb += rec.rb;
        if (rec.bb > 0) bbPos += 1;
        if (rec.rb > 0) rbPos += 1;
      }
      return { n, g, d2, bb, rb, bbPos, rbPos };
    });

    for (let di = 0; di < machineDates.length; di += 1) {
      const baseDate = machineDates[di];
      if (!targetDates.has(baseDate)) {
        continue;
      }
      const activeResetDate = resolveActiveResetDate(resetDates, baseDate);
      const baseline = computeCausalBaseline(
        dailyBuckets,
        machineDates,
        machineDateMs,
        di,
        activeResetDate,
        normalizedWindowDays,
      );
      scoreMachineDate(
        machineName,
        rbMode,
        baseline,
        slotsByDate.get(baseDate),
        scoreByDate.get(baseDate),
      );
    }
  }

  return scoreByDate;
}

export function calculatePlazaTenjinV2HuntScore(metrics, context = {}) {
  const scoreMap =
    context?.plazaTenjinV2ScoreByCandidateKey ??
    context?.plazaTenjinV2ScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildPlazaTenjinV2CandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
