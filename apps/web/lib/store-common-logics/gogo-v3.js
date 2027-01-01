export const GOGO_V3_LOGIC_KEY = "gogo-v3";
export const GOGO_V3_LOGIC_NAME = "GOGO式v3";
export const GOGO_V3_WINDOW_DAYS = 7;
export const GOGO_V3_HISTORY_WINDOW_DAYS = 90;
export const GOGO_V3_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;
const BASE_VOL_RMS = 1350.0;
const MAX_SLOT_HISTORY_DAYS = 30;
const RELOC_JACCARD_THRESHOLD = 0.5;

const WEIGHT_D30 = 36.0;
const SCALE_D30 = 10000.0;
const WEIGHT_A30 = 12.0;
const SCALE_A30 = 90.0;
const PRIOR_G_30 = 18000.0;
const WEIGHT_AVGG7 = 6.0;
const WEIGHT_LD30 = 5.0;
const WEIGHT_REP7 = 4.0;
const REP7_LO = 1000.0;
const REP7_SPAN = 3000.0;
const WEIGHT_RB1 = 5.0;
const WEIGHT_UNF = 4.0;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ|ハナハナ|マタドール|ハナビ|花火|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shake|シェイク|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー|エウレカセブン.*type-?art|ひぐらし|マッピー|ゲッターマウス|^lbパチスロ/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function zBinomial(count, games, probability) {
  if (!(games > 0) || !(probability > 0) || !(probability < 1)) {
    return 0.0;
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
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoDateUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(laterDate, earlierDate) {
  const a = parseIsoDateUtcMs(laterDate);
  const b = parseIsoDateUtcMs(earlierDate);
  if (a === null || b === null) {
    return null;
  }
  return Math.round((a - b) / MS_PER_DAY);
}

function roundTenth(value) {
  return Math.round(value * 10) / 10;
}

export function isGogoV3RbMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "");
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

export function buildGogoV3CandidateKey(machineName, slotNumber) {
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

function isRelocationBoundary(prevSlotMap, curSlotMap) {
  if (!prevSlotMap || !curSlotMap || prevSlotMap.size === 0 || curSlotMap.size === 0) {
    return false;
  }
  let inter = 0;
  for (const slot of curSlotMap.keys()) {
    if (prevSlotMap.has(slot)) {
      inter += 1;
    }
  }
  const union = prevSlotMap.size + curSlotMap.size - inter;
  return union > 0 && inter / union < RELOC_JACCARD_THRESHOLD;
}

export function computeGogoV3SlotScore(hist, machineStats) {
  const n30 = hist.length;
  if (n30 === 0) {
    return 46.0;
  }

  const { rbMode, vs, pRb } = machineStats;

  let g30 = 0.0;
  let d30 = 0.0;
  let loss30 = 0;
  let g7 = 0.0;
  let d7 = 0.0;
  const n7 = Math.min(7, n30);

  for (let i = 0; i < n30; i += 1) {
    const r = hist[i];
    g30 += r.games;
    d30 += r.diff;
    if (r.diff < 0) {
      loss30 += 1;
    }
    if (i < n7) {
      g7 += r.games;
      d7 += r.diff;
    }
  }

  const r1 = hist[0];
  const g1 = r1.games;
  const d1 = r1.diff;
  const rb1 = r1.rb;

  const d30s = d30 / vs;
  const a30s = ((d30 / (g30 + PRIOR_G_30)) * 1000.0) / vs;
  const d7s = d7 / vs;
  const d1s = d1 / vs;
  const avgg7 = g7 / n7;
  const ld30 = loss30 / n30;

  let z =
    WEIGHT_D30 * Math.tanh(-d30s / SCALE_D30) +
    WEIGHT_A30 * Math.tanh(-a30s / SCALE_A30) +
    WEIGHT_AVGG7 * clamp((avgg7 - 3000.0) / 3000.0, -0.5, 1.0) +
    WEIGHT_LD30 * ((ld30 - 0.5) * 2.0);

  if (d7s > REP7_LO) {
    z -= WEIGHT_REP7 * clamp((d7s - REP7_LO) / REP7_SPAN, 0.0, 1.0);
  }

  if (rbMode) {
    const zRb1 = zBinomial(rb1, g1, pRb);
    const g1Tr = clamp(g1 / 3000.0, 0.0, 1.0);
    const unf1 =
      clamp((600.0 - d1s) / 1400.0, 0.0, 1.0) *
      Math.tanh(Math.max(0.0, zRb1) / 1.5) *
      g1Tr;
    const fired1 =
      clamp((d1s - 400.0) / 1800.0, 0.0, 1.0) *
      Math.tanh(Math.max(0.0, -zRb1) / 1.2) *
      g1Tr;
    z += WEIGHT_RB1 * Math.tanh(zRb1 / 1.8) + WEIGHT_UNF * (unf1 - 0.6 * fired1);
  }

  const ramp = 0.7 + 0.3 * Math.min(1.0, n30 / 10.0);
  const raw = 46.0 + z * ramp * 0.72;
  return roundTenth(clamp(raw, 0.0, 99.0));
}

export function buildGogoV3ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = GOGO_V3_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || GOGO_V3_HISTORY_WINDOW_DAYS,
  );
  const gapResetDays =
    Number.isFinite(Number(config?.resetHistoryGapDays)) &&
    Number(config.resetHistoryGapDays) > 0
      ? Number(config.resetHistoryGapDays)
      : GOGO_V3_GAP_RESET_DAYS;
  const resetDates = resolveNormalizedResetDates(config);

  const targetDates = new Set();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[idx];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }

  const scoreByDate = new Map();
  for (const dt of targetDates) {
    scoreByDate.set(dt, new Map());
  }
  if (targetDates.size === 0) {
    return scoreByDate;
  }

  const hasMeaningful =
    typeof helpers?.hasMeaningfulResult === "function"
      ? helpers.hasMeaningfulResult
      : () => true;
  const normalizeName =
    typeof helpers?.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers?.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => Number(row?.difference_value);
  const readBb =
    typeof helpers?.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (row) => Number(row?.bb_count || 0);
  const readRb =
    typeof helpers?.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => Number(row?.rb_count || 0);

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
      const machineName = normalizeName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      const diffRaw = readDiff(row, machineName);
      if (!Number.isFinite(diffRaw)) {
        continue;
      }
      const gamesRaw = Number(row?.games_count);
      const bbRaw = Number(readBb(row));
      const rbRaw = Number(readRb(row));

      let entry = machineDataByName.get(machineName);
      if (!entry) {
        entry = { dates: [], slotsByDate: new Map() };
        machineDataByName.set(machineName, entry);
      }
      let slotMap = entry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        entry.slotsByDate.set(date, slotMap);
        entry.dates.push(date);
      }
      slotMap.set(slotNumber, {
        date,
        slotNumber,
        games: Number.isFinite(gamesRaw) ? gamesRaw : 0,
        diff: diffRaw,
        bb: Number.isFinite(bbRaw) ? bbRaw : 0,
        rb: Number.isFinite(rbRaw) ? rbRaw : 0,
      });
    }
  }

  for (const [machineName, entry] of machineDataByName.entries()) {
    const { dates: mDates, slotsByDate } = entry;
    const rbMode = isGogoV3RbMachine(machineName);

    const dailyBuckets = mDates.map((d) => {
      const sm = slotsByDate.get(d);
      let n = 0;
      let g = 0.0;
      let d2 = 0.0;
      let rb = 0.0;
      for (const r of sm.values()) {
        n += 1;
        g += r.games;
        d2 += r.diff * r.diff;
        rb += r.rb;
      }
      return { n, g, d2, rb };
    });

    const relocFlags = new Array(mDates.length).fill(false);
    for (let idx = 1; idx < mDates.length; idx += 1) {
      relocFlags[idx] = isRelocationBoundary(
        slotsByDate.get(mDates[idx - 1]),
        slotsByDate.get(mDates[idx]),
      );
    }

    for (let di = 0; di < mDates.length; di += 1) {
      const baseDate = mDates[di];
      if (!targetDates.has(baseDate)) {
        continue;
      }

      const minCalDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
      const activeResetDate = resolveActiveResetDate(resetDates, baseDate);

      // Causal 90-calendar-day machine baseline (volatility RMS & RB rate)
      let accN = 0;
      let accG = 0.0;
      let accD2 = 0.0;
      let accRb = 0.0;
      for (let j = di; j >= 0; j -= 1) {
        if (minCalDate && mDates[j] < minCalDate) {
          break;
        }
        if (activeResetDate && mDates[j] < activeResetDate) {
          break;
        }
        const b = dailyBuckets[j];
        accN += b.n;
        accG += b.g;
        accD2 += b.d2;
        accRb += b.rb;
      }
      const rms = accN >= 10 ? Math.sqrt(accD2 / accN) : BASE_VOL_RMS;
      const vs = rbMode ? 1.0 : clamp(rms / BASE_VOL_RMS, 1.0, 3.5);
      const pRb = accG > 0 ? accRb / accG : 0.003;
      const machineStats = { rbMode, vs, pRb };

      // History window start boundary (90 cal days, gap > gapResetDays, relocation, explicit resetDate)
      let winStartIdx = di;
      while (winStartIdx > 0) {
        const prevD = mDates[winStartIdx - 1];
        if (minCalDate && prevD < minCalDate) {
          break;
        }
        if (activeResetDate && prevD < activeResetDate) {
          break;
        }
        if (relocFlags[winStartIdx]) {
          break;
        }
        const gap = diffCalendarDays(mDates[winStartIdx], prevD);
        if (gap !== null && gap > gapResetDays) {
          break;
        }
        winStartIdx -= 1;
      }

      const dayOut = scoreByDate.get(baseDate);
      const todaySlotMap = slotsByDate.get(baseDate);

      for (const slotNumber of todaySlotMap.keys()) {
        const hist = [];
        for (let j = di; j >= winStartIdx; j -= 1) {
          const rec = slotsByDate.get(mDates[j]).get(slotNumber);
          if (!rec) {
            break;
          }
          hist.push(rec);
          if (hist.length >= MAX_SLOT_HISTORY_DAYS) {
            break;
          }
        }
        const sc = computeGogoV3SlotScore(hist, machineStats);
        dayOut.set(buildGogoV3CandidateKey(machineName, slotNumber), sc);
      }
    }
  }

  return scoreByDate;
}

export function calculateGogoV3HuntScore(metrics, context = {}) {
  const scoreMap =
    context?.gogoV3ScoreByCandidateKey ??
    context?.gogoV3ScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildGogoV3CandidateKey(metrics?.machineName, metrics?.slotNumber);
  const sc = scoreMap.get(key);
  return Number.isFinite(sc) ? sc : null;
}
