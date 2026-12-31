export const ESPACE_600_KUKO_LOGIC_KEY = "espace-600-kuko";
export const ESPACE_600_KUKO_LOGIC_NAME = "Eスペース600空港式";
export const ESPACE_600_KUKO_WINDOW_DAYS = 7;
export const ESPACE_600_KUKO_HISTORY_WINDOW_DAYS = 90;
export const ESPACE_600_KUKO_GAP_RESET_DAYS = 14;

const MAX_SLOT_HISTORY_DAYS = 30;
const BASE_SCORE = 40;
const SHORT_HISTORY_CAP = 58;
const MS_PER_DAY = 86400000;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const OKISLO_PATTERN =
  /沖ドキ|ハナハナ|チバリヨ|オキドキ|南国育ち|キンハナ|ニューキン/u;
const NORMAL_ATYPE_PATTERN =
  /ハナビ|花火|バーサス|ディスクアップ|サンダーV|クランキー|タコスロ|パルサー|アレックス|ファミスタ|ハイパーラッシュ|マッピー|ひぐらし|ガメラ|ワードオブライツ|クレアの秘宝伝|エヴァ.*約束|ヱヴァ.*約束|SHAKEBONUSTRIGGER|ボーナストリガー|ケロット|^LBパチスロ/iu;

const SKIP49_DIGIT_MAP = { 0: 0, 1: 1, 2: 2, 3: 3, 5: 4, 6: 5, 7: 6, 8: 7 };

function clamp(v, lo, hi) {
  return Math.min(hi, Math.max(lo, v));
}

function normalizeMachineKey(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "")
    .toUpperCase();
}

export function classifyEspace600KukoCategory(machineName) {
  const norm = normalizeMachineKey(machineName);
  if (!norm) return "AT";
  if (JUGGLER_PATTERN.test(norm)) return "JUG";
  if (OKISLO_PATTERN.test(norm)) return "OKI";
  if (NORMAL_ATYPE_PATTERN.test(norm)) return "A";
  return "AT";
}

function parseIsoDateUtcMs(dateText) {
  const m = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) return null;
  const ms = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  return Number.isFinite(ms) ? ms : null;
}

function diffCalendarDays(laterDate, earlierDate) {
  const a = parseIsoDateUtcMs(laterDate);
  const b = parseIsoDateUtcMs(earlierDate);
  if (a === null || b === null) return null;
  return Math.round((a - b) / MS_PER_DAY);
}

function parseSlotInt(slotNumber) {
  const text = String(slotNumber ?? "").trim();
  if (!/^\d+$/u.test(text)) return null;
  const val = Number.parseInt(text, 10);
  return Number.isInteger(val) && val >= 0 ? val : null;
}

function denseSkip49Index(slotInt) {
  if (slotInt === null || slotInt < 0) return null;
  const tail = slotInt % 10;
  const mapped = SKIP49_DIGIT_MAP[tail];
  if (mapped === undefined) return null;
  return Math.floor(slotInt / 10) * 8 + mapped;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function readNum(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : 0;
}

export function computeEspace600KukoMachineScoresForDate(
  machineName,
  baseDate,
  machineRowsByDate,
  readDiff = (row) => readNum(row?.difference_value),
) {
  const category = classifyEspace600KukoCategory(machineName);
  const baseRows = machineRowsByDate.get(baseDate);
  if (!baseRows || baseRows.length === 0) {
    return new Map();
  }

  const eligibleDates = [];
  for (const d of machineRowsByDate.keys()) {
    if (d > baseDate) continue;
    const calDiff = diffCalendarDays(baseDate, d);
    if (calDiff !== null && calDiff >= 0 && calDiff <= ESPACE_600_KUKO_HISTORY_WINDOW_DAYS) {
      eligibleDates.push(d);
    }
  }
  eligibleDates.sort();

  let epochStartIdx = 0;
  for (let i = eligibleDates.length - 1; i >= 1; i -= 1) {
    const gap = diffCalendarDays(eligibleDates[i], eligibleDates[i - 1]);
    if (gap !== null && gap > ESPACE_600_KUKO_GAP_RESET_DAYS) {
      epochStartIdx = i;
      break;
    }
  }
  const epochDates = eligibleDates.slice(epochStartIdx);

  let volScale = 1.0;
  if (category === "AT" || category === "OKI") {
    let angSum = 0;
    let angCount = 0;
    for (const d of epochDates) {
      const rows = machineRowsByDate.get(d) || [];
      for (const r of rows) {
        const g = readNum(r.games_count);
        if (g >= 1500) {
          const diff = readNum(readDiff(r, machineName));
          angSum += (Math.abs(diff) / g) * 1000.0;
          angCount += 1;
        }
      }
    }
    const meanAbsAng = angCount >= 20 ? angSum / angCount : 300.0;
    volScale = clamp(meanAbsAng / 350.0, 1.0, 2.5);
  }

  const slotMapsByDate = epochDates.map((d) => {
    const m = new Map();
    for (const r of machineRowsByDate.get(d) || []) {
      m.set(String(r.slot_number).trim(), r);
    }
    return m;
  });

  const baseSlots = baseRows.map((r) => ({
    slotText: String(r.slot_number).trim(),
    slotInt: parseSlotInt(r.slot_number),
    row: r,
  }));
  const usesSkip49 =
    baseSlots.length > 0 &&
    baseSlots.every((x) => x.slotInt !== null && denseSkip49Index(x.slotInt) !== null);

  const physMap = new Map();
  for (const x of baseSlots) {
    if (x.slotInt === null) continue;
    const idx = usesSkip49 ? denseSkip49Index(x.slotInt) : x.slotInt;
    if (idx !== null) physMap.set(idx, x.row);
  }

  const isAtHighContent = (r) => {
    if (!r) return false;
    return readNum(r.games_count) >= 3000 && readNum(readDiff(r, machineName)) >= 1500;
  };

  const scores = new Map();
  const lastEpochIdx = epochDates.length - 1;

  for (const item of baseSlots) {
    const hist = [];
    for (let i = lastEpochIdx; i >= 0 && hist.length < MAX_SLOT_HISTORY_DAYS; i -= 1) {
      const rec = slotMapsByDate[i].get(item.slotText);
      if (!rec) break;
      hist.push(rec);
    }
    hist.reverse();
    const h = hist.length;
    if (h === 0) continue;

    const d1Row = hist[h - 1];
    const g1 = readNum(d1Row.games_count);

    let d3 = 0;
    for (let i = Math.max(0, h - 3); i < h; i += 1) d3 += readNum(readDiff(hist[i], machineName));

    let d7 = 0;
    let l7 = 0;
    for (let i = Math.max(0, h - 7); i < h; i += 1) {
      const df = readNum(readDiff(hist[i], machineName));
      d7 += df;
      if (df < 0) l7 += 1;
    }

    let ls = 0;
    for (let i = h - 1; i >= 0; i -= 1) {
      if (readNum(readDiff(hist[i], machineName)) < 0) ls += 1;
      else break;
    }

    let score = BASE_SCORE;

    if (category === "JUG") {
      score += 18.0 * clamp(-d7 / 3500.0, 0.0, 1.0);
      score += 10.0 * clamp(-d3 / 2500.0, 0.0, 1.0);
      if (ls >= 5) score += 8.0;
      else if (ls >= 3) score += 5.0;
      else if (ls >= 2) score += 2.0;

      if (h >= 7) {
        if (l7 >= 6) score += 8.0;
        else if (l7 >= 5) score += 5.0;
        else if (l7 >= 4) score += 2.0;
      }

      if (d7 >= 2000.0) score -= 10.0;
      else if (d7 >= 1000.0) score -= 5.0;
    } else {
      if (d7 < 0) {
        const neg = -d7;
        score += 48.0 * (neg / (neg + 3500.0 * volScale));
      } else if (d7 > 0) {
        score -= 18.0 * (d7 / (d7 + 2500.0 * volScale));
      }

      if (category === "AT") {
        if (item.slotInt !== null) {
          const idx = usesSkip49 ? denseSkip49Index(item.slotInt) : item.slotInt;
          if (idx !== null) {
            const nbL = physMap.get(idx - 1);
            const nbR = physMap.get(idx + 1);
            if (isAtHighContent(nbL) || isAtHighContent(nbR)) {
              score -= 6.0;
            }
          }
        }
        if (g1 === 0) {
          score -= 4.0;
        }
      }
    }

    if (h < 5) {
      score = Math.min(score, SHORT_HISTORY_CAP);
    }

    const finalScore = Math.floor(clamp(score, 0.0, 100.0) + 0.5);
    scores.set(buildCandidateKey(machineName, item.slotText), finalScore);
  }

  return scores;
}

export function buildEspace600KukoScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
) {
  const targetDates = [];
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[dateIndex];
    if (dt) {
      targetDates.push(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }
  if (targetDates.length === 0) {
    return new Map();
  }

  const normalizeName =
    typeof helpers.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => readNum(row?.difference_value);

  const byMachine = new Map();
  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) break;
    for (const r of rowsByDate.get(dt) ?? []) {
      const m = normalizeName(r?.machine_name);
      if (!m) continue;
      let dMap = byMachine.get(m);
      if (!dMap) {
        dMap = new Map();
        byMachine.set(m, dMap);
      }
      let arr = dMap.get(dt);
      if (!arr) {
        arr = [];
        dMap.set(dt, arr);
      }
      arr.push(r);
    }
  }

  const scoreByDate = new Map();
  for (const d of targetDates) {
    const dayMap = new Map();
    for (const [m, dMap] of byMachine.entries()) {
      if (!dMap.has(d)) continue;
      const mScores = computeEspace600KukoMachineScoresForDate(m, d, dMap, readDiff);
      for (const [k, v] of mScores.entries()) {
        dayMap.set(k, v);
      }
    }
    scoreByDate.set(d, dayMap);
  }

  return scoreByDate;
}

export function calculateEspace600KukoHuntScore(metrics, context = {}) {
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = context?.espace600KukoScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
