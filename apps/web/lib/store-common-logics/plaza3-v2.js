export const PLAZA3_V2_LOGIC_KEY = "plaza3-v2";
export const PLAZA3_V2_LOGIC_NAME = "プラザ3式v2";
export const PLAZA3_V2_WINDOW_DAYS = 7;
export const PLAZA3_V2_HISTORY_WINDOW_DAYS = 90;
export const PLAZA3_V2_GAP_RESET_DAYS = 10;

const MS_PER_DAY = 86400000;
const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスター/u;
const OKISLO_PATTERN =
  /沖ドキ|ハナハナ|チバリヨ|南国育ち|ヤバチバ|ハイハイシオサイ|マタドール/u;
const ATYPE_PATTERN =
  /ハナビ|ディスクアップ|クレアの秘宝伝|サンダーv|バーサス|クランキー|ニューパルサー|アレックス|ケロット|ハイパーラッシュ|不二子|約束|shake|ボーナストリガー|bt|ひぐらし|ガメラ|ファミスタ|ワードオブライツ|タコスロ|アオハル|ドルアーガ|ハーレムエース|a-slot\+/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale(value, low, high, points) {
  if (!Number.isFinite(value) || high <= low) {
    return 0;
  }
  return clamp((value - low) / (high - low), 0, 1) * points;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function getPlaza3V2MachineCategory(machineName) {
  const name = String(machineName ?? "").normalize("NFKC").trim();
  if (!name) return "smaslo_at";
  if (JUGGLER_PATTERN.test(name)) return "juggler";
  if (OKISLO_PATTERN.test(name)) return "okislo";
  if (ATYPE_PATTERN.test(name)) {
    if (name.includes("エヴァンゲリオン") && !name.includes("約束")) return "smaslo_at";
    if (name.includes("ヴァルヴレイヴ") || name.includes("バイオハザード")) return "smaslo_at";
    return "other_a";
  }
  return "smaslo_at";
}

function isCausalHighContent(rec, cat, kVol) {
  const g = rec.games;
  const b = rec.bb + rec.rb;
  if (cat === "juggler") {
    return g >= 3000 && rec.rb > 0 && g / rec.rb <= 300 && g / b <= 145;
  }
  if (cat === "other_a") {
    return g >= 3000 && rec.rb > 0 && g / rec.rb <= 340 && g / b <= 155;
  }
  return g >= 3000 && rec.diff >= 2000 * kVol;
}

export function scorePlaza3V2Candidate(features, cat) {
  const g1t = clamp(features.g1 / 3000, 0, 1);

  if (cat === "juggler") {
    let raw = 24;
    raw += scale(-features.d1, 0, 1500, 16) + scale(-features.d1, 1500, 3800, 30);
    raw -= scale(features.d1, 500, 3000, 12);
    raw += scale(-features.ang1, 0, 750, 20);
    raw -= scale(features.ang1, 100, 600, 6);
    raw += scale(-features.d2, 1200, 5000, 8);
    raw += scale(-features.d7, 2000, 7000, 5);
    raw += (scale(features.comb1, 165, 265, 10) + scale(features.bb1Den, 300, 500, 4)) * g1t;
    if (features.dsh === 2) raw -= 6;
    if (features.g1 < 1000) raw -= 6;
    return clamp((raw * 100) / 115, 0, 100);
  }

  if (cat === "okislo") {
    const k = features.kVol;
    const d1s = features.d1 / k;
    const ang1s = features.ang1 / k;
    const d2s = features.d2 / k;
    const d7s = features.d7 / k;
    let raw = 28;
    raw += scale(-d1s, 0, 1500, 18) + scale(-d1s, 1500, 4000, 26);
    raw -= scale(d1s, 0, 3000, 20);
    raw += scale(-ang1s, 0, 750, 20);
    raw -= scale(ang1s, 0, 600, 8);
    raw += scale(-d2s, 1200, 5000, 8);
    raw += scale(-d7s, 2000, 7000, 5);
    raw -= scale(d7s, 2000, 7000, 5);
    if (features.avgHitDen !== null && features.avgHitDen > 0) {
      raw += scale(features.comb1 / features.avgHitDen, 1.08, 1.75, 8) * g1t;
    }
    if (features.g1 < 1000) raw -= 6;
    return clamp((raw * 100) / 115, 0, 100);
  }

  if (cat === "smaslo_at") {
    let raw = 22;
    raw += scale(-features.d1, 0, 3000, 26) + scale(-features.d1, 3000, 7500, 30);
    raw -= scale(features.d1, 1000, 5000, 12);
    raw += scale(-features.ang1, 0, 1200, 24);
    raw -= scale(features.ang1, 200, 1000, 6);
    raw += scale(-features.d2, 2500, 10000, 10);
    if (features.dsh === 2) raw -= 5;
    if (features.g1 < 1000) raw -= 5;
    return clamp((raw * 100) / 112, 0, 100);
  }

  let raw = 35;
  raw += scale(features.d7, -1500, 3500, 22);
  raw += scale(features.g1, 1000, 6500, 18);
  raw += scale(features.g7, 10000, 40000, 12);
  return clamp(raw, 0, 100);
}

export function buildPlaza3V2ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  {
    historyWindowDays = PLAZA3_V2_HISTORY_WINDOW_DAYS,
    gapResetDays = PLAZA3_V2_GAP_RESET_DAYS,
  } = {},
) {
  const targetDateSet = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[dateIndex];
    if (dt) {
      targetDateSet.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }
  if (targetDateSet.size === 0) {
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
  const readBb =
    typeof helpers.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (row) => readNum(row?.bb_count) ?? 0;
  const readRb =
    typeof helpers.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => readNum(row?.rb_count) ?? 0;

  const byMachine = new Map();
  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) break;
    for (const r of rowsByDate.get(dt) ?? []) {
      const mname = normalizeName(r?.machine_name);
      const slot = String(r?.slot_number ?? "").trim();
      if (!mname || !slot) continue;
      const diff = readDiff(r, mname);
      if (!Number.isFinite(diff)) continue;
      let mEntry = byMachine.get(mname);
      if (!mEntry) {
        mEntry = { slotsByDate: new Map() };
        byMachine.set(mname, mEntry);
      }
      let smap = mEntry.slotsByDate.get(dt);
      if (!smap) {
        smap = new Map();
        mEntry.slotsByDate.set(dt, smap);
      }
      smap.set(slot, {
        games: readNum(r?.games_count) ?? 0,
        bb: readNum(readBb(r)) ?? 0,
        rb: readNum(readRb(r)) ?? 0,
        diff,
      });
    }
  }

  const scoreByDate = new Map();

  for (const [mname, mEntry] of byMachine.entries()) {
    const cat = getPlaza3V2MachineCategory(mname);
    const dates = [...mEntry.slotsByDate.keys()].sort();
    const dateMs = dates.map(parseIsoDateUtcMs);

    const dailyStats = dates.map((d) => {
      const smap = mEntry.slotsByDate.get(d);
      let n = 0;
      let g = 0;
      let hits = 0;
      let d2 = 0;
      for (const rec of smap.values()) {
        n += 1;
        g += rec.games;
        hits += rec.bb + rec.rb;
        d2 += rec.diff * rec.diff;
      }
      return { n, g, hits, d2 };
    });

    for (let i = 0; i < dates.length; i += 1) {
      const baseDate = dates[i];
      if (!targetDateSet.has(baseDate)) continue;
      const oBase = dateMs[i];
      if (oBase === null) continue;

      const segIndices = [i];
      for (let j = i - 1; j >= 0; j -= 1) {
        if ((oBase - dateMs[j]) / MS_PER_DAY >= historyWindowDays) break;
        if ((dateMs[segIndices[segIndices.length - 1]] - dateMs[j]) / MS_PER_DAY > gapResetDays) {
          break;
        }
        segIndices.push(j);
      }

      let accN = 0;
      let accG = 0;
      let accHits = 0;
      let accD2 = 0;
      for (let j = i; j >= 0; j -= 1) {
        if ((oBase - dateMs[j]) / MS_PER_DAY >= historyWindowDays) break;
        accN += dailyStats[j].n;
        accG += dailyStats[j].g;
        accHits += dailyStats[j].hits;
        accD2 += dailyStats[j].d2;
      }
      const rmsDiff =
        accN >= 20
          ? Math.sqrt(accD2 / accN)
          : cat === "juggler" || cat === "other_a"
            ? 1200
            : 2400;
      const kVol =
        cat === "juggler" || cat === "other_a" ? 1.0 : clamp(rmsDiff / 1200, 0.85, 3.2);
      const avgHitDen =
        accG > 0 && accHits > 0 && accG / accHits < 2500 ? accG / accHits : null;

      let outMap = scoreByDate.get(baseDate);
      if (!outMap) {
        outMap = new Map();
        scoreByDate.set(baseDate, outMap);
      }

      const baseMap = mEntry.slotsByDate.get(baseDate);
      for (const [slot, p1] of baseMap.entries()) {
        const hist = [];
        for (const idxJ of segIndices) {
          const recJ = mEntry.slotsByDate.get(dates[idxJ]).get(slot);
          if (recJ) hist.push(recJ);
        }
        if (hist.length === 0) continue;

        const d1 = p1.diff;
        const g1 = p1.games;
        const b1 = p1.bb + p1.rb;
        const ang1 = g1 > 0 ? (d1 / g1) * 1000 : 0;
        const comb1 = g1 > 0 && b1 > 0 ? g1 / b1 : 9999;
        const bb1Den = g1 > 0 && p1.bb > 0 ? g1 / p1.bb : 9999;

        let d2 = 0;
        for (let k = 0; k < Math.min(2, hist.length); k += 1) d2 += hist[k].diff;
        let d7 = 0;
        let g7 = 0;
        for (let k = 0; k < Math.min(7, hist.length); k += 1) {
          d7 += hist[k].diff;
          g7 += hist[k].games;
        }

        let dsh = null;
        for (let k = 0; k < Math.min(21, hist.length); k += 1) {
          if (isCausalHighContent(hist[k], cat, kVol)) {
            dsh = k + 1;
            break;
          }
        }

        const rawScore = scorePlaza3V2Candidate(
          { d1, g1, ang1, comb1, bb1Den, d2, d7, g7, dsh, kVol, avgHitDen },
          cat,
        );
        outMap.set(buildCandidateKey(mname, slot), rawScore);
      }
    }
  }

  return scoreByDate;
}

export function calculatePlaza3V2HuntScore(metrics, context = {}) {
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const rawScore = context?.plaza3V2ScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(rawScore) ? rawScore : null;
}
