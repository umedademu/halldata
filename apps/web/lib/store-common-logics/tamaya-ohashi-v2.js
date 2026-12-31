export const TAMAYA_OHASHI_V2_LOGIC_KEY = "tamaya-ohashi-v2";
export const TAMAYA_OHASHI_V2_LOGIC_NAME = "玉屋555大橋店式v2";
export const TAMAYA_OHASHI_V2_WINDOW_DAYS = 7;
export const TAMAYA_OHASHI_V2_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const GAP_RESET_DAYS = 14;
const JUGGLER_BB_PRIOR = 268.0;
const JUGGLER_RB_PRIOR = 335.0;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴージャグラー|ゴージャグ|ハッピージャグラー|ウルトラミラクル|ミスタージャグラー/u;
const OKISLO_PATTERN = /沖ドキ|南国育ち|チバリヨ|ヤバチバ|花笠/u;
const ATYPE_PATTERN =
  /ハナビ|花火|ニューパルサー|ディスクアップ|クランキー|ハナハナ|アレックス|バーサス|サンダーv|クレアの秘宝伝|タコスロ|ケロット|ボーナストリガー|bonus\s*trigger|約束の扉|(?<![a-z0-9])lbパチスロ/iu;

export const TAMAYA_OHASHI_V2_MACHINE_RESET_DATES = Object.freeze({
  L東京喰種: ["2026-12-09"],
  "スマスロ 甲鉄城のカバネリ 海門決戦": ["2026-10-09"],
  "スマスロ ハナビ": ["2026-06-09"],
});

function clamp(v, lo, hi) {
  return Math.min(hi, Math.max(lo, v));
}

function scale(v, lo, hi, pts) {
  if (!Number.isFinite(v) || hi === lo) return 0;
  return clamp((v - lo) / (hi - lo), 0, 1) * pts;
}

function round4(v) {
  return Math.round(v * 10000) / 10000;
}

function parseIsoUtcMs(dateText) {
  const m = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) return null;
  return Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoUtcMs(dateText);
  if (ms === null) return null;
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffDays(d1, d2) {
  const m1 = parseIsoUtcMs(d1);
  const m2 = parseIsoUtcMs(d2);
  if (m1 === null || m2 === null) return 9999;
  return Math.round((m2 - m1) / MS_PER_DAY);
}

export function classifyTamayaOhashiV2Category(machineName) {
  const norm = String(machineName ?? "").normalize("NFKC").trim();
  if (!norm) return "smart_at";
  if (JUGGLER_PATTERN.test(norm)) return "juggler";
  if (OKISLO_PATTERN.test(norm)) return "okislo";
  if (ATYPE_PATTERN.test(norm)) return "other_a";
  return "smart_at";
}

export function isTamayaOhashiV2EventModeDate(targetDate) {
  const m = String(targetDate ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) return false;
  const month = Number(m[2]);
  const day = Number(m[3]);
  return day % 10 === 5 || month === day;
}

function isActiveRow(r) {
  return r.g > 0 || r.bb > 0 || r.rb > 0 || r.d !== 0;
}

export function buildTamayaOhashiV2CandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function buildTamayaOhashiV2ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  {
    windowDays = TAMAYA_OHASHI_V2_HISTORY_WINDOW_DAYS,
    machineResetDates = TAMAYA_OHASHI_V2_MACHINE_RESET_DATES,
    nextBusinessDateByBaseDate = null,
    normalizeMachineName = null,
    readDifferenceValue = null,
  } = {},
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || TAMAYA_OHASHI_V2_HISTORY_WINDOW_DAYS,
  );
  const targetDates = new Set();
  const nextDateLookup = new Map();

  for (const idx of targetDateIndexes) {
    const bd = businessDates[idx];
    if (!bd) continue;
    targetDates.add(bd);
    const nbd =
      nextBusinessDateByBaseDate instanceof Map
        ? nextBusinessDateByBaseDate.get(bd) ?? null
        : businessDates[idx + 1] ?? null;
    nextDateLookup.set(bd, nbd);
  }

  const normalizedResetMap = new Map();
  for (const [k, dates] of Object.entries(machineResetDates ?? {})) {
    const key = typeof normalizeMachineName === "function" ? normalizeMachineName(k) : k;
    normalizedResetMap.set(key, new Set(dates ?? []));
  }

  const byMachineDate = new Map();
  for (const bd of businessDates) {
    const dateRows = rowsByDate.get(bd) ?? [];
    for (const row of dateRows) {
      const rawName = String(row?.machine_name ?? "").trim();
      const mname =
        typeof normalizeMachineName === "function" ? normalizeMachineName(rawName) : rawName;
      const slotInt = Number(row?.slot_number);
      if (!mname || !Number.isFinite(slotInt)) continue;
      let dm = byMachineDate.get(mname);
      if (!dm) {
        dm = new Map();
        byMachineDate.set(mname, dm);
      }
      let sm = dm.get(bd);
      if (!sm) {
        sm = new Map();
        dm.set(bd, sm);
      }
      sm.set(slotInt, {
        date: bd,
        slotNumber: String(row.slot_number),
        slotInt,
        g: Number(row.games_count) || 0,
        d:
          typeof readDifferenceValue === "function"
            ? Number(readDifferenceValue(row, mname)) || 0
            : Number(row.difference_value) || 0,
        bb: Number(row.bb_count) || 0,
        rb: Number(row.rb_count) || 0,
      });
    }
  }

  const scoreByDate = new Map();
  for (const d of targetDates) scoreByDate.set(d, new Map());

  for (const [mname, dm] of byMachineDate.entries()) {
    const cat = classifyTamayaOhashiV2Category(mname);
    const resetSet = normalizedResetMap.get(mname) ?? new Set();
    const mDates = [...dm.keys()].sort();

    for (let i = 0; i < mDates.length; i += 1) {
      const bd = mDates[i];
      if (!targetDates.has(bd)) continue;

      const outMap = scoreByDate.get(bd);
      const predictedDate = nextDateLookup.get(bd) ?? shiftIsoDate(bd, 1);
      const ev = isTamayaOhashiV2EventModeDate(predictedDate);

      const winDates = [];
      for (let j = 0; j <= i; j += 1) {
        if (diffDays(mDates[j], bd) < normalizedWindowDays) {
          winDates.push(mDates[j]);
        }
      }

      let startIdx = 0;
      for (let j = 0; j < winDates.length; j += 1) {
        if (resetSet.has(winDates[j])) {
          startIdx = j;
        } else if (j > 0 && diffDays(winDates[j - 1], winDates[j]) > GAP_RESET_DAYS) {
          startIdx = j;
        }
      }
      const contDates = winDates.slice(startIdx);

      let bg = 0;
      let bbb = 0;
      let brb = 0;
      let bn = 0;
      for (const d of winDates) {
        for (const rec of dm.get(d).values()) {
          if (isActiveRow(rec)) {
            bg += rec.g;
            bbb += rec.bb;
            brb += rec.rb;
            bn += 1;
          }
        }
      }
      const baseG = bn > 0 ? bg / bn : 3500.0;
      const hasBaseRb = bg >= 10000 && brb >= 20;
      const hasBaseComb = bg >= 10000 && bbb + brb >= 30;
      const baseRb = hasBaseRb ? bg / brb : 350.0;
      const baseComb = hasBaseComb ? bg / (bbb + brb) : 150.0;

      const bdMap = dm.get(bd);
      const curSlots = [...bdMap.keys()].sort((a, b) => a - b);
      const nSlots = curSlots.length;
      const minS = curSlots[0];
      const maxS = curSlots[nSlots - 1];
      const d3Dates = contDates.slice(-3);

      const isHc = (x) => {
        if (x.g < 3000) return false;
        if (cat === "juggler") {
          return x.rb > 0 && x.g / x.rb <= 300 && x.bb + x.rb > 0 && x.g / (x.bb + x.rb) <= 145;
        }
        if (cat === "other_a") {
          return (
            x.rb > 0 &&
            x.g / x.rb <= baseRb * 0.88 &&
            x.bb + x.rb > 0 &&
            x.g / (x.bb + x.rb) <= baseComb * 0.96
          );
        }
        return ((3 * x.g + x.d) / (3 * x.g)) * 100 >= 108.0 || x.d >= 2000;
      };

      for (const s of curSlots) {
        const recBd = bdMap.get(s);
        const h = [];
        for (const d of contDates) {
          const r = dm.get(d).get(s);
          if (r && isActiveRow(r)) {
            if (h.length > 0 && diffDays(h[h.length - 1].date, d) > GAP_RESET_DAYS) {
              h.length = 0;
            }
            h.push(r);
          }
        }

        const hl = h.length;
        const ckey = buildTamayaOhashiV2CandidateKey(mname, recBd.slotNumber);
        if (hl === 0) {
          outMap.set(ckey, cat === "okislo" ? 14.0 : 30.0);
          continue;
        }

        const warm = clamp(hl / 5.0, 0.2, 1.0);
        const c1 = h[hl - 1];
        const s3 = h.slice(-3);
        const s5 = h.slice(-5);
        const s7 = h.slice(-7);
        const s14 = h.slice(-14);
        const s21 = h.slice(-21);

        const sumK = (arr, k) => {
          let tot = 0;
          for (let q = 0; q < arr.length; q += 1) tot += arr[q][k];
          return tot;
        };

        const d1 = c1.d;
        const g3 = sumK(s3, "g");
        const d3 = sumK(s3, "d");
        const g5 = sumK(s5, "g");
        const bb5 = sumK(s5, "bb");
        const rb5 = sumK(s5, "rb");
        const g7 = sumK(s7, "g");
        const d7 = sumK(s7, "d");
        const rb7 = sumK(s7, "rb");
        const g14 = sumK(s14, "g");
        const d14 = sumK(s14, "d");
        const rb14 = sumK(s14, "rb");
        const g21 = sumK(s21, "g");
        const d21 = sumK(s21, "d");

        let ls = 0;
        for (let q = hl - 1; q >= 0; q -= 1) {
          if (h[q].d < 0) ls += 1;
          else break;
        }
        let ws = 0;
        for (let q = hl - 1; q >= 0; q -= 1) {
          if (h[q].d > 0) ws += 1;
          else break;
        }

        let hc7 = 0;
        for (let q = 0; q < s7.length; q += 1) if (isHc(s7[q])) hc7 += 1;
        const p1Hc = isHc(c1) ? 1 : 0;

        let adjD3 = 0;
        let adjG3 = 0;
        let adjN = 0;
        for (const pd of d3Dates) {
          const pm = dm.get(pd);
          for (const ns of [s - 1, s + 1]) {
            const nr = pm.get(ns);
            if (nr && isActiveRow(nr)) {
              adjD3 += nr.d;
              adjG3 += nr.g;
              adjN += 1;
            }
          }
        }
        const adjAng3 = adjN > 0 ? (adjD3 / (adjG3 + 3000.0)) * 1000.0 : 0.0;

        let adjP1D = 0;
        let adjP1N = 0;
        for (const ns of [s - 1, s + 1]) {
          const nr = bdMap.get(ns);
          if (nr && isActiveRow(nr)) {
            adjP1D += nr.d;
            adjP1N += 1;
          }
        }
        const adjP1Avg = adjP1N > 0 ? adjP1D / adjP1N : 0.0;

        const rbR7 = hasBaseRb ? ((rb7 + 4000.0 / baseRb) / (g7 + 4000.0)) * baseRb : 1.0;
        const rbR14 = hasBaseRb ? ((rb14 + 6000.0 / baseRb) / (g14 + 6000.0)) * baseRb : 1.0;
        const combR5 = hasBaseComb
          ? ((bb5 + rb5 + 3000.0 / baseComb) / (g5 + 3000.0)) * baseComb
          : 1.0;

        const jugRbR7 = ((rb7 + 4000.0 / JUGGLER_RB_PRIOR) / (g7 + 4000.0)) * JUGGLER_RB_PRIOR;
        const jugBbDef5 = g5 / JUGGLER_BB_PRIOR - bb5;

        const ang3 = (d3 / (g3 + 2500.0)) * 1000.0;
        const ang7 = (d7 / (g7 + 5000.0)) * 1000.0;
        const ang14 = (d14 / (g14 + 8000.0)) * 1000.0;
        const ang21 = (d21 / (g21 + 10000.0)) * 1000.0;
        const g7Rel = g7 / Math.max(1, s7.length) / Math.max(1000.0, baseG);
        const isCorner = nSlots >= 4 && (s === minS || s === maxS) ? 1 : 0;

        let score;
        if (cat === "okislo") {
          const raw =
            14.0 +
            scale(-ang7, -100, 250, 6.0) +
            Math.min(ls, 4) * 1.0 -
            (ws >= 2 ? 3.0 : 0.0) +
            clamp(-d1 / 100000.0, -0.05, 0.05);
          score = round4(clamp(14.0 + (raw - 14.0) * warm, 5.0, 25.0));
        } else if (cat === "juggler") {
          let sc = 46.0;
          if (ev) {
            sc += g5 >= 25000 && hc7 >= 2 ? 12.0 : Math.min(hc7, 3) * 3.5;
            sc += scale(g7Rel, 0.85, 1.4, 8.0) - scale(0.8 - g7Rel, 0, 0.4, 6.0);
            sc += scale(jugRbR7, 0.98, 1.32, 8.0) - scale(0.92 - jugRbR7, 0, 0.25, 4.0);
            sc += scale(jugBbDef5, 0, 14.0, 10.0) - scale(-jugBbDef5, 0, 10.0, 4.0);
            sc += scale(-adjAng3, 0, 220, 6.0);
            sc -= 8.0 * isCorner;
            sc -= scale(-ang7, 120, 320, 6.0);
          } else {
            sc += scale(-ang3, 0, 260, 10.0) - scale(ang3, 80, 320, 5.0);
            sc += scale(-ang7, 0, 200, 10.0) - scale(ang7, 60, 240, 4.0);
            sc += Math.min(ls, 4) * 2.5 - (ws >= 3 ? 4.0 : ws === 2 ? 2.0 : 0.0);
            sc += scale(jugBbDef5, 0, 14.0, 8.0) - scale(-jugBbDef5, 0, 10.0, 3.0);
            sc += scale(jugRbR7, 0.98, 1.32, 8.0) - scale(0.92 - jugRbR7, 0, 0.25, 4.0);
            sc += Math.min(hc7, 3) * 2.5;
            sc += scale(-adjAng3, 0, 220, 5.0);
            sc -= 6.0 * isCorner;
          }
          const tb = clamp(g7 / 500000.0 - d3 / 200000.0, -0.09, 0.09);
          score = round4(clamp(46.0 + (sc - 46.0) * warm + tb, 5.0, 95.0));
        } else if (cat === "smart_at") {
          let sc = 46.0;
          if (ev) {
            sc += scale(rbR7, 0.95, 1.4, 16.0) - scale(0.95 - rbR7, 0, 0.35, 8.0);
            sc += scale(rbR14, 0.95, 1.35, 12.0) - scale(0.95 - rbR14, 0, 0.3, 6.0);
            sc += scale(-ang21, -40, 220, 10.0) - scale(ang21, 80, 280, 5.0);
            sc += scale(g7Rel, 0.8, 1.45, 8.0);
            sc += scale(adjAng3, -30, 250, 6.0);
            sc -= 5.0 * isCorner;
          } else {
            sc += scale(ang7, -50, 260, 18.0) - scale(-ang7, 80, 350, 8.0);
            sc += scale(1.0 - rbR7, -0.05, 0.35, 16.0) - scale(rbR7 - 1.05, 0, 0.35, 7.0);
            sc += scale(-adjAng3, -30, 260, 14.0) - scale(adjAng3, 80, 350, 6.0);
            sc -= scale(adjP1Avg, 1000, 3500, 8.0);
            sc -= 2.0 * isCorner;
          }
          const tb = clamp(g7 / 500000.0 + d7 / 400000.0, -0.09, 0.09);
          score = round4(clamp(46.0 + (sc - 46.0) * warm + tb, 5.0, 95.0));
        } else {
          let sc = 44.0;
          sc += Math.min(ls, 4) * 4.0 - Math.min(ws, 3) * 5.0;
          sc += 10.0 * p1Hc;
          sc += scale(-ang14, 0, 180, 10.0) - scale(ang14, 40, 200, 5.0);
          sc += scale(combR5, 0.98, 1.25, 6.0);
          const tb = clamp(g7 / 500000.0 - d1 / 200000.0, -0.09, 0.09);
          score = round4(clamp(44.0 + (sc - 44.0) * warm + tb, 5.0, 95.0));
        }

        outMap.set(ckey, score);
      }
    }
  }

  return scoreByDate;
}

export function calculateTamayaOhashiV2HuntScore(metrics, context = {}) {
  const scoreMap = context?.tamayaOhashiV2ScoreByCandidateKey;
  if (scoreMap instanceof Map) {
    const key = buildTamayaOhashiV2CandidateKey(metrics?.machineName, metrics?.slotNumber);
    const rawScore = scoreMap.get(key);
    return Number.isFinite(rawScore) ? rawScore : null;
  }
  const rawScore = Number(metrics?.tamayaOhashiV2RawScore);
  return Number.isFinite(rawScore) ? rawScore : null;
}
