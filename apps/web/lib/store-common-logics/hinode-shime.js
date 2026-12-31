export const HINODE_SHIME_LOGIC_KEY = "hinode-shime";
export const HINODE_SHIME_LOGIC_NAME = "HINODE志免式";
export const HINODE_SHIME_WINDOW_DAYS = 7;
export const HINODE_SHIME_HISTORY_WINDOW_DAYS = 90;
export const HINODE_SHIME_GAP_RESET_DAYS = 14;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴージャグラー|ゴージャグ|ハッピージャグラー|ウルトラミラクル|ミスタージャグラー/u;
const OKIDOKI_PATTERN = /沖ドキ|南国育ち|チバリヨ|ヤバチバ|花笠/u;
const ATYPE_PATTERN =
  /ケロット|ニューパルサー|ハナビ|タコスロ|アレックス|クレアの秘宝伝|サンダーv|バーサス|クランキー|ディスクアップ|ハナハナ|ボーナストリガー|bonus\s*trigger|約束の扉|(?<![a-z0-9])lbパチスロ|bt$|bt[^a-z]/iu;

const STREAK_TABLE = [0, 2, 8, 14, 18, 21, 23, 24];
const DIFF_STD_BASE = 1100;
const JUGGLER_BB_BASE_DENOMINATOR = 268.7;
const SIGN_UNIT = 1000;
const MS_PER_DAY = 86400000;

function clamp(v, lo, hi) {
  return Math.min(hi, Math.max(lo, v));
}

function scale(v, lo, hi, pts) {
  if (!Number.isFinite(v) || hi === lo) return 0;
  return clamp((v - lo) / (hi - lo), 0, 1) * pts;
}

function normalizeName(machineName) {
  return String(machineName ?? "").normalize("NFKC").trim();
}

export function getHinodeShimeMachineCategory(machineName) {
  const n = normalizeName(machineName);
  if (!n) return "at";
  if (JUGGLER_PATTERN.test(n)) return "juggler";
  if (OKIDOKI_PATTERN.test(n)) return "okidoki";
  if (ATYPE_PATTERN.test(n)) return "atype";
  return "at";
}

function parseUtcDayIndex(dateText) {
  const m = String(dateText ?? "").trim().match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) return null;
  return Math.round(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3])) / MS_PER_DAY);
}

function readNum(v) {
  if (v === null || v === undefined || v === "") return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function isHinodeShimeSignOnlyMachineDay(rows) {
  let activeCount = 0;
  let hasActiveGames = false;
  for (const row of Array.isArray(rows) ? rows : []) {
    const g = readNum(row?.games_count) ?? 0;
    const rawDiff = readNum(row?.raw_difference_value) ?? readNum(row?.difference_value);
    if (g > 0 || (rawDiff !== null && rawDiff !== 0)) {
      activeCount += 1;
      if (g > 0) hasActiveGames = true;
      if (rawDiff !== null && (!Number.isInteger(rawDiff) || Math.abs(rawDiff) > 1)) {
        return false;
      }
    }
  }
  return activeCount > 0 && hasActiveGames;
}

export function buildHinodeShimeScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = HINODE_SHIME_HISTORY_WINDOW_DAYS,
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

  const normalizeMachine =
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
      : (row) => readNum(row?.effective_bb_count) ?? readNum(row?.bb_count) ?? 0;
  const readRb =
    typeof helpers.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => readNum(row?.effective_rb_count) ?? readNum(row?.rb_count) ?? 0;

  const spanDays = Math.max(1, Math.trunc(windowDays)) - 1;
  const byMachineDate = new Map();
  const byMachineDates = new Map();

  for (const d of businessDates) {
    if (maxTargetDate && d > maxTargetDate) break;
    for (const row of rowsByDate.get(d) ?? []) {
      const m = normalizeMachine(row?.machine_name);
      const sl = String(row?.slot_number ?? "").trim();
      if (!m || !sl) continue;
      const g = readNum(row?.games_count) ?? 0;
      const rawDiff = readNum(row?.raw_difference_value) ?? readNum(row?.difference_value);
      const selDiff = readNum(readSelectedDiff(row, m));
      const bb = readNum(readBb(row)) ?? 0;
      const rb = readNum(readRb(row)) ?? 0;
      if (g <= 0 && (rawDiff === null || rawDiff === 0) && bb <= 0 && rb <= 0) continue;

      const mdKey = `${m}\u0000${d}`;
      let list = byMachineDate.get(mdKey);
      if (!list) {
        list = [];
        byMachineDate.set(mdKey, list);
        let dset = byMachineDates.get(m);
        if (!dset) {
          dset = new Set();
          byMachineDates.set(m, dset);
        }
        dset.add(d);
      }
      list.push({
        row,
        d,
        di: parseUtcDayIndex(d),
        m,
        sl,
        g,
        bb,
        rb,
        rawDiff,
        rd: rawDiff ?? 0,
        selDiff,
        bd: readNum(readBonusDiff(row, m)) ?? readNum(row?.bonus_difference_value),
      });
    }
  }

  const scoreByDate = new Map();

  for (const [m, dset] of byMachineDates.entries()) {
    const cat = getHinodeShimeMachineCategory(m);
    const mDates = [...dset].sort();
    const buckets = [];

    for (const d of mDates) {
      const rs = byMachineDate.get(`${m}\u0000${d}`) ?? [];
      const di = parseUtcDayIndex(d);
      if (di === null) continue;
      const isSo = isHinodeShimeSignOnlyMachineDay(rs.map((x) => x.row));
      let n = rs.length;
      let sg = 0;
      let sbb = 0;
      let srb = 0;
      let nzbb = 0;
      let nzrb = 0;
      let nr = 0;
      let sd = 0;
      let sd2 = 0;
      for (const r of rs) {
        const effReal = r.selDiff ?? r.rd;
        sg += r.g;
        sbb += r.bb;
        srb += r.rb;
        if (r.bb > 0) nzbb += 1;
        if (r.rb > 0) nzrb += 1;
        if (!isSo) {
          nr += 1;
          sd += effReal;
          sd2 += effReal * effReal;
        }
      }
      buckets.push({ d, di, isSo, n, sg, sbb, srb, nzbb, nzrb, nr, sd, sd2 });
    }

    const slotHist = new Map();
    let head = 0;

    for (let idx = 0; idx < buckets.length; idx += 1) {
      const bCur = buckets[idx];
      const cutoffDi = bCur.di - spanDays;
      while (head <= idx && buckets[head].di < cutoffDi) {
        head += 1;
      }

      const todayRs = byMachineDate.get(`${m}\u0000${bCur.d}`) ?? [];
      for (const r of todayRs) {
        let sh = slotHist.get(r.sl);
        if (!sh) {
          sh = [];
          slotHist.set(r.sl, sh);
        }
        sh.push({ r, isSo: bCur.isSo });
      }

      if (!targetDates.has(bCur.d)) continue;

      const tot = {
        real: { n: 0, sg: 0, sbb: 0, srb: 0, nzbb: 0, nzrb: 0, nr: 0, sd: 0, sd2: 0 },
        sign: { n: 0, sg: 0, sbb: 0, srb: 0, nzbb: 0, nzrb: 0, nr: 0, sd: 0, sd2: 0 },
      };
      for (let c = head; c <= idx; c += 1) {
        const b = buckets[c];
        const t = b.isSo ? tot.sign : tot.real;
        t.n += b.n;
        t.sg += b.sg;
        t.sbb += b.sbb;
        t.srb += b.srb;
        t.nzbb += b.nzbb;
        t.nzrb += b.nzrb;
        t.nr += b.nr;
        t.sd += b.sd;
        t.sd2 += b.sd2;
      }

      let kDiff;
      if (cat === "juggler") {
        kDiff = 1.0;
      } else if (tot.real.nr >= 60) {
        const meanD = tot.real.sd / tot.real.nr;
        const varD = Math.max(0, tot.real.sd2 / tot.real.nr - meanD * meanD);
        kDiff = clamp(Math.sqrt(varD) / DIFF_STD_BASE, 0.8, 3.5);
      } else {
        kDiff = cat === "atype" ? 1.0 : 2.0;
      }

      const buildRegime = (isSoFlag) => {
        let t = isSoFlag ? tot.sign : tot.real;
        if (t.n < 15) {
          t = {
            n: tot.real.n + tot.sign.n,
            sg: tot.real.sg + tot.sign.sg,
            sbb: tot.real.sbb + tot.sign.sbb,
            srb: tot.real.srb + tot.sign.srb,
            nzbb: tot.real.nzbb + tot.sign.nzbb,
            nzrb: tot.real.nzrb + tot.sign.nzrb,
          };
        }
        const avgG = t.n > 0 ? t.sg / t.n : 3000;
        const bbNz = t.n > 0 ? t.nzbb / t.n : 0;
        const rbNz = t.n > 0 ? t.nzrb / t.n : 0;
        let hitMode = "none";
        let hitRate = 0;
        if (cat === "atype" && bbNz >= 0.4 && t.sg > 0) {
          hitMode = "bb";
          hitRate = t.sbb / t.sg;
        } else if (cat === "okidoki" && (bbNz >= 0.4 || rbNz >= 0.4) && t.sg > 0) {
          hitMode = "bb_plus_rb";
          hitRate = (t.sbb + t.srb) / t.sg;
        }
        return { avgG, hitMode, hitRate };
      };

      const regStats = {
        false: buildRegime(false),
        true: buildRegime(true),
      };

      let dateMap = scoreByDate.get(bCur.d);
      if (!dateMap) {
        dateMap = new Map();
        scoreByDate.set(bCur.d, dateMap);
      }

      for (const r of todayRs) {
        const rawH = slotHist.get(r.sl) ?? [];
        const scopedAll = rawH.filter((x) => x.r.di >= cutoffDi);
        let segStart = 0;
        for (let j = scopedAll.length - 1; j >= 1; j -= 1) {
          if (scopedAll[j].r.di - scopedAll[j - 1].r.di > HINODE_SHIME_GAP_RESET_DAYS) {
            segStart = j;
            break;
          }
        }
        const scoped = scopedAll.slice(segStart);
        if (scoped.length === 0) continue;

        const conv = [];
        for (const item of scoped) {
          const rr = item.r;
          const reg = regStats[item.isSo];
          const gRat = rr.g / Math.max(500, reg.avgG);
          let ed;
          let sd;
          if (!item.isSo) {
            ed = rr.selDiff ?? rr.rd;
            sd = ed;
          } else {
            const rawS = rr.rd;
            if (cat === "juggler" && rr.bd !== null) {
              ed = rr.bd;
              sd = rawS !== 0 ? rawS : ed;
            } else {
              sd = rawS;
              ed =
                (sd > 0 ? SIGN_UNIT : sd < 0 ? -SIGN_UNIT : 0) *
                kDiff *
                clamp(gRat, 0.15, 2.2);
            }
          }
          const expH = reg.hitMode !== "none" && reg.hitRate > 0 ? rr.g * reg.hitRate : 0;
          const obsH =
            reg.hitMode === "bb" ? rr.bb : reg.hitMode === "bb_plus_rb" ? rr.bb + rr.rb : 0;
          conv.push({ ed, sd, g: rr.g, bb: rr.bb, rb: rr.rb, gRat, expH, obsH });
        }

        const hDays = conv.length;
        const cur = conv[hDays - 1];
        const d1 = cur.ed;
        const s1 = cur.sd;
        const g1Rat = cur.gRat;
        const w3 = conv.slice(-3);
        const w4 = conv.slice(-4);
        const w7 = conv.slice(-7);
        const w14 = conv.slice(-14);

        let d3 = 0;
        let d7 = 0;
        let d14 = 0;
        let g4 = 0;
        let bb4 = 0;
        let g7Eq = 0;
        let expH4 = 0;
        let obsH4 = 0;
        let ld7 = 0;
        let winAbs7 = 0;
        let lossAbs7 = 0;
        let winGEq7 = 0;

        for (const x of w3) d3 += x.ed;
        for (const x of w4) {
          g4 += x.g;
          bb4 += x.bb;
          expH4 += x.expH;
          obsH4 += x.obsH;
        }
        for (const x of w7) {
          d7 += x.ed;
          g7Eq += x.gRat;
          if (x.sd < 0) ld7 += 1;
          if (x.ed > 0) winAbs7 += x.ed;
          else if (x.ed < 0) lossAbs7 += -x.ed;
          if (x.sd > 0) winGEq7 += x.gRat;
        }
        for (const x of w14) d14 += x.ed;

        let ls = 0;
        for (let i = hDays - 1; i >= 0; i -= 1) {
          if (conv[i].sd < 0) ls += 1;
          else break;
        }
        let ws = 0;
        for (let i = hDays - 1; i >= 0; i -= 1) {
          if (conv[i].sd > 0) ws += 1;
          else break;
        }
        let dsw = 0;
        for (let i = hDays - 1; i >= 0; i -= 1) {
          if (conv[i].ed >= 500 * kDiff) break;
          dsw += conv[i].ed;
        }

        const comp7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : 1.0;
        const winGr7 = g7Eq > 0 ? winGEq7 / g7Eq : 1.0;
        const ang7Norm = g7Eq >= 1.0 ? d7 / Math.max(1.0, g7Eq) : 0.0;
        const zDef4 = expH4 > 0 ? (expH4 - obsH4) / Math.max(Math.sqrt(expH4), 2.0) : 0.0;

        const k = kDiff;
        const hscale = Math.min(hDays, 7) / 7.0;
        const pLs = STREAK_TABLE[Math.min(ls, 7)] * 0.85;
        const pWg = clamp(1.0 - winGr7, 0.0, 1.0) * 10.0 * hscale;
        const pLd7 = clamp((ld7 - 2.0) / 5.0, 0.0, 1.0) * 8.0 * hscale;
        const pC7 = clamp(1.0 - Math.min(comp7, 1.0), 0.0, 1.0) * 6.0 * hscale;
        const pD1 = scale(d1, 0, -2500.0 * k, 10.0) - scale(d1, 0, 2000.0 * k, 10.0);
        const pD3 = scale(d3, 0, -4000.0 * k, 10.0);
        const pD7 = scale(d7, 0, -6000.0 * k, 10.0);
        const pAng = g7Eq >= 1.0 ? scale(ang7Norm, 0, -800.0 * k, 12.0) : 0.0;
        const pDsw = scale(dsw, 0, -6000.0 * k, 10.0);
        const penWs = ws >= 3 ? 12.0 : ws >= 2 ? 8.0 : s1 > 0 ? 4.0 : 0.0;
        const penD14 = scale(d14, 1500.0 * k, 6000.0 * k, 8.0);

        const core = 4.0 + pLs + pWg + pLd7 + pC7 + pD1 + pD3 + pD7 + pAng + pDsw - penWs - penD14;

        let raw;
        if (cat === "juggler") {
          const bbDef4 = g4 / JUGGLER_BB_BASE_DENOMINATOR - bb4;
          const jBb = scale(bbDef4, 0, 14.0, 14.0) - scale(bbDef4, 0, -10.0, 12.0);
          raw = (core + jBb) * 0.92;
        } else if (cat === "okidoki") {
          const oHp = scale(zDef4, 0, 2.0, 14.0) - scale(zDef4, 0, -1.2, 8.0);
          const oD1 = scale(d1, 0, -2500.0 * k, 4.0) - scale(d1, 0, 2000.0 * k, 4.0);
          raw = (core + oHp + oD1) * 0.92;
        } else if (cat === "at") {
          const aG = (s1 < 0 ? scale(g1Rat, 0.9, 1.7, 6.0) : 0.0) - scale(g1Rat, 0.6, 0.2, 4.0);
          raw = (core + aG) * 0.98;
        } else {
          const tG = -scale(g1Rat, 1.0, 1.8, 5.0);
          const tHp = scale(zDef4, 0, 2.0, 8.0) - scale(zDef4, 0, -1.2, 5.0);
          raw = (core + tG + tHp) * 0.95;
        }

        let clamped = clamp(raw, 0.0, 100.0);
        if (hDays < 5) clamped = Math.min(clamped, 50.0);
        const score = Math.round(clamped);

        dateMap.set(buildCandidateKey(m, r.sl), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateHinodeShimeHuntScore(metrics, context = {}) {
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = context?.hinodeShimeScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
