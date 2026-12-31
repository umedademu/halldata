const MS_PER_DAY = 86400000;

export const MEGA_BEAM_ASAKURA_A_LOGIC_KEY = "mega-beam-asakura-a";
export const MEGA_BEAM_ASAKURA_A_LOGIC_NAME = "メガビーム朝倉式";
export const MEGA_BEAM_ASAKURA_A_WINDOW_DAYS = 7;
export const MEGA_BEAM_ASAKURA_A_HISTORY_WINDOW_DAYS = 90;
export const MEGA_BEAM_ASAKURA_A_GAP_RESET_DAYS = 10;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const ATYPE_PATTERN =
  /ハナビ|ディスクアップ|バーサス|サンダーv|アレックス|クランキー|ニューパルサー|ケロット|クレアの秘宝伝|shake\s*bonus|異世界かるてっとbt|不二子bt|約束の扉|ボーナストリガー|bt$/iu;
const HANA_PATTERN = /ハナハナ/u;

function clamp(v, lo, hi) {
  return Math.max(lo, Math.min(hi, v));
}

function scale(v, lo, hi, pts) {
  if (!Number.isFinite(v) || hi === lo) return 0;
  return clamp((v - lo) / (hi - lo), 0, 1) * pts;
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
  if (!match) return null;
  return Math.round(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])) / MS_PER_DAY);
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function classifyMegaBeamAsakuraAMode(machineName) {
  const s = String(machineName ?? "").normalize("NFKC").trim();
  if (!s) return "at";
  if (JUGGLER_PATTERN.test(s)) return "juggler";
  if (ATYPE_PATTERN.test(s)) return "atype";
  return "at";
}

export function isMegaBeamAsakuraASignOnlyMachineDay(rows) {
  let activeCount = 0;
  let hasActiveGames = false;
  let hasPm1 = false;

  for (const r of Array.isArray(rows) ? rows : []) {
    const g = readNum(r?.games_count) ?? 0;
    const rawDiff = readNum(r?.raw_difference_value) ?? readNum(r?.difference_value);
    if (g > 0 || (rawDiff !== null && rawDiff !== 0)) {
      activeCount += 1;
      if (g > 0) hasActiveGames = true;
      if (rawDiff !== null) {
        if (!Number.isInteger(rawDiff) || Math.abs(rawDiff) > 1) {
          return false;
        }
        if (Math.abs(rawDiff) === 1) {
          hasPm1 = true;
        }
      }
    }
  }
  return activeCount > 0 && hasActiveGames && hasPm1;
}

export function buildMegaBeamAsakuraAScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = MEGA_BEAM_ASAKURA_A_HISTORY_WINDOW_DAYS,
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
  const maxGapDays = MEGA_BEAM_ASAKURA_A_GAP_RESET_DAYS;

  const byMachine = new Map();
  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) break;
    for (const r of rowsByDate.get(dt) ?? []) {
      const slot = String(r?.slot_number ?? "").trim();
      if (!/^\d+$/u.test(slot)) continue;
      const mn = normalizeName(r?.machine_name);
      if (!mn) continue;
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
    const mode = classifyMegaBeamAsakuraAMode(mn);
    const isJug = mode === "juggler";
    const isHana = HANA_PATTERN.test(mn);
    const mDates = [...dm.keys()].sort();
    const slotHist = new Map();
    const dailyBase = [];

    for (let i = 0; i < mDates.length; i += 1) {
      const dt = mDates[i];
      const di = parseUtcDayIndex(dt);
      if (di === null) continue;
      const rs = dm.get(dt) ?? [];
      const isSignToday = isMegaBeamAsakuraASignOnlyMachineDay(rs);

      let dg = 0;
      let db = 0;
      let drb = 0;
      let dd = 0;
      let dd2 = 0;

      for (const r of rs) {
        const g = readNum(r?.games_count) ?? 0;
        const bb = readNum(readBb(r)) ?? 0;
        const rb = readNum(readRb(r)) ?? 0;
        const rawDiff = readNum(r?.raw_difference_value) ?? readNum(r?.difference_value);
        const selDiff = readNum(readSelectedDiff(r, mn));
        const rawD = isSignToday ? (rawDiff ?? 0) : (selDiff ?? rawDiff ?? 0);
        const bd = readNum(readBonusDiff(r, mn)) ?? readNum(r?.bonus_difference_value);
        const signSource = isSignToday ? (rawDiff ?? 0) : rawD;
        const sign = signSource > 0 ? 1 : signSource < 0 ? -1 : 0;

        dg += g;
        db += bb + rb;
        drb += rb;
        dd += rawD;
        dd2 += rawD * rawD;

        const s = String(r.slot_number).trim();
        let h = slotHist.get(s);
        if (!h) {
          h = [];
          slotHist.set(s, h);
        }
        if (h.length > 0 && di - h[h.length - 1].di > maxGapDays) {
          h = [];
          slotHist.set(s, h);
        }
        const hc =
          isJug && g >= 2500 && rb > 0 && g / rb <= 300 && bb + rb > 0 && g / (bb + rb) <= 145
            ? 1
            : 0;
        h.push({ dt, di, g, bb, rb, rawD, bd, sign, isSign: isSignToday, hc });
      }

      dailyBase.push({
        dt,
        di,
        n: rs.length,
        sumG: dg,
        sumB: db,
        sumRb: drb,
        sumD: dd,
        sumD2: dd2,
        isSign: isSignToday,
      });

      if (!targetDates.has(dt)) continue;

      let totN = 0;
      let sumG = 0;
      let sumB = 0;
      let sumRb = 0;
      let rn = 0;
      let sumRealD = 0;
      let sumRealD2 = 0;

      for (const b of dailyBase) {
        if (di - b.di <= spanDays) {
          totN += b.n;
          sumG += b.sumG;
          sumB += b.sumB;
          sumRb += b.sumRb;
          if (!b.isSign) {
            rn += b.n;
            sumRealD += b.sumD;
            sumRealD2 += b.sumD2;
          }
        }
      }

      const avgG = totN > 0 ? sumG / totN : 2200;
      const avgB = totN > 0 ? sumB / totN : 15;
      const avgRb = totN > 0 ? sumRb / totN : 6;
      let kDiff = isJug || mode === "atype" || isHana ? 1.0 : 2.0;
      if (rn >= 60 && !isJug) {
        const mdV = sumRealD / rn;
        const vdV = Math.max(0, sumRealD2 / rn - mdV * mdV);
        kDiff = clamp(Math.sqrt(vdV) / 1100.0, 0.8, 3.5);
      }

      let dayMap = scoreByDate.get(dt);
      if (!dayMap) {
        dayMap = new Map();
        scoreByDate.set(dt, dayMap);
      }

      for (const r of rs) {
        const s = String(r.slot_number).trim();
        const hFull = slotHist.get(s) ?? [];
        const hWin = hFull.filter((x) => di - x.di <= spanDays);
        if (hWin.length < 3) continue;

        const effDs = hWin.map((x) => {
          if (x.isSign) {
            if (isJug && x.bd !== null) return x.bd;
            const grat = clamp(x.g / Math.max(500, avgG), 0.15, 2.2);
            return x.sign * 1000 * kDiff * grat;
          }
          return x.rawD;
        });

        const tailSum = (arr, w, fn) => {
          let total = 0;
          const start = Math.max(0, arr.length - w);
          for (let k = start; k < arr.length; k += 1) {
            total += fn(arr[k]);
          }
          return total;
        };

        let ls = 0;
        for (let j = hWin.length - 1; j >= 0; j -= 1) {
          if (hWin[j].sign < 0) ls += 1;
          else break;
        }
        let ws = 0;
        for (let j = hWin.length - 1; j >= 0; j -= 1) {
          if (hWin[j].sign > 0) ws += 1;
          else break;
        }

        let score = 0;
        if (mode === "juggler") {
          const g2 = tailSum(hWin, 2, (x) => x.g);
          const g3 = tailSum(hWin, 3, (x) => x.g);
          const b2 = tailSum(hWin, 2, (x) => x.bb + x.rb);
          const b3 = tailSum(hWin, 3, (x) => x.bb + x.rb);
          const rb3 = tailSum(hWin, 3, (x) => x.rb);
          const sign2 = tailSum(hWin, 2, (x) => x.sign);
          const combDen3 = b3 > 0 ? g3 / b3 : 999;

          let raw = 12.0;
          raw += scale(g2 / Math.max(1000, 2 * avgG), 1.2, 0.15, 20.0);
          raw += scale(b2 / Math.max(6, 2 * avgB), 1.2, 0.15, 20.0);
          raw += scale(g3 / Math.max(1500, 3 * avgG), 1.2, 0.2, 10.0);
          raw += scale(rb3 / Math.max(3, 3 * avgRb), 1.2, 0.2, 10.0);
          raw += scale(-sign2, -2.0, 2.0, 12.0);
          raw += Math.min(ls, 5) * 3.0;
          raw += g3 >= 1500 ? scale(combDen3, 145.0, 240.0, 10.0) : 4.0;
          raw -= ws * 6.0;
          raw -= hWin[hWin.length - 1].hc ? 10.0 : 0.0;
          score = clamp(Math.round(raw * (100.0 / 108.0)), 0, 100);
        } else if (mode === "atype") {
          const g1 = hWin[hWin.length - 1].g;
          const g2 = tailSum(hWin, 2, (x) => x.g);
          const g7 = tailSum(hWin, 7, (x) => x.g);
          const rb7 = tailSum(hWin, 7, (x) => x.rb);
          let raw = 15.0;
          raw += scale(g1 / Math.max(500, avgG), 0.3, 2.2, 30.0);
          raw += scale(g2 / Math.max(1000, 2 * avgG), 0.4, 2.0, 25.0);
          raw += scale(g7 / Math.max(2000, 7 * avgG), 0.5, 1.8, 15.0);
          raw += scale(rb7 / Math.max(2, 7 * avgRb), 0.5, 2.0, 15.0);
          score = clamp(Math.round(raw), 0, 100);
        } else {
          const d1 = effDs[effDs.length - 1];
          const d5 = tailSum(effDs, 5, (x) => x);
          const d14 = tailSum(effDs, 14, (x) => x);
          const g5 = tailSum(hWin, 5, (x) => x.g);
          let raw = 32.0;
          raw += scale(d14, -5000 * kDiff, 4000 * kDiff, 24.0);
          raw += scale(d5, -2000 * kDiff, 3000 * kDiff, 8.0);
          raw += scale(g5 / Math.max(1500, 5 * avgG), 0.5, 1.6, 14.0);
          raw -= scale(d1, 500 * kDiff, 2200 * kDiff, 16.0);
          score = clamp(Math.round(raw), 0, 100);
        }

        dayMap.set(buildCandidateKey(mn, s), score);
      }
    }
  }

  return scoreByDate;
}

export function calculateMegaBeamAsakuraAHuntScore(metrics, context = {}) {
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = context?.megaBeamAsakuraAScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
