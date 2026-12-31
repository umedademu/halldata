export const PLAZA_HONTEN_II_LOGIC_KEY = "plaza-honten-ii";
export const PLAZA_HONTEN_II_LOGIC_NAME = "プラザ本店II式";
export const PLAZA_HONTEN_II_WINDOW_DAYS = 7;
export const PLAZA_HONTEN_II_HISTORY_WINDOW_DAYS = 90;
export const PLAZA_HONTEN_II_BASELINE_CALENDAR_DAYS = 60;
export const PLAZA_HONTEN_II_GAP_RESET_DAYS = 14;

const MS_PER_DAY = 86400000;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const OKISLO_AT_MACHINE_PATTERN = /沖ドキ|チバリヨ|ヤバチバ|南国育ち/u;
const NORMAL_ATYPE_MACHINE_PATTERN =
  /ハナハナ|ハイビリターン|マタドール|ハナビ|タコスロ|サンダーV|クレアの秘宝伝|アレックス|ツインエンジェル|ディスクアップ|ニューパルサー|SHAKE\s*BONUS|不二子BT|異世界かるてっとBT|ヱヴァンゲリヲン[～~]約束の扉|エウレカセブン.*TYPE-ART|ドルアーガの塔|ハイパーラッシュ|クランキー|バーサス|戦国恋姫/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale01(value, low, high) {
  if (!Number.isFinite(value) || high <= low) {
    return 0;
  }
  return clamp((value - low) / (high - low), 0, 1);
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
}

export function classifyPlazaHontenIIMode(machineName) {
  const text = String(machineName ?? "").normalize("NFKC").trim();
  if (!text) return "at";
  if (JUGGLER_MACHINE_PATTERN.test(text)) return "juggler";
  if (OKISLO_AT_MACHINE_PATTERN.test(text)) return "okislo_at";
  return "at";
}

export function isPlazaHontenIIPureAtMachine(machineName) {
  const text = String(machineName ?? "").normalize("NFKC").trim();
  if (!text) return true;
  if (JUGGLER_MACHINE_PATTERN.test(text)) return false;
  if (OKISLO_AT_MACHINE_PATTERN.test(text)) return false;
  if (NORMAL_ATYPE_MACHINE_PATTERN.test(text)) return false;
  return true;
}

export function buildPlazaHontenIICandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

/**
 * プラザ本店II式（plaza-honten-ii）の日別スコアマップを構築する。
 * 基準日以前のみを使用し、直近60暦日の機種別因果ベースラインと
 * 14暦日超ギャップ自動リセット付き連続履歴で全機種を一貫採点する。
 */
export function buildPlazaHontenIIScoreByDate(
  rowsByDate,
  businessDates,
  targetDateSet = null,
  options = {},
) {
  const gapResetDays = Number(options.gapResetDays ?? PLAZA_HONTEN_II_GAP_RESET_DAYS);
  const baselineCalendarDays = Number(
    options.baselineCalendarDays ?? PLAZA_HONTEN_II_BASELINE_CALENDAR_DAYS,
  );
  const slotResetDatesByMachine = options.slotResetDatesByMachine ?? null;
  const normalizeMachineName =
    typeof options.normalizeMachineName === "function" ? options.normalizeMachineName : null;
  const readDifferenceValue =
    typeof options.readDifferenceValue === "function" ? options.readDifferenceValue : null;

  const dailyMachineStats = new Map();
  const slotHistories = new Map();
  const scoreByDate = new Map();

  for (const baseDate of businessDates) {
    const baseMs = parseIsoDateUtcMs(baseDate);
    if (baseMs === null) continue;
    const dayRows = rowsByDate.get(baseDate) ?? [];

    const byMachine = new Map();
    for (const r of dayRows) {
      const rawName = String(r?.machine_name ?? "").trim();
      const mname = normalizeMachineName ? normalizeMachineName(rawName) : rawName;
      if (!mname) continue;
      let list = byMachine.get(mname);
      if (!list) {
        list = [];
        byMachine.set(mname, list);
      }
      list.push(r);
    }

    for (const [mname, mrows] of byMachine.entries()) {
      let dg = 0;
      let dbb = 0;
      let drb = 0;
      let dc = 0;
      let ds2 = 0;
      const mResetSet = slotResetDatesByMachine?.get(mname) ?? null;
      const resetToday = Boolean(mResetSet && mResetSet.has(baseDate));

      for (const r of mrows) {
        const sn = String(r?.slot_number ?? "").trim();
        const g = Number(r?.games_count) || 0;
        const dv = readDifferenceValue
          ? Number(readDifferenceValue(r, mname)) || 0
          : Number(r?.difference_value) || 0;
        const bb = Number(r?.bb_count) || 0;
        const rb = Number(r?.rb_count) || 0;
        dg += g;
        dbb += bb;
        drb += rb;
        ds2 += dv * dv;
        dc += 1;

        const ckey = buildPlazaHontenIICandidateKey(mname, sn);
        let hist = slotHistories.get(ckey);
        if (!hist) {
          hist = [];
          slotHistories.set(ckey, hist);
        }
        if (resetToday) {
          hist.length = 0;
        } else if (hist.length > 0) {
          const gapDays = (baseMs - hist[hist.length - 1].ms) / MS_PER_DAY;
          if (gapDays > gapResetDays) {
            hist.length = 0;
          }
        }
        hist.push({ ms: baseMs, g, d: dv, bb, rb });
        if (hist.length > 60) {
          hist.shift();
        }
      }

      let mStats = dailyMachineStats.get(mname);
      if (!mStats) {
        mStats = [];
        dailyMachineStats.set(mname, mStats);
      }
      mStats.push({ ms: baseMs, g: dg, bb: dbb, rb: drb, s2: ds2, cnt: dc });
    }

    if (targetDateSet && !targetDateSet.has(baseDate)) {
      continue;
    }

    const dayScores = new Map();
    const cutoffMs = baseMs - (baselineCalendarDays - 1) * MS_PER_DAY;

    for (const [mname, mrows] of byMachine.entries()) {
      const mode = classifyPlazaHontenIIMode(mname);
      const isPureAt = isPlazaHontenIIPureAtMachine(mname);
      const mStats = dailyMachineStats.get(mname) ?? [];

      let bg = 0;
      let bbb = 0;
      let brb = 0;
      let bc = 0;
      let bs2 = 0;
      for (let i = mStats.length - 1; i >= 0; i -= 1) {
        const st = mStats[i];
        if (st.ms < cutoffMs) break;
        bg += st.g;
        bbb += st.bb;
        brb += st.rb;
        bs2 += st.s2;
        bc += st.cnt;
      }

      const hasRb = bg > 10000 && brb >= 20;
      const hasBb = bg > 10000 && bbb >= 20;
      const mPrb = hasRb ? brb / bg : mode === "juggler" ? 1 / 345 : 0;
      const mPbb = hasBb ? bbb / bg : mode === "juggler" ? 1 / 265 : 0;
      const mRms = bc >= 20 ? Math.sqrt(bs2 / bc) : 2500.0;
      const volScale = Math.max(1.0, mRms / 1400.0);

      for (const r of mrows) {
        const sn = String(r?.slot_number ?? "").trim();
        const ckey = buildPlazaHontenIICandidateKey(mname, sn);
        const hist = slotHistories.get(ckey);
        if (!hist || hist.length === 0) continue;

        const last = hist[hist.length - 1];
        const g1 = last.g;
        const d1 = last.d;
        const bb1 = last.bb;
        const rb1 = last.rb;

        const n2 = Math.min(2, hist.length);
        let d2 = 0;
        for (let i = hist.length - n2; i < hist.length; i += 1) d2 += hist[i].d;

        const n7 = Math.min(7, hist.length);
        let g7 = 0;
        for (let i = hist.length - n7; i < hist.length; i += 1) g7 += hist[i].g;
        const g7Eff = (g7 / n7) * 7.0;

        let streak = 0;
        for (let i = hist.length - 1; i >= 0; i -= 1) {
          if (hist[i].d < 0) streak += 1;
          else break;
        }

        const zRb1 =
          g1 > 0 && mPrb > 0
            ? (rb1 - g1 * mPrb) / Math.sqrt(Math.max(g1 * mPrb * (1 - mPrb), 1.0))
            : 0.0;
        const zBb1 =
          g1 > 0 && mPbb > 0
            ? (bb1 - g1 * mPbb) / Math.sqrt(Math.max(g1 * mPbb * (1 - mPbb), 1.0))
            : 0.0;
        const angle1 = g1 > 0 ? (d1 / Math.max(g1, 500)) * 1000.0 : 0.0;
        const g1Tr = clamp(g1 / 3000.0, 0.0, 1.0);

        let raw = 0;
        if (mode === "juggler") {
          raw = 35.0;
          raw += 26.0 * scale01(4800.0 - g1, 0, 4300);
          raw += 14.0 * scale01(34000.0 - g7Eff, 0, 24000);
          raw += 12.0 * scale01(-angle1, 0, 600);
          raw += 8.0 * scale01(-d2, 0, 2500);
          raw += 8.0 * scale01(streak, 1, 5);
          raw -= 10.0 * scale01(g7Eff, 34000, 52000);
        } else if (mode === "okislo_at") {
          raw = 24.0;
          raw += 24.0 * scale01(-d1 / volScale, 0, 2200);
          raw += 16.0 * scale01(-d2 / volScale, 0, 3200);
          raw += 14.0 * scale01(g1, 1500, 6500);
          raw += 8.0 * scale01(g7Eff, 10000, 35000);
          raw += 10.0 * scale01(streak, 1, 5);
          raw += 8.0 * (hasBb ? scale01(-zBb1, 0, 2.5) * g1Tr : 0.0);
          raw -= g1 === 0 ? 14.0 : 0.0;
          raw -= g1 > 0 && g1 < 1500 ? 6.0 : 0.0;
          raw -= 14.0 * scale01(d1 / volScale, 1500, 4000);
          raw -= 6.0 * (hasRb ? scale01(zRb1, 0.8, 2.5) * g1Tr : 0.0);
        } else {
          raw = 30.0;
          raw += 20.0 * scale01(-d1 / volScale, 0, 2200);
          raw += 12.0 * scale01(-d2 / volScale, 0, 3200);
          raw += 16.0 * scale01(-angle1 / volScale, 0, 650);
          raw += 10.0 * scale01(g1, 1500, 6000);
          raw += 14.0 * scale01(streak, 1, 5);
          if (isPureAt && hasRb && d1 < 0 && g1 >= 2500) {
            raw += 12.0 * scale01(zRb1, 0.5, 2.5) * g1Tr;
          }
          raw -= g1 === 0 ? 16.0 : 0.0;
          raw -= g1 > 0 && g1 < 1500 ? 5.0 : 0.0;
          raw -= 14.0 * scale01(d1 / volScale, 1200, 3800);
          raw -= d1 >= 500 && d1 < 1200 * volScale ? 4.0 : 0.0;
        }

        const displayScore = Math.round(clamp(raw, 0, 100));
        dayScores.set(ckey, { rawScore: raw, displayScore, mode });
      }
    }
    scoreByDate.set(baseDate, dayScores);
  }

  return scoreByDate;
}

export function calculatePlazaHontenIIHuntScore(metrics, context = {}) {
  const scoreMap = context?.plazaHontenIIScoreByCandidateKey;
  if (scoreMap instanceof Map) {
    const key = buildPlazaHontenIICandidateKey(metrics?.machineName, metrics?.slotNumber);
    const entry = scoreMap.get(key);
    if (entry && Number.isFinite(entry.rawScore)) {
      return entry.rawScore;
    }
    if (Number.isFinite(entry)) {
      return entry;
    }
    return null;
  }
  const rawScore = Number(metrics?.plazaHontenIIRawScore);
  return Number.isFinite(rawScore) ? rawScore : null;
}
