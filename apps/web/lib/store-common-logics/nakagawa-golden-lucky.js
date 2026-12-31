export const NAKAGAWA_GOLDEN_LUCKY_LOGIC_KEY = "nakagawa-golden-lucky";
export const NAKAGAWA_GOLDEN_LUCKY_LOGIC_NAME = "那珂川ゴールデンラッキー式";
export const NAKAGAWA_GOLDEN_LUCKY_WINDOW_DAYS = 7;
export const NAKAGAWA_GOLDEN_LUCKY_HISTORY_WINDOW_DAYS = 60;

const GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const OKIDOKI_PATTERN = /沖ドキ/u;
const HANAHANA_OTHER_A_PATTERN =
  /ハナハナ|ハナビ|花火|ニューパルサー|ディスクアップ|クランキー|バーサス|サンダーv|アレックス|クレアの秘宝伝|ケロット|マタドール|ハイハイシオサイ|ファミスタ|ハイパーラッシュ|マッピー|ワードオブライツ|ドルアーガ|ボーナストリガー|bonus\s*trigger|約束の扉|異世界かるてっとbt|^lbパチスロ|a-slot\+|aslot\+|なめ猫|a-live/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeMachineKey(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function diffCalendarDays(laterDateText, earlierDateText) {
  const laterMs = parseIsoDateUtcMs(laterDateText);
  const earlierMs = parseIsoDateUtcMs(earlierDateText);
  if (laterMs === null || earlierMs === null) {
    return null;
  }
  return Math.round((laterMs - earlierMs) / MS_PER_DAY);
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function resolveNakagawaGoldenLuckyCategory(machineName) {
  const key = normalizeMachineKey(machineName);
  if (!key) {
    return "at_smaslo";
  }
  if (JUGGLER_PATTERN.test(key)) {
    return "juggler";
  }
  if (OKIDOKI_PATTERN.test(key)) {
    return "okidoki";
  }
  if (HANAHANA_OTHER_A_PATTERN.test(key)) {
    return /ハナハナ/u.test(key) ? "hanahana" : "other_a";
  }
  return "at_smaslo";
}

function resolveNormalizedResetDates(config) {
  if (!Array.isArray(config?.resetHistoryDates) || config.resetHistoryDates.length === 0) {
    return [];
  }
  return config.resetHistoryDates
    .map((v) => String(v ?? "").trim())
    .filter((v) => /^\d{4}-\d{2}-\d{2}$/u.test(v))
    .sort();
}

function resolveActiveResetDate(resetDates, baseDate) {
  let latest = null;
  for (const rd of resetDates) {
    if (rd <= baseDate && (!latest || rd > latest)) {
      latest = rd;
    }
  }
  return latest;
}

function summarizeWindow(hist, maxLen) {
  const lim = Math.min(maxLen, hist.length);
  let games = 0;
  let diff = 0;
  let clip3kDiff = 0;
  let bb = 0;
  let rb = 0;
  let lossDays = 0;
  let maxDiff = -Infinity;
  for (let i = 0; i < lim; i += 1) {
    const rec = hist[i];
    games += rec.games;
    diff += rec.diff;
    clip3kDiff += clamp(rec.diff, -3000, 3000);
    bb += rec.bb;
    rb += rec.rb;
    if (rec.diff < 0) {
      lossDays += 1;
    }
    if (rec.diff > maxDiff) {
      maxDiff = rec.diff;
    }
  }
  return {
    n: lim,
    games,
    diff,
    clip3kDiff,
    bb,
    rb,
    lossDays,
    maxDiff: maxDiff === -Infinity ? 0 : maxDiff,
  };
}

export function computeNakagawaGoldenLuckyRawScore(category, hist, machineAnchor = null) {
  const histDays = hist.length;
  if (histDays === 0) {
    return category === "juggler" || category === "hanahana" || category === "other_a" ? 40 : 50;
  }

  if (category === "okidoki") {
    const w60 = summarizeWindow(hist, 60);
    const w45 = summarizeWindow(hist, 45);
    const priorG = 2500;
    const anchorRb =
      machineAnchor && Number.isFinite(machineAnchor.rbPer1k) && machineAnchor.rbPer1k > 0
        ? machineAnchor.rbPer1k
        : 2.75;
    const anchorCb =
      machineAnchor && Number.isFinite(machineAnchor.combPer1k) && machineAnchor.combPer1k > 0
        ? machineAnchor.combPer1k
        : 8.3;
    const rb60 = ((w60.rb + priorG * (anchorRb / 1000)) / (w60.games + priorG)) * 1000;
    const rb45 = ((w45.rb + priorG * (anchorRb / 1000)) / (w45.games + priorG)) * 1000;
    const cb60 = ((w60.bb + w60.rb + priorG * (anchorCb / 1000)) / (w60.games + priorG)) * 1000;
    const c1 = 50 * Math.tanh((rb60 - anchorRb) / 0.85);
    const c2 = 30 * Math.tanh((rb45 - anchorRb) / 0.85);
    const c3 = 20 * Math.tanh((cb60 - anchorCb) / 2.2);
    const ramp = 0.3 + 0.7 * Math.min(1, histDays / 14);
    return clamp(50 + (c1 + c2 + c3) * 0.45 * ramp, 0, 100);
  }

  if (category === "at_smaslo") {
    const w30 = summarizeWindow(hist, 30);
    const w45 = summarizeWindow(hist, 45);
    const w60 = summarizeWindow(hist, 60);
    const priorG = 3000;
    const p45 = (w45.diff / (w45.games + priorG)) * 1000;
    const pc30 = (w30.clip3kDiff / (w30.games + priorG)) * 1000;
    const p60 = (w60.diff / (w60.games + priorG)) * 1000;
    const c1 = 45 * Math.tanh(p45 / 320);
    const c2 = 30 * Math.tanh(pc30 / 230);
    const c3 = 25 * Math.tanh(p60 / 320);
    const ramp = 0.3 + 0.7 * Math.min(1, histDays / 14);
    return clamp(50 + (c1 + c2 + c3) * 0.45 * ramp, 0, 100);
  }

  if (category === "juggler") {
    const w7 = summarizeWindow(hist, 7);
    const w14 = summarizeWindow(hist, 14);
    const w28 = summarizeWindow(hist, 28);
    let lossStreak = 0;
    for (let i = 0; i < Math.min(7, histDays); i += 1) {
      if (hist[i].diff < 0) {
        lossStreak += 1;
      } else {
        break;
      }
    }
    const prev = hist[0];
    const prevHiJug = prev.games >= 2000 && prev.rb > 0 && prev.games / prev.rb <= 300;
    const mx7 = clamp((1200 - w7.maxDiff) / 1200, 0, 1) * 20;
    const lr7 = w7.n > 0 ? clamp((w7.lossDays / w7.n - 0.3) / 0.6, 0, 1) * 20 : 10;
    const ls = clamp(lossStreak / 5, 0, 1) * 15;
    const ang28 =
      w28.games > 0 ? clamp(-((w28.diff / w28.games) * 1000) / 120, -0.5, 1) * 15 : 0;
    const ang14 =
      w14.games > 0 ? clamp(-((w14.diff / w14.games) * 1000) / 120, -0.5, 1) * 15 : 0;
    const rbr7 = w7.games > 0 ? w7.rb / w7.games : 1 / 380;
    const rbTerm = clamp((1 / 340 - rbr7) / (1 / 340 - 1 / 550), -0.5, 1) * 10;
    const g7Term = clamp((w7.games - 10000) / 15000, 0, 1) * 12;
    const prevPen = prevHiJug || prev.diff >= 1000 ? -12 : prev.diff > 0 ? -4 : 0;
    const rawIdx = mx7 + lr7 + ls + ang28 + ang14 + rbTerm + g7Term + prevPen;
    const ramp7 = 0.35 + 0.65 * Math.min(1, histDays / 7);
    return clamp(40 + 18 * Math.tanh((rawIdx - 32) / 36) * ramp7, 20, 58);
  }

  // hanahana & other_a: safe capped contrarian [24..54], zero contamination >=60
  const w7 = summarizeWindow(hist, 7);
  const w14 = summarizeWindow(hist, 14);
  const p7 = (w7.diff / (w7.games + 2000)) * 1000;
  const p14 = (w14.diff / (w14.games + 2500)) * 1000;
  const ramp7 = 0.35 + 0.65 * Math.min(1, histDays / 7);
  return clamp(40 + 14 * Math.tanh((-0.6 * p7 - 0.4 * p14) / 220) * ramp7, 24, 54);
}

export function buildNakagawaGoldenLuckyScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = NAKAGAWA_GOLDEN_LUCKY_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || NAKAGAWA_GOLDEN_LUCKY_HISTORY_WINDOW_DAYS,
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

  const resetDates = resolveNormalizedResetDates(config);
  const resetGapDays =
    Number.isFinite(Number(config?.resetHistoryGapDays)) && Number(config.resetHistoryGapDays) > 0
      ? Number(config.resetHistoryGapDays)
      : GAP_RESET_DAYS;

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
      if (!helpers.hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = helpers.normalizeMachineName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }

      let machineEntry = machineDataByName.get(machineName);
      if (!machineEntry) {
        machineEntry = { dates: [], slotsByDate: new Map(), dailyAgg: [] };
        machineDataByName.set(machineName, machineEntry);
      }
      let slotMap = machineEntry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        machineEntry.slotsByDate.set(date, slotMap);
        machineEntry.dates.push(date);
        machineEntry.dailyAgg.push({ date, games: 0, bb: 0, rb: 0 });
      }
      const games = Number(row?.games_count);
      const diff = helpers.readDifferenceValue(row, machineName);
      const bb = helpers.readEffectiveBbCount(row);
      const rb = helpers.readEffectiveRbCount(row);
      const gVal = Number.isFinite(games) ? games : 0;
      const dVal = Number.isFinite(diff) ? diff : 0;
      const bbVal = Number.isFinite(bb) ? bb : 0;
      const rbVal = Number.isFinite(rb) ? rb : 0;
      slotMap.set(slotNumber, { date, games: gVal, diff: dVal, bb: bbVal, rb: rbVal });
      const agg = machineEntry.dailyAgg[machineEntry.dailyAgg.length - 1];
      agg.games += gVal;
      agg.bb += bbVal;
      agg.rb += rbVal;
    }
  }

  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, machineEntry] of machineDataByName.entries()) {
    const category = resolveNakagawaGoldenLuckyCategory(machineName);
    const { dates, slotsByDate, dailyAgg } = machineEntry;

    for (let di = 0; di < dates.length; di += 1) {
      const baseDate = dates[di];
      if (!targetDates.has(baseDate)) {
        continue;
      }
      const targetMap = scoreByDate.get(baseDate);
      const activeReset = resolveActiveResetDate(resetDates, baseDate);

      let machineAnchor = null;
      if (category === "okidoki") {
        let mg = 0;
        let mbb = 0;
        let mrb = 0;
        const startIdx = Math.max(0, di - (normalizedWindowDays - 1));
        for (let j = di; j >= startIdx; j -= 1) {
          if (activeReset && dailyAgg[j].date < activeReset) {
            break;
          }
          mg += dailyAgg[j].games;
          mbb += dailyAgg[j].bb;
          mrb += dailyAgg[j].rb;
        }
        if (mg > 0) {
          machineAnchor = {
            rbPer1k: (mrb / mg) * 1000,
            combPer1k: ((mbb + mrb) / mg) * 1000,
          };
        }
      }

      const currentSlotMap = slotsByDate.get(baseDate);
      if (!currentSlotMap) {
        continue;
      }

      for (const slotNumber of currentSlotMap.keys()) {
        const hist = [];
        let newerDate = null;
        for (let j = di; j >= 0 && hist.length < normalizedWindowDays; j -= 1) {
          const d = dates[j];
          if (activeReset && d < activeReset) {
            break;
          }
          const rec = slotsByDate.get(d)?.get(slotNumber);
          if (!rec) {
            continue;
          }
          if (newerDate !== null) {
            const gap = diffCalendarDays(newerDate, d);
            if (gap !== null && gap > resetGapDays) {
              break;
            }
          }
          hist.push(rec);
          newerDate = d;
        }
        const rawScore = computeNakagawaGoldenLuckyRawScore(category, hist, machineAnchor);
        targetMap.set(buildCandidateKey(machineName, slotNumber), rawScore);
      }
    }
  }

  return scoreByDate;
}

export function calculateNakagawaGoldenLuckyHuntScore(metrics, context = {}) {
  const scoreMap = context?.nakagawaGoldenLuckyScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
