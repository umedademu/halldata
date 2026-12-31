export const GION_1_1_V1_LOGIC_KEY = "gion-1-1-v1";
export const GION_1_1_V1_LOGIC_NAME = "GION 1・1式";
export const GION_1_1_V1_WINDOW_DAYS = 7;
export const GION_1_1_V1_HISTORY_WINDOW_DAYS = 90;
export const GION_1_1_V1_GAP_RESET_DAYS = 14;

const GAP_RESET_DAYS = GION_1_1_V1_GAP_RESET_DAYS;
const MS_PER_DAY = 86400000;
const BASE_SCORE = 14.0;
const HIST_CAP_SHORT = 48.0;
const HIST_CAP_FULL = 64.0;
const TAIL_MATCH_BONUS = 36.0;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター|ハナハナ|マタドール|ハナビ|花火|サンダー|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shakebonustrigger|シェイク|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー|ジャックポット|ガメラ|エウレカセブン.*type-?art/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function satPos(x, k) {
  const v = x > 0 ? x : 0;
  return k > 0 ? v / (v + k) : 0;
}

function normalizeText(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isGion11V1RbMachine(machineName) {
  const normalized = normalizeText(machineName);
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

function parseIsoUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(laterDate, earlierDate) {
  const a = parseIsoUtcMs(laterDate);
  const b = parseIsoUtcMs(earlierDate);
  if (a === null || b === null) {
    return null;
  }
  return Math.round((a - b) / MS_PER_DAY);
}

function parseSlotInt(slotNumber) {
  const match = String(slotNumber ?? "").match(/\d+/u);
  return match ? Number.parseInt(match[0], 10) : null;
}

export function buildGion11V1CandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function buildGion11V1ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = GION_1_1_V1_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || GION_1_1_V1_HISTORY_WINDOW_DAYS,
  );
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

  const normalizeName =
    typeof helpers?.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers?.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => Number(row?.difference_value);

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
      const gamesRaw = Number(row?.games_count);
      const games = Number.isFinite(gamesRaw) ? gamesRaw : 0;
      const machineName = normalizeName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      const diffRaw = readDiff(row, machineName);
      const diff = Number.isFinite(diffRaw) ? diffRaw : 0;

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
        slotInt: parseSlotInt(slotNumber),
        games,
        diff,
      });
    }
  }

  for (const [machineName, entry] of machineDataByName.entries()) {
    const { dates: mDates, slotsByDate } = entry;
    const isRb = isGion11V1RbMachine(machineName);

    const dailyBase = mDates.map((d) => {
      const sm = slotsByDate.get(d);
      let g = 0;
      let rows = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (const r of sm.values()) {
        if (r.games > 0) {
          g += r.games;
          rows += 1;
          if (r.games >= 1500) {
            absAngSum += Math.abs((r.diff / r.games) * 1000);
            absAngCnt += 1;
          }
        }
      }
      return { date: d, g, rows, absAngSum, absAngCnt };
    });

    for (let di = 0; di < mDates.length; di += 1) {
      const baseDate = mDates[di];
      if (!targetDates.has(baseDate)) {
        continue;
      }

      const minCalDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
      let winStartIdx = di;
      while (winStartIdx > 0) {
        const prevD = mDates[winStartIdx - 1];
        if (minCalDate && prevD < minCalDate) {
          break;
        }
        const gap = diffCalendarDays(mDates[winStartIdx], prevD);
        if (gap !== null && gap > GAP_RESET_DAYS) {
          break;
        }
        winStartIdx -= 1;
      }

      let cumG = 0;
      let cumRows = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (let i = winStartIdx; i <= di; i += 1) {
        cumG += dailyBase[i].g;
        cumRows += dailyBase[i].rows;
        absAngSum += dailyBase[i].absAngSum;
        absAngCnt += dailyBase[i].absAngCnt;
      }
      const avgG = cumRows > 0 ? cumG / cumRows : 2800.0;
      const meanAbsAng = absAngCnt >= 20 ? absAngSum / absAngCnt : 350.0;
      const vs = isRb ? 1.0 : clamp(meanAbsAng / 350.0, 1.0, 2.5);

      const nextCalDate = shiftIsoDate(baseDate, 1);
      const nextCalTail = nextCalDate ? Number(nextCalDate.slice(-1)) : -1;

      const baseSlotMap = slotsByDate.get(baseDate);
      const outMap = scoreByDate.get(baseDate);

      for (const [slotNumber, curRec] of baseSlotMap.entries()) {
        const revHist = [];
        let newerDate = null;
        for (let i = di; i >= winStartIdx; i -= 1) {
          const d = mDates[i];
          const rec = slotsByDate.get(d)?.get(slotNumber);
          if (!rec) {
            break;
          }
          if (newerDate !== null) {
            const gap = diffCalendarDays(newerDate, d);
            if (gap !== null && gap > GAP_RESET_DAYS) {
              break;
            }
          }
          revHist.push(rec);
          newerDate = d;
        }
        revHist.reverse();
        const h = revHist.length;
        if (h === 0) {
          continue;
        }

        const w1 = revHist[h - 1];
        const start2 = Math.max(0, h - 2);
        let d2 = 0;
        for (let i = start2; i < h; i += 1) {
          d2 += revHist[i].diff;
        }

        const start7 = Math.max(0, h - 7);
        const n7 = h - start7;
        let d7 = 0;
        let g7 = 0;
        let loss7 = 0;
        for (let i = start7; i < h; i += 1) {
          d7 += revHist[i].diff;
          g7 += revHist[i].games;
          if (revHist[i].diff < 0) {
            loss7 += 1;
          }
        }

        let lossStreak = 0;
        for (let i = h - 1; i >= 0; i -= 1) {
          if (revHist[i].diff < 0) {
            lossStreak += 1;
          } else {
            break;
          }
        }
        let winStreak = 0;
        for (let i = h - 1; i >= 0; i -= 1) {
          if (revHist[i].diff > 0) {
            winStreak += 1;
          } else {
            break;
          }
        }

        const avgG7 = g7 / n7;
        const gRatio7 = avgG7 / Math.max(800.0, avgG);
        const lowG7 = clamp((1.15 - gRatio7) / 0.85, 0.0, 1.0);

        const dyn =
          BASE_SCORE +
          16.0 * (loss7 / n7) +
          11.0 * satPos(lossStreak, 2.5) +
          15.0 * satPos(-d7, 3200.0 * vs) +
          9.0 * satPos(-d2, 1400.0 * vs) +
          12.0 * lowG7 -
          9.0 * satPos(winStreak, 1.5) -
          5.0 * satPos(w1.diff, 1800.0 * vs) -
          (w1.games === 0 ? 7.0 : 0.0);

        const cap = h < 4 ? HIST_CAP_SHORT : HIST_CAP_FULL;
        let score = clamp(dyn, 0.0, cap);
        if (curRec.slotInt !== null && curRec.slotInt % 10 === nextCalTail) {
          score += TAIL_MATCH_BONUS;
        }
        const finalScore = Math.round(clamp(score, 0.0, 100.0) * 10.0) / 10.0;
        outMap.set(buildGion11V1CandidateKey(machineName, slotNumber), finalScore);
      }
    }
  }

  return scoreByDate;
}

export function calculateGion11V1HuntScore(metrics, context = {}) {
  const scoreMap = context?.gion11V1ScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildGion11V1CandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
