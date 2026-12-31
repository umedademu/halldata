export const MJ_ARENA_AIRPORT_C_LOGIC_KEY = "mj-arena-airport-c";
export const MJ_ARENA_AIRPORT_C_LOGIC_NAME = "MJアリーナ空港式C";
export const MJ_ARENA_AIRPORT_C_WINDOW_DAYS = 7;
export const MJ_ARENA_AIRPORT_C_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const GAP_RESET_DAYS = 14;
const BASE_SCORE = 52.0;
const POS_ANGLE_FACTOR = 0.45;
const SHORT_HISTORY_CAP = 64.0;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスター/u;
const OKIDOKI_PATTERN = /沖ドキ|南国育ち|チバリヨ|ヤバチバ|花笠/u;
const ATYPE_PATTERN =
  /ケロット|ニューパルサー|ハナビ|タコスロ|アレックス|クレアの秘宝伝|サンダーv|バーサス|クランキー|ディスクアップ|ハナハナ|ボーナストリガー|bonus\s*trigger|約束の扉|(?<![a-z0-9])lbパチスロ|bt$|bt[^a-z]|ハイパーラッシュ|ワードオブライツ|マタドール/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function clamp01(value) {
  return clamp(value, 0, 1);
}

function hyp(value, scale) {
  return value > 0 ? value / (value + scale) : 0;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function parseSlotInt(slotNumber) {
  const text = String(slotNumber ?? "").trim();
  if (!/^\d+$/u.test(text)) {
    return null;
  }
  const parsed = Number.parseInt(text, 10);
  return Number.isFinite(parsed) ? parsed : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function getMjArenaAirportCMachineCategory(machineName) {
  const normalized = String(machineName ?? "").normalize("NFKC").trim();
  if (!normalized) {
    return "at";
  }
  if (JUGGLER_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (OKIDOKI_PATTERN.test(normalized)) {
    return "okidoki";
  }
  if (ATYPE_PATTERN.test(normalized)) {
    return "atype";
  }
  return "at";
}

function detectCornerSlots(sortedSlotInts) {
  const corners = new Set();
  if (sortedSlotInts.length < 5) {
    return corners;
  }
  let run = [];
  for (const si of sortedSlotInts) {
    if (run.length === 0 || si === run[run.length - 1] + 1) {
      run.push(si);
    } else {
      if (run.length >= 3) {
        corners.add(run[0]);
        corners.add(run[run.length - 1]);
      }
      run = [si];
    }
  }
  if (run.length >= 3) {
    corners.add(run[0]);
    corners.add(run[run.length - 1]);
  }
  return corners;
}

export function buildMjArenaAirportCScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers = {},
  windowDays = MJ_ARENA_AIRPORT_C_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Math.trunc(Number(windowDays) || MJ_ARENA_AIRPORT_C_HISTORY_WINDOW_DAYS),
  );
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

  const byMachineDate = new Map();
  for (const d of businessDates) {
    if (d > maxTargetDate) {
      break;
    }
    const dMs = parseIsoDateUtcMs(d);
    if (dMs === null) {
      continue;
    }
    const dateRows = rowsByDate.get(d);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }
    for (const row of dateRows) {
      const hasMeaningful =
        typeof helpers?.hasMeaningfulResult === "function"
          ? helpers.hasMeaningfulResult(row)
          : readNum(row?.difference_value) !== null;
      if (!hasMeaningful) {
        continue;
      }
      const machineName =
        typeof helpers?.normalizeMachineName === "function"
          ? helpers.normalizeMachineName(row?.machine_name)
          : String(row?.machine_name ?? "").trim();
      const slotText = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotText) {
        continue;
      }
      const diffVal =
        typeof helpers?.readDifferenceValue === "function"
          ? readNum(helpers.readDifferenceValue(row, machineName))
          : readNum(row?.difference_value);
      const games = Math.max(0, readNum(row?.games_count) ?? 0);
      const diff = Number.isFinite(diffVal) ? diffVal : 0;
      const slotInt = parseSlotInt(slotText);

      let mMap = byMachineDate.get(machineName);
      if (!mMap) {
        mMap = new Map();
        byMachineDate.set(machineName, mMap);
      }
      let dayEntries = mMap.get(d);
      if (!dayEntries) {
        dayEntries = { date: d, ms: dMs, slots: new Map() };
        mMap.set(d, dayEntries);
      }
      dayEntries.slots.set(slotText, { slotText, slotInt, games, diff });
    }
  }

  const scoreByDate = new Map();
  const maxSpanMs = (normalizedWindowDays - 1) * MS_PER_DAY;

  for (const [machineName, mDateMap] of byMachineDate.entries()) {
    const cat = getMjArenaAirportCMachineCategory(machineName);
    const isAtOrOki = cat === "at" || cat === "okidoki";
    const mDates = [...mDateMap.keys()].sort();

    const slotHist = new Map();
    const epochDays = [];
    let prevMs = null;

    for (const d of mDates) {
      const dayObj = mDateMap.get(d);
      const curMs = dayObj.ms;
      if (prevMs !== null && (curMs - prevMs) / MS_PER_DAY > GAP_RESET_DAYS) {
        slotHist.clear();
        epochDays.length = 0;
      }
      prevMs = curMs;

      for (const existingSlot of [...slotHist.keys()]) {
        if (!dayObj.slots.has(existingSlot)) {
          slotHist.delete(existingSlot);
        }
      }

      const entriesArr = [...dayObj.slots.values()];
      for (const entry of entriesArr) {
        let hist = slotHist.get(entry.slotText);
        if (!hist) {
          hist = [];
          slotHist.set(entry.slotText, hist);
        }
        hist.push({ ms: curMs, games: entry.games, diff: entry.diff });
        while (hist.length > 0 && curMs - hist[0].ms > maxSpanMs) {
          hist.shift();
        }
      }

      epochDays.push({ ms: curMs, entries: entriesArr });
      while (epochDays.length > 0 && curMs - epochDays[0].ms > maxSpanMs) {
        epochDays.shift();
      }

      if (!targetDates.has(d)) {
        continue;
      }

      let sumAbsAng = 0;
      let cntAbsAng = 0;
      let sumG = 0;
      let cntG = 0;
      for (const ep of epochDays) {
        for (const er of ep.entries) {
          sumG += er.games;
          cntG += 1;
          if (isAtOrOki && er.games >= 1500) {
            sumAbsAng += (Math.abs(er.diff) / er.games) * 1000.0;
            cntAbsAng += 1;
          }
        }
      }
      const volScale = isAtOrOki
        ? clamp((cntAbsAng >= 20 ? sumAbsAng / cntAbsAng : 350.0) / 350.0, 1.0, 2.5)
        : 1.0;
      const epochAvgG = cntG >= 20 ? sumG / cntG : 2500.0;

      const sortedSlotInts = entriesArr
        .map((e) => e.slotInt)
        .filter((v) => v !== null)
        .sort((a, b) => a - b);
      const cornerSet = detectCornerSlots(sortedSlotInts);
      const prevDiffByInt = new Map();
      for (const e of entriesArr) {
        if (e.slotInt !== null) {
          prevDiffByInt.set(e.slotInt, e.diff);
        }
      }

      let dateScoreMap = scoreByDate.get(d);
      if (!dateScoreMap) {
        dateScoreMap = new Map();
        scoreByDate.set(d, dateScoreMap);
      }

      for (const entry of entriesArr) {
        const hist = slotHist.get(entry.slotText) ?? [];
        const hLen = hist.length;
        const g1 = entry.games;

        const start7 = Math.max(0, hLen - 7);
        let d7 = 0;
        let g7 = 0;
        for (let i = start7; i < hLen; i += 1) {
          d7 += hist[i].diff;
          g7 += hist[i].games;
        }

        const start14 = Math.max(0, hLen - 14);
        const n14 = hLen - start14;
        let d14 = 0;
        let g14 = 0;
        for (let i = start14; i < hLen; i += 1) {
          d14 += hist[i].diff;
          g14 += hist[i].games;
        }

        const g14Ratio = n14 > 0 && epochAvgG > 0 ? g14 / n14 / epochAvgG : 1.0;
        const isCorner = entry.slotInt !== null && cornerSet.has(entry.slotInt);
        const adj1BigWin =
          entry.slotInt !== null &&
          ((prevDiffByInt.get(entry.slotInt - 1) ?? 0) >= 2000 ||
            (prevDiffByInt.get(entry.slotInt + 1) ?? 0) >= 2000);

        let score = BASE_SCORE;
        if (cat === "juggler") {
          const ang7 = (d7 / (g7 + 4000.0)) * 1000.0;
          const ang14 = (d14 / (g14 + 8000.0)) * 1000.0;
          score +=
            ang7 < 0
              ? 26.0 * hyp(-ang7, 180.0)
              : -26.0 * POS_ANGLE_FACTOR * hyp(ang7, 180.0);
          score +=
            ang14 < 0
              ? 18.0 * hyp(-ang14, 180.0)
              : -18.0 * POS_ANGLE_FACTOR * hyp(ang14, 180.0);
          if (hLen >= 7 && g14Ratio > 1.05) {
            score -= 6.0 * clamp01((g14Ratio - 1.05) / 0.25);
          }
          if (g1 === 0) {
            score -= 4.0;
          }
          if (isCorner) {
            score -= 3.0;
          }
        } else {
          const scEff = isAtOrOki ? 240.0 * volScale : 180.0;
          const g07 = isAtOrOki ? 5000.0 : 4000.0;
          const g014 = isAtOrOki ? 10000.0 : 8000.0;
          const ang7 = (d7 / (g7 + g07)) * 1000.0;
          const ang14 = (d14 / (g14 + g014)) * 1000.0;
          score +=
            ang7 < 0
              ? 20.0 * hyp(-ang7, scEff)
              : -20.0 * POS_ANGLE_FACTOR * hyp(ang7, scEff);
          score +=
            ang14 < 0
              ? 26.0 * hyp(-ang14, scEff)
              : -26.0 * POS_ANGLE_FACTOR * hyp(ang14, scEff);
          if (hLen >= 7 && g14Ratio > 1.05) {
            score -= 6.0 * clamp01((g14Ratio - 1.05) / 0.25);
          }
          if (g1 === 0) {
            score -= 4.0;
          }
          if (cat === "at" && adj1BigWin) {
            score -= 4.0;
          }
          if (cat === "at" && isCorner) {
            score -= 4.0;
          }
        }

        if (hLen < 5) {
          score = Math.min(score, SHORT_HISTORY_CAP);
        }

        const finalScore = Math.floor(clamp(score, 0.0, 100.0) + 0.5);
        dateScoreMap.set(buildCandidateKey(machineName, entry.slotText), finalScore);
      }
    }
  }

  return scoreByDate;
}

export function calculateMjArenaAirportCHuntScore(metrics, context = {}) {
  const scoreMap = context?.mjArenaAirportCScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
