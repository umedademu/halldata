export const HINODE_ONOJO_E_LOGIC_KEY = "hinode-onojo-e";
export const HINODE_ONOJO_E_LOGIC_NAME = "HINODE大野城式E";
export const HINODE_ONOJO_E_WINDOW_DAYS = 7;
export const HINODE_ONOJO_E_HISTORY_WINDOW_DAYS = 90;

const HINODE_ONOJO_E_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴージャグラー|ゴージャグ|ハッピージャグラー|ウルトラミラクル|ミスタージャグラー/u;
const HINODE_ONOJO_E_ATYPE_PATTERN =
  /ケロット|ニューパルサー|ハナビ|アレックス|クレアの秘宝伝|サンダーv|バーサス|クランキー|ディスクアップ|ハナハナ|ボーナストリガー|bonus\s*trigger|約束の扉|(?<![a-z0-9])lbパチスロ|bt$|bt[^a-z]/iu;
const HINODE_ONOJO_E_OKIDOKI_PATTERN = /沖ドキ|南国育ち|チバリヨ/u;

const JUGGLER_BB_BASE_DENOMINATOR = 268.7;
const JUGGLER_PREV_RB_CUTOFF = 290;
const DIFF_STD_BASE = 1100;
const AT_CORE_RAW_MAX = 72;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale(value, low, high, points) {
  if (!Number.isFinite(value) || high === low) {
    return 0;
  }
  return clamp((value - low) / (high - low), 0, 1) * points;
}

function normalizeMachineNameForPattern(machineName) {
  return String(machineName ?? "").normalize("NFKC").trim();
}

export function isHinodeOnojoEJugglerMachine(machineName) {
  const normalized = normalizeMachineNameForPattern(machineName);
  return Boolean(normalized) && HINODE_ONOJO_E_JUGGLER_PATTERN.test(normalized);
}

export function getHinodeOnojoEMachineCategory(machineName) {
  const normalized = normalizeMachineNameForPattern(machineName);
  if (!normalized) {
    return "at";
  }
  if (HINODE_ONOJO_E_JUGGLER_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (HINODE_ONOJO_E_OKIDOKI_PATTERN.test(normalized)) {
    return "okidoki";
  }
  if (HINODE_ONOJO_E_ATYPE_PATTERN.test(normalized)) {
    return "atype";
  }
  return "at";
}

function shiftUtcDate(dateText, deltaDays) {
  const text = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return null;
  }
  const date = new Date(`${text}T00:00:00.000Z`);
  if (!Number.isFinite(date.getTime())) {
    return null;
  }
  date.setUTCDate(date.getUTCDate() + deltaDays);
  return date.toISOString().slice(0, 10);
}

function sumDifferenceValues(rows) {
  let total = 0;
  for (const row of rows) {
    total += row.differenceValue;
  }
  return total;
}

function sumWindowField(rows, readWindowField, fieldName) {
  let total = 0;
  for (const row of rows) {
    total += readWindowField(row, fieldName);
  }
  return total;
}

function calculateDiffSinceWinThreshold(differences, winThreshold) {
  let total = 0;
  for (let index = differences.length - 1; index >= 0; index -= 1) {
    const diff = differences[index];
    if (diff >= winThreshold) {
      break;
    }
    total += diff;
  }
  return total;
}

export function buildHinodeOnojoEMetrics(
  historyWindowRows,
  baseDate,
  currentMachineName,
  readWindowField,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const normalizedBaseDate = String(
    baseDate ?? historyWindowRows.at(-1)?.row?.target_date ?? "",
  ).trim();
  const cutoffDate = shiftUtcDate(
    normalizedBaseDate,
    -(HINODE_ONOJO_E_HISTORY_WINDOW_DAYS - 1),
  );
  const scopedRows = cutoffDate
    ? historyWindowRows.filter((windowRow) => {
        const rowDate = String(
          windowRow?.row?.target_date ?? windowRow?.target_date ?? "",
        ).trim();
        return !rowDate || (rowDate >= cutoffDate && rowDate <= normalizedBaseDate);
      })
    : historyWindowRows.slice(-HINODE_ONOJO_E_HISTORY_WINDOW_DAYS);

  if (scopedRows.length === 0) {
    return null;
  }

  const category = getHinodeOnojoEMachineCategory(currentMachineName);
  const historyDays = scopedRows.length;
  const curRow = scopedRows.at(-1);
  const slice3 = scopedRows.slice(-3);
  const slice4 = scopedRows.slice(-4);
  const slice5 = scopedRows.slice(-5);

  const diff1 = curRow.differenceValue;
  const diff3 = sumDifferenceValues(slice3);
  const diff4 = sumDifferenceValues(slice4);
  const diff5 = sumDifferenceValues(slice5);
  const diff2to4 = diff4 - diff1;

  const games4 = sumWindowField(slice4, readWindowField, "games");
  const bb4 = sumWindowField(slice4, readWindowField, "bbCount");
  const rb4 = sumWindowField(slice4, readWindowField, "rbCount");

  const prevGames = readWindowField(curRow, "games");
  const prevBb = readWindowField(curRow, "bbCount");
  const prevRb = readWindowField(curRow, "rbCount");

  let lossDays5 = 0;
  for (const row of slice5) {
    if (row.differenceValue < 0) {
      lossDays5 += 1;
    }
  }

  let lossStreak = 0;
  let streakDiff = 0;
  for (let index = scopedRows.length - 1; index >= 0; index -= 1) {
    const diff = scopedRows[index].differenceValue;
    if (diff < 0) {
      lossStreak += 1;
      streakDiff += diff;
    } else {
      break;
    }
  }

  let winStreak = 0;
  for (let index = scopedRows.length - 1; index >= 0; index -= 1) {
    if (scopedRows[index].differenceValue > 0) {
      winStreak += 1;
    } else {
      break;
    }
  }

  let diffSinceW500 = 0;
  let historyDiffs = null;
  if (category === "juggler") {
    for (let index = scopedRows.length - 1; index >= 0; index -= 1) {
      const diff = scopedRows[index].differenceValue;
      if (diff >= 500) {
        break;
      }
      diffSinceW500 += diff;
    }
  } else {
    historyDiffs = scopedRows.map((windowRow) => windowRow.differenceValue);
  }

  return {
    category,
    historyDays,
    diff1,
    diff3,
    diff4,
    diff5,
    diff2to4,
    games4,
    bb4,
    rb4,
    prevGames,
    prevBb,
    prevRb,
    lossDays5,
    lossStreak,
    streakDiff,
    winStreak,
    diffSinceW500,
    historyDiffs,
  };
}

export function buildHinodeOnojoEMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowDays = HINODE_ONOJO_E_HISTORY_WINDOW_DAYS,
) {
  const {
    hasMeaningfulResult,
    normalizeHuntScoreMachineName,
    readHuntScoreDifferenceValue,
    readNumber,
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
  } = helpers;
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || HINODE_ONOJO_E_HISTORY_WINDOW_DAYS,
  );
  const dailyBucketsByMachine = new Map();

  for (const date of businessDates) {
    const perMachineToday = new Map();
    for (const row of rowsByDate.get(date) ?? []) {
      if (!hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!machineName || isHinodeOnojoEJugglerMachine(machineName)) {
        continue;
      }
      let bucket = perMachineToday.get(machineName);
      if (!bucket) {
        bucket = {
          date,
          n: 0,
          sumDiff: 0,
          sumDiffSq: 0,
          sumGames: 0,
          sumBb: 0,
          sumRb: 0,
          nzBb: 0,
          nzRb: 0,
        };
        perMachineToday.set(machineName, bucket);
      }
      const diff = readHuntScoreDifferenceValue(row, config.differenceMode, machineName);
      const games = readNumber(row?.games_count) ?? 0;
      const bb = readRawRowEffectiveBbCount(row);
      const rb = readRawRowEffectiveRbCount(row);
      bucket.n += 1;
      bucket.sumDiff += diff;
      bucket.sumDiffSq += diff * diff;
      bucket.sumGames += games;
      bucket.sumBb += bb;
      bucket.sumRb += rb;
      if (bb > 0) {
        bucket.nzBb += 1;
      }
      if (rb > 0) {
        bucket.nzRb += 1;
      }
    }

    for (const [machineName, bucket] of perMachineToday.entries()) {
      let machineBuckets = dailyBucketsByMachine.get(machineName);
      if (!machineBuckets) {
        machineBuckets = [];
        dailyBucketsByMachine.set(machineName, machineBuckets);
      }
      machineBuckets.push(bucket);
    }
  }

  const baselinesByDate = new Map();

  for (const [machineName, buckets] of dailyBucketsByMachine.entries()) {
    const category = getHinodeOnojoEMachineCategory(machineName);
    let head = 0;

    for (let index = 0; index < buckets.length; index += 1) {
      const currentDate = buckets[index].date;
      const cutoffDate = shiftUtcDate(currentDate, -(normalizedWindowDays - 1));
      if (cutoffDate) {
        while (head <= index && buckets[head].date < cutoffDate) {
          head += 1;
        }
      } else {
        head = Math.max(0, index - (normalizedWindowDays - 1));
      }

      // 窓内の日次バケットを毎回直接合算し、単日切り出しと全期間で浮動小数点誤差が出ないようにする
      let n = 0;
      let sumDiff = 0;
      let sumDiffSq = 0;
      let sumGames = 0;
      let sumBb = 0;
      let sumRb = 0;
      let nzBb = 0;
      let nzRb = 0;
      for (let cursor = head; cursor <= index; cursor += 1) {
        const bucket = buckets[cursor];
        n += bucket.n;
        sumDiff += bucket.sumDiff;
        sumDiffSq += bucket.sumDiffSq;
        sumGames += bucket.sumGames;
        sumBb += bucket.sumBb;
        sumRb += bucket.sumRb;
        nzBb += bucket.nzBb;
        nzRb += bucket.nzRb;
      }

      const meanDiff = n > 0 ? sumDiff / n : 0;
      const varDiff = n > 1 ? Math.max(0, sumDiffSq / n - meanDiff * meanDiff) : 0;
      const stdDiff = Math.sqrt(varDiff);
      const kDiff =
        n >= 60
          ? clamp(stdDiff / DIFF_STD_BASE, 0.8, 3.5)
          : category === "atype"
            ? 1.0
            : 2.0;

      const bbNzRatio = n > 0 ? nzBb / n : 0;
      const rbNzRatio = n > 0 ? nzRb / n : 0;
      let hitMode = "none";
      let hitRate = 0;
      if (category === "atype" && bbNzRatio >= 0.4 && sumGames > 0) {
        hitMode = "bb";
        hitRate = sumBb / sumGames;
      } else if (
        category === "okidoki" &&
        (bbNzRatio >= 0.4 || rbNzRatio >= 0.4) &&
        sumGames > 0
      ) {
        hitMode = "bb_plus_rb";
        hitRate = (sumBb + sumRb) / sumGames;
      }
      const rbRate = rbNzRatio >= 0.4 && sumGames > 0 ? sumRb / sumGames : 0;

      let dateSnapshot = baselinesByDate.get(currentDate);
      if (!dateSnapshot) {
        dateSnapshot = new Map();
        baselinesByDate.set(currentDate, dateSnapshot);
      }
      dateSnapshot.set(machineName, {
        kDiff,
        hitMode,
        hitRate,
        rbRate,
      });
    }
  }

  return baselinesByDate;
}

export function calculateHinodeOnojoEHuntScore(metrics, context = {}) {
  const m = metrics?.hinodeOnojoE;
  if (!m) {
    return 0;
  }

  if (m.category === "juggler") {
    const bbDeficit4 = m.games4 / JUGGLER_BB_BASE_DENOMINATOR - m.bb4;
    const prevRbDenom =
      m.prevGames > 0 && m.prevRb > 0 ? m.prevGames / m.prevRb : 9999;
    const prevRbUnpaid =
      m.prevGames >= 3000 && prevRbDenom <= JUGGLER_PREV_RB_CUTOFF && m.diff1 <= 500;

    let rawScore = 5;
    rawScore += scale(bbDeficit4, 0, 16, 25);
    rawScore -= scale(bbDeficit4, 0, -10, 8);
    rawScore += scale(m.diff5, 0, -5500, 12);
    rawScore -= scale(m.diff5, 0, 3000, 10);
    rawScore += scale(m.diff2to4, 0, -4500, 10);
    rawScore += scale(m.diffSinceW500, 0, -6000, 16);
    rawScore += scale(m.streakDiff, 0, -5000, 10);
    rawScore += Math.min(m.lossDays5, 5) * 2;
    rawScore += Math.min(m.lossStreak, 6) * 1.5;
    if (m.diff4 <= -1500 && prevRbUnpaid) {
      rawScore += 3;
    }
    if (m.winStreak >= 3) {
      rawScore -= 12;
    } else if (m.winStreak >= 2) {
      rawScore -= 8;
    }
    if (m.diff3 >= 1500) {
      rawScore -= 6;
    }

    let clamped = clamp(rawScore, 0, 100);
    if (m.historyDays < 5) {
      clamped = Math.min(clamped, 50);
    }
    return Math.round(clamped);
  }

  const baseline =
    context?.hinodeOnojoEMachineBaselines?.get(metrics?.machineName) ?? {
      kDiff: m.category === "atype" ? 1.0 : 2.0,
      hitMode: "none",
      hitRate: 0,
      rbRate: 0,
    };
  const k = baseline.kDiff;
  const diffSinceWScaled = calculateDiffSinceWinThreshold(m.historyDiffs ?? [], 500 * k);

  const diffCoreScaled =
    5 +
    scale(m.diff5, 0, -5500 * k, 12) -
    scale(m.diff5, 0, 3000 * k, 10) +
    scale(m.diff2to4, 0, -4500 * k, 10) +
    scale(diffSinceWScaled, 0, -6000 * k, 16) +
    scale(m.streakDiff, 0, -5000 * k, 10) +
    Math.min(m.lossDays5, 5) * 2 +
    Math.min(m.lossStreak, 6) * 1.5 -
    (m.winStreak >= 3 ? 12 : m.winStreak >= 2 ? 8 : 0) -
    (m.diff3 >= 1500 * k ? 6 : 0);

  let rawScore;
  if (m.category === "atype" || m.category === "okidoki") {
    let hitPts = 0;
    if (baseline.hitMode !== "none" && baseline.hitRate > 0 && m.games4 > 0) {
      const hit4 = baseline.hitMode === "bb" ? m.bb4 : m.bb4 + m.rb4;
      const exp4 = m.games4 * baseline.hitRate;
      const zDef = (exp4 - hit4) / Math.max(Math.sqrt(exp4), 2.0);
      hitPts = scale(zDef, 0, 2.0, 25) - scale(zDef, 0, -1.2, 8);
    }

    let prevGoodUnpaid = false;
    if (m.prevGames >= 3000 && m.diff1 <= 500 * k) {
      if (m.category === "atype" && baseline.rbRate > 0) {
        prevGoodUnpaid = m.prevRb / m.prevGames >= baseline.rbRate * 1.2;
      } else if (baseline.hitMode !== "none" && baseline.hitRate > 0) {
        const prevHit = baseline.hitMode === "bb" ? m.prevBb : m.prevBb + m.prevRb;
        prevGoodUnpaid = prevHit / m.prevGames >= baseline.hitRate * 1.2;
      }
    }

    rawScore = diffCoreScaled + hitPts + (m.diff4 <= -1500 * k && prevGoodUnpaid ? 3 : 0);
  } else {
    // AT・スマスロ系は初当たり不足を外した純粋な「差枚凹み＋連敗＋未返済＋連勝回避」コアを100点満点へ換算
    rawScore = diffCoreScaled * (100 / AT_CORE_RAW_MAX);
  }

  let clamped = clamp(rawScore, 0, 100);
  if (m.historyDays < 5) {
    clamped = Math.min(clamped, 50);
  }
  return Math.round(clamped);
}
