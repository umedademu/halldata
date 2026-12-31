export const WONDERLAND_OGORI_MISAWA_LOGIC_KEY = "wonderland-ogori-misawa";
export const WONDERLAND_OGORI_MISAWA_LOGIC_NAME = "ワンダーランド小郡三沢式";
export const WONDERLAND_OGORI_MISAWA_WINDOW_DAYS = 7;
export const WONDERLAND_OGORI_MISAWA_HISTORY_WINDOW_DAYS = 30;
export const WONDERLAND_OGORI_MISAWA_BASELINE_CALENDAR_DAYS = 90;
export const WONDERLAND_OGORI_MISAWA_RESET_HISTORY_GAP_DAYS = 14;

const JUGGLER_OR_NORMAL_A_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター|ハナビ|サンダーV|バーサス|アレックス|ディスクアップ|クレア|タコスロ/u;

const DEFAULT_MACHINE_BASELINE = Object.freeze({
  avgG: 2000,
  meanAbsAng: 350,
});

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeMachineText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, "")
    .trim();
}

export function isWonderlandOgoriMisawaJugglerOrAType(machineName) {
  const normalizedName = normalizeMachineText(machineName);
  return Boolean(normalizedName) && JUGGLER_OR_NORMAL_A_PATTERN.test(normalizedName);
}

function parseIsoDateUtcMs(dateText) {
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(String(dateText ?? ""))) {
    return null;
  }
  const ms = Date.parse(`${dateText}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function summarizeHistorySlice(entries, count) {
  const start = Math.max(0, entries.length - count);
  let g = 0;
  let bb = 0;
  let rb = 0;
  let diff = 0;
  let lossDays = 0;
  const n = entries.length - start;
  for (let i = start; i < entries.length; i += 1) {
    const e = entries[i];
    g += e.g;
    bb += e.bb;
    rb += e.rb;
    diff += e.diff;
    if (e.diff < 0) lossDays += 1;
  }
  return {
    n,
    g,
    bb,
    rb,
    diff,
    lossDays,
    combDen: g > 0 && bb + rb > 0 ? g / (bb + rb) : 9999,
    angle: g > 0 ? (diff / g) * 1000 : 0,
  };
}

/**
 * 基準日以前（基準日を含む直近90暦日以内）の機種別実績ベースライン（平均G・平均絶対差枚角度）を算出。
 * ジャグラー・ノーマルAタイプは固定基準を用いるため対象外。
 * 毎回90暦日窓内を再合算するため、単機種／複数機種混在／90日切出し／全期間で完全一致を保証する。
 */
export function buildWonderlandOgoriMisawaMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  options = {},
) {
  const {
    hasMeaningfulResult,
    normalizeHuntScoreMachineName,
    readNumber,
    readHuntScoreDifferenceValue,
  } = helpers;
  const windowDays = Math.max(
    1,
    Number(options?.windowDays) || WONDERLAND_OGORI_MISAWA_BASELINE_CALENDAR_DAYS,
  );
  const windowSpanMs = (windowDays - 1) * 86400000;
  const machineBucketsByName = new Map();
  const baselinesByDate = new Map();

  for (let dateIndex = 0; dateIndex < businessDates.length; dateIndex += 1) {
    const date = businessDates[dateIndex];
    const dateMs = parseIsoDateUtcMs(date);
    const dateRows = rowsByDate.get(date) ?? [];
    const dailyByMachine = new Map();

    for (const row of dateRows) {
      if (!hasMeaningfulResult(row)) continue;
      const machineName = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!machineName || isWonderlandOgoriMisawaJugglerOrAType(machineName)) continue;
      let bucket = dailyByMachine.get(machineName);
      if (!bucket) {
        bucket = { dateIndex, dateMs, g: 0, rows: 0, absAngSum: 0, absAngCount: 0 };
        dailyByMachine.set(machineName, bucket);
      }
      const g = readNumber(row?.games_count) ?? 0;
      if (g > 0) {
        const diff = readHuntScoreDifferenceValue(row, config?.differenceMode, machineName);
        bucket.g += g;
        bucket.rows += 1;
        if (g >= 1500) {
          bucket.absAngSum += Math.abs((diff / g) * 1000);
          bucket.absAngCount += 1;
        }
      }
    }

    for (const [machineName, dailyBucket] of dailyByMachine.entries()) {
      let buckets = machineBucketsByName.get(machineName);
      if (!buckets) {
        buckets = [];
        machineBucketsByName.set(machineName, buckets);
      }
      buckets.push(dailyBucket);
    }

    const cutoffMs = dateMs !== null ? dateMs - windowSpanMs : null;
    const dateSnapshot = new Map();
    for (const machineName of dailyByMachine.keys()) {
      const buckets = machineBucketsByName.get(machineName);
      if (!buckets || buckets.length === 0) continue;
      let startOffset = 0;
      while (startOffset < buckets.length) {
        const b = buckets[startOffset];
        const expired =
          cutoffMs !== null && b.dateMs !== null
            ? b.dateMs < cutoffMs
            : b.dateIndex < dateIndex - (windowDays - 1);
        if (!expired) break;
        startOffset += 1;
      }
      if (startOffset > 0) buckets.splice(0, startOffset);

      let cumG = 0;
      let cumRows = 0;
      let absAngSum = 0;
      let absAngCount = 0;
      for (let i = 0; i < buckets.length; i += 1) {
        cumG += buckets[i].g;
        cumRows += buckets[i].rows;
        absAngSum += buckets[i].absAngSum;
        absAngCount += buckets[i].absAngCount;
      }
      dateSnapshot.set(machineName, {
        avgG: cumRows > 0 ? cumG / cumRows : DEFAULT_MACHINE_BASELINE.avgG,
        meanAbsAng: absAngCount >= 20 ? absAngSum / absAngCount : DEFAULT_MACHINE_BASELINE.meanAbsAng,
      });
    }
    baselinesByDate.set(date, dateSnapshot);
  }
  return baselinesByDate;
}

export function buildWonderlandOgoriMisawaMetrics(
  historyWindowRows,
  currentMachineName,
  machineBaseline,
  helpers,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }
  const { readWindowField } = helpers;
  const meaningfulEntries = [];
  for (let i = 0; i < historyWindowRows.length; i += 1) {
    const wr = historyWindowRows[i];
    const g = readWindowField(wr, "games");
    const diff = wr.differenceValue;
    if (!(g > 0 || diff !== 0)) continue;
    meaningfulEntries.push({
      g,
      bb: readWindowField(wr, "bbCount"),
      rb: readWindowField(wr, "rbCount"),
      diff,
    });
  }
  const entries =
    meaningfulEntries.length > WONDERLAND_OGORI_MISAWA_HISTORY_WINDOW_DAYS
      ? meaningfulEntries.slice(-WONDERLAND_OGORI_MISAWA_HISTORY_WINDOW_DAYS)
      : meaningfulEntries;
  const hLen = entries.length;
  const mode = isWonderlandOgoriMisawaJugglerOrAType(currentMachineName) ? "juggler" : "at";
  const baseline = machineBaseline ?? DEFAULT_MACHINE_BASELINE;
  const volScale = mode === "at" ? clamp(baseline.meanAbsAng / 350.0, 1.0, 2.5) : 1.0;

  const w3 = summarizeHistorySlice(entries, 3);
  const w7 = summarizeHistorySlice(entries, 7);

  let lossStreak = 0;
  for (let i = hLen - 1; i >= 0; i -= 1) {
    if (entries[i].diff < 0) lossStreak += 1;
    else break;
  }
  let winStreak = 0;
  for (let i = hLen - 1; i >= 0; i -= 1) {
    if (entries[i].diff > 0) winStreak += 1;
    else break;
  }

  let dsHc = 999;
  if (mode === "at") {
    const minG = Math.max(2000, baseline.avgG * 0.9);
    for (let k = 1; k <= hLen; k += 1) {
      const e = entries[hLen - k];
      const payout = e.g > 0 ? ((e.g * 3 + e.diff) / (e.g * 3)) * 100 : 100;
      if (e.g >= minG && (e.diff >= 1500 || payout >= 106.0)) {
        dsHc = k;
        break;
      }
    }
  }

  return {
    mode,
    hLen,
    lossStreak,
    winStreak,
    dsHc,
    volScale,
    w3Diff: w3.diff,
    w7G: w7.g,
    w7Diff: w7.diff,
    w7LossDays: w7.lossDays,
    w7CombDen: w7.combDen,
    w7Angle: w7.angle,
  };
}

export function calculateWonderlandOgoriMisawaHuntScore(metrics, weights = null) {
  const m = metrics?.wonderlandOgoriMisawa ?? metrics;
  if (!m) return 0;
  const w = Array.isArray(weights) ? weights : [1, 1, 1, 1, 1, 1];

  if (m.mode === "juggler") {
    if (m.hLen === 0) return 35;
    let score = 40.0;
    score += w[0] * clamp(-m.w7Diff / 150.0, -18.0, 26.0);
    score += w[1] * clamp(-m.w3Diff / 200.0, -8.0, 12.0);
    if (m.hLen >= 5) {
      score += w[2] * ((m.w7LossDays - 3.5) * 2.2);
    }
    score += w[3] * Math.min(8.0, Math.max(0, m.lossStreak - 1) * 2.0);
    if (m.w7G >= 8000) {
      if (m.w7CombDen >= 162.0) score += w[4] * 6.0;
      else if (m.w7CombDen <= 142.0) score -= w[4] * 6.0;
    }
    if (m.hLen >= 5 && m.w7G < 7000) {
      score -= w[5] * 7.0;
    }
    const cap = m.hLen < 4 ? 55 : 100;
    return Math.round(clamp(score, 0, cap));
  }

  if (m.hLen === 0) return 38;
  let score = 38.0;
  const vs = m.volScale;
  if (m.lossStreak >= 5) score += w[0] * 20.0;
  else if (m.lossStreak >= 4) score += w[0] * 17.0;
  else if (m.lossStreak >= 3) score += w[0] * 14.0;
  else if (m.lossStreak >= 1) score += w[0] * 3.0;

  score += w[1] * clamp(-m.w3Diff / (220.0 * vs), -10.0, 14.0);

  if (m.hLen >= 5) {
    if (m.w7Angle >= -280.0 * vs && m.w7Angle <= -40.0 * vs) score += w[2] * 10.0;
    else if (m.w7Angle > 50.0 * vs) score -= w[2] * 8.0;
  }

  if (m.w7Diff >= 2500.0 * vs) score -= w[3] * 12.0;
  else if (m.w7Diff >= 1200.0 * vs) score -= w[3] * 6.0;

  if (m.hLen >= 10 && m.dsHc >= 14) score += w[4] * 10.0;
  else if (m.dsHc <= 2) score -= w[4] * 8.0;

  if (m.winStreak === 2) score -= w[5] * 6.0;

  const cap = m.hLen < 3 ? 55 : 100;
  return Math.round(clamp(score, 0, cap));
}
