export const WONDERLAND_MINAMIGAOKA_C_LOGIC_KEY = "wonderland-minamigaoka-c";
export const WONDERLAND_MINAMIGAOKA_C_LOGIC_NAME = "ワンダーランド南ヶ丘式C";
export const WONDERLAND_MINAMIGAOKA_C_WINDOW_DAYS = 7;
export const WONDERLAND_MINAMIGAOKA_C_HISTORY_WINDOW_DAYS = 90;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;

const DEFAULT_MACHINE_BASELINE = Object.freeze({
  avgG: 2800,
  hasHitSignal: false,
  avgHitDen: null,
  meanAbsAng: 300,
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

export function isWonderlandMinamigaokaCJugglerMachine(machineName) {
  const normalizedName = normalizeMachineText(machineName);
  return Boolean(normalizedName) && JUGGLER_MACHINE_PATTERN.test(normalizedName);
}

function parseIsoDateUtcMs(dateText) {
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(String(dateText ?? ""))) {
    return null;
  }
  const ms = Date.parse(`${dateText}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function extractValidSettingRates(settingDefinition) {
  const rawRates = Array.isArray(settingDefinition?.settingRates)
    ? settingDefinition.settingRates
    : [];
  const rates = [];
  for (const entry of rawRates) {
    const setting = Number(entry?.setting);
    const bb = Number(entry?.bb);
    const rb = Number(entry?.rb);
    if (
      Number.isFinite(setting) &&
      Number.isFinite(bb) &&
      bb > 0 &&
      bb < 1 &&
      Number.isFinite(rb) &&
      rb > 0 &&
      rb < 1
    ) {
      rates.push({
        setting,
        bb,
        rb,
        bbDen: 1 / bb,
        rbDen: 1 / rb,
        combDen: 1 / (bb + rb),
      });
    }
  }
  rates.sort((left, right) => left.setting - right.setting);
  return rates;
}

function calcSettingFiveSixProbability(games, bbCount, rbCount, rates) {
  if (!Array.isArray(rates) || rates.length === 0) {
    return null;
  }
  const g = Math.round(Number(games) || 0);
  const bb = Math.round(Number(bbCount) || 0);
  const rb = Math.round(Number(rbCount) || 0);
  if (g <= 0 || bb < 0 || rb < 0 || bb > g || rb > g) {
    return null;
  }

  let maxLogValue = Number.NEGATIVE_INFINITY;
  const logValues = new Array(rates.length);
  for (let index = 0; index < rates.length; index += 1) {
    const rate = rates[index];
    const lv =
      bb * Math.log(rate.bb) +
      (g - bb) * Math.log(1 - rate.bb) +
      rb * Math.log(rate.rb) +
      (g - rb) * Math.log(1 - rate.rb);
    logValues[index] = lv;
    if (lv > maxLogValue) {
      maxLogValue = lv;
    }
  }
  if (!Number.isFinite(maxLogValue)) {
    return null;
  }

  let totalWeight = 0;
  let highWeight = 0;
  for (let index = 0; index < rates.length; index += 1) {
    const weight = Math.exp(logValues[index] - maxLogValue);
    totalWeight += weight;
    if (rates[index].setting >= 5) {
      highWeight += weight;
    }
  }
  if (!Number.isFinite(totalWeight) || totalWeight <= 0) {
    return null;
  }
  return highWeight / totalWeight;
}

function rateDen(games, count) {
  return games > 0 && count > 0 ? games / count : 9999;
}

function summarizeHistorySlice(entries, count) {
  const start = Math.max(0, entries.length - count);
  let games = 0;
  let bb = 0;
  let rb = 0;
  let diff = 0;
  const n = entries.length - start;
  for (let index = start; index < entries.length; index += 1) {
    const entry = entries[index];
    games += entry.g;
    bb += entry.bb;
    rb += entry.rb;
    diff += entry.diff;
  }
  return {
    n,
    g: games,
    bb,
    rb,
    diff,
    avgG: n > 0 ? games / n : 0,
    rbDen: rateDen(games, rb),
    combDen: rateDen(games, bb + rb),
    angle: games > 0 ? (diff / games) * 1000 : 0,
  };
}

function isHighContentEntry(entry, mode, rates, s4Rate, baseline) {
  const { g, bb, rb, diff } = entry;
  if (mode === "juggler") {
    const rbDen = rateDen(g, rb);
    const combDen = rateDen(g, bb + rb);
    if (rates.length > 0) {
      const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
      if (Number.isFinite(p56)) {
        return (g >= 3000 && p56 >= 0.5) || (g >= 4000 && rbDen <= 300 && combDen <= 145);
      }
    }
    return (g >= 3000 && rbDen <= 310 && combDen <= 140) || (g >= 4000 && rbDen <= 300 && combDen <= 145);
  }

  if (mode === "atype" && rates.length > 0) {
    const p56 = calcSettingFiveSixProbability(g, bb, rb, rates);
    if (Number.isFinite(p56)) {
      const rbDen = rateDen(g, rb);
      const combDen = rateDen(g, bb + rb);
      const rbCut = s4Rate ? s4Rate.rbDen * 0.96 : 300;
      const cCut = s4Rate ? s4Rate.combDen * 1.02 : 145;
      const minG = Math.max(2000, Math.min(3500, baseline.avgG));
      return (g >= minG && p56 >= 0.5) || (g >= minG + 1000 && rbDen <= rbCut && combDen <= cCut);
    }
  }

  const minG = Math.max(2000, baseline.avgG * 0.9);
  const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 100;
  return g >= minG && (diff >= 1500 || payout >= 106.0);
}

/**
 * 基準日以前（基準日を含む直近 windowDays 暦日以内）の機種別実績平均を算出する。
 * ジャグラー系は固定基準を用いるため対象外。
 * 暦日窓＋毎回窓内合算とすることで、単機種／複数機種混在・単日90日切出し／全期間で
 * 浮動小数点誤差を含め0件一致（完全一致）を保証する。
 */
export function buildWonderlandMinamigaokaCMachineBaselinesByDate(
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
    readRawRowEffectiveBbCount,
    readRawRowEffectiveRbCount,
    readHuntScoreDifferenceValue,
  } = helpers;
  const windowDays = Math.max(
    1,
    Number(options?.windowDays) || WONDERLAND_MINAMIGAOKA_C_HISTORY_WINDOW_DAYS,
  );
  const windowSpanMs = (windowDays - 1) * 86400000;
  const targetDateIndexSet =
    options?.targetDateIndexes instanceof Set
      ? options.targetDateIndexes
      : Array.isArray(options?.targetDateIndexes)
        ? new Set(options.targetDateIndexes)
        : null;

  const machineBucketsByName = new Map();
  const baselinesByDate = new Map();

  for (let dateIndex = 0; dateIndex < businessDates.length; dateIndex += 1) {
    const date = businessDates[dateIndex];
    const dateMs = parseIsoDateUtcMs(date);
    const dateRows = rowsByDate.get(date) ?? [];
    const dailyByMachine = new Map();

    for (const row of dateRows) {
      if (!hasMeaningfulResult(row)) {
        continue;
      }
      const machineName = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!machineName || isWonderlandMinamigaokaCJugglerMachine(machineName)) {
        continue;
      }
      let bucket = dailyByMachine.get(machineName);
      if (!bucket) {
        bucket = {
          dateIndex,
          dateMs,
          g: 0,
          hits: 0,
          rows: 0,
          hitRows: 0,
          absAngSum: 0,
          absAngCount: 0,
        };
        dailyByMachine.set(machineName, bucket);
      }

      const g = readNumber(row?.games_count) ?? 0;
      if (g > 0) {
        const bb = readRawRowEffectiveBbCount(row);
        const rb = readRawRowEffectiveRbCount(row);
        const diff = readHuntScoreDifferenceValue(row, config?.differenceMode, machineName);
        bucket.g += g;
        bucket.rows += 1;
        if (bb + rb > 0) {
          bucket.hits += bb + rb;
          bucket.hitRows += 1;
        }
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

    if (targetDateIndexSet && !targetDateIndexSet.has(dateIndex)) {
      continue;
    }

    const cutoffMs = dateMs !== null ? dateMs - windowSpanMs : null;
    const minDateIndex = dateIndex - (windowDays - 1);
    const dateSnapshot = new Map();

    for (const machineName of dailyByMachine.keys()) {
      const buckets = machineBucketsByName.get(machineName);
      if (!buckets || buckets.length === 0) {
        continue;
      }

      let startOffset = 0;
      while (startOffset < buckets.length) {
        const bucket = buckets[startOffset];
        const expired =
          cutoffMs !== null && bucket.dateMs !== null
            ? bucket.dateMs < cutoffMs
            : bucket.dateIndex < minDateIndex;
        if (!expired) {
          break;
        }
        startOffset += 1;
      }
      if (startOffset > 0) {
        buckets.splice(0, startOffset);
      }

      let cumG = 0;
      let cumHits = 0;
      let cumRows = 0;
      let cumHitRows = 0;
      let absAngSum = 0;
      let absAngCount = 0;

      for (let index = 0; index < buckets.length; index += 1) {
        const bucket = buckets[index];
        cumG += bucket.g;
        cumHits += bucket.hits;
        cumRows += bucket.rows;
        cumHitRows += bucket.hitRows;
        absAngSum += bucket.absAngSum;
        absAngCount += bucket.absAngCount;
      }

      const avgG = cumRows > 0 ? cumG / cumRows : DEFAULT_MACHINE_BASELINE.avgG;
      const hasHitSignal = cumRows > 0 && cumHitRows / cumRows >= 0.5 && cumHits > 0;
      const avgHitDen = hasHitSignal ? cumG / cumHits : null;
      const meanAbsAng =
        absAngCount >= 20 ? absAngSum / absAngCount : DEFAULT_MACHINE_BASELINE.meanAbsAng;

      dateSnapshot.set(machineName, {
        avgG,
        hasHitSignal,
        avgHitDen,
        meanAbsAng,
      });
    }

    baselinesByDate.set(date, dateSnapshot);
  }

  return baselinesByDate;
}

export function buildWonderlandMinamigaokaCMetrics(
  historyWindowRows,
  currentMachineName,
  settingDefinition,
  machineBaseline,
  helpers,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }

  const { readWindowField } = helpers;
  const meaningfulEntries = [];
  for (let index = 0; index < historyWindowRows.length; index += 1) {
    const windowRow = historyWindowRows[index];
    const g = readWindowField(windowRow, "games");
    const diff = windowRow.differenceValue;
    if (!(g > 0 || diff !== 0)) {
      continue;
    }
    meaningfulEntries.push({
      g,
      bb: readWindowField(windowRow, "bbCount"),
      rb: readWindowField(windowRow, "rbCount"),
      diff,
    });
  }
  const lastRawRow = historyWindowRows.at(-1);
  const lastRawMeaningful =
    Boolean(lastRawRow) &&
    (readWindowField(lastRawRow, "games") > 0 || lastRawRow.differenceValue !== 0);
  const entries = !lastRawMeaningful
    ? []
    : meaningfulEntries.length > WONDERLAND_MINAMIGAOKA_C_HISTORY_WINDOW_DAYS
      ? meaningfulEntries.slice(-WONDERLAND_MINAMIGAOKA_C_HISTORY_WINDOW_DAYS)
      : meaningfulEntries;
  const hLen = entries.length;

  const isJuggler = isWonderlandMinamigaokaCJugglerMachine(currentMachineName);
  const rates = extractValidSettingRates(settingDefinition);
  const mode = isJuggler ? "juggler" : rates.length > 0 ? "atype" : "at";
  const baseline = machineBaseline ?? DEFAULT_MACHINE_BASELINE;

  const s1Rate = rates.length > 0 ? rates[0] : null;
  const s2Rate = rates.length >= 2 ? rates[1] : s1Rate;
  const s3Rate = rates.length >= 3 ? rates[Math.floor((rates.length - 1) / 2)] : s1Rate;
  const s4Rate = rates.length >= 4 ? rates[rates.length - 3] : s3Rate;

  const w1 = summarizeHistorySlice(entries, 1);
  const w3 = summarizeHistorySlice(entries, 3);
  const w5 = summarizeHistorySlice(entries, 5);
  const w7 = summarizeHistorySlice(entries, 7);
  const w10 = summarizeHistorySlice(entries, 10);
  const w14 = summarizeHistorySlice(entries, 14);
  const w21 = summarizeHistorySlice(entries, 21);
  const w30 = summarizeHistorySlice(entries, 30);

  let lossStreak = 0;
  for (let index = hLen - 1; index >= 0; index -= 1) {
    if (entries[index].diff < 0) {
      lossStreak += 1;
    } else {
      break;
    }
  }

  const volScale = mode === "at" ? clamp(baseline.meanAbsAng / 350.0, 1.0, 2.5) : 1.0;
  const sinkCut = mode === "at" ? -1000 * volScale : -1000;

  let sink7 = 0;
  const maxSinkBack = Math.min(30, hLen);
  for (let back = 0; back < maxSinkBack; back += 1) {
    const end = hLen - back;
    const start = Math.max(0, end - 7);
    if (end - start < 5) {
      break;
    }
    let sumDiff = 0;
    for (let index = start; index < end; index += 1) {
      sumDiff += entries[index].diff;
    }
    if (sumDiff <= sinkCut) {
      sink7 += 1;
    } else {
      break;
    }
  }

  let dsHc = 999;
  for (let k = 1; k <= hLen; k += 1) {
    if (isHighContentEntry(entries[hLen - k], mode, rates, s4Rate, baseline)) {
      dsHc = k;
      break;
    }
  }

  const p56_1 = rates.length > 0 ? calcSettingFiveSixProbability(w1.g, w1.bb, w1.rb, rates) : null;

  return {
    mode,
    hLen,
    lossStreak,
    sink7,
    dsHc,
    p56_1,
    volScale,
    avgG: baseline.avgG,
    hasHitSignal: baseline.hasHitSignal,
    avgHitDen: baseline.avgHitDen,
    s1CombDen: s1Rate?.combDen ?? null,
    s2RbDen: s2Rate?.rbDen ?? null,
    s3CombDen: s3Rate?.combDen ?? null,
    s4CombDen: s4Rate?.combDen ?? null,
    w1G: w1.g,
    w1Diff: w1.diff,
    w1RbDen: w1.rbDen,
    w1CombDen: w1.combDen,
    w3Diff: w3.diff,
    w5Diff: w5.diff,
    w7G: w7.g,
    w7Diff: w7.diff,
    w7Angle: w7.angle,
    w7CombDen: w7.combDen,
    w10G: w10.g,
    w10CombDen: w10.combDen,
    w14G: w14.g,
    w14CombDen: w14.combDen,
    w21CombDen: w21.combDen,
    w30AvgG: w30.avgG,
  };
}

export function calculateWonderlandMinamigaokaCHuntScore(metrics) {
  const m = metrics?.wonderlandMinamigaokaC;
  if (!m) {
    return 0;
  }

  let score = 42;

  if (m.mode === "juggler") {
    // 1. 7日差枚角度の適正沈み帯
    if (m.w7G >= 10000) {
      if (m.w7Angle >= -250 && m.w7Angle <= -50) {
        score += 16;
      } else if (m.w7Angle >= -400 && m.w7Angle < -250) {
        score += 8;
      } else if (m.w7Angle > -50 && m.w7Angle <= 0) {
        score += 6;
      }
    }
    // 2. 7日沈み滞在日数
    score += Math.min(12, m.sink7 * 2);
    // 3. 10日合算の重さ
    if (m.w10G >= 14000 && m.w10CombDen >= 170) {
      score += 10;
    } else if (m.w10G >= 14000 && m.w10CombDen >= 160) {
      score += 7;
    } else if (m.w10G >= 12000 && m.w10CombDen >= 155) {
      score += 4;
    }
    // 4. 連敗数の適正帯
    if (m.lossStreak >= 5 && m.lossStreak <= 6) {
      score += 9;
    } else if (m.lossStreak >= 3 && m.lossStreak <= 4) {
      score += 6;
    } else if (m.lossStreak >= 1) {
      score += 2;
    }
    // 5. 高内容ローテ間隔 + 前日高内容不発
    if (m.hLen >= 21 && m.dsHc >= 21) {
      score += 8;
    } else if (m.hLen >= 10 && m.dsHc >= 10) {
      score += 4;
    } else if (m.dsHc === 1) {
      score += 4;
    }
    if (m.w1G >= 3500 && Number.isFinite(m.p56_1) && m.p56_1 >= 0.5 && m.w1Diff < 1000) {
      score += 4;
    }
    // 6. 常時高稼働（角台型）回避
    if (m.hLen >= 7) {
      if (m.w30AvgG >= 3400) {
        score -= 8;
      } else if (m.w30AvgG >= 3150) {
        score -= 4;
      }
    }
    // 7. 処遇完了・強合算後・急落罠・前日悪RB・低稼働減点
    if (m.w7Diff >= 3000) {
      score -= 18;
    } else if (m.w7Diff >= 1000) {
      score -= 12;
    }
    if (m.w5Diff >= 2000) {
      score -= 6;
    }
    if (m.w7G >= 8000 && m.w7CombDen <= 140) {
      score -= 14;
    } else if (m.w7G >= 8000 && m.w7CombDen <= 150) {
      score -= 8;
    }
    if (m.hLen >= 21 && m.w21CombDen <= 140) {
      score -= 8;
    } else if (m.w14G >= 15000 && m.w14CombDen <= 140) {
      score -= 8;
    }
    if (m.w3Diff <= -3000) {
      score -= 10;
    } else if (m.w3Diff <= -2000) {
      score -= 5;
    }
    if (m.w1Diff <= -2000) {
      score -= 4;
    }
    if (m.w1G >= 3000 && m.w1RbDen > 400) {
      score -= 5;
    }
    if (m.hLen >= 7 && m.w7G < 8000) {
      score -= 16;
    }
  } else if (m.mode === "atype") {
    const refG = m.avgG;
    const g7Min = Math.max(5000, refG * 7 * 0.48);
    const g10Min = Math.max(7000, refG * 10 * 0.48);
    const g7Low = Math.max(4000, refG * 7 * 0.38);

    if (m.w7G >= g7Min) {
      if (m.w7Angle >= -250 && m.w7Angle <= -50) {
        score += 16;
      } else if (m.w7Angle >= -400 && m.w7Angle < -250) {
        score += 8;
      } else if (m.w7Angle > -50 && m.w7Angle <= 0) {
        score += 6;
      }
    }
    score += Math.min(12, m.sink7 * 2);

    const cRefBad = m.s1CombDen ?? (m.avgHitDen ? m.avgHitDen * 1.1 : 168.5);
    if (m.w10G >= g10Min && m.w10CombDen >= cRefBad * 1.01) {
      score += 10;
    } else if (m.w10G >= g10Min && m.w10CombDen >= cRefBad * 0.95) {
      score += 7;
    } else if (m.w10G >= g10Min * 0.85 && m.w10CombDen >= cRefBad * 0.92) {
      score += 4;
    }

    if (m.lossStreak >= 5 && m.lossStreak <= 6) {
      score += 9;
    } else if (m.lossStreak >= 3 && m.lossStreak <= 4) {
      score += 6;
    } else if (m.lossStreak >= 1) {
      score += 2;
    }

    if (m.hLen >= 21 && m.dsHc >= 21) {
      score += 8;
    } else if (m.hLen >= 10 && m.dsHc >= 10) {
      score += 4;
    } else if (m.dsHc === 1) {
      score += 4;
    }
    if (
      m.w1G >= Math.max(2500, refG * 1.1) &&
      Number.isFinite(m.p56_1) &&
      m.p56_1 >= 0.5 &&
      m.w1Diff < 1000
    ) {
      score += 4;
    }

    if (m.hLen >= 7) {
      if (m.w30AvgG >= refG * 1.15) {
        score -= 8;
      } else if (m.w30AvgG >= refG * 1.06) {
        score -= 4;
      }
    }

    if (m.w7Diff >= 3000) {
      score -= 18;
    } else if (m.w7Diff >= 1000) {
      score -= 12;
    }
    if (m.w5Diff >= 2000) {
      score -= 6;
    }

    const cRefGood = m.s4CombDen ?? (m.avgHitDen ? m.avgHitDen * 0.9 : 142.2);
    const cRefMid = m.s3CombDen ?? (m.avgHitDen ? m.avgHitDen * 0.96 : 148.6);
    if (m.w7G >= g7Low && m.w7CombDen <= cRefGood * 0.985) {
      score -= 14;
    } else if (m.w7G >= g7Low && m.w7CombDen <= cRefMid * 1.01) {
      score -= 8;
    }
    if (m.hLen >= 21 && m.w21CombDen <= cRefGood * 0.985) {
      score -= 8;
    } else if (m.w14G >= g10Min && m.w14CombDen <= cRefGood * 0.985) {
      score -= 8;
    }

    if (m.w3Diff <= -3000) {
      score -= 10;
    } else if (m.w3Diff <= -2000) {
      score -= 5;
    }
    if (m.w1Diff <= -2000) {
      score -= 4;
    }

    const rbRefBad = m.s2RbDen ?? 400;
    if (m.w1G >= Math.max(2000, refG * 1.0) && m.w1RbDen > rbRefBad) {
      score -= 5;
    }
    if (m.hLen >= 7 && m.w7G < g7Low) {
      score -= 16;
    }
  } else {
    const refG = m.avgG;
    const volScale = m.volScale;
    const g7Min = Math.max(4000, refG * 7 * 0.48);
    const g10Min = Math.max(6000, refG * 10 * 0.48);
    const g7Low = Math.max(3000, refG * 7 * 0.38);

    if (m.w7G >= g7Min) {
      if (m.w7Angle >= -250 * volScale && m.w7Angle <= -50 * volScale) {
        score += 16;
      } else if (m.w7Angle >= -400 * volScale && m.w7Angle < -250 * volScale) {
        score += 8;
      } else if (m.w7Angle > -50 * volScale && m.w7Angle <= 0) {
        score += 6;
      }
    }
    score += Math.min(12, m.sink7 * 2);

    if (m.hasHitSignal && m.avgHitDen && m.w10G >= g10Min * 0.85) {
      const hitRatio = m.w10CombDen / m.avgHitDen;
      if (m.w10G >= g10Min && hitRatio >= 1.15) {
        score += 10;
      } else if (m.w10G >= g10Min && hitRatio >= 1.08) {
        score += 7;
      } else if (hitRatio >= 1.03) {
        score += 4;
      }
    }

    if (m.lossStreak >= 5 && m.lossStreak <= 6) {
      score += 9;
    } else if (m.lossStreak >= 3 && m.lossStreak <= 4) {
      score += 6;
    } else if (m.lossStreak >= 1) {
      score += 2;
    }

    if (m.hLen >= 21 && m.dsHc >= 21) {
      score += 8;
    } else if (m.hLen >= 10 && m.dsHc >= 10) {
      score += 4;
    } else if (m.dsHc === 1) {
      score += 4;
    }
    if (
      m.hasHitSignal &&
      m.avgHitDen &&
      m.w1G >= Math.max(2500, refG * 1.1) &&
      m.w1CombDen <= m.avgHitDen * 0.85 &&
      m.w1Diff < 1000
    ) {
      score += 4;
    }

    if (m.hLen >= 7) {
      if (m.w30AvgG >= refG * 1.15) {
        score -= 8;
      } else if (m.w30AvgG >= refG * 1.06) {
        score -= 4;
      }
    }

    if (m.w7Diff >= 3000 * volScale) {
      score -= 18;
    } else if (m.w7Diff >= 1000 * volScale) {
      score -= 12;
    }
    if (m.w5Diff >= 2000 * volScale) {
      score -= 6;
    }

    if (m.hasHitSignal && m.avgHitDen) {
      if (m.w7G >= g7Low && m.w7CombDen <= m.avgHitDen * 0.85) {
        score -= 14;
      } else if (m.w7G >= g7Low && m.w7CombDen <= m.avgHitDen * 0.92) {
        score -= 8;
      }
      if (m.hLen >= 21 && m.w21CombDen <= m.avgHitDen * 0.88) {
        score -= 8;
      } else if (m.w14G >= g10Min && m.w14CombDen <= m.avgHitDen * 0.88) {
        score -= 8;
      }
      if (m.w1G >= Math.max(2000, refG * 1.0) && m.w1CombDen > m.avgHitDen * 1.3) {
        score -= 5;
      }
    }

    if (m.w3Diff <= -3000 * volScale) {
      score -= 10;
    } else if (m.w3Diff <= -2000 * volScale) {
      score -= 5;
    }
    if (m.w1Diff <= -2000 * volScale) {
      score -= 4;
    }
    if (m.hLen >= 7 && m.w7G < g7Low) {
      score -= 16;
    }
  }

  const cap = m.hLen < 7 ? 55 : 100;
  return Math.round(clamp(score, 0, cap));
}
