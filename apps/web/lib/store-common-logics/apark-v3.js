export const APARK_KASUGA_V3_LOGIC_KEY = "apark-v3";
export const APARK_KASUGA_V3_LOGIC_NAME = "Aパーク春日式v3.0";
export const APARK_KASUGA_V3_WINDOW_DAYS = 7;
export const APARK_KASUGA_V3_HISTORY_WINDOW_DAYS = 30;

const APARK_KASUGA_V3_GAP_RESET_DAYS = 14;
const APARK_KASUGA_V3_MS_PER_DAY = 86400000;
const APARK_KASUGA_V3_SPATIAL_WAVE_WEIGHT = 3.0;
const APARK_KASUGA_V3_SPATIAL_WAVE_LIMIT = 1.5;
const APARK_KASUGA_V3_SPATIAL_ROW_WEIGHT = 0.1;
const APARK_KASUGA_V3_SPATIAL_ROW_LIMIT = 5.0;
const APARK_KASUGA_V3_SPATIAL_ROW_TEMPERATURE = 12.0;

const APARK_KASUGA_V3_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const APARK_KASUGA_V3_REAL_RB_ATYPE_PATTERN =
  /ハナハナ|ハナビ|クレアの秘宝伝|サンダーv|バーサスリヴァイズ|クランキークレスト|ニューパルサー/iu;
const APARK_KASUGA_V3_MY_JUGGLER_PATTERN = /マイジャグラー/u;
const APARK_KASUGA_V3_KNOWN_ROW_BREAKS_AFTER = [736, 767, 851, 872, 1056, 1077, 1108];

const DIGIT_SKIP49_MAP = {
  0: 0,
  1: 1,
  2: 2,
  3: 3,
  5: 4,
  6: 5,
  7: 6,
  8: 7,
};

const SPATIAL_CACHE_BY_CONTEXT = new WeakMap();

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function normalizeText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .trim();
}

function classifyAparkKasugaV3Category(machineName) {
  const normalizedName = normalizeText(machineName);
  if (!normalizedName) {
    return "other";
  }
  if (APARK_KASUGA_V3_JUGGLER_PATTERN.test(normalizedName)) {
    return "juggler";
  }
  if (APARK_KASUGA_V3_REAL_RB_ATYPE_PATTERN.test(normalizedName)) {
    return "real-rb-a";
  }
  return "other";
}

function parseDateUtcMs(value) {
  const text = String(value ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return null;
  }
  const ms = Date.parse(`${text}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function sliceContinuousSlotSegment(historyWindowRows) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return [];
  }

  const boundedRows = historyWindowRows.slice(-APARK_KASUGA_V3_HISTORY_WINDOW_DAYS);
  let segmentStart = 0;

  for (let index = boundedRows.length - 1; index >= 1; index -= 1) {
    const currentMs = parseDateUtcMs(boundedRows[index]?.row?.target_date);
    const previousMs = parseDateUtcMs(boundedRows[index - 1]?.row?.target_date);
    if (
      currentMs !== null &&
      previousMs !== null &&
      (currentMs - previousMs) / APARK_KASUGA_V3_MS_PER_DAY > APARK_KASUGA_V3_GAP_RESET_DAYS
    ) {
      segmentStart = index;
      break;
    }
  }

  return boundedRows.slice(segmentStart);
}

function computeSkip49PhysicalIndex(slotNumberInt) {
  const digits = String(slotNumberInt);
  let index = 0;
  for (let i = 0; i < digits.length; i += 1) {
    const mapped = DIGIT_SKIP49_MAP[digits[i]];
    if (mapped === undefined) {
      return null;
    }
    index = index * 8 + mapped;
  }
  return index;
}

function readSlotNumberInt(slotNumber) {
  const parsed = Number.parseInt(String(slotNumber ?? "").trim(), 10);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : null;
}

function assignAparkKasugaPhysicalRows(entries, machineName) {
  const sorted = [...entries].sort((left, right) => {
    if (left.slotInt !== null && right.slotInt !== null && left.slotInt !== right.slotInt) {
      return left.slotInt - right.slotInt;
    }
    return left.slotText.localeCompare(right.slotText, "ja", { numeric: true });
  });

  const usesKasugaSkip49 =
    sorted.length > 0 &&
    sorted.every(
      (entry) => entry.slotInt !== null && !/[49]/u.test(String(entry.slotInt)),
    );

  const positions = sorted.map((entry, idx) => {
    if (entry.slotInt === null) {
      return idx;
    }
    if (usesKasugaSkip49) {
      const skip49Index = computeSkip49PhysicalIndex(entry.slotInt);
      if (skip49Index !== null) {
        return skip49Index;
      }
    }
    return entry.slotInt;
  });

  const normalizedName = normalizeText(machineName);
  const isMyJuggler = APARK_KASUGA_V3_MY_JUGGLER_PATTERN.test(normalizedName);
  const minSlot = sorted[0]?.slotInt ?? null;
  const maxSlot = sorted.at(-1)?.slotInt ?? null;

  const rowIds = new Array(sorted.length).fill(0);
  if (
    isMyJuggler &&
    usesKasugaSkip49 &&
    minSlot !== null &&
    maxSlot !== null &&
    minSlot >= 1000 &&
    maxSlot <= 1100
  ) {
    for (let i = 0; i < sorted.length; i += 1) {
      rowIds[i] = sorted[i].slotInt <= 1056 ? 0 : 1;
    }
  } else {
    let currentRowId = 0;
    for (let i = 1; i < sorted.length; i += 1) {
      const prevSlot = sorted[i - 1].slotInt;
      const curSlot = sorted[i].slotInt;
      const gap = positions[i] - positions[i - 1];
      const crossedKnownBoundary =
        usesKasugaSkip49 &&
        prevSlot !== null &&
        curSlot !== null &&
        APARK_KASUGA_V3_KNOWN_ROW_BREAKS_AFTER.some(
          (boundary) => prevSlot <= boundary && boundary < curSlot,
        );
      if (gap > 2 || crossedKnownBoundary) {
        currentRowId += 1;
      }
      rowIds[i] = currentRowId;
    }
  }

  return sorted.map((entry, index) => ({
    ...entry,
    rowId: rowIds[index],
    physPos: positions[index],
  }));
}

function scoreStreakPoints(streak) {
  if (streak >= 7) {
    return 26;
  }
  if (streak === 6) {
    return 24;
  }
  if (streak === 5) {
    return 22;
  }
  if (streak === 4) {
    return 19;
  }
  if (streak === 3) {
    return 15;
  }
  if (streak === 2) {
    return 9;
  }
  if (streak === 1) {
    return 2;
  }
  return 0;
}

function scoreLossFivePoints(lossDays5) {
  if (lossDays5 >= 5) {
    return 5;
  }
  if (lossDays5 === 4) {
    return 3;
  }
  if (lossDays5 === 3) {
    return 1;
  }
  return 0;
}

function defaultReadWindowField(windowRow, fieldName) {
  if (fieldName === "games") {
    return Number(windowRow?.games ?? windowRow?.row?.games_count ?? 0) || 0;
  }
  if (fieldName === "bbCount") {
    return Number(windowRow?.bbCount ?? windowRow?.row?.bb_count ?? 0) || 0;
  }
  if (fieldName === "rbCount") {
    return Number(windowRow?.rbCount ?? windowRow?.row?.rb_count ?? 0) || 0;
  }
  return 0;
}

export function buildAparkKasugaV3Metrics(
  historyWindowRows,
  currentMachineName,
  helpers = {},
) {
  const segmentRows = sliceContinuousSlotSegment(historyWindowRows);
  if (segmentRows.length === 0) {
    return null;
  }

  const readField =
    typeof helpers?.readWindowField === "function"
      ? helpers.readWindowField
      : defaultReadWindowField;

  const category = classifyAparkKasugaV3Category(currentMachineName);
  const historyDays = segmentRows.length;
  const curRow = segmentRows.at(-1);
  const curDiff = Number(curRow?.differenceValue ?? 0) || 0;
  const curGames = readField(curRow, "games");
  const curRb = readField(curRow, "rbCount");

  let streak = 0;
  let streakDiff = 0;
  for (let index = segmentRows.length - 1; index >= 0; index -= 1) {
    const diff = Number(segmentRows[index]?.differenceValue ?? 0) || 0;
    if (diff < 0) {
      streak += 1;
      streakDiff += diff;
    } else {
      break;
    }
  }

  const w3 = segmentRows.slice(-3);
  const w5 = segmentRows.slice(-5);
  const w7 = segmentRows.slice(-7);

  let diff3 = 0;
  let games3 = 0;
  let bb3 = 0;
  let hit3d = 0;
  for (const windowRow of w3) {
    const diff = Number(windowRow?.differenceValue ?? 0) || 0;
    const games = readField(windowRow, "games");
    const bb = readField(windowRow, "bbCount");
    const rb = readField(windowRow, "rbCount");
    diff3 += diff;
    games3 += games;
    bb3 += bb;
    if (category === "juggler") {
      if (games >= 3000 && rb > 0 && games / rb <= 290) {
        hit3d += 1;
      }
    } else if (category === "real-rb-a") {
      if (games >= 3000 && ((rb > 0 && games / rb <= 360) || diff >= 1500)) {
        hit3d += 1;
      }
    }
  }

  let lossDays5 = 0;
  for (const windowRow of w5) {
    if ((Number(windowRow?.differenceValue ?? 0) || 0) < 0) {
      lossDays5 += 1;
    }
  }

  let diff7 = 0;
  let games7 = 0;
  let winAbs7 = 0;
  let lossAbs7 = 0;
  let winGames7 = 0;
  for (const windowRow of w7) {
    const diff = Number(windowRow?.differenceValue ?? 0) || 0;
    const games = readField(windowRow, "games");
    diff7 += diff;
    games7 += games;
    if (diff > 0) {
      winAbs7 += diff;
      winGames7 += games;
    } else if (diff < 0) {
      lossAbs7 += -diff;
    }
  }

  const comp7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : 1.0;
  const winGamesRatio7 = games7 > 0 ? clamp(winGames7 / games7, 0, 1) : 1.0;
  const histScale = Math.min(historyDays, 7) / 7;

  const pStreak = scoreStreakPoints(streak);
  const pStreakDiff = clamp(-streakDiff / 5000, 0, 1) * 15;
  const pDiff3 = clamp(-diff3 / 3500, 0, 1) * 9;
  const pDiff7 = clamp(-diff7 / 5000, 0, 1) * 10;
  const pComp7 = clamp(1 - Math.min(comp7, 1), 0, 1) * 10 * histScale;
  const pWinRatio = clamp(1 - winGamesRatio7, 0, 1) * 10 * histScale;
  const pLoss5 = scoreLossFivePoints(lossDays5);
  const penCurWin = curDiff >= 1500 ? 16 : curDiff >= 500 ? 10 : curDiff >= 0 ? 5 : 0;
  const penDiff7 = diff7 >= 2000 ? 6 : 0;

  const core85 =
    pStreak +
    pStreakDiff +
    pDiff3 +
    pDiff7 +
    pComp7 +
    pWinRatio +
    pLoss5 -
    penCurWin -
    penDiff7;

  let baseRaw;
  if (category === "juggler" || category === "real-rb-a") {
    const bbDen3 = games3 > 0 && bb3 > 0 ? games3 / bb3 : 9999;
    const curRbDen = curGames > 0 && curRb > 0 ? curGames / curRb : 9999;
    const pBb3 = games3 >= 5000 ? clamp((bbDen3 - 260) / 120, 0, 1) * 10 : 0;
    const pRb1Mis =
      curDiff < 0 && curGames >= 3000 ? clamp((380 - curRbDen) / 130, 0, 1) * 5 : 0;
    baseRaw = clamp(core85 + pBb3 + pRb1Mis, 0, 100);
  } else {
    baseRaw = clamp(core85 * (100 / 85), 0, 100);
  }

  return {
    category,
    baseRaw,
    hit3d,
    usesSpatial: category === "juggler" || category === "real-rb-a",
  };
}

function buildSpatialScoreMapForContext(context) {
  const scoreByMetrics = new WeakMap();
  const metricsList = Array.isArray(context?.metricsList) ? context.metricsList : [];
  if (metricsList.length === 0) {
    return scoreByMetrics;
  }

  const byMachine = new Map();
  for (const metrics of metricsList) {
    const v3 = metrics?.aparkKasugaV3;
    if (!v3) {
      continue;
    }
    if (!v3.usesSpatial) {
      scoreByMetrics.set(metrics, v3.baseRaw);
      continue;
    }
    const machineName = String(metrics?.machineName ?? "").trim();
    if (!byMachine.has(machineName)) {
      byMachine.set(machineName, []);
    }
    byMachine.get(machineName).push({
      metrics,
      v3,
      slotText: String(metrics?.slotNumber ?? "").trim(),
      slotInt: readSlotNumberInt(metrics?.slotNumber),
    });
  }

  for (const [machineName, entries] of byMachine.entries()) {
    const laidOut = assignAparkKasugaPhysicalRows(entries, machineName);
    const count = laidOut.length;

    const rowLogZ = new Map();
    const entriesByRow = new Map();
    for (const item of laidOut) {
      if (!entriesByRow.has(item.rowId)) {
        entriesByRow.set(item.rowId, []);
      }
      entriesByRow.get(item.rowId).push(item);
    }

    const rowIds = [...entriesByRow.keys()];
    if (rowIds.length >= 2) {
      for (const [rowId, rowItems] of entriesByRow.entries()) {
        let maxBase = Number.NEGATIVE_INFINITY;
        for (const item of rowItems) {
          if (item.v3.baseRaw > maxBase) {
            maxBase = item.v3.baseRaw;
          }
        }
        let expSum = 0;
        for (const item of rowItems) {
          expSum += Math.exp(
            (item.v3.baseRaw - maxBase) / APARK_KASUGA_V3_SPATIAL_ROW_TEMPERATURE,
          );
        }
        rowLogZ.set(
          rowId,
          maxBase + APARK_KASUGA_V3_SPATIAL_ROW_TEMPERATURE * Math.log(expSum),
        );
      }
    }

    for (let i = 0; i < count; i += 1) {
      const current = laidOut[i];
      let d1Sum = 0;
      let d1Count = 0;
      let d2Sum = 0;
      let d2Count = 0;

      for (let j = 0; j < count; j += 1) {
        if (j === i) {
          continue;
        }
        const other = laidOut[j];
        if (other.rowId !== current.rowId) {
          continue;
        }
        const distance = Math.abs(other.physPos - current.physPos);
        if (distance === 1) {
          d1Sum += other.v3.hit3d;
          d1Count += 1;
        } else if (distance === 2) {
          d2Sum += other.v3.hit3d;
          d2Count += 1;
        }
      }

      const d1Mean = d1Count > 0 ? d1Sum / d1Count : 0;
      const d2Mean = d2Count > 0 ? d2Sum / d2Count : 0;
      const wave = clamp(
        d1Mean - d2Mean,
        -APARK_KASUGA_V3_SPATIAL_WAVE_LIMIT,
        APARK_KASUGA_V3_SPATIAL_WAVE_LIMIT,
      );
      const spWave = APARK_KASUGA_V3_SPATIAL_WAVE_WEIGHT * wave;

      let spRow = 0;
      if (rowIds.length >= 2) {
        const myLogZ = rowLogZ.get(current.rowId) ?? 0;
        let otherLogZSum = 0;
        let otherRowCount = 0;
        for (const otherRowId of rowIds) {
          if (otherRowId === current.rowId) {
            continue;
          }
          otherLogZSum += rowLogZ.get(otherRowId) ?? 0;
          otherRowCount += 1;
        }
        const otherLogZMean = otherRowCount > 0 ? otherLogZSum / otherRowCount : myLogZ;
        const rowAdv = otherLogZMean - myLogZ;
        spRow = clamp(
          APARK_KASUGA_V3_SPATIAL_ROW_WEIGHT * rowAdv,
          -APARK_KASUGA_V3_SPATIAL_ROW_LIMIT,
          APARK_KASUGA_V3_SPATIAL_ROW_LIMIT,
        );
      }

      const finalRaw = clamp(current.v3.baseRaw + spWave + spRow, 0, 100);
      scoreByMetrics.set(current.metrics, finalRaw);
    }
  }

  return scoreByMetrics;
}

export function calculateAparkKasugaV3HuntScore(metrics, context = {}) {
  const v3 = metrics?.aparkKasugaV3;
  if (!v3) {
    return 0;
  }

  if (!v3.usesSpatial || !context || typeof context !== "object") {
    return v3.baseRaw;
  }

  let scoreMap = SPATIAL_CACHE_BY_CONTEXT.get(context);
  if (!scoreMap) {
    scoreMap = buildSpatialScoreMapForContext(context);
    SPATIAL_CACHE_BY_CONTEXT.set(context, scoreMap);
  }

  const cachedScore = scoreMap.get(metrics);
  return Number.isFinite(cachedScore) ? cachedScore : v3.baseRaw;
}
