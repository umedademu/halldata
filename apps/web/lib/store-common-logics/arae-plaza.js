export const ARAE_PLAZA_LOGIC_KEY = "arae-plaza";
export const ARAE_PLAZA_LOGIC_NAME = "荒江プラザ式";
export const ARAE_PLAZA_WINDOW_DAYS = 7;
export const ARAE_PLAZA_HISTORY_WINDOW_DAYS = 90;

const BASE_SCORE = 30;
const SPATIAL_PENALTY_LAMBDA = 0.3;
const SPATIAL_REF_SLOTS = 32;
const SPATIAL_REF_CANDIDATES = 12;
const SPATIAL_REF_SELECT_COUNT = 5;
const SPATIAL_MAX_CANDIDATES = 12;
const SPATIAL_MAX_SELECT_COUNT = 5;
const NON_JUGGLER_FALLBACK_HIT_DEN = 400;
const TIE_OFFSET_SCALE = 1e-5;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const NORMAL_ATYPE_MACHINE_PATTERN =
  /ハナハナ|ハナビ|クレアの秘宝伝|ディスクアップ|サンダーV|バーサス|クランキー|ニューパルサー|アレックス|ケロット|ハイパーラッシュ|不二子BT|エヴァ.*約束|ヱヴァ.*約束|SHAKEBONUSTRIGGER|ボーナストリガー|異世界かるてっとBT|^LBパチスロ/iu;

const COMBINATIONS_CACHE = new Map();

function normalizeMachineKey(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000・･_-]+/gu, "")
    .toUpperCase();
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function roundHalfToEven(value) {
  if (!Number.isFinite(value)) {
    return 0;
  }
  const floor = Math.floor(value);
  const fraction = value - floor;
  if (Math.abs(fraction - 0.5) < 1e-12) {
    return floor % 2 === 0 ? floor : floor + 1;
  }
  return Math.round(value);
}

function shiftIsoDate(dateText, days) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function compareSlotNumbers(leftSlot, rightSlot) {
  const leftNum = Number(leftSlot);
  const rightNum = Number(rightSlot);
  if (Number.isFinite(leftNum) && Number.isFinite(rightNum) && leftNum !== rightNum) {
    return leftNum - rightNum;
  }
  return String(leftSlot).localeCompare(String(rightSlot), "ja", { numeric: true });
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function isAraePlazaJugglerMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function isAraePlazaNormalATypeMachine(machineName) {
  const normalized = normalizeMachineKey(machineName);
  return (
    Boolean(normalized) &&
    !JUGGLER_MACHINE_PATTERN.test(normalized) &&
    NORMAL_ATYPE_MACHINE_PATTERN.test(normalized)
  );
}

export function isAraePlazaFixedScaleMachine(machineName) {
  return isAraePlazaJugglerMachine(machineName) || isAraePlazaNormalATypeMachine(machineName);
}

function resolveNormalizedResetDates(config) {
  if (!Array.isArray(config?.resetHistoryDates) || config.resetHistoryDates.length === 0) {
    return [];
  }
  return config.resetHistoryDates
    .map((value) => String(value ?? "").trim())
    .filter((value) => /^\d{4}-\d{2}-\d{2}$/u.test(value))
    .sort();
}

function resolveActiveResetDate(resetDates, baseDate) {
  if (!Array.isArray(resetDates) || resetDates.length === 0) {
    return null;
  }
  let latest = null;
  for (const resetDate of resetDates) {
    if (resetDate <= baseDate && (!latest || resetDate > latest)) {
      latest = resetDate;
    }
  }
  return latest;
}

function getCombinations(n, k) {
  const cacheKey = `${n}:${k}`;
  const cached = COMBINATIONS_CACHE.get(cacheKey);
  if (cached) {
    return cached;
  }

  const results = [];
  const current = new Array(k);

  function build(start, depth) {
    if (depth === k) {
      results.push(current.slice());
      return;
    }
    const maxStart = n - (k - depth);
    for (let index = start; index <= maxStart; index += 1) {
      current[depth] = index;
      build(index + 1, depth + 1);
    }
  }

  if (k >= 1 && k <= n) {
    build(0, 0);
  }
  COMBINATIONS_CACHE.set(cacheKey, results);
  return results;
}

function buildDistanceOneAdjacencySet(sortedSlots) {
  const adjacency = new Set();
  for (let index = 0; index < sortedSlots.length - 1; index += 1) {
    const leftSlot = sortedSlots[index];
    const rightSlot = sortedSlots[index + 1];
    const leftNum = Number(leftSlot);
    const rightNum = Number(rightSlot);
    if (
      Number.isInteger(leftNum) &&
      Number.isInteger(rightNum) &&
      rightNum > leftNum &&
      rightNum - leftNum <= 2
    ) {
      adjacency.add(`${leftSlot}\u0000${rightSlot}`);
      adjacency.add(`${rightSlot}\u0000${leftSlot}`);
    }
  }
  return adjacency;
}

function isFixedScaleHighDay(record) {
  const games = record.games;
  const rb = record.rb;
  const bonus = record.bb + rb;
  return games >= 3000 && rb > 0 && bonus > 0 && games / bonus <= 150 && games / rb <= 300;
}

function isNonFixedHighDay(record) {
  return record.games >= 2500 && record.diff >= 1000;
}

function computePureScoreForSlot(hist, isJuggler, isFixedScale, meanHitDen) {
  const histDays = hist.length;
  const cur = hist[histDays - 1];
  const g1 = cur.games;
  const bb1 = cur.bb;
  const rb1 = cur.rb;
  const bon1 = bb1 + rb1;
  const d1 = cur.diff;

  const h2Start = Math.max(0, histDays - 2);
  let g2 = 0;
  let bon2 = 0;
  let d2 = 0;
  for (let index = h2Start; index < histDays; index += 1) {
    const row = hist[index];
    g2 += row.games;
    bon2 += row.bb + row.rb;
    d2 += row.diff;
  }
  const angle2 = g2 > 0 ? (d2 / g2) * 1000 : 0;

  const h7Start = Math.max(0, histDays - 7);
  let g7 = 0;
  let rb7 = 0;
  let d7 = 0;
  for (let index = h7Start; index < histDays; index += 1) {
    const row = hist[index];
    g7 += row.games;
    rb7 += row.rb;
    d7 += row.diff;
  }
  const angle7 = g7 > 0 ? (d7 / g7) * 1000 : 0;

  let lossStreak = 0;
  for (let index = histDays - 1; index >= 0; index -= 1) {
    if (hist[index].diff < 0) {
      lossStreak += 1;
    } else {
      break;
    }
  }

  let winStreak = 0;
  for (let index = histDays - 1; index >= 0; index -= 1) {
    if (hist[index].diff > 0) {
      winStreak += 1;
    } else {
      break;
    }
  }

  let dsHigh = 999;
  for (let offset = 1; offset <= histDays; offset += 1) {
    const row = hist[histDays - offset];
    const isHigh = isFixedScale ? isFixedScaleHighDay(row) : isNonFixedHighDay(row);
    if (isHigh) {
      dsHigh = offset;
      break;
    }
  }

  let raw = BASE_SCORE;

  if (isFixedScale) {
    if (g1 > 0) {
      const comb1 = bon1 > 0 ? g1 / bon1 : 9999;
      raw += clamp((2800 - g1) / 2300, 0, 1) * 18;
      raw += clamp((Math.min(comb1, 360) - 160) / 140, 0, 1) * 12;
    }

    raw += clamp((-angle2 - 80) / 370, 0, 1) * 12;

    if (lossStreak >= 2 && lossStreak <= 4) {
      raw += 10;
    } else if (lossStreak >= 5 && lossStreak <= 7) {
      raw += 4;
    }

    if (histDays >= 5) {
      const rbDen7 = rb7 > 0 ? g7 / rb7 : g7 > 0 ? 9999 : 350;
      raw += clamp((Math.min(rbDen7, 550) - 350) / 150, 0, 1) * 10;
    }

    if (dsHigh === 4 || dsHigh === 5) {
      raw += 8;
    }

    raw -= clamp((g2 - 8000) / 5000, 0, 1) * 14;
    if (d2 >= 1000) {
      raw -= 12;
    } else if (d2 >= 500) {
      raw -= 7;
    }
    if (winStreak >= 2) {
      raw -= 10;
    }
    if (dsHigh === 2) {
      raw -= 8;
    }
    if (dsHigh >= 15 && dsHigh <= 24) {
      raw -= 8;
    }
    if (g1 >= 2500) {
      const bbDen1 = bb1 > 0 ? g1 / bb1 : 9999;
      const rbDen1 = rb1 > 0 ? g1 / rb1 : 9999;
      if (bbDen1 <= 240 && rbDen1 >= 400) {
        raw -= 8;
      }
    }
    if ((isJuggler || g1 > 0) && g1 <= 1500 && d1 >= 0) {
      raw -= 8;
    }
  } else {
    if (g1 > 0) {
      raw += clamp((2800 - g1) / 2300, 0, 1) * 18;
      if (meanHitDen > 0) {
        const hitDen1 = bon1 > 0 ? g1 / bon1 : Math.max(g1, meanHitDen * 2);
        const hitRatio1 = hitDen1 / meanHitDen;
        raw += clamp((Math.min(hitRatio1, 2.4) - 1.05) / 0.95, 0, 1) * 12;
      }
    }

    raw += clamp((-angle2 - 80) / 370, 0, 1) * 12;

    if (lossStreak >= 2 && lossStreak <= 4) {
      raw += 10;
    } else if (lossStreak >= 5 && lossStreak <= 7) {
      raw += 4;
    }

    if (histDays >= 5) {
      raw += clamp((-angle7 - 50) / 250, 0, 1) * 10;
    }

    if (dsHigh === 4 || dsHigh === 5) {
      raw += 8;
    }

    raw -= clamp((g2 - 8000) / 5000, 0, 1) * 14;
    if (d2 >= 1000) {
      raw -= 12;
    } else if (d2 >= 500) {
      raw -= 7;
    }
    if (winStreak >= 2) {
      raw -= 10;
    }
    if (dsHigh === 2) {
      raw -= 8;
    }
    if (dsHigh >= 15 && dsHigh <= 24) {
      raw -= 8;
    }
    if (g1 > 0 && g1 <= 1500 && d1 >= 0) {
      raw -= 8;
    }
  }

  return {
    pureScore: clamp(roundHalfToEven(raw), 0, 100),
    bon2,
    diff2: d2,
  };
}

function scoreMachineDateWithSpatial(
  machineName,
  dayItems,
  targetDateMap,
) {
  const count = dayItems.length;
  if (count === 0) {
    return;
  }

  const sortedBySlot = [...dayItems].sort((left, right) =>
    compareSlotNumbers(left.slotNumber, right.slotNumber),
  );
  const slotOrder = new Map(sortedBySlot.map((item, index) => [item.slotNumber, index]));

  // Pillar 1: pure 100-point score descending (tie-break: slot ascending)
  const sortedByPure = [...sortedBySlot].sort((left, right) => {
    if (right.pureScore !== left.pureScore) {
      return right.pureScore - left.pureScore;
    }
    return slotOrder.get(left.slotNumber) - slotOrder.get(right.slotNumber);
  });
  const rankM = new Map();
  sortedByPure.forEach((item, index) => {
    rankM.set(item.slotNumber, index + 1);
  });

  // Pillar 2: 2-day bonus count ascending (tie-break: slot ascending)
  const sortedByBon2 = [...sortedBySlot].sort((left, right) => {
    if (left.bon2 !== right.bon2) {
      return left.bon2 - right.bon2;
    }
    return slotOrder.get(left.slotNumber) - slotOrder.get(right.slotNumber);
  });
  const rankC = new Map();
  sortedByBon2.forEach((item, index) => {
    rankC.set(item.slotNumber, index + 1);
  });

  // Base potential B = max(M, C) + 0.2 * min(M, C)
  const potentialB = new Map();
  const pureBySlot = new Map();
  const diff2BySlot = new Map();
  for (const item of sortedBySlot) {
    const slot = item.slotNumber;
    const mVal = (count + 1 - rankM.get(slot)) / count;
    const cVal = item.diff2 < 0 ? (count + 1 - rankC.get(slot)) / count : 0;
    const bVal = Math.max(mVal, cVal) + 0.2 * Math.min(mVal, cVal);
    potentialB.set(slot, bVal);
    pureBySlot.set(slot, item.pureScore);
    diff2BySlot.set(slot, item.diff2);
  }

  // Pillar 3: Spatial Gibbs marginal support with distance-1 repulsion within same block
  const nCands = Math.min(
    count,
    Math.min(
      SPATIAL_MAX_CANDIDATES,
      Math.max(4, roundHalfToEven((count * SPATIAL_REF_CANDIDATES) / SPATIAL_REF_SLOTS)),
    ),
  );
  const kSet =
    nCands <= 1
      ? nCands
      : Math.max(
          1,
          Math.min(
            nCands - 1,
            Math.min(
              SPATIAL_MAX_SELECT_COUNT,
              roundHalfToEven((count * SPATIAL_REF_SELECT_COUNT) / SPATIAL_REF_SLOTS),
            ),
          ),
        );

  const candidateSlots = [...sortedBySlot]
    .sort((left, right) => {
      const bDiff = potentialB.get(right.slotNumber) - potentialB.get(left.slotNumber);
      if (bDiff !== 0) {
        return bDiff;
      }
      if (right.pureScore !== left.pureScore) {
        return right.pureScore - left.pureScore;
      }
      return slotOrder.get(left.slotNumber) - slotOrder.get(right.slotNumber);
    })
    .slice(0, nCands)
    .map((item) => item.slotNumber);

  const support = new Map(sortedBySlot.map((item) => [item.slotNumber, 0]));
  if (kSet >= 1 && nCands >= kSet) {
    const adjSet = buildDistanceOneAdjacencySet(sortedBySlot.map((item) => item.slotNumber));
    const adjMatrix = Array.from({ length: nCands }, (_, rowIdx) =>
      Array.from({ length: nCands }, (_, colIdx) =>
        adjSet.has(`${candidateSlots[rowIdx]}\u0000${candidateSlots[colIdx]}`) ? 1 : 0,
      ),
    );
    const candB = candidateSlots.map((slot) => potentialB.get(slot));
    const combos = getCombinations(nCands, kSet);
    const energies = new Float64Array(combos.length);
    let maxEnergy = Number.NEGATIVE_INFINITY;

    for (let comboIndex = 0; comboIndex < combos.length; comboIndex += 1) {
      const combo = combos[comboIndex];
      let energy = 0;
      let pairPenalty = 0;
      for (let a = 0; a < kSet; a += 1) {
        const idxA = combo[a];
        energy += candB[idxA];
        for (let b = a + 1; b < kSet; b += 1) {
          pairPenalty += adjMatrix[idxA][combo[b]];
        }
      }
      const value = energy - SPATIAL_PENALTY_LAMBDA * pairPenalty;
      energies[comboIndex] = value;
      if (value > maxEnergy) {
        maxEnergy = value;
      }
    }

    const candSupport = new Float64Array(nCands);
    let weightSum = 0;
    for (let comboIndex = 0; comboIndex < combos.length; comboIndex += 1) {
      const weight = Math.exp(energies[comboIndex] - maxEnergy);
      weightSum += weight;
      const combo = combos[comboIndex];
      for (let a = 0; a < kSet; a += 1) {
        candSupport[combo[a]] += weight;
      }
    }

    if (weightSum > 0) {
      for (let idx = 0; idx < nCands; idx += 1) {
        support.set(candidateSlots[idx], candSupport[idx] / weightSum);
      }
    }
  }

  const sortedBySupport = [...sortedBySlot].sort((left, right) => {
    const supDiff = support.get(right.slotNumber) - support.get(left.slotNumber);
    if (supDiff !== 0) {
      return supDiff;
    }
    const bDiff = potentialB.get(right.slotNumber) - potentialB.get(left.slotNumber);
    if (bDiff !== 0) {
      return bDiff;
    }
    return slotOrder.get(left.slotNumber) - slotOrder.get(right.slotNumber);
  });
  const rankP = new Map();
  sortedBySupport.forEach((item, index) => {
    rankP.set(item.slotNumber, index + 1);
  });

  // Final 3-pillar integrated confidence score and strict ranking
  const confRows = sortedBySlot.map((item) => {
    const slot = item.slotNumber;
    const cTerm = diff2BySlot.get(slot) < 0 ? count + 1 - rankC.get(slot) : 0;
    const pTerm = support.get(slot) > 0 ? count + 1 - rankP.get(slot) : 0;
    const conf = 0.5 * (count + 1 - rankM.get(slot)) + 0.5 * cTerm + 1.0 * pTerm;
    return {
      slotNumber: slot,
      conf,
      potentialB: potentialB.get(slot),
      pureScore: pureBySlot.get(slot),
      slotOrder: slotOrder.get(slot),
    };
  });

  confRows.sort((left, right) => {
    if (right.conf !== left.conf) {
      return right.conf - left.conf;
    }
    if (right.potentialB !== left.potentialB) {
      return right.potentialB - left.potentialB;
    }
    if (right.pureScore !== left.pureScore) {
      return right.pureScore - left.pureScore;
    }
    return left.slotOrder - right.slotOrder;
  });

  const maxConf = 2 * count;
  for (let index = 0; index < confRows.length; index += 1) {
    const entry = confRows[index];
    const rankSp = index + 1;
    const confNorm = clamp((entry.conf / maxConf) * 100, 0, 100);
    const tieOffset =
      confNorm >= 100 ? 0 : ((count - rankSp) / count) * TIE_OFFSET_SCALE;
    targetDateMap.set(
      buildCandidateKey(machineName, entry.slotNumber),
      confNorm + tieOffset,
    );
  }
}

export function buildAraePlazaScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = ARAE_PLAZA_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || ARAE_PLAZA_HISTORY_WINDOW_DAYS,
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
        machineEntry = {
          dates: [],
          slotsByDate: new Map(),
        };
        machineDataByName.set(machineName, machineEntry);
      }

      let slotMap = machineEntry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        machineEntry.slotsByDate.set(date, slotMap);
        machineEntry.dates.push(date);
      }

      const games = Number(row?.games_count);
      const diff = helpers.readDifferenceValue(row, machineName);
      slotMap.set(slotNumber, {
        date,
        games: Number.isFinite(games) ? games : 0,
        bb: helpers.readEffectiveBbCount(row),
        rb: helpers.readEffectiveRbCount(row),
        diff: Number.isFinite(diff) ? diff : 0,
      });
    }
  }

  const resetDates = resolveNormalizedResetDates(config);
  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, machineEntry] of machineDataByName.entries()) {
    const { dates: machineDates, slotsByDate } = machineEntry;
    const isJuggler = isAraePlazaJugglerMachine(machineName);
    const isFixedScale = isAraePlazaFixedScaleMachine(machineName);

    const dailyHitTotals = !isFixedScale
      ? machineDates.map((date) => {
          const slotMap = slotsByDate.get(date);
          let games = 0;
          let hits = 0;
          for (const record of slotMap.values()) {
            if (record.games > 0) {
              games += record.games;
              hits += record.bb + record.rb;
            }
          }
          return { date, games, hits };
        })
      : null;

    const slotHistoryMap = new Map();
    let rollingStartIndex = 0;
    let rollingGames = 0;
    let rollingHits = 0;

    for (let dateIndex = 0; dateIndex < machineDates.length; dateIndex += 1) {
      const baseDate = machineDates[dateIndex];
      const slotMap = slotsByDate.get(baseDate);

      for (const [slotNumber, record] of slotMap.entries()) {
        let hist = slotHistoryMap.get(slotNumber);
        if (!hist) {
          hist = [];
          slotHistoryMap.set(slotNumber, hist);
        }
        hist.push(record);
      }

      const activeResetDate = resolveActiveResetDate(resetDates, baseDate);
      const rawWindowStart = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
      const minDate =
        activeResetDate && (!rawWindowStart || activeResetDate > rawWindowStart)
          ? activeResetDate
          : rawWindowStart;

      let meanHitDen = NON_JUGGLER_FALLBACK_HIT_DEN;
      if (dailyHitTotals) {
        rollingGames += dailyHitTotals[dateIndex].games;
        rollingHits += dailyHitTotals[dateIndex].hits;
        while (
          rollingStartIndex < dateIndex &&
          minDate &&
          dailyHitTotals[rollingStartIndex].date < minDate
        ) {
          rollingGames -= dailyHitTotals[rollingStartIndex].games;
          rollingHits -= dailyHitTotals[rollingStartIndex].hits;
          rollingStartIndex += 1;
        }
        meanHitDen =
          rollingHits > 0 ? rollingGames / rollingHits : NON_JUGGLER_FALLBACK_HIT_DEN;
      }

      if (!targetDates.has(baseDate)) {
        continue;
      }

      const dayItems = [];
      for (const slotNumber of slotMap.keys()) {
        const fullHist = slotHistoryMap.get(slotNumber);
        if (!fullHist || fullHist.length === 0) {
          continue;
        }
        let startIdx = 0;
        if (minDate) {
          while (startIdx < fullHist.length && fullHist[startIdx].date < minDate) {
            startIdx += 1;
          }
        }
        const scopedHist = startIdx > 0 ? fullHist.slice(startIdx) : fullHist;
        if (scopedHist.length === 0) {
          continue;
        }

        const { pureScore, bon2, diff2 } = computePureScoreForSlot(
          scopedHist,
          isJuggler,
          isFixedScale,
          meanHitDen,
        );
        dayItems.push({
          slotNumber,
          pureScore,
          bon2,
          diff2,
        });
      }

      scoreMachineDateWithSpatial(machineName, dayItems, scoreByDate.get(baseDate));
    }
  }

  return scoreByDate;
}

export function calculateAraePlazaHuntScore(metrics, context = {}) {
  const scoreMap = context?.araePlazaScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
