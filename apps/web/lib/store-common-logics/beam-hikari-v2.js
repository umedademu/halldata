export const BEAM_HIKARI_V2_LOGIC_KEY = "beam-hikari-store-common-v2";
export const BEAM_HIKARI_V2_LOGIC_NAME = "ビームヒカリ式2.0";
export const BEAM_HIKARI_V2_WINDOW_DAYS = 7;
export const BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const GAP_RESET_DAYS = 14;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const NEO_AIM_PATTERN = /ネオアイム/u;
const MY_JUGGLER_PATTERN = /マイジャグ/u;

const NEO_AIM_COL_A = [
  871, 872, 873, 875, 876, 877, 878, 880, 881, 882,
  883, 885, 886, 887, 888, 1000, 1001, 1002, 1003, 1005,
];
const NEO_AIM_COL_B = [
  1006, 1007, 1008, 1010, 1011, 1012, 1013, 1015, 1016, 1017,
  1018, 1020, 1021, 1022, 1023, 1025, 1026, 1027, 1028, 1030,
];
const NEO_AIM_2ROW_POS = new Map([
  ...NEO_AIM_COL_A.map((s, idx) => [s, { rowId: 0, posInRow: idx }]),
  ...NEO_AIM_COL_B.map((s, idx) => [s, { rowId: 1, posInRow: idx }]),
]);

const COMB_CACHE = new Map();

function getCombinations(n, k) {
  const key = `${n}_${k}`;
  let cached = COMB_CACHE.get(key);
  if (cached) {
    return cached;
  }
  const result = [];
  const cur = new Array(k);
  function dfs(start, depth) {
    if (depth === k) {
      result.push(cur.slice());
      return;
    }
    const maxStart = n - (k - depth);
    for (let i = start; i <= maxStart; i += 1) {
      cur[depth] = i;
      dfs(i + 1, depth + 1);
    }
  }
  if (k > 0 && k <= n) {
    dfs(0, 0);
  }
  COMB_CACHE.set(key, result);
  return result;
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function clamp01(value) {
  return clamp(value, 0, 1);
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function parseIsoDateUtcMs(dateText) {
  const m = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) {
    return null;
  }
  const ms = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoDateUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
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

export function isBeamHikariV2JugglerMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000]+/gu, "")
    .trim();
  return Boolean(normalized) && JUGGLER_PATTERN.test(normalized);
}

export function isBeamHikariEventDateText(dateText) {
  const day = Number(String(dateText ?? "").slice(8, 10));
  return Number.isFinite(day) && (day % 10 === 3 || day % 10 === 6);
}

function computeBoltzmannMarginals(rawScores, candIndexes, rowIds, positions, k, p1, p2) {
  const n = rawScores.length;
  let sum = 0;
  for (let i = 0; i < n; i += 1) {
    sum += rawScores[i];
  }
  const mean = n > 0 ? sum / n : 0;
  let sqSum = 0;
  for (let i = 0; i < n; i += 1) {
    const diff = rawScores[i] - mean;
    sqSum += diff * diff;
  }
  const std = Math.sqrt(n > 0 ? sqSum / n : 0);
  const denom = std + 1e-6;

  const m = candIndexes.length;
  const zc = new Array(m);
  for (let j = 0; j < m; j += 1) {
    zc[j] = (rawScores[candIndexes[j]] - mean) / denom;
  }

  const pen = Array.from({ length: m }, () => new Float64Array(m));
  for (let a = 0; a < m; a += 1) {
    for (let b = a + 1; b < m; b += 1) {
      if (rowIds[a] !== rowIds[b]) {
        continue;
      }
      const dist = Math.abs(positions[a] - positions[b]);
      const p = dist === 1 ? p1 : dist === 2 ? p2 : 0;
      pen[a][b] = p;
      pen[b][a] = p;
    }
  }

  const effectiveK = Math.min(k, m);
  const combs = getCombinations(m, effectiveK);
  const energies = new Float64Array(combs.length);
  let maxE = Number.NEGATIVE_INFINITY;
  for (let c = 0; c < combs.length; c += 1) {
    const comb = combs[c];
    let e = 0;
    for (let a = 0; a < effectiveK; a += 1) {
      const ia = comb[a];
      e += zc[ia];
      for (let b = a + 1; b < effectiveK; b += 1) {
        e -= pen[ia][comb[b]];
      }
    }
    energies[c] = e;
    if (e > maxE) {
      maxE = e;
    }
  }

  const marginals = new Float64Array(m);
  let totalWeight = 0;
  for (let c = 0; c < combs.length; c += 1) {
    const w = Math.exp(energies[c] - maxE);
    totalWeight += w;
    const comb = combs[c];
    for (let a = 0; a < effectiveK; a += 1) {
      marginals[comb[a]] += w;
    }
  }
  if (totalWeight > 0) {
    for (let j = 0; j < m; j += 1) {
      marginals[j] /= totalWeight;
    }
  }
  return marginals;
}

function scoreBeamHikariJugV2Item(z) {
  let s =
    28.0 * z.bon2Low +
    16.0 * z.rb3Low +
    14.0 * clamp01(-z.ang2 / 450.0) +
    10.0 * clamp01(-z.ang3 / 350.0) +
    12.0 * clamp01((1.2 - z.g2Rel) / 0.7) +
    6.0 * clamp01((1.2 - z.g1Rel) / 0.75) +
    8.0 * (z.ls === 2 ? 1.0 : z.ls >= 3 ? 0.75 : z.d2 < 0 ? 0.25 : 0.0) +
    6.0 * (z.hc7 === 0 ? 1.0 : z.hc7 === 1 ? 0.3 : 0.0);

  if (z.prevShc) s -= 16.0;
  else if (z.prevHc) s -= 12.0;
  if (z.prev2Hc) s -= 5.0;

  if (z.d1 >= 1500) s -= 12.0;
  else if (z.d1 >= 500) s -= 6.0;

  if (z.d2 >= 1500) s -= 16.0;
  else if (z.d2 >= 500) s -= 10.0;
  else if (z.d2 >= 0) s -= 5.0;

  if (z.g1Rel >= 1.45) s -= 10.0;
  else if (z.g1Rel >= 1.25) s -= 5.0;

  if (z.ws >= 2) s -= 6.0;
  if (z.hc7 >= 3) s -= 6.0;
  if (z.g2 < 800) s -= 5.0;

  return s;
}

function scoreBeamHikariAtV2AItem(z) {
  let s = 0.0;
  if (z.ls >= 2 && z.ls <= 5) s += 16.0;
  else if (z.ls >= 6) s += 10.0;
  else if (z.ls === 1) s += 5.0;

  s += 18.0 * clamp01((1.25 - z.g2Rel) / 0.7);
  s += 10.0 * clamp01((1.25 - z.g1Rel) / 0.75);

  if (z.d2 >= -4500 && z.d2 <= -500) s += 12.0;
  else if (z.d2 < -4500) s += 6.0;
  else if (z.d2 < 0) s += 12.0 * 0.42;

  if (z.d3 >= -6000 && z.d3 <= -1000) s += 12.0;
  else if (z.d3 < -6000) s += 6.0;
  else if (z.d3 < 0) s += 12.0 * 0.42;

  if (z.hlen >= 7) {
    if (z.d7 >= -7000 && z.d7 <= -1000) s += 10.0;
    else if (z.d7 > -1000 && z.d7 <= 1000) s += 4.0;
    else if (z.d7 < -12000) s -= 6.0;
    else if (z.d7 > 5000) s -= 8.0;
  }

  if (z.hlen >= 14) {
    if (z.d14 >= -10000 && z.d14 <= -1500) s += 8.0;
    else if (z.d14 > -1500 && z.d14 <= 2000) s += 4.0;
    else if (z.d14 < -16000) s -= 8.0;
    else if (z.d14 > 7000) s -= 10.0;
  }

  if (z.dshc >= 4 && z.dshc <= 14) s += 12.0;
  else if (z.dshc >= 15 && z.dshc <= 30) s += 6.0;
  else if (z.dshc === 99) s += 12.0 * 0.33;
  else if (z.dshc === 1) s -= 10.0;
  else if (z.dshc === 2 || z.dshc === 3) s -= 5.0;

  if (z.hc3 === 0) s += 6.0;
  if (z.hc7 === 0 && z.hlen >= 7) s += 4.0;

  if (z.prevShc) s -= 14.0;
  else if (z.prevHc) s -= 10.0;

  if (z.d1 >= 2500) s -= 12.0;
  else if (z.d1 >= 1000) s -= 6.0;
  if (z.d1 <= -3000) s -= 5.0;

  if (z.ws >= 2) s -= 10.0;
  if (z.hc7 >= 2) s -= 8.0;
  if (z.shc7 >= 2) s -= 8.0;
  if (z.g1Rel >= 1.45) s -= 6.0;
  if (z.z7 >= 3) s -= 12.0;
  if (z.g2 < 500) s -= 8.0;

  return s;
}

export function scoreBeamHikariNeoAimV2Abs(z) {
  let s =
    28.0 * clamp01((55.0 - z.bon2) / 50.0) +
    16.0 * clamp01((32.0 - z.rb3) / 28.0) +
    14.0 * clamp01(-z.ang2 / 450.0) +
    10.0 * clamp01(-z.ang3 / 350.0) +
    12.0 * clamp01((8000.0 - z.g2) / 6000.0) +
    6.0 * clamp01((4500.0 - z.g1) / 3500.0) +
    8.0 * (z.ls === 2 ? 1.0 : z.ls >= 3 ? 0.75 : z.d2 < 0 ? 0.25 : 0.0) +
    6.0 * (z.hc7 === 0 ? 1.0 : z.hc7 === 1 ? 0.3 : 0.0);

  if (z.prevShc) s -= 16.0;
  else if (z.prevHc) s -= 12.0;
  if (z.prev2Hc) s -= 5.0;

  if (z.d1 >= 1500) s -= 12.0;
  else if (z.d1 >= 500) s -= 6.0;

  if (z.d2 >= 1500) s -= 16.0;
  else if (z.d2 >= 500) s -= 10.0;
  else if (z.d2 >= 0) s -= 5.0;

  if (z.g1 >= 5000) s -= 10.0;
  else if (z.g1 >= 4000) s -= 5.0;

  if (z.ws >= 2) s -= 6.0;
  if (z.hc7 >= 3) s -= 6.0;
  if (z.g2 < 800) s -= 5.0;

  return s;
}

function collectByMachineDate(businessDates, maxTargetDate, rowsByDate, helpers, filterFn = null) {
  const byMachineDate = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const ms = parseIsoDateUtcMs(date);
    if (ms === null) {
      continue;
    }
    const dateRows = rowsByDate.get(date);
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
      if (filterFn && !filterFn(machineName)) {
        continue;
      }
      const games = Math.max(0, readNum(row?.games_count) ?? 0);
      const bbRaw =
        typeof helpers?.readEffectiveBbCount === "function"
          ? helpers.readEffectiveBbCount(row)
          : readNum(row?.bb_count);
      const rbRaw =
        typeof helpers?.readEffectiveRbCount === "function"
          ? helpers.readEffectiveRbCount(row)
          : readNum(row?.rb_count);
      const bb = Number.isFinite(bbRaw) ? bbRaw : 0;
      const rb = Number.isFinite(rbRaw) ? rbRaw : 0;
      const realDiff =
        typeof helpers?.readDifferenceValue === "function"
          ? readNum(helpers.readDifferenceValue(row, machineName)) ?? 0
          : readNum(row?.difference_value) ?? 0;
      const bonusDiffRaw =
        typeof helpers?.readBonusDifferenceValue === "function"
          ? readNum(helpers.readBonusDifferenceValue(row, machineName))
          : null;
      const bonusDiff = Number.isFinite(bonusDiffRaw) ? bonusDiffRaw : realDiff;

      let mMap = byMachineDate.get(machineName);
      if (!mMap) {
        mMap = new Map();
        byMachineDate.set(machineName, mMap);
      }
      let dayObj = mMap.get(date);
      if (!dayObj) {
        dayObj = { date, ms, slots: new Map() };
        mMap.set(date, dayObj);
      }
      dayObj.slots.set(slotText, {
        date,
        ms,
        slotText,
        slotInt: parseSlotInt(slotText),
        games,
        bb,
        rb,
        bon: bb + rb,
        realDiff,
        bonusDiff,
      });
    }
  }
  return byMachineDate;
}

function buildSlotHistoryFeatures(hist, isJuggler) {
  const hlen = hist.length;
  const h1 = hist[hlen - 1];
  const s2 = Math.max(0, hlen - 2);
  const s3 = Math.max(0, hlen - 3);
  const s7 = Math.max(0, hlen - 7);
  const s14 = Math.max(0, hlen - 14);

  const g1 = h1.games;
  const d1 = h1.effDiff;
  let g2 = 0;
  let d2 = 0;
  let bon2 = 0;
  for (let i = s2; i < hlen; i += 1) {
    g2 += hist[i].games;
    d2 += hist[i].effDiff;
    bon2 += hist[i].bon;
  }

  let g3 = 0;
  let d3 = 0;
  let rb3 = 0;
  let hc3 = 0;
  for (let i = s3; i < hlen; i += 1) {
    g3 += hist[i].games;
    d3 += hist[i].effDiff;
    rb3 += hist[i].rb;
    if (hist[i].hc) hc3 += 1;
  }

  let g7 = 0;
  let d7 = 0;
  let hc7 = 0;
  let shc7 = 0;
  let z7 = 0;
  for (let i = s7; i < hlen; i += 1) {
    g7 += hist[i].games;
    d7 += hist[i].effDiff;
    if (hist[i].hc) hc7 += 1;
    if (hist[i].shc) shc7 += 1;
    if (hist[i].games === 0) z7 += 1;
  }

  let g14 = 0;
  let d14 = 0;
  for (let i = s14; i < hlen; i += 1) {
    g14 += hist[i].games;
    d14 += hist[i].effDiff;
  }

  let ls = 0;
  for (let i = hlen - 1; i >= 0; i -= 1) {
    if (hist[i].effDiff < 0) ls += 1;
    else break;
  }
  let ws = 0;
  for (let i = hlen - 1; i >= 0; i -= 1) {
    if (hist[i].effDiff > 0) ws += 1;
    else break;
  }

  let dshc = 99;
  for (let back = 1; back <= hlen; back += 1) {
    if (hist[hlen - back].hc) {
      dshc = back;
      break;
    }
  }

  const prev2Hc = hlen >= 2 ? hist[hlen - 2].hc : false;
  const ang2 = g2 > 0 ? (d2 / g2) * 1000.0 : 0.0;
  const ang3 = g3 > 0 ? (d3 / g3) * 1000.0 : 0.0;

  return {
    hlen,
    isJuggler,
    g1,
    d1,
    g2,
    d2,
    bon2,
    g3,
    d3,
    rb3,
    g7,
    d7,
    g14,
    d14,
    ang2,
    ang3,
    ls,
    ws,
    prevHc: h1.hc,
    prevShc: h1.shc,
    prev2Hc,
    hc3,
    hc7,
    shc7,
    z7,
    dshc,
  };
}

function decorateRecordFlags(entry, isJuggler) {
  const g = entry.games;
  if (isJuggler) {
    const effDiff = entry.bonusDiff;
    const comb = entry.bon > 0 ? g / entry.bon : 9999.0;
    const rbd = entry.rb > 0 ? g / entry.rb : 9999.0;
    const hc = g >= 3000 && comb <= 145 && rbd <= 320 && effDiff >= -1500;
    const shc = g >= 4500 && comb <= 135 && rbd <= 290 && effDiff >= -1000;
    return { ...entry, effDiff, hc, shc };
  }
  const effDiff = entry.realDiff;
  const payout = g > 0 ? 100.0 + (effDiff / (g * 3.0)) * 100.0 : 0.0;
  const hc = g >= 3000 && (effDiff >= 1500 || payout >= 106.0);
  const shc = g >= 3500 && (effDiff >= 3000 || payout >= 110.0);
  return { ...entry, effDiff, hc, shc };
}

function applyMonotonicSpatialScores(items, rawScores, orderIndices) {
  const m = orderIndices.length;
  const sortedRaws = orderIndices
    .map((idx) => clamp(rawScores[idx], 0, 100))
    .sort((a, b) => b - a);
  const out = rawScores.map((r) => clamp(r, 0, 100));
  for (let rank = 0; rank < m; rank += 1) {
    const itemIdx = orderIndices[rank];
    let val = sortedRaws[rank];
    if (rank > 0) {
      const prevVal = out[orderIndices[rank - 1]];
      if (val >= prevVal) {
        val = Math.max(0, prevVal - 1e-4);
      }
    }
    out[itemIdx] = val;
  }
  return out;
}

export function buildBeamHikariV2ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers = {},
  windowDays = BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Math.trunc(Number(windowDays) || BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS),
  );
  const targetDates = new Set();
  const nextDateByBaseDate = new Map();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const d = businessDates[idx];
    if (d) {
      targetDates.add(d);
      nextDateByBaseDate.set(d, businessDates[idx + 1] ?? shiftIsoDate(d, 1));
      if (!maxTargetDate || d > maxTargetDate) {
        maxTargetDate = d;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const byMachineDate = collectByMachineDate(businessDates, maxTargetDate, rowsByDate, helpers);
  const scoreByDate = new Map();
  for (const d of targetDates) {
    scoreByDate.set(d, new Map());
  }
  const maxSpanMs = (normalizedWindowDays - 1) * MS_PER_DAY;

  for (const [machineName, mDateMap] of byMachineDate.entries()) {
    const isJuggler = isBeamHikariV2JugglerMachine(machineName);
    const normalizedName = String(machineName).normalize("NFKC").replace(/\s+/gu, "");
    const isNeoAim = NEO_AIM_PATTERN.test(normalizedName);
    const isMyJuggler = MY_JUGGLER_PATTERN.test(normalizedName);
    const mDates = [...mDateMap.keys()].sort();
    const slotHist = new Map();
    let prevMs = null;

    for (const d of mDates) {
      const dayObj = mDateMap.get(d);
      const curMs = dayObj.ms;
      if (prevMs !== null && (curMs - prevMs) / MS_PER_DAY > GAP_RESET_DAYS) {
        slotHist.clear();
      }
      prevMs = curMs;

      for (const existingSlot of [...slotHist.keys()]) {
        if (!dayObj.slots.has(existingSlot)) {
          slotHist.delete(existingSlot);
        }
      }

      const dayEntries = [...dayObj.slots.values()].sort((a, b) => {
        if (a.slotInt !== null && b.slotInt !== null && a.slotInt !== b.slotInt) {
          return a.slotInt - b.slotInt;
        }
        return a.slotText.localeCompare(b.slotText, "ja", { numeric: true });
      });

      for (const rawEntry of dayEntries) {
        const entry = decorateRecordFlags(rawEntry, isJuggler);
        let hist = slotHist.get(entry.slotText);
        if (!hist) {
          hist = [];
          slotHist.set(entry.slotText, hist);
        }
        hist.push(entry);
        while (hist.length > 0 && curMs - hist[0].ms > maxSpanMs) {
          hist.shift();
        }
      }

      if (!targetDates.has(d)) {
        continue;
      }

      const readyItems = [];
      const shortSlots = [];
      const posBySlotText = new Map();
      dayEntries.forEach((entry, idx) => {
        posBySlotText.set(entry.slotText, idx);
      });

      for (const entry of dayEntries) {
        const hist = slotHist.get(entry.slotText) ?? [];
        if (hist.length < 2) {
          shortSlots.push(entry.slotText);
          continue;
        }
        const feat = buildSlotHistoryFeatures(hist, isJuggler);
        const pos = posBySlotText.get(entry.slotText) ?? 0;
        let rowId = 0;
        let posInRow = pos;
        if (isNeoAim && entry.slotInt !== null) {
          const layout = NEO_AIM_2ROW_POS.get(entry.slotInt);
          if (layout) {
            rowId = layout.rowId;
            posInRow = layout.posInRow;
          } else {
            rowId = entry.slotInt <= 1005 ? 0 : 1;
            posInRow = rowId === 0 ? pos : Math.max(0, pos - 20);
          }
        }
        readyItems.push({
          slotText: entry.slotText,
          slotInt: entry.slotInt ?? -1,
          pos,
          rowId,
          posInRow,
          ...feat,
        });
      }

      const outMap = scoreByDate.get(d);
      for (const st of shortSlots) {
        outMap.set(buildCandidateKey(machineName, st), 0);
      }
      if (readyItems.length === 0) {
        continue;
      }

      let sumG1 = 0;
      let sumG2 = 0;
      for (const item of readyItems) {
        sumG1 += item.g1;
        sumG2 += item.g2;
      }
      const mg1 = sumG1 / readyItems.length;
      const mg2 = sumG2 / readyItems.length;

      let minBon2 = Number.POSITIVE_INFINITY;
      let maxBon2 = Number.NEGATIVE_INFINITY;
      let minRb3 = Number.POSITIVE_INFINITY;
      let maxRb3 = Number.NEGATIVE_INFINITY;
      if (isJuggler) {
        for (const item of readyItems) {
          if (item.bon2 < minBon2) minBon2 = item.bon2;
          if (item.bon2 > maxBon2) maxBon2 = item.bon2;
          if (item.rb3 < minRb3) minRb3 = item.rb3;
          if (item.rb3 > maxRb3) maxRb3 = item.rb3;
        }
      }
      const spanBon2 = Math.max(maxBon2 - minBon2, 1e-6);
      const spanRb3 = Math.max(maxRb3 - minRb3, 1e-6);

      const rawScores = new Array(readyItems.length);
      for (let i = 0; i < readyItems.length; i += 1) {
        const item = readyItems[i];
        item.g1Rel = mg1 > 0 ? item.g1 / mg1 : 1.0;
        item.g2Rel = mg2 > 0 ? item.g2 / mg2 : 1.0;
        if (isJuggler) {
          item.bon2Low = (maxBon2 - item.bon2) / spanBon2;
          item.rb3Low = (maxRb3 - item.rb3) / spanRb3;
          rawScores[i] = scoreBeamHikariJugV2Item(item);
        } else {
          rawScores[i] = scoreBeamHikariAtV2AItem(item);
        }
      }

      let finalScores = rawScores.map((r) => clamp(r, 0, 100));
      const predDate = nextDateByBaseDate.get(d) ?? shiftIsoDate(d, 1);
      const ev = isBeamHikariEventDateText(predDate);

      if (isJuggler && readyItems.length >= 20) {
        const baseOrder = readyItems
          .map((_, idx) => idx)
          .sort((a, b) => rawScores[b] - rawScores[a] || readyItems[a].slotInt - readyItems[b].slotInt);

        if (isNeoAim && !ev && readyItems.length >= 12) {
          const cand = baseOrder.slice(0, 12);
          const rowIds = cand.map((idx) => readyItems[idx].rowId);
          const positions = cand.map((idx) => readyItems[idx].posInRow);
          const marg = computeBoltzmannMarginals(rawScores, cand, rowIds, positions, 5, 1.5, 0.6);
          const spOrder = cand
            .map((idx, j) => ({ idx, j }))
            .sort(
              (a, b) =>
                marg[b.j] - marg[a.j] ||
                rawScores[b.idx] - rawScores[a.idx] ||
                readyItems[a.idx].slotInt - readyItems[b.idx].slotInt,
            )
            .map((x) => x.idx);
          finalScores = applyMonotonicSpatialScores(readyItems, rawScores, spOrder);
        } else if (isMyJuggler && readyItems.length >= 10) {
          const cand = baseOrder.slice(0, 10);
          const rowIds = cand.map(() => 0);
          const positions = cand.map((idx) => readyItems[idx].pos);
          const k = ev ? 6 : 4;
          const p1 = ev ? 1.8 : 1.2;
          const marg = computeBoltzmannMarginals(rawScores, cand, rowIds, positions, k, p1, 0);
          const spOrder = cand
            .map((idx, j) => ({ idx, j }))
            .sort(
              (a, b) =>
                marg[b.j] - marg[a.j] ||
                rawScores[b.idx] - rawScores[a.idx] ||
                readyItems[a.idx].slotInt - readyItems[b.idx].slotInt,
            )
            .map((x) => x.idx);
          finalScores = applyMonotonicSpatialScores(readyItems, rawScores, spOrder);
        }
      }

      for (let i = 0; i < readyItems.length; i += 1) {
        outMap.set(buildCandidateKey(machineName, readyItems[i].slotText), finalScores[i]);
      }
    }
  }

  return scoreByDate;
}

export function buildBeamHikariAtV2AScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers = {},
  windowDays = BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS,
) {
  const scoreByDate = buildBeamHikariV2ScoreByDate(
    businessDates,
    targetDateIndexes,
    rowsByDate,
    config,
    {
      ...helpers,
      // Only non-juggler rows need AT fallback; full scorer handles both cleanly.
    },
    windowDays,
  );
  return scoreByDate;
}

export function buildBeamHikariNeoAimV2ByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers = {},
  windowDays = BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Math.trunc(Number(windowDays) || BEAM_HIKARI_V2_HISTORY_WINDOW_DAYS),
  );
  const targetDates = new Set();
  const nextDateByBaseDate = new Map();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const d = businessDates[idx];
    if (d) {
      targetDates.add(d);
      nextDateByBaseDate.set(d, businessDates[idx + 1] ?? shiftIsoDate(d, 1));
      if (!maxTargetDate || d > maxTargetDate) {
        maxTargetDate = d;
      }
    }
  }
  const dataByDate = new Map();
  for (const d of targetDates) {
    dataByDate.set(d, new Map());
  }
  if (targetDates.size === 0) {
    return dataByDate;
  }

  const byMachineDate = collectByMachineDate(
    businessDates,
    maxTargetDate,
    rowsByDate,
    helpers,
    (mn) => NEO_AIM_PATTERN.test(String(mn).normalize("NFKC").replace(/\s+/gu, "")),
  );
  const maxSpanMs = (normalizedWindowDays - 1) * MS_PER_DAY;

  for (const [machineName, mDateMap] of byMachineDate.entries()) {
    const mDates = [...mDateMap.keys()].sort();
    const slotHist = new Map();
    let prevMs = null;

    for (const d of mDates) {
      const dayObj = mDateMap.get(d);
      const curMs = dayObj.ms;
      if (prevMs !== null && (curMs - prevMs) / MS_PER_DAY > GAP_RESET_DAYS) {
        slotHist.clear();
      }
      prevMs = curMs;

      for (const existingSlot of [...slotHist.keys()]) {
        if (!dayObj.slots.has(existingSlot)) {
          slotHist.delete(existingSlot);
        }
      }

      const dayEntries = [...dayObj.slots.values()].sort((a, b) => {
        if (a.slotInt !== null && b.slotInt !== null && a.slotInt !== b.slotInt) {
          return a.slotInt - b.slotInt;
        }
        return a.slotText.localeCompare(b.slotText, "ja", { numeric: true });
      });

      for (const rawEntry of dayEntries) {
        const entry = decorateRecordFlags(rawEntry, true);
        let hist = slotHist.get(entry.slotText);
        if (!hist) {
          hist = [];
          slotHist.set(entry.slotText, hist);
        }
        hist.push(entry);
        while (hist.length > 0 && curMs - hist[0].ms > maxSpanMs) {
          hist.shift();
        }
      }

      if (!targetDates.has(d)) {
        continue;
      }

      const outMap = dataByDate.get(d);
      const items = [];
      for (let pos = 0; pos < dayEntries.length; pos += 1) {
        const entry = dayEntries[pos];
        const hist = slotHist.get(entry.slotText) ?? [];
        if (hist.length < 2) {
          outMap.set(buildCandidateKey(machineName, entry.slotText), {
            historyReady: false,
            rawScore: 0,
            dispScore: 0,
            dangerCount: 0,
            spatialRank: null,
            spatialSupport: null,
            isEventDate: false,
          });
          continue;
        }
        const feat = buildSlotHistoryFeatures(hist, true);
        const layout =
          entry.slotInt !== null ? NEO_AIM_2ROW_POS.get(entry.slotInt) : null;
        const rowId = layout ? layout.rowId : entry.slotInt !== null && entry.slotInt <= 1005 ? 0 : 1;
        const posInRow = layout ? layout.posInRow : rowId === 0 ? pos : Math.max(0, pos - 20);
        const dangerCount =
          (feat.prevHc ? 1 : 0) +
          (feat.d2 >= 0 ? 1 : 0) +
          (feat.g1 >= 4500 ? 1 : 0) +
          (feat.g2 < 800 ? 1 : 0) +
          (feat.hc7 >= 3 ? 1 : 0);
        items.push({
          slotText: entry.slotText,
          slotInt: entry.slotInt ?? -1,
          rowId,
          posInRow,
          dangerCount,
          ...feat,
        });
      }

      if (items.length === 0) {
        continue;
      }

      const prevHcByRowPos = new Map();
      for (const item of items) {
        prevHcByRowPos.set(`${item.rowId}:${item.posInRow}`, item.prevHc);
      }
      for (const item of items) {
        item.adj1PrevHc =
          prevHcByRowPos.get(`${item.rowId}:${item.posInRow - 1}`) === true ||
          prevHcByRowPos.get(`${item.rowId}:${item.posInRow + 1}`) === true;
      }

      const rawScores = items.map((item) => scoreBeamHikariNeoAimV2Abs(item));
      const predDate = nextDateByBaseDate.get(d) ?? shiftIsoDate(d, 1);
      const isEventDate = isBeamHikariEventDateText(predDate);

      const singleOrder = items
        .map((_, idx) => idx)
        .sort((a, b) => rawScores[b] - rawScores[a] || items[a].slotInt - items[b].slotInt);

      const m = Math.min(12, items.length);
      const cand = singleOrder.slice(0, m);
      const rowIds = cand.map((idx) => items[idx].rowId);
      const positions = cand.map((idx) => items[idx].posInRow);
      const k = isEventDate ? 8 : 5;
      const p1 = isEventDate ? 0.5 : 1.5;
      const p2 = isEventDate ? 0.15 : 0.6;
      const marginals = computeBoltzmannMarginals(rawScores, cand, rowIds, positions, k, p1, p2);

      const candOrdered = cand
        .map((idx, j) => ({ idx, j }))
        .sort(
          (a, b) =>
            marginals[b.j] - marginals[a.j] ||
            rawScores[b.idx] - rawScores[a.idx] ||
            items[a.idx].slotInt - items[b.idx].slotInt,
        );
      const candSet = new Set(cand);
      const finalOrder = [
        ...candOrdered.map((x) => x.idx),
        ...singleOrder.filter((idx) => !candSet.has(idx)),
      ];
      const supportByIdx = new Map(candOrdered.map((x) => [x.idx, marginals[x.j]]));
      const topSupport = candOrdered[0] ? marginals[candOrdered[0].j] : null;
      const secondSupport = candOrdered[1] ? marginals[candOrdered[1].j] : null;
      const supportRatio =
        topSupport !== null && secondSupport !== null && secondSupport > 0
          ? topSupport / secondSupport
          : null;

      finalOrder.forEach((itemIdx, rankIdx) => {
        const item = items[itemIdx];
        const rawScore = rawScores[itemIdx];
        const dispScore = Math.round(clamp(rawScore, 0, 100));
        outMap.set(buildCandidateKey(machineName, item.slotText), {
          historyReady: true,
          rawScore,
          dispScore,
          dangerCount: item.dangerCount,
          spatialRank: rankIdx + 1,
          spatialSupport: supportByIdx.get(itemIdx) ?? null,
          spatialCandidate: candSet.has(itemIdx),
          supportRatio,
          isEventDate,
          placementSize: Math.min(k, m),
          bon2: item.bon2,
          rb3: item.rb3,
          ang2: item.ang2,
          ang3: item.ang3,
          g1: item.g1,
          g2: item.g2,
          d1: item.d1,
          d2: item.d2,
          ls: item.ls,
          ws: item.ws,
          hc7: item.hc7,
          prevHc: item.prevHc,
          prevShc: item.prevShc,
          adj1PrevHc: item.adj1PrevHc,
        });
      });
    }
  }

  return dataByDate;
}

export function calculateBeamHikariV2HuntScore(metrics, context = {}) {
  const scoreMap = context?.beamHikariV2ScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
