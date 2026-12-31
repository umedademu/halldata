export const PLAZA_HONTEN_LOGIC_KEY = "plaza-honten";
export const PLAZA_HONTEN_LOGIC_NAME = "プラザ本店式";
export const PLAZA_HONTEN_WINDOW_DAYS = 7;
export const PLAZA_HONTEN_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const BASELINE_WINDOW_DAYS = 60;
const DEFAULT_GAP_RESET_DAYS = 14;

const JUGGLER_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale01(value, lo, hi) {
  if (!Number.isFinite(value) || hi <= lo) {
    return 0;
  }
  return clamp((value - lo) / (hi - lo), 0, 1);
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function normalizeMachineText(value) {
  return String(value ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000]+/gu, "")
    .trim()
    .toLowerCase();
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function zBinomial(count, games, probability) {
  if (!(games > 0) || !(probability > 0) || !(probability < 1)) {
    return 0;
  }
  return (
    (count - games * probability) /
    Math.sqrt(Math.max(games * probability * (1 - probability), 1))
  );
}

export function isPlazaHontenJugglerMachine(machineName) {
  const normalized = String(machineName ?? "")
    .normalize("NFKC")
    .replace(/[\s\u3000]+/gu, "")
    .trim();
  return Boolean(normalized) && JUGGLER_MACHINE_PATTERN.test(normalized);
}

export function getPlazaHontenMachineMode(machineName) {
  return isPlazaHontenJugglerMachine(machineName) ? "juggler" : "at";
}

function prefilterRulesForMachine(rules, machineName) {
  if (!Array.isArray(rules) || rules.length === 0) {
    return [];
  }
  const normMachine = normalizeMachineText(machineName);
  return rules
    .filter((rule) => {
      const rm = String(rule?.machineName ?? "").trim();
      return !rm || normalizeMachineText(rm) === normMachine;
    })
    .map((rule) => ({
      ...rule,
      _slotSet:
        Array.isArray(rule?.slotNumbers) && rule.slotNumbers.length > 0
          ? new Set(rule.slotNumbers.map((v) => String(v).trim()))
          : null,
      _minSlot: readNum(rule?.slotNumberMin),
      _maxSlot: readNum(rule?.slotNumberMax),
      _resetDate: String(rule?.resetDate ?? "").trim(),
      _startDate: String(rule?.startDate ?? "").trim(),
    }));
}

function matchesPrecompiledRule(slotNumber, rule) {
  if (rule._slotSet) {
    return rule._slotSet.has(slotNumber);
  }
  if (rule._minSlot !== null && rule._maxSlot !== null) {
    const slotNum = Number(slotNumber);
    return Number.isFinite(slotNum) && slotNum >= rule._minSlot && slotNum <= rule._maxSlot;
  }
  return true;
}

function resolveActiveGlobalResetDate(baseDate, sortedGlobalResets) {
  let latest = null;
  for (const resetDate of sortedGlobalResets) {
    if (resetDate <= baseDate) {
      latest = resetDate;
    } else {
      break;
    }
  }
  return latest;
}

function resolveActiveSlotResetDatePrecompiled(slotNumber, baseDate, machineResetRules) {
  if (machineResetRules.length === 0) {
    return null;
  }
  let latest = null;
  for (const rule of machineResetRules) {
    if (
      rule._resetDate &&
      rule._resetDate <= baseDate &&
      (!latest || rule._resetDate > latest) &&
      matchesPrecompiledRule(slotNumber, rule)
    ) {
      latest = rule._resetDate;
    }
  }
  return latest;
}

function resolveEffectiveGapResetDays(machineName, config) {
  const gapDays = readNum(config?.resetHistoryGapDays);
  const resolved = gapDays !== null && gapDays > 0 ? gapDays : DEFAULT_GAP_RESET_DAYS;
  const excluded = Array.isArray(config?.resetHistoryGapExcludedMachines)
    ? config.resetHistoryGapExcludedMachines
    : [];
  const normName = normalizeMachineText(machineName);
  if (excluded.some((name) => normalizeMachineText(name) === normName)) {
    return null;
  }
  return resolved;
}

function sliceEffectiveSlotHistory(rawHist, baseDate, cutoffMs, activeResetDate, gapResetDays) {
  if (!Array.isArray(rawHist) || rawHist.length === 0) {
    return [];
  }
  if (rawHist[rawHist.length - 1].date !== baseDate) {
    return [];
  }
  let startIdx = rawHist.length - 1;
  while (startIdx > 0) {
    const prev = rawHist[startIdx - 1];
    const curr = rawHist[startIdx];
    if (prev.ms < cutoffMs) {
      break;
    }
    if (activeResetDate && prev.date < activeResetDate) {
      break;
    }
    if (gapResetDays !== null && (curr.ms - prev.ms) / MS_PER_DAY > gapResetDays) {
      break;
    }
    startIdx -= 1;
  }
  return rawHist.slice(startIdx);
}

function calcLossStreak(entries) {
  let ls = 0;
  for (let i = entries.length - 1; i >= 0; i -= 1) {
    if (entries[i].diff < 0) {
      ls += 1;
    } else {
      break;
    }
  }
  return ls;
}

export function scorePlazaHontenJugglerCandidate(entries, mPbb, mPrb) {
  const hLen = entries.length;
  const h1 = entries[hLen - 1];
  const h2Start = Math.max(0, hLen - 2);
  const h7Start = Math.max(0, hLen - 7);

  const d1 = h1.diff;
  const g1 = h1.g;
  const bb1 = h1.bb;
  const rb1 = h1.rb;

  let d2 = 0;
  let g2 = 0;
  let bb2 = 0;
  for (let i = h2Start; i < hLen; i += 1) {
    d2 += entries[i].diff;
    g2 += entries[i].g;
    bb2 += entries[i].bb;
  }

  let d7 = 0;
  for (let i = h7Start; i < hLen; i += 1) {
    d7 += entries[i].diff;
  }

  const ls = calcLossStreak(entries);
  const zRb1 = zBinomial(rb1, g1, mPrb);
  const zBb1 = zBinomial(bb1, g1, mPbb);
  const zBb2 = zBinomial(bb2, g2, mPbb);
  const g1Tr = clamp(g1 / 3000.0, 0.0, 1.0);
  const g2Tr = clamp(g2 / 6000.0, 0.0, 1.0);

  let raw = 35.0;
  raw += 22.0 * scale01(-d2, 0.0, 3000.0);
  raw += 14.0 * scale01(-d1, 0.0, 2200.0);
  raw += 14.0 * scale01(zRb1, 0.0, 2.5) * g1Tr;
  if (g1 >= 3000 && zRb1 >= 0.8 && d1 < 0) {
    raw += 8.0;
  }
  raw += 10.0 * scale01(-zBb1, 0.0, 2.5) * g1Tr;
  raw += 6.0 * scale01(-zBb2, 0.0, 2.5) * g2Tr;
  raw += 6.0 * scale01(ls, 1.0, 5.0);

  if (d1 >= 500 && zRb1 <= -0.3) {
    raw -= 14.0 * scale01(d1, 500.0, 2200.0);
  } else if (d1 >= 500 && d1 < 2000) {
    raw -= 6.0 * scale01(d1, 500.0, 2000.0);
  }
  if (d7 >= 5000) {
    raw -= 6.0;
  }

  return Math.max(0.0, raw);
}

export function scorePlazaHontenAtCandidate(entries, volScale) {
  const hLen = entries.length;
  const h1 = entries[hLen - 1];
  const h2Start = Math.max(0, hLen - 2);
  const h7Start = Math.max(0, hLen - 7);
  const h7Count = hLen - h7Start;

  const d1 = h1.diff;
  const g1 = h1.g;

  let d2 = 0;
  for (let i = h2Start; i < hLen; i += 1) {
    d2 += entries[i].diff;
  }

  let g7 = 0;
  for (let i = h7Start; i < hLen; i += 1) {
    g7 += entries[i].g;
  }
  const g7Eff = h7Count > 0 && h7Count < 7 ? (g7 / h7Count) * 7.0 : g7;

  const ls = calcLossStreak(entries);

  let raw = 35.0;
  raw += 24.0 * scale01(-d1 / volScale, 0.0, 2200.0);
  raw += 16.0 * scale01(-d2 / volScale, 0.0, 3200.0);
  raw += 16.0 * scale01(g1, 1500.0, 6500.0);
  raw += 10.0 * scale01(g7Eff, 10000.0, 35000.0);
  raw += 8.0 * scale01(ls, 1.0, 4.0);

  if (g1 === 0) {
    raw -= 14.0;
  } else if (g1 > 0 && g1 < 1500) {
    raw -= 7.0;
  }
  if (d1 >= 1500.0 * volScale) {
    raw -= 16.0 * scale01(d1 / volScale, 1500.0, 4000.0);
  } else if (d1 >= 500.0) {
    raw -= 5.0;
  }

  return Math.max(0.0, raw);
}

export function buildPlazaHontenScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = PLAZA_HONTEN_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    BASELINE_WINDOW_DAYS,
    Number(windowDays) || PLAZA_HONTEN_HISTORY_WINDOW_DAYS,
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

  const hasStartRules =
    Array.isArray(config?.slotHistoryStartDates) && config.slotHistoryStartDates.length > 0;
  const startRulesByMachine = new Map();
  const sortedGlobalResets = (
    Array.isArray(config?.resetHistoryDates) ? config.resetHistoryDates : []
  )
    .map((v) => String(v ?? "").trim())
    .filter((v) => /^\d{4}-\d{2}-\d{2}$/u.test(v))
    .sort();

  const byMachineDate = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateMs = parseIsoDateUtcMs(date);
    if (dateMs === null) {
      continue;
    }
    const dateRows = rowsByDate.get(date);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }
    for (const row of dateRows) {
      if (typeof helpers?.hasMeaningfulResult === "function" && !helpers.hasMeaningfulResult(row)) {
        continue;
      }
      const machineName =
        typeof helpers?.normalizeMachineName === "function"
          ? helpers.normalizeMachineName(row?.machine_name)
          : String(row?.machine_name ?? "").trim();
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      if (hasStartRules) {
        let mStartRules = startRulesByMachine.get(machineName);
        if (!mStartRules) {
          mStartRules = prefilterRulesForMachine(config.slotHistoryStartDates, machineName);
          startRulesByMachine.set(machineName, mStartRules);
        }
        let startDate = null;
        for (const rule of mStartRules) {
          if (
            rule._startDate &&
            (!startDate || rule._startDate > startDate) &&
            matchesPrecompiledRule(slotNumber, rule)
          ) {
            startDate = rule._startDate;
          }
        }
        if (startDate && date < startDate) {
          continue;
        }
      }

      const g = readNum(row?.games_count) ?? 0;
      const diff =
        typeof helpers?.readDifferenceValue === "function"
          ? readNum(helpers.readDifferenceValue(row, machineName)) ?? 0
          : readNum(row?.difference_value) ?? 0;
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

      let dateMap = byMachineDate.get(machineName);
      if (!dateMap) {
        dateMap = new Map();
        byMachineDate.set(machineName, dateMap);
      }
      let slotMap = dateMap.get(date);
      if (!slotMap) {
        slotMap = new Map();
        dateMap.set(date, slotMap);
      }
      slotMap.set(slotNumber, {
        date,
        ms: dateMs,
        slotNumber,
        g,
        bb,
        rb,
        diff,
      });
    }
  }

  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, dateMap] of byMachineDate.entries()) {
    const mode = getPlazaHontenMachineMode(machineName);
    const gapResetDays = resolveEffectiveGapResetDays(machineName, config);
    const machineResetRules = prefilterRulesForMachine(config?.slotHistoryResetDates, machineName);
    const machineDates = [...dateMap.keys()].sort();
    const machineMs = machineDates.map(parseIsoDateUtcMs);

    const buckets = new Array(machineDates.length);
    for (let i = 0; i < machineDates.length; i += 1) {
      const slotMap = dateMap.get(machineDates[i]);
      let g = 0;
      let bb = 0;
      let rb = 0;
      let d2 = 0;
      let n = 0;
      for (const rec of slotMap.values()) {
        g += rec.g;
        bb += rec.bb;
        rb += rec.rb;
        d2 += rec.diff * rec.diff;
        n += 1;
      }
      buckets[i] = { ms: machineMs[i], g, bb, rb, d2, n };
    }

    const slotHist = new Map();
    let baseHead = 0;
    for (let i = 0; i < machineDates.length; i += 1) {
      const curDate = machineDates[i];
      const curMs = machineMs[i];
      const histCutoffMs = curMs - (normalizedWindowDays - 1) * MS_PER_DAY;
      const baseCutoffMs = curMs - (BASELINE_WINDOW_DAYS - 1) * MS_PER_DAY;
      while (baseHead <= i && buckets[baseHead].ms < baseCutoffMs) {
        baseHead += 1;
      }

      const slotMap = dateMap.get(curDate);
      for (const [slotNumber, rec] of slotMap.entries()) {
        let hist = slotHist.get(slotNumber);
        if (!hist) {
          hist = [];
          slotHist.set(slotNumber, hist);
        }
        hist.push(rec);
        while (hist.length > 0 && hist[0].ms < histCutoffMs) {
          hist.shift();
        }
      }

      if (!targetDates.has(curDate)) {
        continue;
      }

      let pg = 0;
      let pbb = 0;
      let prb = 0;
      let pd2 = 0;
      let pn = 0;
      for (let j = baseHead; j <= i; j += 1) {
        const b = buckets[j];
        pg += b.g;
        pbb += b.bb;
        prb += b.rb;
        pd2 += b.d2;
        pn += b.n;
      }
      const mPbb = pg > 10000 ? pbb / pg : 1.0 / 265.0;
      const mPrb = pg > 10000 ? prb / pg : 1.0 / 345.0;
      const mRms = pn >= 20 ? Math.sqrt(pd2 / pn) : 2500.0;
      const volScale = mode === "at" ? Math.max(1.0, mRms / 1400.0) : 1.0;

      const globalResetDate = resolveActiveGlobalResetDate(curDate, sortedGlobalResets);
      const targetDateMap = scoreByDate.get(curDate);

      for (const slotNumber of slotMap.keys()) {
        const rawHist = slotHist.get(slotNumber);
        const slotResetDate = resolveActiveSlotResetDatePrecompiled(
          slotNumber,
          curDate,
          machineResetRules,
        );
        const activeResetDate =
          globalResetDate && slotResetDate
            ? globalResetDate > slotResetDate
              ? globalResetDate
              : slotResetDate
            : globalResetDate || slotResetDate || null;

        const entries = sliceEffectiveSlotHistory(
          rawHist,
          curDate,
          histCutoffMs,
          activeResetDate,
          gapResetDays,
        );
        if (entries.length === 0) {
          continue;
        }

        const rawScore =
          mode === "juggler"
            ? scorePlazaHontenJugglerCandidate(entries, mPbb, mPrb)
            : scorePlazaHontenAtCandidate(entries, volScale);

        targetDateMap.set(buildCandidateKey(machineName, slotNumber), rawScore);
      }
    }
  }

  return scoreByDate;
}

export function calculatePlazaHontenHuntScore(metrics, context = {}) {
  const scoreMap = context?.plazaHontenScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
