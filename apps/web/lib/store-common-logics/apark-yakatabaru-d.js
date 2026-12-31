const DAY_MS = 86400000;

export const APARK_YAKATABARU_D_LOGIC_KEY = "apark-yakatabaru-d";
export const APARK_YAKATABARU_D_LOGIC_NAME = "Aパーク屋形原式D";
export const APARK_YAKATABARU_D_WINDOW_DAYS = 7;
export const APARK_YAKATABARU_D_HISTORY_WINDOW_DAYS = 90;
export const APARK_YAKATABARU_D_SLOT_GAP_RESET_CALENDAR_DAYS = 10;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const OKI_AND_OTHER_A_PATTERN =
  /沖ドキ|チバリヨ|ヤバチバ|ハナハナ|ハナビ|サンダーv|ディスクアップ|バーサス|クランキー|クレアの秘宝伝|ニューパルサー|タコスロ|ケロット|ガメラ|アオハル|ファミスタ|ワードオブライツ|ドンちゃん/iu;

function clamp(v, lo, hi) {
  return v < lo ? lo : v > hi ? hi : v;
}

function normalizeMachineLabel(name) {
  return String(name ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, "")
    .trim();
}

export function classifyAparkYakatabaruDMode(machineName) {
  const norm = normalizeMachineLabel(machineName);
  if (!norm) return "at";
  if (JUGGLER_PATTERN.test(norm)) return "juggler";
  if (OKI_AND_OTHER_A_PATTERN.test(norm)) return "mid_sink";
  return "at";
}

function parseUtcMs(dateText) {
  const s = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(s)) return null;
  const ms = Date.parse(`${s}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function isAdjacentSkipping49(a, b) {
  if (b <= a) return false;
  if (b - a === 1) return true;
  if (b - a <= 3) {
    for (let x = a + 1; x < b; x += 1) {
      const tail = x % 10;
      if (tail !== 4 && tail !== 9) return false;
    }
    return true;
  }
  return false;
}

export function buildAparkYakatabaruDBlockPositionMap(slotNumbers) {
  const nums = [
    ...new Set(
      (Array.isArray(slotNumbers) ? slotNumbers : [])
        .map((s) => Number(s))
        .filter((n) => Number.isInteger(n) && n > 0),
    ),
  ].sort((a, b) => a - b);

  const posMap = new Map();
  if (nums.length === 0) return posMap;

  const blocks = [];
  let cur = [nums[0]];
  for (let i = 1; i < nums.length; i += 1) {
    if (isAdjacentSkipping49(cur[cur.length - 1], nums[i])) {
      cur.push(nums[i]);
    } else {
      blocks.push(cur);
      cur = [nums[i]];
    }
  }
  blocks.push(cur);

  for (const blk of blocks) {
    const L = blk.length;
    for (let i = 0; i < L; i += 1) {
      let pos = "inner";
      if (L <= 2) pos = "small2";
      else if (i === 0 || i === L - 1) pos = "corner";
      else if (i === 1 || i === L - 2) pos = "corner2";
      posMap.set(String(blk[i]), pos);
    }
  }
  return posMap;
}

function summarizeWindow(rows) {
  let games = 0;
  let bb = 0;
  let rb = 0;
  let diff = 0;
  let lossDays = 0;
  const n = rows.length;
  for (const r of rows) {
    games += r.games;
    bb += r.bbCount;
    rb += r.rbCount;
    diff += r.differenceValue;
    if (r.differenceValue < 0) lossDays += 1;
  }
  const bt = bb + rb;
  return {
    n,
    games,
    bb,
    rb,
    bt,
    diff,
    avgGames: n > 0 ? games / n : 0,
    angle: games > 0 ? (diff / games) * 1000 : 0,
    combDen: bt > 0 ? games / bt : 9999,
    rbDen: rb > 0 ? games / rb : 9999,
    lossRate: n > 0 ? lossDays / n : 0,
  };
}

export function buildAparkYakatabaruDMetrics(historyRows, machineName, blockPosition = "inner") {
  if (!Array.isArray(historyRows) || historyRows.length === 0) return null;

  const mode = classifyAparkYakatabaruDMode(machineName);
  let loseStreak = 0;
  let streakDiff = 0;
  for (let i = historyRows.length - 1; i >= 0; i -= 1) {
    if (historyRows[i].differenceValue < 0) {
      loseStreak += 1;
      streakDiff += historyRows[i].differenceValue;
    } else {
      break;
    }
  }
  let winStreak = 0;
  for (let i = historyRows.length - 1; i >= 0; i -= 1) {
    if (historyRows[i].differenceValue > 0) winStreak += 1;
    else break;
  }

  const w1 = summarizeWindow(historyRows.slice(-1));
  const w2 = summarizeWindow(historyRows.slice(-2));
  const w3 = summarizeWindow(historyRows.slice(-3));
  const w5 = summarizeWindow(historyRows.slice(-5));
  const w7 = summarizeWindow(historyRows.slice(-7));
  const w14 = summarizeWindow(historyRows.slice(-14));

  return {
    mode,
    machineName,
    blockPosition,
    loseStreak,
    streakDiff,
    winStreak,
    d1: w1.diff,
    g1: w1.games,
    rb1Den: w1.rbDen,
    cm1Den: w1.combDen,
    d2: w2.diff,
    ang2: w2.angle,
    d3: w3.diff,
    g3: w3.games,
    bt3: w3.bt,
    ang3: w3.angle,
    cm3Den: w3.combDen,
    d5: w5.diff,
    ang5: w5.angle,
    ag5: w5.avgGames,
    lr5: w5.lossRate,
    d7: w7.diff,
    g7: w7.games,
    bt7: w7.bt,
    ang7: w7.angle,
    cm7Den: w7.combDen,
    ag7: w7.avgGames,
    lr7: w7.lossRate,
    d14: w14.diff,
    ang14: w14.angle,
  };
}

export function scoreAparkYakatabaruDMetrics(m, baseline = null) {
  if (!m) return 0;

  let sc = 0;

  if (m.mode === "juggler") {
    const lc =
      m.loseStreak >= 6
        ? 1.0
        : m.loseStreak === 5
          ? 0.93
          : m.loseStreak === 4
            ? 0.79
            : m.loseStreak === 3
              ? 0.62
              : m.loseStreak === 2
                ? 0.4
                : m.loseStreak === 1
                  ? 0.14
                  : 0.0;
    sc += lc * 44;
    sc += clamp((-m.streakDiff - 800) / 3500, 0, 1) * 12;
    sc += clamp((-m.ang2 - 45) / 200, 0, 1) * 14;
    sc += clamp((-m.ang3 - 45) / 180, 0, 1) * 10;
    sc += clamp((clamp(m.cm3Den, 100, 300) - 145) / 45, 0, 1) * 6;
    sc += clamp((5500 - m.ag5) / 2700, 0, 1) * 4;
    sc += clamp((5500 - m.ag7) / 2500, 0, 1) * 2;
    sc += clamp((m.lr7 - 0.5) / 0.4, 0, 1) * 6;

    if (m.winStreak >= 2) sc -= 10;
    if (m.d1 >= 1000) sc -= 6;
    if (m.g1 >= 3000 && m.rb1Den <= 290 && m.cm1Den <= 145 && m.d1 >= 0) sc -= 6;
    if (m.loseStreak >= 3 && m.streakDiff > -1200) sc -= 6;
    if (m.blockPosition === "corner") sc -= 4;
  } else if (m.mode === "at") {
    const b = baseline ?? { baseG: 3500, baseCombDen: 150 };
    const lc =
      m.loseStreak >= 4
        ? 1.0
        : m.loseStreak === 3
          ? 0.86
          : m.loseStreak === 2
            ? 0.48
            : m.loseStreak === 1
              ? 0.16
              : 0.0;
    sc += lc * 32;
    sc += clamp((-m.streakDiff - 800) / 5500, 0, 1) * 22;
    sc += clamp((-m.ang2 - 40) / 340, 0, 1) * 14;
    sc += clamp((-m.ang3 - 40) / 290, 0, 1) * 14;
    sc += clamp((-m.d3 - 1000) / 5000, 0, 1) * 8;
    sc += clamp((-m.d5 - 1500) / 6500, 0, 1) * 6;

    const combRatio = b.baseCombDen > 0 ? m.cm3Den / b.baseCombDen : 1.0;
    const pCm3 =
      m.bt3 > 0
        ? clamp((clamp(combRatio, 0.5, 2.5) - 1.0) / 0.35, 0, 1)
        : m.g3 >= b.baseG * 0.5
          ? 1.0
          : 0.0;
    sc += pCm3 * 6;
    sc += clamp((m.lr5 - 0.5) / 0.45, 0, 1) * 6;

    if (m.winStreak >= 2) sc -= 10;
    else if (m.winStreak === 1) sc -= 5;
    if (m.d1 >= 2500) sc -= 8;
    else if (m.d1 >= 1000) sc -= 5;
    if (m.loseStreak >= 3 && m.streakDiff > -1200) sc -= 5;
    if (m.blockPosition === "corner") sc -= 4;
  } else {
    const b = baseline ?? { baseG: 2500, baseCombDen: 150 };
    const lc =
      m.loseStreak >= 5
        ? 1.0
        : m.loseStreak === 4
          ? 0.92
          : m.loseStreak === 3
            ? 0.8
            : m.loseStreak === 2
              ? 0.55
              : m.loseStreak === 1
                ? 0.25
                : 0.0;
    sc += lc * 10;
    sc += clamp((-m.d2 - 300) / 2500, 0, 1) * 8;
    sc += clamp((-m.ang5 - 20) / 220, 0, 1) * 8;
    sc += clamp((-m.ang7 - 20) / 210, 0, 1) * 24;
    sc += clamp((-m.d7 - 600) / 4200, 0, 1) * 18;
    sc += clamp((-m.ang14 - 15) / 170, 0, 1) * 16;
    sc += clamp((-m.d14 - 1000) / 6000, 0, 1) * 12;

    const combRatio7 = b.baseCombDen > 0 ? m.cm7Den / b.baseCombDen : 1.0;
    const pCm7 =
      m.bt7 > 0
        ? clamp((clamp(combRatio7, 0.5, 2.5) - 1.0) / 0.35, 0, 1)
        : m.g7 >= b.baseG
          ? 1.0
          : 0.0;
    sc += pCm7 * 8;

    if (m.winStreak >= 2) sc -= 8;
    else if (m.winStreak === 1) sc -= 3.2;
    if (m.blockPosition === "corner") sc -= 4;
  }

  return Math.round(clamp(sc, 0, 100));
}

export function buildAparkYakatabaruDScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowCalendarDays = APARK_YAKATABARU_D_HISTORY_WINDOW_DAYS,
) {
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[dateIndex];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const normalizeName =
    typeof helpers.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => readNum(row?.difference_value);
  const readBb =
    typeof helpers.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (row) => readNum(row?.bb_count) ?? 0;
  const readRb =
    typeof helpers.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => readNum(row?.rb_count) ?? 0;

  const spanMs = (Math.max(1, Math.trunc(windowCalendarDays)) - 1) * DAY_MS;
  const maxGapMs = APARK_YAKATABARU_D_SLOT_GAP_RESET_CALENDAR_DAYS * DAY_MS;

  const machineQueues = new Map();
  const slotHistories = new Map();
  const scoreByDate = new Map();

  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) {
      break;
    }
    const curMs = parseUtcMs(dt);
    if (!Number.isFinite(curMs)) continue;

    const todayRows = rowsByDate.get(dt) ?? [];
    const activeByMachine = new Map();
    const dailyBuckets = new Map();

    for (const r of todayRows) {
      const games = readNum(r?.games_count) ?? 0;
      const mn = normalizeName(r?.machine_name);
      const slot = String(r?.slot_number ?? "").trim();
      if (!mn || !slot || games <= 0) continue;
      const diff = readDiff(r, mn);
      if (!Number.isFinite(diff)) continue;
      const bbCount = readBb(r) ?? 0;
      const rbCount = readRb(r) ?? 0;

      const candKey = buildCandidateKey(mn, slot);
      let h = slotHistories.get(candKey) ?? [];
      if (h.length > 0 && curMs - h[h.length - 1].dateMs > maxGapMs) {
        h = [];
      }
      h.push({
        date: dt,
        dateMs: curMs,
        games,
        bbCount,
        rbCount,
        differenceValue: diff,
      });
      while (h.length > 0 && curMs - h[0].dateMs > spanMs) {
        h.shift();
      }
      slotHistories.set(candKey, h);

      let list = activeByMachine.get(mn);
      if (!list) {
        list = [];
        activeByMachine.set(mn, list);
      }
      list.push(slot);

      if (classifyAparkYakatabaruDMode(mn) !== "juggler") {
        let b = dailyBuckets.get(mn);
        if (!b) {
          b = { ms: curMs, g: 0, bb: 0, rb: 0, n: 0 };
          dailyBuckets.set(mn, b);
        }
        b.g += games;
        b.bb += bbCount;
        b.rb += rbCount;
        b.n += 1;
      }
    }

    for (const [mn, bucket] of dailyBuckets.entries()) {
      let q = machineQueues.get(mn) ?? [];
      if (q.length > 0 && curMs - q[q.length - 1].ms > maxGapMs) {
        q = [];
      }
      q.push(bucket);
      while (q.length > 0 && curMs - q[0].ms > spanMs) {
        q.shift();
      }
      machineQueues.set(mn, q);
    }

    if (!targetDates.has(dt)) continue;

    const baselineSnap = new Map();
    for (const [mn, q] of machineQueues.entries()) {
      if (q.length === 0 || curMs - q[q.length - 1].ms > maxGapMs) continue;
      let tg = 0;
      let tbb = 0;
      let trb = 0;
      let tn = 0;
      for (const item of q) {
        if (curMs - item.ms <= spanMs) {
          tg += item.g;
          tbb += item.bb;
          trb += item.rb;
          tn += item.n;
        }
      }
      if (tn > 0) {
        const bt = tbb + trb;
        baselineSnap.set(mn, {
          baseG: Math.max(800, tg / tn),
          baseCombDen: bt > 0 ? tg / bt : 150,
        });
      }
    }

    const dayScores = new Map();
    for (const [mn, slots] of activeByMachine.entries()) {
      const posMap = buildAparkYakatabaruDBlockPositionMap(slots);
      const baseline = baselineSnap.get(mn) ?? null;
      for (const slot of slots) {
        const candKey = buildCandidateKey(mn, slot);
        const h = slotHistories.get(candKey) ?? [];
        if (h.length === 0) continue;
        const pos = posMap.get(slot) ?? "inner";
        const m = buildAparkYakatabaruDMetrics(h, mn, pos);
        dayScores.set(candKey, scoreAparkYakatabaruDMetrics(m, baseline));
      }
    }
    scoreByDate.set(dt, dayScores);
  }

  return scoreByDate;
}

export function calculateAparkYakatabaruDHuntScore(metrics, context = {}) {
  if (metrics?.aparkYakatabaruD) {
    const m = metrics.aparkYakatabaruD;
    const baseline = context?.aparkYakatabaruDMachineBaselines?.get(m.machineName) ?? null;
    return scoreAparkYakatabaruDMetrics(m, baseline);
  }
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const precomputed = context?.aparkYakatabaruDScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(precomputed) ? precomputed : null;
}
