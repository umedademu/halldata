const DAY_MS = 86400000;

export const TAMAYA_222_NAKAO_LOGIC_KEY = "tamaya-222-nakao";
export const TAMAYA_222_NAKAO_LOGIC_NAME = "SLOT玉屋222中尾式";
export const TAMAYA_222_NAKAO_WINDOW_DAYS = 7;
export const TAMAYA_222_NAKAO_HISTORY_WINDOW_DAYS = 90;
export const TAMAYA_222_NAKAO_GAP_RESET_DAYS = 10;

const JUGGLER_AND_REAL_RB_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ|ハナビ|花火|サンダーv|バーサス|クランキー|ニューパルサー|ディスクアップ|クレアの秘宝伝|約束の扉|アレックス|マッピー|ファミスタ|ワードオブライツ|ドンちゃん|ケロット|ハイパーラッシュ|ボーナストリガー|bonus\s*trigger|異世界かるてっとbt/iu;

const DEFAULT_AT_BASELINE = Object.freeze({
  avgG: 2800,
  avgComb: 180,
  hasComb: false,
});

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeMachineLabel(machineName) {
  return String(machineName ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, "")
    .trim();
}

export function classifyTamaya222NakaoMode(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  if (normalized && JUGGLER_AND_REAL_RB_PATTERN.test(normalized)) {
    return "juggler";
  }
  return "at";
}

function parseIsoDateUtcMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return null;
  }
  const ms = Date.parse(`${text}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function readNum(value, fallback = 0) {
  if (value === null || value === undefined || value === "") {
    return fallback;
  }
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function sliceContinuousHistory(rows, maxGapDays = TAMAYA_222_NAKAO_GAP_RESET_DAYS) {
  if (!Array.isArray(rows) || rows.length === 0) {
    return [];
  }
  let startIndex = 0;
  for (let i = 1; i < rows.length; i += 1) {
    const prevMs = parseIsoDateUtcMs(rows[i - 1]?.target_date ?? rows[i - 1]?.row?.target_date);
    const curMs = parseIsoDateUtcMs(rows[i]?.target_date ?? rows[i]?.row?.target_date);
    if (prevMs !== null && curMs !== null && (curMs - prevMs) / DAY_MS > maxGapDays) {
      startIndex = i;
    }
  }
  return startIndex > 0 ? rows.slice(startIndex) : rows;
}

export function calculateTamaya222NakaoSlotScore(
  machineName,
  continuousHistory,
  machineBaseline = null,
) {
  const hist = sliceContinuousHistory(continuousHistory, TAMAYA_222_NAKAO_GAP_RESET_DAYS);
  const histLen = hist.length;
  if (histLen < 1) {
    return 20;
  }

  const mode = classifyTamaya222NakaoMode(machineName);
  const d1 = hist[histLen - 1];
  const d1Diff = readNum(d1?.difference_value, 0);
  const d1G = Math.max(0, readNum(d1?.games_count, 0));
  const d1Bb = Math.max(0, readNum(d1?.bb_count, 0));
  const d1Rb = Math.max(0, readNum(d1?.rb_count, 0));

  const summarize = (w) => {
    const slice = hist.slice(-w);
    let wg = 0;
    let wd = 0;
    let wbon = 0;
    for (const r of slice) {
      wg += Math.max(0, readNum(r?.games_count, 0));
      wd += readNum(r?.difference_value, 0);
      wbon += Math.max(0, readNum(r?.bb_count, 0)) + Math.max(0, readNum(r?.rb_count, 0));
    }
    return {
      len: slice.length,
      wg,
      avgG: slice.length > 0 ? wg / slice.length : 0,
      diff: wd,
      wbon,
      combDen: wbon > 0 ? wg / wbon : 9999,
    };
  };

  if (mode === "juggler") {
    const w3 = summarize(3);
    const w7 = summarize(7);
    const c3 = w3.wg >= 1200 ? w3.combDen : 150;
    const c7 = w7.wg >= 2500 ? w7.combDen : 150;
    const d1Hi =
      d1G >= 3000 &&
      d1Rb > 0 &&
      d1G / d1Rb <= 280 &&
      d1G / Math.max(1, d1Bb + d1Rb) <= 135;

    let score = 14;
    score += clamp((c3 - 135) / 55, 0, 1) * 14;
    score += clamp((c7 - 138) / 45, 0, 1) * 22;
    score += clamp(-w3.diff / 2500, 0, 1) * 22;
    score += clamp(-w7.diff / 4500, 0, 1) * 26;
    score += clamp((3200 - d1G) / 2800, 0, 1) * 12;

    if (d1G >= 5500) {
      score -= 10;
    }
    if (d1Diff >= 1000 || d1Hi) {
      score -= 10;
    } else if (w7.diff >= 1500) {
      score -= 5;
    }

    if (histLen < 3) {
      score = Math.min(score, 50);
    }
    return Math.round(clamp(score, 0, 100));
  }

  const b = machineBaseline ?? DEFAULT_AT_BASELINE;
  const avgG = Math.max(800, readNum(b.avgG, 2800));
  const w3 = summarize(3);
  const w5 = summarize(5);
  const w7 = summarize(7);

  const d1Angle = d1G > 0 ? (d1Diff / d1G) * 1000 : 0;
  let ls = 0;
  for (let i = histLen - 1; i >= 0; i -= 1) {
    if (readNum(hist[i]?.difference_value, 0) < 0) {
      ls += 1;
    } else {
      break;
    }
  }

  let score = 15;
  score += clamp((w7.avgG / avgG - 0.55) / 0.85, 0, 1) * 25;
  score += clamp(-d1Diff / 3000, 0, 1) * 20;
  score += clamp(-d1Angle / 700, 0, 1) * 10;
  score += clamp(-w3.diff / 4500, 0, 1) * 12;

  if (b.hasComb && w5.wg >= avgG * 1.2 && w5.wbon > 0) {
    const ratio = w5.combDen / Math.max(50, readNum(b.avgComb, 180));
    score += clamp((ratio - 0.85) / 0.5, 0, 1) * 15;
  }

  if (ls === 2 || ls === 3) {
    score += 12;
  } else if (ls === 1) {
    score += 12 * 0.45;
  } else if (ls === 4) {
    score += 12 * 0.35;
  } else if (ls >= 5) {
    score -= 12 * 0.35;
  }

  if (d1Diff >= 1500) {
    score -= 14;
  } else if (d1Diff >= 0) {
    score -= 14 * 0.35;
  }

  if (d1G < avgG * 0.35) {
    score -= 8;
  }

  if (histLen < 3) {
    score = Math.min(score, 50);
  }
  return Math.round(clamp(score, 0, 100));
}

export function buildTamaya222NakaoScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = TAMAYA_222_NAKAO_HISTORY_WINDOW_DAYS,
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
      : (row) => readNum(row?.difference_value, 0);
  const readBb =
    typeof helpers.readEffectiveBbCount === "function"
      ? helpers.readEffectiveBbCount
      : (row) => readNum(row?.bb_count, 0);
  const readRb =
    typeof helpers.readEffectiveRbCount === "function"
      ? helpers.readEffectiveRbCount
      : (row) => readNum(row?.rb_count, 0);

  const maxSpanMs = (Math.max(1, Math.trunc(windowDays)) - 1) * DAY_MS;
  const maxGapMs = TAMAYA_222_NAKAO_GAP_RESET_DAYS * DAY_MS;

  const machineQueues = new Map();
  const slotHistories = new Map();
  const scoreByDate = new Map();

  for (const dt of businessDates) {
    if (maxTargetDate && dt > maxTargetDate) {
      break;
    }
    const curMs = parseIsoDateUtcMs(dt);
    if (curMs === null) continue;

    const todayRows = rowsByDate.get(dt) ?? [];
    const dailyByMachine = new Map();
    const activeEntries = [];

    for (const row of todayRows) {
      const m = normalizeName(row?.machine_name);
      const slot = String(row?.slot_number ?? "").trim();
      if (!m || !slot) continue;

      const games = Math.max(0, readNum(row?.games_count, 0));
      const bb = Math.max(0, readNum(readBb(row), 0));
      const rb = Math.max(0, readNum(readRb(row), 0));
      const diff = readNum(readDiff(row, m), 0);

      const candKey = buildCandidateKey(m, slot);
      let hist = slotHistories.get(candKey) ?? [];
      if (hist.length > 0 && curMs - hist[hist.length - 1].ms > maxGapMs) {
        hist = [];
      }
      hist.push({
        target_date: dt,
        ms: curMs,
        games_count: games,
        bb_count: bb,
        rb_count: rb,
        difference_value: diff,
      });
      while (hist.length > 0 && curMs - hist[0].ms > maxSpanMs) {
        hist.shift();
      }
      slotHistories.set(candKey, hist);
      activeEntries.push({ m, slot, candKey });

      if (classifyTamaya222NakaoMode(m) !== "juggler") {
        let b = dailyByMachine.get(m);
        if (!b) {
          b = { ms: curMs, g: 0, bon: 0, n: 0 };
          dailyByMachine.set(m, b);
        }
        b.g += games;
        b.bon += bb + rb;
        b.n += 1;
      }
    }

    for (const [m, daily] of dailyByMachine.entries()) {
      let q = machineQueues.get(m) ?? [];
      if (q.length > 0 && curMs - q[q.length - 1].ms > maxGapMs) {
        q = [];
      }
      q.push(daily);
      while (q.length > 0 && curMs - q[0].ms > maxSpanMs) {
        q.shift();
      }
      machineQueues.set(m, q);
    }

    if (!targetDates.has(dt)) continue;

    const baselineSnap = new Map();
    for (const [m, q] of machineQueues.entries()) {
      if (q.length === 0 || curMs - q[q.length - 1].ms > maxGapMs) continue;
      let g = 0;
      let bon = 0;
      let n = 0;
      for (const item of q) {
        if (curMs - item.ms <= maxSpanMs) {
          g += item.g;
          bon += item.bon;
          n += item.n;
        }
      }
      if (n > 0) {
        baselineSnap.set(m, {
          avgG: g / n,
          avgComb: bon > 0 ? g / bon : 180,
          hasComb: bon >= 10,
        });
      }
    }

    const dayScores = new Map();
    for (const { m, candKey } of activeEntries) {
      const hist = slotHistories.get(candKey) ?? [];
      const mBaseline = baselineSnap.get(m) ?? null;
      dayScores.set(candKey, calculateTamaya222NakaoSlotScore(m, hist, mBaseline));
    }
    scoreByDate.set(dt, dayScores);
  }

  return scoreByDate;
}

export function calculateTamaya222NakaoHuntScore(metrics, context = {}) {
  const candidateKey = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = context?.tamaya222NakaoScoreByCandidateKey?.get(candidateKey);
  return Number.isFinite(score) ? score : null;
}
