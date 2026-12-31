export const MJ_ARENA_SHIME_LOGIC_KEY = "mj-arena-shime";
export const MJ_ARENA_SHIME_LOGIC_NAME = "MJアリーナ志免式";
export const MJ_ARENA_SHIME_WINDOW_DAYS = 7;
export const MJ_ARENA_SHIME_HISTORY_WINDOW_DAYS = 90;
export const MJ_ARENA_SHIME_SLOT_GAP_RESET_CALENDAR_DAYS = 10;

const MS_PER_DAY = 86400000;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const STANDARD_ATYPE_PATTERN =
  /ハナビ|ニューパルサー|ディスクアップ|クレアの秘宝伝|サンダーv|バーサスリヴァイズ|クランキークレスト|shake\s*bonus\s*trigger|異世界かるてっとbt|約束の扉|マタドール|ボーナストリガー|^lbパチスロ/iu;
const OKISLO_PATTERN = /沖ドキ|チバリヨ|ハナハナ|南国育ち|キンハナ|ニューキング/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function rampUp(x, lo, hi, pts) {
  return clamp((x - lo) / (hi - lo), 0, 1) * pts;
}

function rampDown(x, hiZero, loFull, pts) {
  return clamp((hiZero - x) / (hiZero - loFull), 0, 1) * pts;
}

function round1(value) {
  return Math.floor(value * 10 + 0.5) / 10;
}

function normalizeMachineLabel(machineName) {
  return String(machineName ?? "")
    .normalize("NFKC")
    .replace(/\s+/gu, " ")
    .trim();
}

function parseDateMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!text) return NaN;
  return Date.parse(`${text}T00:00:00.000Z`);
}

export function resolveMjArenaShimeMode(machineName) {
  const normalized = normalizeMachineLabel(machineName);
  if (!normalized) return "at";
  if (JUGGLER_PATTERN.test(normalized) || STANDARD_ATYPE_PATTERN.test(normalized)) {
    return "standard_a";
  }
  if (OKISLO_PATTERN.test(normalized)) {
    return "oki";
  }
  return "at";
}

export function buildMjArenaShimeBlockPositionMap(slotNumbers) {
  const sorted = [...new Set(slotNumbers.map((s) => Number(s)).filter(Number.isFinite))].sort(
    (a, b) => a - b,
  );
  const blocks = [];
  for (const sl of sorted) {
    if (!blocks.length || sl - blocks[blocks.length - 1][blocks[blocks.length - 1].length - 1] > 2) {
      blocks.push([sl]);
    } else {
      blocks[blocks.length - 1].push(sl);
    }
  }
  const posMap = new Map();
  for (const blk of blocks) {
    const L = blk.length;
    for (let idx = 0; idx < L; idx += 1) {
      let pos = "inner";
      if (L <= 2) pos = "small_2";
      else if (idx === 0 || idx === L - 1) pos = "corner";
      else if (idx === 1 || idx === L - 2) pos = "corner2";
      posMap.set(String(blk[idx]), pos);
    }
  }
  return posMap;
}

function trimHistoryAfterGap(historyWindowRows, referenceDateMs = NaN) {
  const len = historyWindowRows.length;
  if (len === 0) return [];
  if (Number.isFinite(referenceDateMs)) {
    const lastMs = parseDateMs(
      historyWindowRows[len - 1]?.row?.target_date ?? historyWindowRows[len - 1]?.date,
    );
    if (
      Number.isFinite(lastMs) &&
      (referenceDateMs - lastMs) / MS_PER_DAY > MJ_ARENA_SHIME_SLOT_GAP_RESET_CALENDAR_DAYS
    ) {
      return [];
    }
  }
  let start = 0;
  for (let i = len - 1; i >= 1; i -= 1) {
    const curMs = parseDateMs(historyWindowRows[i]?.row?.target_date ?? historyWindowRows[i]?.date);
    const prevMs = parseDateMs(
      historyWindowRows[i - 1]?.row?.target_date ?? historyWindowRows[i - 1]?.date,
    );
    if (
      Number.isFinite(curMs) &&
      Number.isFinite(prevMs) &&
      (curMs - prevMs) / MS_PER_DAY > MJ_ARENA_SHIME_SLOT_GAP_RESET_CALENDAR_DAYS
    ) {
      start = i;
      break;
    }
  }
  return start > 0 ? historyWindowRows.slice(start) : historyWindowRows;
}

export function buildMjArenaShimeMachineBaselinesByDate(
  businessDates,
  rowsByDate,
  config,
  helpers,
  windowCalendarDays = MJ_ARENA_SHIME_HISTORY_WINDOW_DAYS,
) {
  const { hasMeaningfulResult, normalizeHuntScoreMachineName, readNumber } = helpers;
  const spanMs = (Math.max(1, Number(windowCalendarDays) || 90) - 1) * MS_PER_DAY;
  const queues = new Map();
  const baselinesByDate = new Map();

  for (const dt of businessDates) {
    const dtMs = parseDateMs(dt);
    const cutoffMs = Number.isFinite(dtMs) ? dtMs - spanMs : -Infinity;
    const dailyTotals = new Map();

    for (const row of rowsByDate.get(dt) ?? []) {
      if (!hasMeaningfulResult(row)) continue;
      const g = readNumber(row?.games_count) ?? 0;
      if (g <= 0) continue;
      const mn = normalizeHuntScoreMachineName(row?.machine_name, config);
      if (!mn || resolveMjArenaShimeMode(mn) !== "at") continue;
      let b = dailyTotals.get(mn);
      if (!b) {
        b = { g: 0, rb: 0 };
        dailyTotals.set(mn, b);
      }
      b.g += g;
      b.rb += readNumber(row?.rb_count) ?? 0;
    }

    const snap = new Map();
    for (const [mn, daily] of dailyTotals.entries()) {
      let q = queues.get(mn);
      if (!q) {
        q = { entries: [], head: 0, sumG: 0, sumRb: 0, lastMs: NaN };
        queues.set(mn, q);
      }
      if (
        Number.isFinite(q.lastMs) &&
        Number.isFinite(dtMs) &&
        (dtMs - q.lastMs) / MS_PER_DAY > MJ_ARENA_SHIME_SLOT_GAP_RESET_CALENDAR_DAYS
      ) {
        q.entries = [];
        q.head = 0;
        q.sumG = 0;
        q.sumRb = 0;
      }
      q.entries.push({ dateMs: dtMs, g: daily.g, rb: daily.rb });
      q.sumG += daily.g;
      q.sumRb += daily.rb;
      q.lastMs = dtMs;

      while (q.head < q.entries.length && q.entries[q.head].dateMs < cutoffMs) {
        const exp = q.entries[q.head];
        q.sumG -= exp.g;
        q.sumRb -= exp.rb;
        q.head += 1;
      }
      snap.set(mn, {
        baseRbPer1kG: q.sumG > 0 ? (q.sumRb / q.sumG) * 1000 : 0,
      });
    }
    baselinesByDate.set(dt, snap);
  }
  return baselinesByDate;
}

export function buildMjArenaShimeMetrics(
  historyWindowRows,
  currentMachineName,
  slotPosition = "inner",
  referenceDateText = "",
  readWindowField = (wr, f) => Number(wr?.[f]) || 0,
) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return null;
  }
  const refMs = referenceDateText ? parseDateMs(referenceDateText) : NaN;
  const activeRows = historyWindowRows.filter((wr) => readWindowField(wr, "games") > 0);
  const rows = trimHistoryAfterGap(activeRows, refMs);
  const len = rows.length;
  if (len === 0) return null;

  const mode = resolveMjArenaShimeMode(currentMachineName);
  const diffArr = new Array(len);
  const gamesArr = new Array(len);
  const rbArr = new Array(len);
  for (let i = 0; i < len; i += 1) {
    const wr = rows[i];
    diffArr[i] = Number(wr?.differenceValue) || 0;
    gamesArr[i] = readWindowField(wr, "games");
    rbArr[i] = readWindowField(wr, "rbCount");
  }

  const wsum = (k) => {
    const start = Math.max(0, len - k);
    let cnt = 0;
    let diff = 0;
    let games = 0;
    let rb = 0;
    for (let i = start; i < len; i += 1) {
      cnt += 1;
      diff += diffArr[i];
      games += gamesArr[i];
      rb += rbArr[i];
    }
    return { cnt, diff, games, rb };
  };

  const w3 = wsum(3);
  const w7 = wsum(7);
  const w14 = wsum(14);
  const w28 = wsum(28);
  const d1 = diffArr[len - 1];

  let ls = 0;
  for (let i = len - 1; i >= 0; i -= 1) {
    if (diffArr[i] < 0) ls += 1;
    else break;
  }
  let lossDays7 = 0;
  for (let i = Math.max(0, len - 7); i < len; i += 1) {
    if (diffArr[i] < 0) lossDays7 += 1;
  }
  const lr7 = w7.cnt > 0 ? lossDays7 / w7.cnt : 0;

  return {
    mode,
    machineName: currentMachineName,
    slotPosition,
    historyDays: len,
    d1,
    d3: w3.diff,
    d14: w14.diff,
    g7: w7.games,
    g14: w14.games,
    g28: w28.games,
    rb7: w7.rb,
    rb14: w14.rb,
    rb28: w28.rb,
    ang7: (w7.diff / (w7.games + 5000)) * 1000,
    ang14: (w14.diff / (w14.games + 10000)) * 1000,
    ang28: (w28.diff / (w28.games + 15000)) * 1000,
    avgg28: w28.cnt > 0 ? w28.games / w28.cnt : 0,
    ls,
    lr7,
  };
}

export function calculateMjArenaShimeRawScore(metrics, context = {}) {
  const m = metrics?.mjArenaShime;
  if (!m) return 0;

  if (m.mode === "standard_a") {
    const lsPts = m.ls >= 5 ? 13 : m.ls === 4 ? 10 : m.ls === 3 ? 7 : m.ls === 2 ? 3.5 : 0;
    const lrPts = m.lr7 >= 0.85 ? 5 : m.lr7 >= 0.7 ? 3 : m.lr7 <= 0.3 ? -3 : 0;
    const lowgPts = rampDown(m.avgg28, 4000, 1200, 5) - 2.5;
    const plus =
      rampDown(m.ang14, 60, -130, 24) +
      rampDown(m.ang7, 70, -160, 20) +
      rampDown(m.ang28, 50, -100, 16) +
      rampDown(m.d3, 400, -2200, 12) +
      rampDown(m.d14, 800, -4000, 10) +
      lsPts +
      lrPts +
      lowgPts;
    const pen = m.d1 >= 1500 ? 9 : m.d1 >= 1000 ? 6 : m.d1 >= 500 ? 3 : m.d1 <= -1000 ? -2 : 0;
    return round1(clamp(plus - pen, 0, 100));
  }

  if (m.mode === "oki") {
    const plus =
      rampDown(m.d1, 1000, -2500, 36) +
      rampDown(m.d3, 1500, -3500, 28) +
      rampDown(m.ang7, 200, -400, 20) +
      clamp(m.ls * 4, 0, 16);
    return round1(clamp(plus, 0, 100));
  }

  const posBonus =
    m.slotPosition === "corner2"
      ? 5
      : m.slotPosition === "inner"
        ? 2
        : m.slotPosition === "corner"
          ? -3
          : 0;
  const baseline = context?.mjArenaShimeMachineBaselines?.get(m.machineName) ?? {
    baseRbPer1kG: 0,
  };
  const baseRb = Number.isFinite(baseline.baseRbPer1kG) ? baseline.baseRbPer1kG : 0;
  const hasRb = baseRb >= 0.3;

  let plus = 0;
  if (hasRb) {
    const denom = Math.max(0.3, baseRb);
    const relRb7 = (m.rb7 + baseRb * 4) / (m.g7 / 1000 + 4) / denom;
    const relRb14 = (m.rb14 + baseRb * 6) / (m.g14 / 1000 + 6) / denom;
    const relRb28 = (m.rb28 + baseRb * 8) / (m.g28 / 1000 + 8) / denom;
    plus =
      rampUp(relRb28, 0.7, 1.35, 40) +
      rampUp(relRb14, 0.7, 1.35, 18) +
      rampUp(relRb7, 0.7, 1.4, 10) +
      rampDown(m.ang28, 150, -300, 16) +
      rampDown(m.ang7, 250, -500, 14) +
      posBonus;
  } else {
    plus =
      rampDown(m.ang28, 150, -300, 40) +
      rampDown(m.ang14, 200, -400, 30) +
      rampDown(m.ang7, 250, -500, 30) +
      posBonus;
  }
  const pen = m.d1 >= 3500 ? 5 : 0;
  return round1(clamp(plus - pen, 0, 100));
}

export function calculateMjArenaShimeHuntScore(metrics, context = {}) {
  return calculateMjArenaShimeRawScore(metrics, context);
}
