export const WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY = "wonderland-1188-fukuokahigashi-v1";
export const WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_NAME = "ワンダーランド1188福岡東式";
export const WONDERLAND_1188_FUKUOKAHIGASHI_WINDOW_DAYS = 7;
export const WONDERLAND_1188_FUKUOKAHIGASHI_HISTORY_WINDOW_DAYS = 14;

const GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター|ハナハナ|マタドール|ハナビ|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shakebonustrigger|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function sat(value, scale) {
  return value / (Math.abs(value) + scale);
}

function normalizeMachineText(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isWonderland1188FukuokahigashiRbMachine(machineName) {
  const normalized = normalizeMachineText(machineName);
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

function parseDateUtcMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return null;
  }
  const ms = Date.parse(`${text}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

export function sliceContinuousSlotSegment(historyWindowRows) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return [];
  }
  const bounded = historyWindowRows.slice(-WONDERLAND_1188_FUKUOKAHIGASHI_HISTORY_WINDOW_DAYS);
  let startIndex = 0;
  for (let i = bounded.length - 1; i >= 1; i -= 1) {
    const curMs = parseDateUtcMs(bounded[i]?.row?.target_date ?? bounded[i]?.target_date);
    const prevMs = parseDateUtcMs(bounded[i - 1]?.row?.target_date ?? bounded[i - 1]?.target_date);
    if (curMs !== null && prevMs !== null && (curMs - prevMs) / MS_PER_DAY > GAP_RESET_DAYS) {
      startIndex = i;
      break;
    }
  }
  return bounded.slice(startIndex);
}

export function buildWonderland1188FukuokahigashiMetrics(
  historyWindowRows,
  currentMachineName,
  readWindowField = null,
) {
  const seg = sliceContinuousSlotSegment(historyWindowRows);
  if (seg.length === 0) {
    return null;
  }

  const readGames = (entry) =>
    typeof readWindowField === "function"
      ? Number(readWindowField(entry, "games")) || 0
      : Number(entry?.games ?? entry?.row?.games_count ?? 0) || 0;

  const isRb = isWonderland1188FukuokahigashiRbMachine(currentMachineName);
  const segLen = seg.length;
  const cur = seg[segLen - 1];
  const curDiff = Number(cur?.differenceValue ?? cur?.row?.difference_value ?? 0) || 0;
  const curGames = readGames(cur);

  let streak = 0;
  let streakDiff = 0;
  for (let i = segLen - 1; i >= 0; i -= 1) {
    const d = Number(seg[i]?.differenceValue ?? seg[i]?.row?.difference_value ?? 0) || 0;
    if (d < 0) {
      streak += 1;
      streakDiff += d;
    } else {
      break;
    }
  }

  const w5 = seg.slice(-5);
  let diff5 = 0;
  for (const r of w5) {
    diff5 += Number(r?.differenceValue ?? r?.row?.difference_value ?? 0) || 0;
  }

  const w7 = seg.slice(-7);
  let diff7 = 0;
  let games7 = 0;
  let lossDays7 = 0;
  let winAbs7 = 0;
  let lossAbs7 = 0;
  let winGames7 = 0;
  for (const r of w7) {
    const d = Number(r?.differenceValue ?? r?.row?.difference_value ?? 0) || 0;
    const g = readGames(r);
    diff7 += d;
    games7 += g;
    if (d < 0) {
      lossDays7 += 1;
      lossAbs7 += -d;
    } else if (d > 0) {
      winAbs7 += d;
      winGames7 += g;
    }
  }

  const ang7 = (diff7 / (games7 + 4000)) * 1000;
  const comp7 = lossAbs7 > 0 ? winAbs7 / lossAbs7 : 1.0;
  const winGamesRatio7 = games7 > 0 ? clamp(winGames7 / games7, 0, 1) : 1.0;
  const histScale = Math.min(segLen, 7) / 7;

  const s5 = isRb ? 3500 : 9000;
  const sStreak = isRb ? 3000 : 8000;
  const sAngle = isRb ? 220 : 450;
  const winHi = isRb ? 1500 : 3500;
  const winMid = isRb ? 500 : 1200;

  const penWin1 = curDiff >= winHi ? 10 : curDiff >= winMid ? 5 : curDiff >= 0 ? 2 : 0;
  const penZeroG = curGames === 0 ? 6 : 0;

  const raw =
    32 +
    20 * sat(-diff5, s5) +
    14 * sat(-streakDiff, sStreak) +
    10 * sat(-ang7, sAngle) +
    16 * (Math.min(streak, 7) / 7) +
    8 * clamp(1 - Math.min(comp7, 1), 0, 1) * histScale +
    6 * clamp(1 - winGamesRatio7, 0, 1) * histScale +
    6 * ((lossDays7 - 3) / 4) -
    penWin1 -
    penZeroG;

  return {
    isRb,
    segLen,
    streak,
    streakDiff,
    diff5,
    diff7,
    games7,
    lossDays7,
    comp7,
    winGamesRatio7,
    rawScore: clamp(raw, 0, 100),
  };
}

export function calculateWonderland1188FukuokahigashiHuntScore(metrics) {
  const m = metrics?.wonderland1188Fukuokahigashi ?? metrics;
  if (!m || !Number.isFinite(m.rawScore)) {
    return null;
  }
  return m.rawScore;
}
