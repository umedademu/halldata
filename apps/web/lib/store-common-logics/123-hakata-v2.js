export const HAKATA_123_V2_LOGIC_KEY = "123-hakata-v2";
export const HAKATA_123_V2_LOGIC_NAME = "123博多式v2";
export const HAKATA_123_V2_WINDOW_DAYS = 7;
export const HAKATA_123_V2_HISTORY_WINDOW_DAYS = 14;

const GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグ/u;
const OKISLO_PATTERN =
  /沖ドキ|チバリヨ|ハナハナ|南国育ち|ヤバチバ|ハイハイシオサイ|琉球/u;
const OTHER_A_PATTERN =
  /ハナビ|花火|ディスクアップ|サンダーv|バーサス|クランキー|ニューパルサー|クレア|約束の扉|アレックス|タコスロ|ケロット|ファミスタ|ハイパーラッシュ|マッピー|shake|ボーナストリガー|lbパチスロ/iu;

const TAIL_BONUS_BY_CATEGORY = Object.freeze({
  juggler: 40.0,
  at: 28.0,
  other_a: 24.0,
  okislo: 0.0,
});

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function sat(value, scale) {
  return value / (Math.abs(value) + scale);
}

function normalizeMachineText(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function classifyHakata123V2Category(machineName) {
  const normalized = normalizeMachineText(machineName);
  if (!normalized) {
    return "at";
  }
  if (JUGGLER_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (OKISLO_PATTERN.test(normalized)) {
    return "okislo";
  }
  if (OTHER_A_PATTERN.test(normalized)) {
    return "other_a";
  }
  return "at";
}

function parseDateUtcMs(dateText) {
  const text = String(dateText ?? "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(text)) {
    return null;
  }
  const ms = Date.parse(`${text}T00:00:00.000Z`);
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseDateUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function readDateDay(dateText) {
  const text = String(dateText ?? "").trim();
  const match = text.match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const day = Number.parseInt(match[3], 10);
  return Number.isInteger(day) && day >= 1 && day <= 31 ? day : null;
}

function readSlotLastDigit(slotNumber) {
  const text = String(slotNumber ?? "").trim();
  const match = text.match(/(\d)\D*$/u);
  if (!match) {
    return null;
  }
  const digit = Number.parseInt(match[1], 10);
  return Number.isInteger(digit) && digit >= 0 && digit <= 9 ? digit : null;
}

export function sliceContinuousSlotSegment(historyWindowRows) {
  if (!Array.isArray(historyWindowRows) || historyWindowRows.length === 0) {
    return [];
  }
  const bounded = historyWindowRows.slice(-HAKATA_123_V2_HISTORY_WINDOW_DAYS);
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

export function buildHakata123V2Metrics(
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

  const readDiff = (entry) =>
    Number(entry?.differenceValue ?? entry?.row?.difference_value ?? 0) || 0;

  const category = classifyHakata123V2Category(currentMachineName);
  const isRb = category === "juggler" || category === "other_a";
  const segLen = seg.length;
  const cur = seg[segLen - 1];
  const curDiff = readDiff(cur);
  const curGames = readGames(cur);

  let streak = 0;
  let streakDiff = 0;
  for (let i = segLen - 1; i >= 0; i -= 1) {
    const d = readDiff(seg[i]);
    if (d < 0) {
      streak += 1;
      streakDiff += d;
    } else {
      break;
    }
  }

  const w3 = seg.slice(-3);
  let diff3 = 0;
  let games3 = 0;
  for (const r of w3) {
    diff3 += readDiff(r);
    games3 += readGames(r);
  }
  const avgGames3 = w3.length > 0 ? games3 / w3.length : 0;

  const w7 = seg.slice(-7);
  let games7 = 0;
  for (const r of w7) {
    games7 += readGames(r);
  }
  const avgGames7 = w7.length > 0 ? games7 / w7.length : 0;

  const ang3 = (diff3 / (games3 + 2500)) * 1000;

  const s3 = isRb ? 2500 : 6500;
  const sStreak = isRb ? 3000 : 8000;
  const sAng = isRb ? 220 : 450;
  const winHi = isRb ? 1500 : 3500;
  const winMid = isRb ? 500 : 1200;

  const penWin1 = curDiff >= winHi ? 6 : curDiff >= winMid ? 3 : curDiff >= 0 ? 1 : 0;
  const penZeroG = curGames === 0 ? 6 : 0;
  const lowGames3 = curGames > 0 ? 4 * clamp((4500 - avgGames3) / 3000, -0.5, 1.0) : 0;
  const lowGames7 = curGames > 0 ? 4 * clamp((4500 - avgGames7) / 3000, -0.5, 1.0) : 0;

  const rawHist =
    28 +
    10 * sat(-diff3, s3) +
    10 * sat(-streakDiff, sStreak) +
    8 * sat(-ang3, sAng) +
    8 * (Math.min(streak, 6) / 6) +
    lowGames3 +
    lowGames7 -
    penWin1 -
    penZeroG;

  return {
    category,
    isRb,
    segLen,
    streak,
    streakDiff,
    diff3,
    avgGames3,
    avgGames7,
    ang3,
    curDiff,
    curGames,
    histScore: clamp(rawHist, 0, 58),
  };
}

export function resolveHakata123V2TargetDate(context = {}) {
  const nextBusinessDate = String(context?.nextBusinessDate ?? "").trim();
  if (/^\d{4}-\d{2}-\d{2}$/u.test(nextBusinessDate)) {
    return nextBusinessDate;
  }
  const baseDate = String(context?.baseDate ?? "").trim();
  return shiftIsoDate(baseDate, 1);
}

export function calculateHakata123V2RawScore(metrics, context = {}) {
  const m = metrics?.hakata123V2 ?? metrics;
  if (!m || !Number.isFinite(m.histScore)) {
    return null;
  }
  const targetDate = resolveHakata123V2TargetDate(context);
  const targetDay = readDateDay(targetDate);
  const slotTail = readSlotLastDigit(metrics?.slotNumber ?? m?.slotNumber);
  const tailMatched =
    Number.isInteger(targetDay) &&
    Number.isInteger(slotTail) &&
    slotTail === targetDay % 10;

  const tailBonus = tailMatched ? (TAIL_BONUS_BY_CATEGORY[m.category] ?? 0) : 0;
  return clamp(m.histScore + tailBonus, 0, 99);
}

export function calculateHakata123V2HuntScore(metrics, context = {}) {
  const rawScore = calculateHakata123V2RawScore(metrics, context);
  if (!Number.isFinite(rawScore)) {
    return null;
  }
  return Math.round(rawScore);
}
