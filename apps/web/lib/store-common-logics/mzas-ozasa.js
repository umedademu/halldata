export const MZAS_OZASA_LOGIC_KEY = "mzas-ozasa";
export const MZAS_OZASA_LOGIC_NAME = "エムザス小笹式";
export const MZAS_OZASA_WINDOW_DAYS = 7;
export const MZAS_OZASA_HISTORY_WINDOW_DAYS = 7;

const MZAS_OZASA_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグラー/u;
const MZAS_OZASA_REAL_RB_ATYPE_PATTERN =
  /ハナハナ|マタドール|ハナビ|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|ファミスタ|ケロット|ハイパーラッシュ|shakebonustrigger|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function readFiniteNumber(value, fallback = 0) {
  if (value === null || value === undefined || value === "") {
    return fallback;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : fallback;
}

function normalizeMachineNameText(value) {
  if (value === null || value === undefined || value === "") {
    return "";
  }
  return String(value).normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isMzasOzasaBonusHighContentMachine(machineName) {
  const normalizedName = normalizeMachineNameText(machineName);
  return (
    Boolean(normalizedName) &&
    (MZAS_OZASA_JUGGLER_PATTERN.test(normalizedName) ||
      MZAS_OZASA_REAL_RB_ATYPE_PATTERN.test(normalizedName))
  );
}

export function isMzasOzasaPreviousHighContent(metrics) {
  if (!metrics || typeof metrics !== "object") {
    return false;
  }
  if (!isMzasOzasaBonusHighContentMachine(metrics.machineName)) {
    return false;
  }
  const previousGames = Math.max(0, readFiniteNumber(metrics.previousGames, 0));
  const previousBbCount = Math.max(0, readFiniteNumber(metrics.previousBbCount, 0));
  const previousRbCount = Math.max(0, readFiniteNumber(metrics.previousRbCount, 0));
  const previousBonusTotal = previousBbCount + previousRbCount;
  if (previousGames < 2000 || previousRbCount <= 0 || previousBonusTotal <= 0) {
    return false;
  }
  return previousGames / previousRbCount <= 300 && previousGames / previousBonusTotal <= 150;
}

export function calculateMzasOzasaHuntScore(metrics) {
  if (!metrics || typeof metrics !== "object") {
    return 0;
  }

  const netTotal = readFiniteNumber(metrics.netTotal, 0);
  const lossDays = readFiniteNumber(metrics.lossDays, 0);
  const streak = readFiniteNumber(metrics.streak, 0);
  const compensationRate = readFiniteNumber(metrics.compensationRate, 999);
  const todayDifference = readFiniteNumber(metrics.todayDifference, 0);
  const previousGames = Math.max(0, readFiniteNumber(metrics.previousGames, 0));

  const prevHighContent = isMzasOzasaPreviousHighContent(metrics);

  // 加点①: 直近7営業日の差枚凹み（0〜+55点、-2,500枚以下で満点）
  const diff7Score = clamp(-netTotal / 2500, 0, 1) * 55;

  // 加点②: 直近7営業日の負け日数（6敗+25 / 5敗+20 / 7敗+14 / 4敗+9 / 3敗+4）
  const lossDaysScore =
    lossDays === 6
      ? 25
      : lossDays === 5
        ? 20
        : lossDays >= 7
          ? 14
          : lossDays === 4
            ? 9
            : lossDays === 3
              ? 4
              : 0;

  // 加点③: 7営業日窓内の現在連敗数（2〜4連敗+10 / 1連敗+5 / 5連敗以上+3）
  const streakScore =
    streak >= 2 && streak <= 4 ? 10 : streak === 1 ? 5 : streak >= 5 ? 3 : 0;

  // 加点④: 直近7営業日の返済未完度（0〜+10点）
  const compensationScore = clamp(1 - Math.min(compensationRate, 1), 0, 1) * 10;

  // 減点①: 前日処遇完了・プラス（高内容または+500枚以上で-20点、それ以外の0枚以上で-6点）
  const prevDeduction =
    prevHighContent || todayDifference >= 500 ? 20 : todayDifference >= 0 ? 6 : 0;

  // 減点②: 直近7営業日の大幅プラス（+1,000枚以上で-15点）
  const net7Deduction = netTotal >= 1000 ? 15 : 0;

  // 減点③: 前日極低稼働（500G未満で-4点）
  const lowGamesDeduction = previousGames < 500 ? 4 : 0;

  const rawScore =
    diff7Score +
    lossDaysScore +
    streakScore +
    compensationScore -
    prevDeduction -
    net7Deduction -
    lowGamesDeduction;

  return Math.round(clamp(rawScore, 0, 100));
}
