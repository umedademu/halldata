export const PLAZA_HAKATA_V2_LOGIC_KEY = "plaza-hakata-v2";
export const PLAZA_HAKATA_V2_LOGIC_NAME = "プラザ博多式";
export const PLAZA_HAKATA_V2_WINDOW_DAYS = 7;
export const PLAZA_HAKATA_V2_HISTORY_WINDOW_DAYS = 7;

const PLAZA_HAKATA_V2_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグラー/u;
const PLAZA_HAKATA_V2_REAL_RB_PATTERN =
  /ハナハナ|マタドール|ハナビ|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|shakebonustrigger|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function normalizeMachineNameText(value) {
  if (value === null || value === undefined || value === "") {
    return "";
  }
  return String(value).normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isPlazaHakataV2RbMachine(machineName) {
  const normalizedName = normalizeMachineNameText(machineName);
  return (
    Boolean(normalizedName) &&
    (PLAZA_HAKATA_V2_JUGGLER_PATTERN.test(normalizedName) ||
      PLAZA_HAKATA_V2_REAL_RB_PATTERN.test(normalizedName))
  );
}

export function calculatePlazaHakataV2HuntScore(metrics) {
  if (!metrics || typeof metrics !== "object") {
    return 0;
  }

  const prevDiff = Number.isFinite(Number(metrics.todayDifference))
    ? Number(metrics.todayDifference)
    : 0;
  const prevGames = Number.isFinite(Number(metrics.previousGames))
    ? Math.max(0, Number(metrics.previousGames))
    : 0;
  const prevRbCount = Number.isFinite(Number(metrics.previousRbCount))
    ? Math.max(0, Number(metrics.previousRbCount))
    : 0;
  const prevAngle = prevGames > 0 ? (prevDiff / prevGames) * 1000 : 0;

  let rawScore = 20;
  // 1. 前日差枚の凹み加点・プラス減点
  rawScore += prevDiff < 0 ? Math.min(58, -prevDiff / 60) : -Math.min(18, prevDiff / 100);
  // 2. 前日1,000Gあたり差枚角度の加点・減点
  rawScore += prevAngle < 0 ? Math.min(22, -prevAngle / 30) : -Math.min(8, prevAngle / 40);

  // 3. ジャグラー系およびAタイプ・ノーマル・BT機のみ、前日RBの不発据え置き加点とBB偏り勝ち減点を適用
  if (isPlazaHakataV2RbMachine(metrics.machineName)) {
    const prevRbRate = prevGames > 0 && prevRbCount > 0 ? prevGames / prevRbCount : 9999;

    let unfiredWeight = 0;
    if (prevDiff > -2000 && prevDiff < -1000) {
      unfiredWeight = (prevDiff + 2000) / 1000;
    } else if (prevDiff >= -1000 && prevDiff <= 300) {
      unfiredWeight = 1;
    } else if (prevDiff > 300 && prevDiff < 1000) {
      unfiredWeight = (1000 - prevDiff) / 700;
    }

    const rbStrength =
      prevGames >= 3000 && prevRbRate < 310 ? Math.min(10, (310 - prevRbRate) / 8) : 0;
    rawScore += unfiredWeight * rbStrength;

    if (prevDiff >= 0 && prevRbRate >= 360) {
      rawScore -= 8;
    }
  }

  return Math.round(clamp(rawScore, 0, 100));
}
