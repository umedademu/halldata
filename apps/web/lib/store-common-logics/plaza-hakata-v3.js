export const PLAZA_HAKATA_V3_LOGIC_KEY = "plaza-hakata-v3";
export const PLAZA_HAKATA_V3_LOGIC_NAME = "プラザ博多式v3";
export const PLAZA_HAKATA_V3_WINDOW_DAYS = 7;
export const PLAZA_HAKATA_V3_HISTORY_WINDOW_DAYS = 7;

const PLAZA_HAKATA_V3_JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラミラクル|ミスタージャグラー/u;
const PLAZA_HAKATA_V3_REAL_RB_PATTERN =
  /ハナハナ|マタドール|ハナビ|サンダーv|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|shakebonustrigger|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|タコスロ/iu;

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function normalizeMachineNameText(value) {
  if (value === null || value === undefined || value === "") {
    return "";
  }
  return String(value).normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isPlazaHakataV3RbMachine(machineName) {
  const normalizedName = normalizeMachineNameText(machineName);
  return (
    Boolean(normalizedName) &&
    (PLAZA_HAKATA_V3_JUGGLER_PATTERN.test(normalizedName) ||
      PLAZA_HAKATA_V3_REAL_RB_PATTERN.test(normalizedName))
  );
}

export function calculatePlazaHakataV3HuntScore(metrics) {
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

  let rawScore = 20;

  if (isPlazaHakataV3RbMachine(metrics.machineName)) {
    // RB系（ジャグラー・Aタイプ・ノーマル・BT・タコスロ）：実績ある精密スケールを完全継承
    const prevAngle = prevGames > 0 ? (prevDiff / prevGames) * 1000 : 0;
    rawScore += prevDiff < 0 ? Math.min(58, -prevDiff / 60) : -Math.min(18, prevDiff / 100);
    rawScore += prevAngle < 0 ? Math.min(22, -prevAngle / 30) : -Math.min(8, prevAngle / 40);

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
  } else {
    // 非RB系（スマスロ・AT・沖スロ統一）：100点カンスト解消スケール + シュリンク角度（g0=2000）
    const prevShrinkAngle = (prevDiff / (prevGames + 2000)) * 1000;
    rawScore += prevDiff < 0 ? Math.min(58, -prevDiff / 140) : -Math.min(18, prevDiff / 220);
    rawScore +=
      prevShrinkAngle < 0
        ? Math.min(22, -prevShrinkAngle / 55)
        : -Math.min(8, prevShrinkAngle / 70);
  }

  // 前日0G放置台ガード
  if (prevGames === 0) {
    rawScore -= 8;
  }

  return Math.round(clamp(rawScore, 0, 100));
}
