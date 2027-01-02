const HUNT_SCORE_LOGIC_COOKIE_PREFIX = "hunt-score-logic-";
const HUNT_SCORE_LOGIC_COOKIE_VERSION_PREFIX = "v2|";

export const FIXED_HUNT_SCORE_LOGIC_STRIP_KEYS = [
  "huntScoreLogicKey",
  "logicConditionMode",
  "logicKey",
];

export const MIGRATED_STORE_DEFAULT_LOGIC_KEYS = new Set([
  "apark-yakatabaru-d",
  "plaza-hakata-v3",
  "gogo-v3",
  "mj-arena-hoshiguma",
  "mj-arena-ijiri-d",
  "mj-arena-itazuke",
  "mj-arena-airport-c",
  "mj-arena-kurume",
  "carol96-tsubuku",
  "belair-max-honjo",
  "plaza3-v2",
  "apark-v31",
  "slot-marumitsu-ohashi-c",
  "plaza-tenjin-v2",
  "plaza-honten",
  "plaza-honten-ii",
  "hinode-onojo-f",
  "hinode-shime",
  "tamaya-zasshonokuma-v3",
  "tamaya-ohashi-v2",
  "tamaya-222-nakao",
  "wonderland-minamigaoka-d",
  "wonderland-hyakunebashi",
  "wonderland-sue-c",
  "wonderland-ogori-misawa",
  "wonderland-1188-fukuokahigashi-v1",
  "wonderland-1188-tachiarai",
  "123-hakata-v2",
  "mj-arena-shime",
  "beam-hikari-store-common-v2",
  "mega-beam-asakura-a",
  "arae-plaza",
  "nakagawa-golden-lucky",
  "super-hollywood-1120",
  "mzas-ozasa",
  "espace-600-kuko",
  "espace-sasaguri",
  "gion-1-1-v1",
  "boom-tenjin-v2",
]);

export function getHuntScoreLogicCookieName(storeId) {
  return `${HUNT_SCORE_LOGIC_COOKIE_PREFIX}${String(storeId ?? "").trim()}`;
}

export function resolveFixedHuntScoreLogicKey(defaultLogicKey = "") {
  return String(defaultLogicKey ?? "").trim();
}

export function shouldResetSavedHuntScoreLogic(_savedDefaultLogicKey, _currentDefaultLogicKey) {
  return true;
}

export function stripHuntScoreLogicEntries(
  entries,
  keyName = FIXED_HUNT_SCORE_LOGIC_STRIP_KEYS,
) {
  const targetKeys = new Set(
    (Array.isArray(keyName) ? keyName : [keyName])
      .map((key) => String(key ?? "").trim())
      .filter(Boolean),
  );
  return (Array.isArray(entries) ? entries : []).filter(
    (entry) => !(Array.isArray(entry) && targetKeys.has(String(entry[0] ?? "").trim())),
  );
}

export function encodeHuntScoreLogicCookieValue(logicKey, defaultLogicKey = "") {
  const normalizedLogicKey = String(logicKey ?? "").trim();
  const normalizedDefaultKey = String(defaultLogicKey ?? "").trim();
  if (!normalizedLogicKey) {
    return "";
  }
  if (normalizedDefaultKey) {
    return encodeURIComponent(
      `${HUNT_SCORE_LOGIC_COOKIE_VERSION_PREFIX}${normalizedDefaultKey}|${normalizedLogicKey}`,
    );
  }
  return encodeURIComponent(normalizedLogicKey);
}

export function decodeHuntScoreLogicCookieValue(_value, currentDefaultLogicKey = "") {
  // 全画面で各店舗の既定ベスト1本へ完全固定するため、過去のCookie保存値は常に無視して現行既定へ統一する。
  return resolveFixedHuntScoreLogicKey(currentDefaultLogicKey);
}
