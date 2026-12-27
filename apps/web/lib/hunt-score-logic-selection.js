const HUNT_SCORE_LOGIC_COOKIE_PREFIX = "hunt-score-logic-";
const HUNT_SCORE_LOGIC_COOKIE_VERSION_PREFIX = "v2|";

export const MIGRATED_STORE_DEFAULT_LOGIC_KEYS = new Set([
  "apark-yakatabaru-c",
  "plaza-hakata-v2",
  "gogo-v2",
  "mj-arena-hoshiguma",
  "mj-arena-ijiri-c",
  "plaza3",
  "apark-v3",
  "slot-marumitsu-ohashi-c",
  "plaza-tenjin",
  "hinode-onojo-e",
  "tamaya-zasshonokuma-v2",
  "wonderland-minamigaoka-c",
  "arae-plaza",
  "nakagawa-king",
  "super-hollywood-1120",
  "mzas-ozasa",
]);

export function getHuntScoreLogicCookieName(storeId) {
  return `${HUNT_SCORE_LOGIC_COOKIE_PREFIX}${String(storeId ?? "").trim()}`;
}

export function shouldResetSavedHuntScoreLogic(savedDefaultLogicKey, currentDefaultLogicKey) {
  const currentDefault = String(currentDefaultLogicKey ?? "").trim();
  if (!currentDefault) {
    return false;
  }

  const savedDefault = String(savedDefaultLogicKey ?? "").trim();
  if (savedDefault) {
    return savedDefault !== currentDefault;
  }

  return MIGRATED_STORE_DEFAULT_LOGIC_KEYS.has(currentDefault);
}

export function stripHuntScoreLogicEntries(entries, keyName = "huntScoreLogicKey") {
  const targetKey = String(keyName ?? "").trim();
  return (Array.isArray(entries) ? entries : []).filter(
    (entry) => !(Array.isArray(entry) && String(entry[0] ?? "").trim() === targetKey),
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

export function decodeHuntScoreLogicCookieValue(value, currentDefaultLogicKey = "") {
  let decoded = "";
  try {
    decoded = decodeURIComponent(String(value ?? "").trim());
  } catch {
    decoded = String(value ?? "").trim();
  }

  if (!decoded) {
    return "";
  }

  if (decoded.startsWith(HUNT_SCORE_LOGIC_COOKIE_VERSION_PREFIX)) {
    const body = decoded.slice(HUNT_SCORE_LOGIC_COOKIE_VERSION_PREFIX.length);
    const separatorIndex = body.indexOf("|");
    if (separatorIndex >= 0) {
      const savedDefaultLogicKey = body.slice(0, separatorIndex).trim();
      const savedLogicKey = body.slice(separatorIndex + 1).trim();
      if (
        currentDefaultLogicKey &&
        shouldResetSavedHuntScoreLogic(savedDefaultLogicKey, currentDefaultLogicKey)
      ) {
        return "";
      }
      return savedLogicKey;
    }
  }

  if (
    currentDefaultLogicKey &&
    shouldResetSavedHuntScoreLogic("", currentDefaultLogicKey)
  ) {
    return "";
  }

  return decoded;
}
