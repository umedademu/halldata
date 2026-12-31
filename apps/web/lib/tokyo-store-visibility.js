import { readStoreLocationGroupKey } from "./store-location-groups.js";

export const TOKYO_STORES_VISIBILITY_STORAGE_KEY = "halldata-tokyo-stores-visibility";
export const TOKYO_STORES_VISIBILITY_CHANGE_EVENT = "halldata:tokyo-stores-visibility-change";
export const TOKYO_STORES_HIDDEN = "hide";
export const TOKYO_STORES_SHOWN = "show";

export function normalizeTokyoStoresVisibility(value) {
  return String(value ?? "").trim() === TOKYO_STORES_SHOWN
    ? TOKYO_STORES_SHOWN
    : TOKYO_STORES_HIDDEN;
}

export function isTokyoStore(store) {
  return readStoreLocationGroupKey(store) === "tokyo";
}

export function filterVisibleStoresByTokyoVisibility(
  stores,
  visibility = TOKYO_STORES_HIDDEN,
  options = {},
) {
  const safeStores = Array.isArray(stores) ? stores : [];
  if (normalizeTokyoStoresVisibility(visibility) === TOKYO_STORES_SHOWN) {
    return safeStores;
  }

  const preserveStoreId = String(options?.preserveStoreId ?? "").trim();
  return safeStores.filter((store) => {
    const storeId = String(store?.id ?? "").trim();
    if (preserveStoreId && storeId === preserveStoreId) {
      return true;
    }
    return !isTokyoStore(store);
  });
}

export function readSavedTokyoStoresVisibility() {
  if (typeof window === "undefined") {
    return TOKYO_STORES_HIDDEN;
  }

  try {
    return normalizeTokyoStoresVisibility(
      window.localStorage.getItem(TOKYO_STORES_VISIBILITY_STORAGE_KEY),
    );
  } catch {
    return TOKYO_STORES_HIDDEN;
  }
}

export function saveTokyoStoresVisibility(value) {
  const normalizedVisibility = normalizeTokyoStoresVisibility(value);
  if (typeof window === "undefined") {
    return normalizedVisibility;
  }

  try {
    window.localStorage.setItem(TOKYO_STORES_VISIBILITY_STORAGE_KEY, normalizedVisibility);
  } catch {
    // 端末保存が使えない環境では、画面上の選択だけを使います。
  }

  window.dispatchEvent(new CustomEvent(TOKYO_STORES_VISIBILITY_CHANGE_EVENT));
  return normalizedVisibility;
}
