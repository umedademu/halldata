import assert from "node:assert/strict";
import test from "node:test";

import {
  TOKYO_STORES_HIDDEN,
  TOKYO_STORES_SHOWN,
  filterVisibleStoresByTokyoVisibility,
  isTokyoStore,
  normalizeTokyoStoresVisibility,
} from "../lib/tokyo-store-visibility.js";

const SAMPLE_STORES = [
  { id: "fukuoka-1", storeName: "Aパーク春日店", prefectureName: "福岡県" },
  { id: "tokyo-1", storeName: "アミューズ浅草店", prefectureName: "東京" },
  { id: "tokyo-2", storeName: "マルハン亀有店", prefectureName: "東京都" },
  { id: "other-1", storeName: "その他店舗", prefectureName: "佐賀県" },
];

test("東京店舗の表示設定は未指定や不明値のとき非表示を既定にする", () => {
  assert.equal(normalizeTokyoStoresVisibility(undefined), TOKYO_STORES_HIDDEN);
  assert.equal(normalizeTokyoStoresVisibility(""), TOKYO_STORES_HIDDEN);
  assert.equal(normalizeTokyoStoresVisibility("invalid"), TOKYO_STORES_HIDDEN);
  assert.equal(normalizeTokyoStoresVisibility("hide"), TOKYO_STORES_HIDDEN);
  assert.equal(normalizeTokyoStoresVisibility("show"), TOKYO_STORES_SHOWN);
});

test("東京店舗の判定は東京・東京都の両方に一致する", () => {
  assert.equal(isTokyoStore(SAMPLE_STORES[0]), false);
  assert.equal(isTokyoStore(SAMPLE_STORES[1]), true);
  assert.equal(isTokyoStore(SAMPLE_STORES[2]), true);
  assert.equal(isTokyoStore(SAMPLE_STORES[3]), false);
});

test("非表示のときは東京の店舗を除き、表示のときは全店舗を返す", () => {
  assert.deepEqual(
    filterVisibleStoresByTokyoVisibility(SAMPLE_STORES, TOKYO_STORES_HIDDEN).map((s) => s.id),
    ["fukuoka-1", "other-1"],
  );
  assert.deepEqual(
    filterVisibleStoresByTokyoVisibility(SAMPLE_STORES, TOKYO_STORES_SHOWN).map((s) => s.id),
    ["fukuoka-1", "tokyo-1", "tokyo-2", "other-1"],
  );
});

test("非表示時でも現在表示中の東京店舗だけは選択肢に残せる", () => {
  assert.deepEqual(
    filterVisibleStoresByTokyoVisibility(SAMPLE_STORES, TOKYO_STORES_HIDDEN, {
      preserveStoreId: "tokyo-1",
    }).map((s) => s.id),
    ["fukuoka-1", "tokyo-1", "other-1"],
  );
});
