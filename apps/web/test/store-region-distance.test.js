import assert from "node:assert/strict";
import test from "node:test";

import {
  calculateRegionDistanceKm,
  listKnownRegionOptions,
  readRegionPoint,
  readStorePoint,
} from "../lib/store-region-distance.js";

test("固定の登録住所に住所1・住所2・住所3（那珂川市片縄1丁目）が含まれる", () => {
  const homeOptions = listKnownRegionOptions().filter(
    (option) => option.prefectureName === "自宅",
  );

  assert.deepEqual(homeOptions, [
    { prefectureName: "自宅", areaName: "住所1", label: "住所1（太宰府市朱雀）" },
    { prefectureName: "自宅", areaName: "住所2", label: "住所2（葛飾区青戸）" },
    { prefectureName: "自宅", areaName: "住所3", label: "住所3（那珂川市片縄1丁目）" },
  ]);
});

test("住所3（那珂川市片縄1丁目）の座標と近隣店舗への距離を計算できる", () => {
  const homePoint = readRegionPoint("自宅", "住所3");
  assert.deepEqual(homePoint, {
    latitude: 33.517452,
    longitude: 130.426926,
  });

  const nakagawaKingPoint = readStorePoint({
    storeName: "那珂川キング本店",
    prefectureName: "福岡県",
    areaName: "筑紫郡",
  });
  const aparkKasugaPoint = readStorePoint({
    storeName: "Aパーク春日店",
    prefectureName: "福岡県",
    areaName: "春日市",
  });

  const distanceToNakagawaKing = calculateRegionDistanceKm(homePoint, nakagawaKingPoint);
  const distanceToAparkKasuga = calculateRegionDistanceKm(homePoint, aparkKasugaPoint);

  assert.ok(distanceToNakagawaKing !== null && distanceToNakagawaKing < 1);
  assert.ok(
    distanceToAparkKasuga !== null &&
      distanceToAparkKasuga > distanceToNakagawaKing &&
      distanceToAparkKasuga < 10,
  );
});
