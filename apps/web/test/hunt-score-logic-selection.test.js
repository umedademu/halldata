import test from "node:test";
import assert from "node:assert/strict";

import { getDefaultHuntScoreLogicKey } from "../lib/hunt-score.js";
import {
  MIGRATED_STORE_DEFAULT_LOGIC_KEYS,
  decodeHuntScoreLogicCookieValue,
  encodeHuntScoreLogicCookieValue,
  shouldResetSavedHuntScoreLogic,
  stripHuntScoreLogicEntries,
} from "../lib/hunt-score-logic-selection.js";
import {
  decodeFormStatePayload,
  encodeFormStateEntries,
} from "../lib/result-display-state.js";

test("新共通ロジックへ切り替えた16店舗すべてが自動切替対象に登録され、旧保存Cookieを新既定へ切り替える", () => {
  const updatedStores = [
    ["A-PARK屋形原", "apark-yakatabaru-c"],
    ["プラザ博多", "plaza-hakata-v2"],
    ["GOGOアリーナ天神", "gogo-v2"],
    ["MJアリーナ干隈店", "mj-arena-hoshiguma"],
    ["MJアリーナ井尻店", "mj-arena-ijiri-c"],
    ["プラザ3", "plaza3"],
    ["Aパーク春日店", "apark-v3"],
    ["スロットまるみつ大橋店", "slot-marumitsu-ohashi-c"],
    ["プラザ天神", "plaza-tenjin"],
    ["HINODE大野城店", "hinode-onojo-e"],
    ["玉屋409雑餉隈", "tamaya-zasshonokuma-v2"],
    ["ワンダーランド南ヶ丘店", "wonderland-minamigaoka-c"],
    ["荒江プラザ", "arae-plaza"],
    ["那珂川キング本店", "nakagawa-king"],
    ["スーパーハリウッド1120", "super-hollywood-1120"],
    ["エムザス小笹店", "mzas-ozasa"],
  ];

  assert.equal(MIGRATED_STORE_DEFAULT_LOGIC_KEYS.size, updatedStores.length);

  for (const [storeName, expectedDefaultKey] of updatedStores) {
    const actualDefaultKey = getDefaultHuntScoreLogicKey(storeName);
    assert.equal(actualDefaultKey, expectedDefaultKey, `${storeName} の既定ロジック`);
    assert.equal(
      decodeHuntScoreLogicCookieValue(encodeURIComponent("apark"), actualDefaultKey),
      "",
      `${storeName} の旧Cookieは破棄して新既定へフォールバックする`,
    );
    assert.equal(
      shouldResetSavedHuntScoreLogic("", actualDefaultKey),
      true,
      `${storeName} の旧フォーム保存状態はロジック選択だけ自動リセットする`,
    );
  }
});

test("今回の対象外店舗では旧保存Cookieと旧フォーム保存状態をそのまま維持する", () => {
  const untouchedDefaultKey = getDefaultHuntScoreLogicKey("123博多店");
  assert.equal(untouchedDefaultKey, "123-hakata");
  assert.equal(
    decodeHuntScoreLogicCookieValue(encodeURIComponent("123-hakata-a"), untouchedDefaultKey),
    "123-hakata-a",
  );
  assert.equal(shouldResetSavedHuntScoreLogic("", untouchedDefaultKey), false);
});

test("新方式で保存した選択は維持され、将来さらに店舗既定ロジックが変わった時だけ再切替される", () => {
  const v2Cookie = encodeHuntScoreLogicCookieValue("apark", "apark-v3");
  assert.equal(decodeHuntScoreLogicCookieValue(v2Cookie, "apark-v3"), "apark");
  assert.equal(decodeHuntScoreLogicCookieValue(v2Cookie, "apark-v4"), "");
});

test("フォーム保存状態の移行では huntScoreLogicKey のみを外し期間や機種条件は保持する", () => {
  const raw = encodeFormStateEntries(
    [
      ["periodMode", "recent"],
      ["recentDays", "90"],
      ["huntScoreLogicKey", "wonderland-minamigaoka-b"],
      ["machine", "ネオアイムジャグラーEX"],
    ],
    { defaultLogicKey: "wonderland-minamigaoka-b" },
  );
  const parsed = decodeFormStatePayload(raw);
  assert.equal(parsed.defaultLogicKey, "wonderland-minamigaoka-b");
  assert.equal(
    shouldResetSavedHuntScoreLogic(parsed.defaultLogicKey, "wonderland-minamigaoka-c"),
    true,
  );
  assert.deepEqual(stripHuntScoreLogicEntries(parsed.entries, "huntScoreLogicKey"), [
    ["periodMode", "recent"],
    ["recentDays", "90"],
    ["machine", "ネオアイムジャグラーEX"],
  ]);
});
