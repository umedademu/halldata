import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { classifyTamayaZasshonokumaV3Machine } from "../lib/store-common-logics/tamaya-zasshonokuma-v3.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb = 0, rb = 0 }) {
  return {
    machine_name: machineName,
    target_date: targetDate,
    slot_number: String(slotNumber),
    difference_value: diff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
  };
}

function addUtcDays(isoDate, days) {
  const ms = Date.parse(`${isoDate}T00:00:00.000Z`) + days * 86400000;
  return new Date(ms).toISOString().slice(0, 10);
}

test("玉屋409雑餉隈の既定共通ロジックが 玉屋雑餉隈式v3 に昇格し既存v1・v2も維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("玉屋409雑餉隈"), "tamaya-zasshonokuma-v3");
  assert.equal(getDefaultHuntScoreLogicKey("玉屋雑餉隈"), "tamaya-zasshonokuma-v3");

  const detail = getHuntScoreLogicDetail("tamaya-zasshonokuma-v3", "玉屋409雑餉隈");
  assert.equal(detail.key, "tamaya-zasshonokuma-v3");
  assert.equal(detail.name, "玉屋雑餉隈式v3");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of ["tamaya-zasshonokuma", "tamaya-zasshonokuma-v2", "tamaya-zasshonokuma-v3"]) {
    assert.ok(options.some((opt) => opt.key === key), `missing option: ${key}`);
  }
});

test("玉屋雑餉隈式v3の3カテゴリ自動分岐で旧v2誤分類の非ジャグAタイプ5機種が正しくatype分類される", () => {
  assert.equal(classifyTamayaZasshonokumaV3Machine("マイジャグラーVI"), "juggler");
  assert.equal(classifyTamayaZasshonokumaV3Machine("Lウルトラマン"), "at");
  assert.equal(classifyTamayaZasshonokumaV3Machine("スマスロ タコスロ"), "atype");
  assert.equal(classifyTamayaZasshonokumaV3Machine("アレックス ブライト"), "atype");
  assert.equal(classifyTamayaZasshonokumaV3Machine("LBパチスロ1000ちゃんA"), "atype");
  assert.equal(classifyTamayaZasshonokumaV3Machine("SHAKE BONUS TRIGGER"), "atype");
  assert.equal(classifyTamayaZasshonokumaV3Machine("翔べ！ハーレムエース"), "atype");
  assert.equal(classifyTamayaZasshonokumaV3Machine("スマスロモンキーターンV"), "at");
});

test("玉屋雑餉隈式v3は7日超空白リセット・履歴3日未満50点上限・単日90暦日切出し完全一致・推定モード非依存を満たす", () => {
  const dates = Array.from({ length: 105 }, (_, i) => addUtcDays("2026-06-01", i));
  const rows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    // ジャグラー：69は5連敗深凹み、70は前日高内容・プラス、71は10日空白後2日稼働（上限50点）
    rows.push(createRow("ネオアイムジャグラーEX", d, 69, { diff: i >= 100 ? -1100 : -200, games: 3200, bb: 6, rb: 6 }));
    rows.push(createRow("ネオアイムジャグラーEX", d, 70, { diff: i >= 102 ? 1600 : 200, games: 5000, bb: 22, rb: 20 }));
    if (i < 90 || i >= 103) {
      rows.push(createRow("ネオアイムジャグラーEX", d, 71, { diff: -1400, games: 3000, bb: 4, rb: 4 }));
    }
    // 非ジャグAタイプ（タコスロ）
    rows.push(createRow("スマスロ タコスロ", d, 123, { diff: i >= 101 ? -900 : -100, games: 3200, bb: 7, rb: 5 }));
    rows.push(createRow("スマスロ タコスロ", d, 124, { diff: 1200, games: 4000, bb: 18, rb: 14 }));
    // AT機（モンキーターンV）
    rows.push(createRow("スマスロモンキーターンV", d, 201, { diff: i >= 100 ? -1800 : -300, games: 4000, bb: 8, rb: 6 }));
    rows.push(createRow("スマスロモンキーターンV", d, 202, { diff: 2200, games: 5000, bb: 20, rb: 16 }));
  }

  const targetDate = dates.at(-1);
  const fullBonus = buildHuntScoreSnapshots(rows, rows, "玉屋409雑餉隈", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snap = fullBonus.find((s) => s.baseDate === targetDate);
  const j69 = snap.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === "69");
  const j70 = snap.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === "70");
  const j71 = snap.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === "71");
  assert.ok(j69.huntScore >= 75 && j69.huntScore <= 100);
  assert.equal(j70.huntScore, 0);
  assert.ok(j71.huntScore <= 50, `expected <=50 after gap reset, got ${j71.huntScore}`);

  // 単機種・単日90暦日切出し・grape/ME有効で完全一致
  const cutoff = addUtcDays(targetDate, -89);
  for (const mn of ["ネオアイムジャグラーEX", "スマスロ タコスロ", "スマスロモンキーターンV"]) {
    const sliced = rows.filter((r) => r.machine_name === mn && r.target_date >= cutoff && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(sliced, sliced, "玉屋409雑餉隈", "tamaya-zasshonokuma-v3", "minrepo", {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    });
    const mixed = snap.rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixed.length);
    for (const row of mixed) {
      assert.equal(singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber)?.huntScore, row.huntScore);
    }
  }
});
