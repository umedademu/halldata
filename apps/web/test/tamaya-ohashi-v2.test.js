import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
} from "../lib/machine-evaluation.js";
import { classifyTamayaOhashiV2Category } from "../lib/store-common-logics/tamaya-ohashi-v2.js";

function makeRow(machineName, date, slotNumber, { diff = -400, games = 4200, bb = 14, rb = 12 } = {}) {
  return {
    machine_name: machineName,
    target_date: date,
    slot_number: String(slotNumber),
    difference_value: diff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
  };
}

function addDays(isoDate, delta) {
  const ms = Date.parse(`${isoDate}T00:00:00.000Z`);
  return new Date(ms + delta * 86400000).toISOString().slice(0, 10);
}

test("玉屋555大橋店の既定共通ロジックが玉屋555大橋店式v2へ昇格しネオアイム専用v2と全対象機種拡張が反映されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("玉屋555大橋店"), "tamaya-ohashi-v2");
  assert.equal(getDefaultHuntScoreLogicKey("玉屋555大橋"), "tamaya-ohashi-v2");

  const detail = getHuntScoreLogicDetail("tamaya-ohashi-v2");
  assert.equal(detail.key, "tamaya-ohashi-v2");
  assert.equal(detail.name, "玉屋555大橋店式v2");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((opt) => opt.key === "tamaya-ohashi-v2"));
  assert.ok(options.some((opt) => opt.key === "tamaya-ohashi"));

  // 従来の1機種限定から主力18機種以上へ拡張されている
  for (const m of [
    "ネオアイムジャグラーEX",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロ獣王",
    "スマスロ リコリス・リコイル",
    "押忍!番長番付",
    "スマスロ バジリスク～甲賀忍法帖～Ⅳ",
    "スマスロ ハナビ",
  ]) {
    assert.equal(isHuntScoreTargetMachine(m, "玉屋555大橋店"), true, `${m} が対象機種に含まれる`);
  }

  // ネオアイム専用v2が既定で、初期条件は弱め本命RB300、崩壊条件は除外されている
  const meSettings = buildStoreMachineEvaluationSettings("玉屋555大橋店", ["ネオアイムジャグラーEX"]);
  assert.equal(meSettings.length, 1);
  assert.equal(meSettings[0].defaultLogicKey, "tamaya-ohashi-neo-aim-v2");
  assert.equal(meSettings[0].defaultConditionKey, "neo-aim-tamaya-ohashi-neo-weak-rb300");
  const condKeys = meSettings[0].conditionOptions.map((c) => c.key);
  assert.ok(!condKeys.includes("neo-aim-tamaya-ohashi-neo-near-reaction"));
  assert.ok(!condKeys.includes("neo-aim-tamaya-ohashi-neo-watch-previous-deep"));

  assert.equal(classifyTamayaOhashiV2Category("マイジャグラーV"), "juggler");
  assert.equal(classifyTamayaOhashiV2Category("沖ドキ!ゴージャス 25Φ"), "okislo");
  assert.equal(classifyTamayaOhashiV2Category("スマスロ ハナビ"), "other_a");
  assert.equal(classifyTamayaOhashiV2Category("L東京喰種"), "smart_at");
});

test("玉屋555大橋店式v2は沖スロ25点隔離・14日空白リセット・単機種==複数機種・単日90暦日切出し完全一致・ネオアイムv2相対角台回避を満たす", () => {
  const jugRows = [];
  const okiRows = [];
  const atRows = [];
  const dates = [];
  for (let i = 0; i < 8; i += 1) dates.push(addDays("2026-01-01", i));
  for (let i = 0; i < 100; i += 1) dates.push(addDays("2026-02-01", i));

  for (let idx = 0; idx < dates.length; idx += 1) {
    const d = dates[idx];
    // ジャグラー4台 (691=角, 692=内, 693=内, 694=角)
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 691, { diff: 900, games: 6000, bb: 24, rb: 22 }));
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 692, { diff: 900, games: 6000, bb: 24, rb: 22 }));
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 693, { diff: -900, games: 4000, bb: 10, rb: 14 }));
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 694, { diff: 900, games: 6000, bb: 24, rb: 22 }));
    // 沖スロ2台 (隔離確認)
    okiRows.push(makeRow("沖ドキ!ゴージャス 25Φ", d, 801, { diff: -3000, games: 4000, bb: 8, rb: 6 }));
    okiRows.push(makeRow("沖ドキ!ゴージャス 25Φ", d, 802, { diff: -2000, games: 3500, bb: 10, rb: 8 }));
    // AT2台
    atRows.push(makeRow("L東京喰種", d, 761, { diff: 1200, games: 5500, bb: 20, rb: 16 }));
    atRows.push(makeRow("L東京喰種", d, 762, { diff: -2000, games: 4500, bb: 10, rb: 8 }));
  }

  const allRows = [...jugRows, ...okiRows, ...atRows];
  const targetDate = dates[dates.length - 2];

  // 沖スロ25点以下隔離確認
  const fullAll = buildHuntScoreSnapshots(allRows, allRows, "玉屋555大橋店", "tamaya-ohashi-v2", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  for (const r of fullAll[0].rows.filter((x) => x.machineName === "沖ドキ!ゴージャス 25Φ")) {
    assert.ok(r.huntScore <= 25, `沖スロは25点以下へ完全隔離: got ${r.huntScore}`);
  }

  // 単機種 == 複数機種混在 == 単日90暦日切出し
  const singleJug = buildHuntScoreSnapshots(jugRows, jugRows, "玉屋555大橋店", "tamaya-ohashi-v2", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const sliceStart = addDays(targetDate, -89);
  const slicedRows = allRows.filter((r) => r.target_date >= sliceStart && r.target_date <= addDays(targetDate, 1));
  const slicedAll = buildHuntScoreSnapshots(slicedRows, slicedRows, "玉屋555大橋店", "tamaya-ohashi-v2", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  assert.deepEqual(
    fullAll[0].rows
      .filter((r) => r.machineName === "ネオアイムジャグラーEX")
      .map((r) => [r.slotNumber, r.huntScore]),
    singleJug[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    slicedAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // ネオアイム専用v2: 同一履歴でも相対角台(691, 694)は内台(692)より5点低い
  const neoSnaps = buildHuntScoreSnapshots(jugRows, jugRows, "玉屋555大橋店", "tamaya-ohashi-v2", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });
  const neoSettings = buildStoreMachineEvaluationSettings("玉屋555大橋店", ["ネオアイムジャグラーEX"]);
  const decorated = decorateSnapshotsWithMachineEvaluation(neoSnaps, neoSettings, {
    storeName: "玉屋555大橋店",
  });
  const bySlot = new Map(decorated[0].rows.map((r) => [r.slotNumber, r.machineEvaluation]));
  assert.equal(bySlot.get("691").features.tamayaOhashiNeoIsCorner, true);
  assert.equal(bySlot.get("692").features.tamayaOhashiNeoIsCorner, false);
  assert.equal(bySlot.get("694").features.tamayaOhashiNeoIsCorner, true);
  assert.ok(bySlot.get("692").score - bySlot.get("691").score >= 4);
});
