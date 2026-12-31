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
  buildMjArenaShimeBlockPositionMap,
  resolveMjArenaShimeMode,
} from "../lib/store-common-logics/mj-arena-shime.js";

function makeRow(machineName, date, slotNumber, { diff = -500, games = 3000, bb = 10, rb = 9 } = {}) {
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

test("MJアリーナ志免店の既定共通ロジックがMJアリーナ志免式に設定され静的対象漏れ機種が補完されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ志免店"), "mj-arena-shime");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ志免"), "mj-arena-shime");

  const detail = getHuntScoreLogicDetail("mj-arena-shime");
  assert.equal(detail.key, "mj-arena-shime");
  assert.equal(detail.name, "MJアリーナ志免式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((opt) => opt.key === "mj-arena-shime"));

  assert.equal(isHuntScoreTargetMachine("L戦国乙女5 業火を穿つ宿焔の双刃", "MJアリーナ志免店"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ獣王", "MJアリーナ志免店"), true);

  assert.equal(resolveMjArenaShimeMode("ジャグラーガールズSS"), "standard_a");
  assert.equal(resolveMjArenaShimeMode("スマスロ ハナビ"), "standard_a");
  assert.equal(resolveMjArenaShimeMode("沖ドキ!ゴージャス 25Φ"), "oki");
  assert.equal(resolveMjArenaShimeMode("スマスロ 甲鉄城のカバネリ 海門決戦"), "at");

  // ブロック空間配置判定（角・角2・内台）
  const posMap = buildMjArenaShimeBlockPositionMap([101, 102, 103, 104, 105]);
  assert.equal(posMap.get("101"), "corner");
  assert.equal(posMap.get("102"), "corner2");
  assert.equal(posMap.get("103"), "inner");
  assert.equal(posMap.get("104"), "corner2");
  assert.equal(posMap.get("105"), "corner");
});

test("MJアリーナ志免式は10日超空白リセット・AT角2優遇・単機種==複数機種混在・単日90暦日切出し完全一致を満たす", () => {
  const jugRows = [];
  const atRows = [];
  const okiRows = [];
  const dates = [];
  // 前半10日 + 14日空白(>10日) + 後半100日
  for (let i = 0; i < 10; i += 1) dates.push(addDays("2026-01-01", i));
  for (let i = 0; i < 100; i += 1) dates.push(addDays("2026-01-25", i));

  for (let idx = 0; idx < dates.length; idx += 1) {
    const d = dates[idx];
    const isPreGap = idx < 10;
    jugRows.push(makeRow("ジャグラーガールズSS", d, 301, { diff: isPreGap ? 2000 : -900, games: 3200, bb: 9, rb: 8 }));
    jugRows.push(makeRow("ジャグラーガールズSS", d, 302, { diff: 1600, games: 4000, bb: 19, rb: 15 }));
    // AT 5台（201=corner, 202=corner2, 203=inner, 204=corner2, 205=corner）同一履歴で角2 > 内 > 角を確認
    for (const sn of [201, 202, 203, 204, 205]) {
      atRows.push(makeRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, sn, { diff: -400, games: 3500, bb: 2, rb: 12 }));
    }
    okiRows.push(makeRow("沖ドキ!ゴージャス 25Φ", d, 401, { diff: -2000, games: 2800, bb: 8, rb: 6 }));
    okiRows.push(makeRow("沖ドキ!ゴージャス 25Φ", d, 402, { diff: 1800, games: 3000, bb: 20, rb: 12 }));
  }

  const allRows = [...jugRows, ...atRows, ...okiRows];
  const targetDate = dates[dates.length - 1];
  const postGapDate = "2026-01-25";

  // 10日超空白リセット
  const fullPostGap = buildHuntScoreSnapshots(allRows, allRows, "MJアリーナ志免店", "mj-arena-shime", "actual", {
    targetDate: postGapDate,
    includeMachineEvaluationMetrics: false,
  });
  const afterGapOnly = allRows.filter((r) => r.target_date >= postGapDate);
  const isolatedPostGap = buildHuntScoreSnapshots(afterGapOnly, afterGapOnly, "MJアリーナ志免店", "mj-arena-shime", "actual", {
    targetDate: postGapDate,
    includeMachineEvaluationMetrics: false,
  });
  assert.deepEqual(
    fullPostGap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    isolatedPostGap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 単機種 == 複数機種混在 == 単日90暦日切出し
  const fullAll = buildHuntScoreSnapshots(allRows, allRows, "MJアリーナ志免店", "mj-arena-shime", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const singleAt = buildHuntScoreSnapshots(atRows, atRows, "MJアリーナ志免店", "mj-arena-shime", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const sliceStart = addDays(targetDate, -89);
  const slicedRows = allRows.filter((r) => r.target_date >= sliceStart && r.target_date <= targetDate);
  const slicedAll = buildHuntScoreSnapshots(slicedRows, slicedRows, "MJアリーナ志免店", "mj-arena-shime", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });

  assert.deepEqual(
    fullAll[0].rows
      .filter((r) => r.machineName === "スマスロ 甲鉄城のカバネリ 海門決戦")
      .map((r) => [r.slotNumber, r.huntScore]),
    singleAt[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    slicedAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // AT角2(+5) > 内(+2) > 角(-3) 確認
  const scoreMap = new Map(fullAll[0].rows.map((r) => [`${r.machineName}:${r.slotNumber}`, r.huntScore]));
  assert.ok(scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:202") > scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:203"));
  assert.ok(scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:203") > scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:201"));
  assert.ok(scoreMap.get("沖ドキ!ゴージャス 25Φ:401") > scoreMap.get("沖ドキ!ゴージャス 25Φ:402"));
});
