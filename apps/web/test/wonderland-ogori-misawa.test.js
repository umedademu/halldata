import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { isWonderlandOgoriMisawaJugglerOrAType } from "../lib/store-common-logics/wonderland-ogori-misawa.js";

function makeRow(machineName, date, slotNumber, { diff = -500, games = 3800, bb = 12, rb = 10 } = {}) {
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

test("ワンダーランド小郡三沢店の既定共通ロジックがワンダーランド小郡三沢式に設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド小郡三沢店"), "wonderland-ogori-misawa");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド小郡三沢"), "wonderland-ogori-misawa");

  const detail = getHuntScoreLogicDetail("wonderland-ogori-misawa");
  assert.equal(detail.key, "wonderland-ogori-misawa");
  assert.equal(detail.name, "ワンダーランド小郡三沢式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((opt) => opt.key === "wonderland-ogori-misawa"));

  assert.equal(isWonderlandOgoriMisawaJugglerOrAType("マイジャグラーV"), true);
  assert.equal(isWonderlandOgoriMisawaJugglerOrAType("スマスロ ハナビ"), true);
  assert.equal(isWonderlandOgoriMisawaJugglerOrAType("スマスロ 甲鉄城のカバネリ 海門決戦"), false);
});

test("ワンダーランド小郡三沢式は14日空白リセット・単機種==複数機種混在・単日90暦日切出し完全一致を満たす", () => {
  const jugRows = [];
  const atRows = [];
  const dates = [];
  for (let i = 0; i < 10; i += 1) dates.push(addDays("2026-01-01", i));
  for (let i = 0; i < 100; i += 1) dates.push(addDays("2026-02-01", i));

  for (let idx = 0; idx < dates.length; idx += 1) {
    const d = dates[idx];
    const isPreGap = idx < 10;
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 756, { diff: isPreGap ? 2500 : -900, games: 3500, bb: 9, rb: 8 }));
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 757, { diff: 1200, games: 4000, bb: 18, rb: 16 }));
    atRows.push(makeRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 901, { diff: -1800, games: 3200, bb: 4, rb: 8 }));
    atRows.push(makeRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 902, { diff: 2800, games: 4200, bb: 14, rb: 18 }));
  }

  const allRows = [...jugRows, ...atRows];
  const targetDate = dates[dates.length - 1];
  const postGapDate = "2026-02-01";

  // 14日空白リセット（ジャグラーは固定基準のため完全一致、ATは90暦日ベースライン保持）
  const fullPostGap = buildHuntScoreSnapshots(allRows, allRows, "ワンダーランド小郡三沢店", "wonderland-ogori-misawa", "minrepo", {
    targetDate: postGapDate,
    includeMachineEvaluationMetrics: false,
  });
  const afterGapOnly = allRows.filter((r) => r.target_date >= postGapDate);
  const isolatedPostGap = buildHuntScoreSnapshots(afterGapOnly, afterGapOnly, "ワンダーランド小郡三沢店", "wonderland-ogori-misawa", "minrepo", {
    targetDate: postGapDate,
    includeMachineEvaluationMetrics: false,
  });
  assert.deepEqual(
    fullPostGap[0].rows
      .filter((r) => r.machineName === "ネオアイムジャグラーEX")
      .map((r) => [r.slotNumber, r.huntScore]),
    isolatedPostGap[0].rows
      .filter((r) => r.machineName === "ネオアイムジャグラーEX")
      .map((r) => [r.slotNumber, r.huntScore]),
  );

  // 単機種 == 複数機種混在 == 単日90暦日切出し
  const fullAll = buildHuntScoreSnapshots(allRows, allRows, "ワンダーランド小郡三沢店", "wonderland-ogori-misawa", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const singleAt = buildHuntScoreSnapshots(atRows, atRows, "ワンダーランド小郡三沢店", "wonderland-ogori-misawa", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const sliceStart = addDays(targetDate, -89);
  const slicedRows = allRows.filter((r) => r.target_date >= sliceStart && r.target_date <= targetDate);
  const slicedAll = buildHuntScoreSnapshots(slicedRows, slicedRows, "ワンダーランド小郡三沢店", "wonderland-ogori-misawa", "actual", {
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

  const scoreMap = new Map(fullAll[0].rows.map((r) => [`${r.machineName}:${r.slotNumber}`, r.huntScore]));
  assert.ok(scoreMap.get("ネオアイムジャグラーEX:756") > scoreMap.get("ネオアイムジャグラーEX:757"));
  assert.ok(scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:901") > scoreMap.get("スマスロ 甲鉄城のカバネリ 海門決戦:902"));
});
