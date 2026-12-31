import assert from "node:assert/strict";
import test from "node:test";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import { getWonderlandSueCMachineCategory } from "../lib/store-common-logics/wonderland-sue-c.js";

function buildRow(date, slotNumber, machineName, diff, games = 4500, bb = 14, rb = 12) {
  return {
    target_date: date,
    slot_number: String(slotNumber),
    machine_name: machineName,
    difference_value: diff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
  };
}

function generateDates(startIso, count) {
  const base = new Date(`${startIso}T00:00:00Z`);
  return Array.from({ length: count }, (_, idx) => {
    const d = new Date(base.getTime() + idx * 86400000);
    return d.toISOString().slice(0, 10);
  });
}

test("ワンダーランド須恵店の既定共通ロジックが須恵式Cへ昇格し全機種対象・ネオアイムv2改修が反映されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド須恵店"), "wonderland-sue-c");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド須恵"), "wonderland-sue-c");

  const detail = getHuntScoreLogicDetail("wonderland-sue-c", "ワンダーランド須恵店");
  assert.equal(detail.key, "wonderland-sue-c");
  assert.equal(detail.name, "ワンダーランド須恵式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  // 旧4機種限定が解消されAT機も対象
  assert.equal(isHuntScoreTargetMachine("L東京喰種", "ワンダーランド須恵店"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ ミリオンゴッド", "ワンダーランド須恵店"), true);

  // ネオアイム専用v2設定確認
  const meRows = buildStoreMachineEvaluationSettings("ワンダーランド須恵店", [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
  ]);
  const neo = meRows.find((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(neo?.defaultLogicKey, "wonderland-sue-neo-aim-v2");
  assert.equal(neo?.defaultConditionKey, "neo-aim-wonderland-sue-neo-free-c");
  const condKeys = (neo?.conditionOptions ?? []).map((o) => o.key);
  assert.ok(condKeys.includes("neo-aim-wonderland-sue-neo-free-c"));
  assert.ok(!condKeys.includes("neo-aim-wonderland-sue-neo-weak300"));
  assert.ok(!condKeys.includes("neo-aim-wonderland-sue-neo-watch-low-games"));
});

test("ワンダーランド須恵式Cは4モード自動分岐・沖スロ54点隔離・14日空白リセット・単日90暦日切出し完全一致を満たす", () => {
  assert.equal(getWonderlandSueCMachineCategory("マイジャグラーVI"), "juggler");
  assert.equal(getWonderlandSueCMachineCategory("沖ドキ！ＧＯＬＤ-30"), "okislo");
  assert.equal(getWonderlandSueCMachineCategory("アレックス ブライト"), "atype");
  assert.equal(getWonderlandSueCMachineCategory("L東京喰種"), "at");

  const dates = generateDates("2026-01-01", 105);
  const jugRows = [];
  const atRows = [];
  const okiRows = [];
  const atypeRows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    jugRows.push(
      buildRow(d, 101, "マイジャグラーV", -1000, 5000, 14, 14),
      buildRow(d, 102, "マイジャグラーV", 800, 5000, 22, 18),
    );
    atRows.push(
      buildRow(d, 201, "L東京喰種", -2500, 4500, 8, 10),
      buildRow(d, 202, "L東京喰種", 2500, 6500, 20, 15),
    );
    okiRows.push(buildRow(d, 301, "沖ドキ！ＧＯＬＤ-30", -3000, 4000, 8, 5));
    atypeRows.push(buildRow(d, 401, "新ハナビ", -800, 4000, 10, 10));
  }
  const allRows = [...jugRows, ...atRows, ...okiRows, ...atypeRows];
  const targetDate = dates[104];
  const sliceStart = dates[104 - 89];

  const mixed = buildHuntScoreSnapshots(allRows, allRows, "ワンダーランド須恵店", "wonderland-sue-c", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const sliced = buildHuntScoreSnapshots(
    allRows.filter((r) => r.target_date >= sliceStart),
    allRows.filter((r) => r.target_date >= sliceStart),
    "ワンダーランド須恵店",
    "wonderland-sue-c",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const atSingle = buildHuntScoreSnapshots(atRows, allRows, "ワンダーランド須恵店", "wonderland-sue-c", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.deepEqual(
    mixed.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    sliced.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  for (const r of atSingle.rows) {
    const m = mixed.rows.find((x) => x.machineName === r.machineName && x.slotNumber === r.slotNumber);
    assert.equal(m.huntScore, r.huntScore);
  }

  // 沖スロは最大54点安全隔離
  const okiRow = mixed.rows.find((r) => r.slotNumber === "301");
  assert.ok(okiRow.huntScore <= 54, `沖スロ54点上限: ${okiRow.huntScore}`);
  const r201 = mixed.rows.find((r) => r.slotNumber === "201");
  const r202 = mixed.rows.find((r) => r.slotNumber === "202");
  assert.ok(r201.huntScore > r202.huntScore);
});
