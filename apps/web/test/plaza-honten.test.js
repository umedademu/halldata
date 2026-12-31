import assert from "node:assert/strict";
import test from "node:test";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import { getPlazaHontenMachineMode } from "../lib/store-common-logics/plaza-honten.js";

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

test("プラザ本店の既定共通ロジック・静的対象補完・ネオアイム専用v2改修が正しく反映されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ本店"), "plaza-honten");
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA本店"), "plaza-honten");

  const detail = getHuntScoreLogicDetail("plaza-honten", "プラザ本店");
  assert.equal(detail.key, "plaza-honten");
  assert.equal(detail.name, "プラザ本店式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  // 欠落14機種＋L真打吉宗補完確認
  for (const name of [
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "スマスロ リコリス・リコイル",
    "L青春ブタ野郎はバニーガール先輩の夢を見ない",
    "L真打吉宗",
    "スマスロ化物語",
    "スマスロ とある魔術の禁書目録2",
    "Lパチスロ彼女、お借りします",
  ]) {
    assert.equal(isHuntScoreTargetMachine(name, "プラザ本店"), true, `${name} が対象であること`);
  }

  const meRows = buildStoreMachineEvaluationSettings("プラザ本店", [
    "ネオアイムジャグラーEX",
    "Lスマスロ北斗の拳",
  ]);
  const neo = meRows.find((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(neo?.defaultLogicKey, "plaza-honten-neo-aim-v2");
  assert.equal(neo?.defaultConditionKey, "neo-aim-plaza-honten-neo-main290");
  const condKeys = (neo?.conditionOptions ?? []).map((o) => o.key);
  assert.ok(condKeys.includes("neo-aim-plaza-honten-neo-v2-main290-or-gap12"));
  assert.ok(!condKeys.includes("neo-aim-plaza-honten-neo-watch-score80-no-rb280"));
});

test("プラザ本店式は2モード自動分岐・機種限定配置リセット・AT前日0G回避・単日90暦日切出し完全一致を満たす", () => {
  assert.equal(getPlazaHontenMachineMode("マイジャグラーVI"), "juggler");
  assert.equal(getPlazaHontenMachineMode("Lスマスロ北斗の拳"), "at");

  const dates = generateDates("2026-08-01", 110);
  const jugRows = [];
  const atRows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    jugRows.push(
      buildRow(d, 1801, "ネオアイムジャグラーEX", -1400, 5000, 10, 22), // 好RB不発
      buildRow(d, 1802, "ネオアイムジャグラーEX", 1500, 4500, 25, 8), // BB偏り勝ち
    );
    atRows.push(
      buildRow(d, 1701, "Lスマスロ北斗の拳", -2200, 5500, 12, 14), // 高稼働凹み
      buildRow(d, 1702, "Lスマスロ北斗の拳", 0, 0, 0, 0), // 前日0G放置
    );
  }
  const allRows = [...jugRows, ...atRows];
  const targetDate = dates[109]; // 2026-11-18 (after 2026-11-05 Hokuto reset!)
  const sliceStart = dates[109 - 89];

  const mixed = buildHuntScoreSnapshots(allRows, allRows, "プラザ本店", "plaza-honten", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const sliced = buildHuntScoreSnapshots(
    allRows.filter((r) => r.target_date >= sliceStart),
    allRows.filter((r) => r.target_date >= sliceStart),
    "プラザ本店",
    "plaza-honten",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const atSingle = buildHuntScoreSnapshots(atRows, allRows, "プラザ本店", "plaza-honten", "minrepo", {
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

  const r1801 = mixed.rows.find((r) => r.slotNumber === "1801");
  const r1802 = mixed.rows.find((r) => r.slotNumber === "1802");
  assert.ok(r1801.huntScore > r1802.huntScore);
  const r1701 = mixed.rows.find((r) => r.slotNumber === "1701");
  const r1702 = mixed.rows.find((r) => r.slotNumber === "1702");
  assert.ok(r1701.huntScore > r1702.huntScore);
});
