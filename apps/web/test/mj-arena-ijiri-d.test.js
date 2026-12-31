import assert from "node:assert/strict";
import test from "node:test";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { isMjArenaIjiriDJugglerMachine } from "../lib/store-common-logics/mj-arena-ijiri-d.js";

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

test("MJアリーナ井尻店の既定共通ロジックが MJアリーナ井尻式D に昇格し未登録主力機種も静的補完されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ井尻店"), "mj-arena-ijiri-d");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ井尻"), "mj-arena-ijiri-d");

  const detail = getHuntScoreLogicDetail("mj-arena-ijiri-d", "MJアリーナ井尻店");
  assert.equal(detail.key, "mj-arena-ijiri-d");
  assert.equal(detail.name, "MJアリーナ井尻式D");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 14);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-d"));
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-c"));

  assert.equal(isHuntScoreTargetMachine("スマスロ リコリス・リコイル", "MJアリーナ井尻店"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ 新鬼武者3", "MJアリーナ井尻店"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ 東京リベンジャーズ", "MJアリーナ井尻店"), true);
  assert.equal(isHuntScoreTargetMachine("いざ！番長", "MJアリーナ井尻店"), true);
});

test("MJアリーナ井尻式Dはジャグラーで式C完全一致・ATで8項ワイドレンジ＆ウォームアップ・単日切出し一致を満たす", () => {
  assert.equal(isMjArenaIjiriDJugglerMachine("マイジャグラーVI"), true);
  assert.equal(isMjArenaIjiriDJugglerMachine("L東京喰種"), false);

  const dates = generateDates("2026-06-01", 30);
  const jugRows = [];
  const atRows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    jugRows.push(
      buildRow(d, 501, "ネオアイムジャグラーEX", i % 2 === 0 ? -900 : -400, 4800, 14, 13),
      buildRow(d, 502, "ネオアイムジャグラーEX", i === 29 ? 1800 : -200, 5000, 20, 14),
    );
    atRows.push(
      buildRow(d, 601, "スマスロモンキーターンV", -1800, 5000, 10, 12),
      buildRow(d, 602, "スマスロモンキーターンV", i === 29 ? 4000 : -500, 5200, 15, 10),
    );
    // 新台3日目のウォームアップ台
    if (i >= 27) {
      atRows.push(buildRow(d, 603, "スマスロモンキーターンV", -4000, 4500, 4, 5));
    }
  }
  const allRows = [...jugRows, ...atRows];
  const targetDate = dates[29];

  // ジャグラーは式Cと完全一致
  const jugC = buildHuntScoreSnapshots(jugRows, allRows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const jugD = buildHuntScoreSnapshots(jugRows, allRows, "MJアリーナ井尻店", "mj-arena-ijiri-d", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  assert.deepEqual(
    jugD.rows.map((r) => [r.slotNumber, r.huntScore]),
    jugC.rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // ATウォームアップ台(履歴3日)は55点上限、14日深沈み601は高得点
  const atFull = buildHuntScoreSnapshots(atRows, allRows, "MJアリーナ井尻店", "mj-arena-ijiri-d", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const atDay = atFull.find((s) => s.baseDate === targetDate);
  const r601 = atDay.rows.find((r) => r.slotNumber === "601");
  const r602 = atDay.rows.find((r) => r.slotNumber === "602");
  const r603 = atDay.rows.find((r) => r.slotNumber === "603");
  assert.ok(r601.huntScore > r602.huntScore);
  assert.ok(r603.huntScore <= 55, `履歴3日ソフトウォームアップ上限55点: actual=${r603.huntScore}`);

  // 単機種 == 複数機種混在 & 単日14日切出し完全一致
  const mixed = buildHuntScoreSnapshots(allRows, allRows, "MJアリーナ井尻店", "mj-arena-ijiri-d", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const sliced = buildHuntScoreSnapshots(
    allRows.filter((r) => r.target_date >= dates[16]),
    allRows.filter((r) => r.target_date >= dates[16]),
    "MJアリーナ井尻店",
    "mj-arena-ijiri-d",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    mixed.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    sliced.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  for (const r of atDay.rows) {
    const m = mixed.rows.find((x) => x.machineName === r.machineName && x.slotNumber === r.slotNumber);
    assert.equal(m.huntScore, r.huntScore);
  }
});
