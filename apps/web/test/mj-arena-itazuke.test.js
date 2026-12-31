import assert from "node:assert/strict";
import test from "node:test";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import { classifyMjArenaItazukeMachineCategory } from "../lib/store-common-logics/mj-arena-itazuke.js";

function buildRow(date, slotNumber, machineName, diff, games = 4000, bb = 14, rb = 12) {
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

test("MJアリーナ板付店の既定共通ロジックが MJアリーナ板付式 に設定され既存ネオアイム専用式も維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ板付店"), "mj-arena-itazuke");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ板付"), "mj-arena-itazuke");
  assert.equal(getDefaultHuntScoreLogicKey("ＭＪアリーナ板付店"), "mj-arena-itazuke");

  const detail = getHuntScoreLogicDetail("mj-arena-itazuke", "MJアリーナ板付店");
  assert.equal(detail.key, "mj-arena-itazuke");
  assert.equal(detail.name, "MJアリーナ板付式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const meRows = buildStoreMachineEvaluationSettings("MJアリーナ板付店", [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "Lスマスロ北斗の拳",
  ]);
  const neo = meRows.find((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(neo?.defaultLogicKey, "mj-itazuke-neo-aim");
  assert.equal(meRows.filter((r) => r.defaultLogicKey).length, 1);
});

test("MJアリーナ板付式の4カテゴリ判別・14日空白リセット・単機種==複数機種・単日90暦日切出し完全一致を検証する", () => {
  assert.equal(classifyMjArenaItazukeMachineCategory("マイジャグラーVI"), "juggler");
  assert.equal(classifyMjArenaItazukeMachineCategory("沖ドキ！ＧＯＬＤ-30"), "okislo");
  assert.equal(classifyMjArenaItazukeMachineCategory("SHAKE BONUS TRIGGER"), "other_a");
  assert.equal(classifyMjArenaItazukeMachineCategory("Lスマスロ北斗の拳"), "at_smaslo");

  const dates = generateDates("2026-01-01", 110);
  const jugRows = [];
  const atRows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    // 台301は 15日以上の空白ギャップを挟む
    if (i < 60 || i >= 80) {
      jugRows.push(buildRow(d, 301, "ゴーゴージャグラー３", i < 60 ? -2000 : 100, 4500, 14, 14));
    }
    jugRows.push(buildRow(d, 302, "ゴーゴージャグラー３", -800, 4500, 11, 13));
    atRows.push(
      buildRow(d, 401, "Lスマスロ北斗の拳", -1200, 5000, 35, 18),
      buildRow(d, 402, "Lスマスロ北斗の拳", i === 109 ? 3000 : 400, 5000, 45, 10),
    );
  }
  const allRows = [...jugRows, ...atRows];
  const targetDate = dates[109];
  const sliceStart = dates[109 - 89];

  const fullAt = buildHuntScoreSnapshots(atRows, allRows, "MJアリーナ板付店", "mj-arena-itazuke", "minrepo", {
    includeMachineEvaluationMetrics: false,
  }).find((s) => s.baseDate === targetDate);
  const mixed = buildHuntScoreSnapshots(allRows, allRows, "MJアリーナ板付店", "mj-arena-itazuke", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const sliced = buildHuntScoreSnapshots(
    allRows.filter((r) => r.target_date >= sliceStart),
    allRows.filter((r) => r.target_date >= sliceStart),
    "MJアリーナ板付店",
    "mj-arena-itazuke",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  assert.deepEqual(
    mixed.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    sliced.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  for (const r of fullAt.rows) {
    const m = mixed.rows.find((x) => x.machineName === r.machineName && x.slotNumber === r.slotNumber);
    assert.equal(m.huntScore, r.huntScore);
  }
  // 401は深沈み+高RB初当たりで402（前日+3000枚）より高得点
  const r401 = fullAt.rows.find((r) => r.slotNumber === "401");
  const r402 = fullAt.rows.find((r) => r.slotNumber === "402");
  assert.ok(r401.huntScore > r402.huntScore);
});
