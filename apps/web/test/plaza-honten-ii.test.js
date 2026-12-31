import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import {
  classifyPlazaHontenIIMode,
  isPlazaHontenIIPureAtMachine,
} from "../lib/store-common-logics/plaza-honten-ii.js";

function makeRow(machineName, date, slotNumber, { diff = -500, games = 4000, bb = 14, rb = 10 } = {}) {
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

test("プラザ本店IIの既定共通ロジックがプラザ本店II式へ切り替わり崩壊旧ネオアイム既定解除・未登録機種補完が反映されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ本店II"), "plaza-honten-ii");
  assert.equal(getDefaultHuntScoreLogicKey("プラザ本店Ⅱ"), "plaza-honten-ii");

  const detail = getHuntScoreLogicDetail("plaza-honten-ii");
  assert.equal(detail.key, "plaza-honten-ii");
  assert.equal(detail.name, "プラザ本店II式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((opt) => opt.key === "plaza-honten-ii"));

  // 崩壊した旧ネオアイム専用(v1)の既定割当が解除され共通式一本化されている
  const meSettings = buildStoreMachineEvaluationSettings("プラザ本店II", ["ネオアイムジャグラーEX"]);
  assert.equal(meSettings.length, 1);
  assert.equal(meSettings[0].defaultLogicKey, "");
  assert.equal(meSettings[0].logicKey, "");

  // 静的対象漏れ機種が補完されている
  for (const m of [
    "チバリヨ2",
    "戦国コレクション6",
    "スマスロ魔女と野獣",
    "スマスロ ラグナドール",
    "L牙狼 闇を照らす者",
    "スロット ワールドダイスター",
    "スマスロ快盗天使ツインエンジェル2",
    "スマスロ スーパーブラックジャック",
    "Lソードアート・オンライン オルタナティブ ガンゲイル・オンライン",
  ]) {
    assert.equal(isHuntScoreTargetMachine(m, "プラザ本店II"), true, `${m} が対象機種に含まれる`);
  }

  // 3モード自動分岐と純AT判定
  assert.equal(classifyPlazaHontenIIMode("マイジャグラーVI"), "juggler");
  assert.equal(classifyPlazaHontenIIMode("沖ドキ!ゴージャス 30Φ"), "okislo_at");
  assert.equal(classifyPlazaHontenIIMode("チバリヨ2"), "okislo_at");
  assert.equal(classifyPlazaHontenIIMode("L東京喰種"), "at");
  assert.equal(isPlazaHontenIIPureAtMachine("L東京喰種"), true);
  assert.equal(isPlazaHontenIIPureAtMachine("キングハナハナ"), false);
  assert.equal(isPlazaHontenIIPureAtMachine("スマスロ ハナビ"), false);
});

test("プラザ本店II式は14日空白リセット・単機種==複数機種混在・単日90暦日切出し完全一致を満たす", () => {
  const jugRows = [];
  const okiRows = [];
  const atRows = [];
  const dates = [];
  // 前半10日 + 20日空白 + 後半100日
  for (let i = 0; i < 10; i += 1) dates.push(addDays("2026-01-01", i));
  for (let i = 0; i < 100; i += 1) dates.push(addDays("2026-02-01", i));

  for (let idx = 0; idx < dates.length; idx += 1) {
    const d = dates[idx];
    const isPreGap = idx < 10;
    // ジャグラー: 低露出(101) vs 過熱高稼働(102)
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 101, { diff: isPreGap ? 2000 : -600, games: 1200, bb: 4, rb: 3 }));
    jugRows.push(makeRow("ネオアイムジャグラーEX", d, 102, { diff: 500, games: 6800, bb: 26, rb: 22 }));
    // 沖ドキ30φ: 高稼働凹み(201) vs 大勝ち(202)
    okiRows.push(makeRow("沖ドキ!ゴージャス 30Φ", d, 201, { diff: -2200, games: 5200, bb: 14, rb: 10 }));
    okiRows.push(makeRow("沖ドキ!ゴージャス 30Φ", d, 202, { diff: 3800, games: 4200, bb: 32, rb: 18 }));
    // 純AT: 凹み連敗＋初当たり良不発(301) vs 大勝ち(302)
    atRows.push(makeRow("L東京喰種", d, 301, { diff: -2400, games: 5400, bb: 12, rb: 24 }));
    atRows.push(makeRow("L東京喰種", d, 302, { diff: 4200, games: 5000, bb: 28, rb: 12 }));
  }

  const allRows = [...jugRows, ...okiRows, ...atRows];
  const targetDate = dates[dates.length - 1];
  const postGapDate = "2026-02-01";

  // 14日超空白直後: ジャグラー台履歴が完全リセットされ前半除外単独実行と一致（AT/沖ドキは60暦日ベースライン保持）
  const fullPostGap = buildHuntScoreSnapshots(allRows, allRows, "プラザ本店II", "plaza-honten-ii", "minrepo", {
    targetDate: postGapDate,
    includeMachineEvaluationMetrics: false,
  });
  const afterGapOnly = allRows.filter((r) => r.target_date >= postGapDate);
  const isolatedPostGap = buildHuntScoreSnapshots(afterGapOnly, afterGapOnly, "プラザ本店II", "plaza-honten-ii", "minrepo", {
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
  const fullAll = buildHuntScoreSnapshots(allRows, allRows, "プラザ本店II", "plaza-honten-ii", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const singleJug = buildHuntScoreSnapshots(jugRows, jugRows, "プラザ本店II", "plaza-honten-ii", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  const sliceStart = addDays(targetDate, -89);
  const slicedRows = allRows.filter((r) => r.target_date >= sliceStart && r.target_date <= targetDate);
  const slicedAll = buildHuntScoreSnapshots(slicedRows, slicedRows, "プラザ本店II", "plaza-honten-ii", "actual", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });

  const jugInMixed = fullAll[0].rows
    .filter((r) => r.machineName === "ネオアイムジャグラーEX")
    .map((r) => [r.slotNumber, r.huntScore]);
  assert.deepEqual(
    jugInMixed,
    singleJug[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    slicedAll[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 狙い方向チェック（低露出ジャグ101 > 過熱102、凹み沖ドキ201 > 大勝ち202、凹みAT301 > 大勝ち302）
  const scoreMap = new Map(fullAll[0].rows.map((r) => [`${r.machineName}:${r.slotNumber}`, r.huntScore]));
  assert.ok(scoreMap.get("ネオアイムジャグラーEX:101") > scoreMap.get("ネオアイムジャグラーEX:102"));
  assert.ok(scoreMap.get("沖ドキ!ゴージャス 30Φ:201") > scoreMap.get("沖ドキ!ゴージャス 30Φ:202"));
  assert.ok(scoreMap.get("L東京喰種:301") > scoreMap.get("L東京喰種:302"));
});
