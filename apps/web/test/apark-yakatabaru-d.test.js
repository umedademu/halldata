import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import {
  APARK_YAKATABARU_D_LOGIC_KEY,
  buildAparkYakatabaruDBlockPositionMap,
  classifyAparkYakatabaruDMode,
} from "../lib/store-common-logics/apark-yakatabaru-d.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb, rb }) {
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

function buildDates(startDate, count) {
  const startMs = Date.parse(`${startDate}T00:00:00.000Z`);
  return Array.from({ length: count }, (_, i) =>
    new Date(startMs + i * 86400000).toISOString().slice(0, 10),
  );
}

test("A-PARK屋形原の既定共通ロジックがAパーク屋形原式Dへ昇格し機種別専用は2機種のみ維持される", () => {
  assert.equal(getDefaultHuntScoreLogicKey("A-PARK屋形原"), APARK_YAKATABARU_D_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("Aパーク屋形原店"), APARK_YAKATABARU_D_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(APARK_YAKATABARU_D_LOGIC_KEY);
  assert.equal(detail.key, "apark-yakatabaru-d");
  assert.equal(detail.name, "Aパーク屋形原式D");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "apark-yakatabaru-d" && o.name === "Aパーク屋形原式D"));
  assert.ok(options.some((o) => o.key === "apark-yakatabaru-c"));

  // 3モード自動分岐
  assert.equal(classifyAparkYakatabaruDMode("ネオアイムジャグラーEX"), "juggler");
  assert.equal(classifyAparkYakatabaruDMode("L東京喰種"), "at");
  assert.equal(classifyAparkYakatabaruDMode("沖ドキ！ＧＯＬＤ-30"), "mid_sink");
  assert.equal(classifyAparkYakatabaruDMode("スマスロ ハナビ"), "mid_sink");

  // 4・9欠番考慮の物理ブロック（683と685、688と690は連続、681と691が角台）
  const posMap = buildAparkYakatabaruDBlockPositionMap([681, 682, 683, 685, 686, 687, 688, 690, 691]);
  assert.equal(posMap.get("681"), "corner");
  assert.equal(posMap.get("682"), "corner2");
  assert.equal(posMap.get("683"), "inner");
  assert.equal(posMap.get("685"), "inner");
  assert.equal(posMap.get("688"), "inner");
  assert.equal(posMap.get("690"), "corner2");
  assert.equal(posMap.get("691"), "corner");

  // 機種別専用: マイV・ウルトラミラクルのみ維持、ネオアイム・ファンキー2・ハッピーVIIIは既定解除
  const meSettings = buildStoreMachineEvaluationSettings("A-PARK屋形原", [
    "マイジャグラーV",
    "ウルトラミラクルジャグラー",
    "ネオアイムジャグラーEX",
    "ファンキージャグラー２ＫＴ",
    "ハッピージャグラーＶＩＩＩ",
  ]);
  const byMachine = new Map(meSettings.map((s) => [s.machineName, s.defaultLogicKey]));
  assert.equal(byMachine.get("マイジャグラーV"), "apark-yakatabaru-my");
  assert.equal(byMachine.get("ウルトラミラクルジャグラー"), "apark-yakatabaru-ultra-miracle");
  assert.equal(byMachine.get("ネオアイムジャグラーEX"), "");
  assert.equal(byMachine.get("ファンキージャグラー２ＫＴ"), "");
  assert.equal(byMachine.get("ハッピージャグラーＶＩＩＩ"), "");
});

test("Aパーク屋形原式Dは4/9物理角回避・10暦日超空白リセット・単機種==混在・単日90暦日切出し完全一致を満たす", () => {
  const preDates = buildDates("2026-01-01", 30);
  const postDates = buildDates("2026-02-15", 80); // 15日以上の空白ギャップ
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const atRows = [];
  const okiRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isPre = i < preDates.length;
    const isLastFive = i >= allDates.length - 5;

    // 4/9欠番ブロック: 681(角), 682(角2), 683(内), 685(内), 686(角2), 687(角)
    // 681(角)と683(内)を全く同じ履歴にして角回避 -4pt を検証
    for (const sl of [681, 682, 683, 685, 686, 687]) {
      const sameHot = sl === 681 || sl === 683;
      jugRows.push(
        createRow("ネオアイムジャグラーEX", dt, sl, {
          diff: isPre ? (sameHot ? 2000 : -2000) : sameHot && isLastFive ? -900 : 300,
          games: sameHot && isLastFive ? 3400 : 4800,
          bb: sameHot && isLastFive ? 8 : 18,
          rb: sameHot && isLastFive ? 7 : 15,
        }),
      );
    }

    atRows.push(
      createRow("L東京喰種", dt, 801, {
        diff: isLastFive ? -1800 : 500,
        games: 4200,
        bb: 12,
        rb: 10,
      }),
      createRow("L東京喰種", dt, 802, {
        diff: isLastFive ? 2200 : -200,
        games: 4500,
        bb: 20,
        rb: 16,
      }),
    );

    okiRows.push(
      createRow("沖ドキ！ＧＯＬＤ-30", dt, 901, {
        diff: isLastFive ? -1200 : -100,
        games: 3000,
        bb: 9,
        rb: 5,
      }),
      createRow("沖ドキ！ＧＯＬＤ-30", dt, 902, {
        diff: isLastFive ? 1500 : 100,
        games: 3000,
        bb: 15,
        rb: 9,
      }),
    );
  }

  // 10暦日超空白リセット: 空白後のみの実行と完全一致
  const fullJug = buildHuntScoreSnapshots(jugRows, jugRows, "A-PARK屋形原", APARK_YAKATABARU_D_LOGIC_KEY, "minrepo", {
    targetDate: postDates[2],
    includeMachineEvaluationMetrics: false,
  })[0];
  const postOnlyJug = buildHuntScoreSnapshots(
    jugRows.filter((r) => r.target_date >= postDates[0]),
    jugRows.filter((r) => r.target_date >= postDates[0]),
    "A-PARK屋形原",
    APARK_YAKATABARU_D_LOGIC_KEY,
    "minrepo",
    { targetDate: postDates[2], includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    fullJug.rows.map((r) => [r.slotNumber, r.huntScore]),
    postOnlyJug.rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // 物理角回避(-4pt): 同履歴の 683(内) > 681(角) ちょうど4点差
  const targetJug = buildHuntScoreSnapshots(jugRows, jugRows, "A-PARK屋形原", APARK_YAKATABARU_D_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const jugMap = new Map(targetJug.rows.map((r) => [r.slotNumber, r.huntScore]));
  assert.equal(jugMap.get("683") - jugMap.get("681"), 4);

  // 単機種 vs 複数機種混在 & 単日90暦日切出し完全一致
  const mixed = [...jugRows, ...atRows, ...okiRows];
  const fullMixed = buildHuntScoreSnapshots(mixed, mixed, "A-PARK屋形原", APARK_YAKATABARU_D_LOGIC_KEY, "minrepo", {
    includeMachineEvaluationMetrics: false,
  }).find((s) => s.baseDate === targetDate);
  const cutoffMs = Date.parse(`${targetDate}T00:00:00.000Z`) - 89 * 86400000;
  const cutoffDate = new Date(cutoffMs).toISOString().slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(sliced, sliced, "A-PARK屋形原", APARK_YAKATABARU_D_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const singleAt = buildHuntScoreSnapshots(atRows, atRows, "A-PARK屋形原", APARK_YAKATABARU_D_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.deepEqual(
    fullMixed.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullMixed.rows.filter((r) => r.machineName === "L東京喰種").map((r) => [r.slotNumber, r.huntScore]),
    singleAt.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});
