import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  TAMAYA_222_NAKAO_LOGIC_KEY,
  classifyTamaya222NakaoMode,
} from "../lib/store-common-logics/tamaya-222-nakao.js";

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

test("SLOT玉屋222中尾の既定共通ロジックがSLOT玉屋222中尾式に設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("SLOT玉屋222中尾"), TAMAYA_222_NAKAO_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("玉屋中尾店"), TAMAYA_222_NAKAO_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(TAMAYA_222_NAKAO_LOGIC_KEY);
  assert.equal(detail.key, "tamaya-222-nakao");
  assert.equal(detail.name, "SLOT玉屋222中尾式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "tamaya-222-nakao" && o.name === "SLOT玉屋222中尾式"));

  assert.equal(classifyTamaya222NakaoMode("ネオアイムジャグラーEX"), "juggler");
  assert.equal(classifyTamaya222NakaoMode("スマスロ ハナビ"), "juggler");
  assert.equal(classifyTamaya222NakaoMode("L東京喰種"), "at");
  assert.equal(classifyTamaya222NakaoMode("沖ドキ！ＧＯＬＤ-30"), "at");
});

test("SLOT玉屋222中尾式は10暦日超空白リセット・単機種==混在・単日90暦日切出し完全一致を満たす", () => {
  const preDates = buildDates("2026-01-01", 30);
  const postDates = buildDates("2026-02-20", 95);
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const atRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isPre = i < preDates.length;
    const isLastThree = i >= allDates.length - 3;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", dt, 10, {
        diff: isPre ? 2500 : isLastThree ? -1100 : -300,
        games: isLastThree ? 1200 : 3200,
        bb: isLastThree ? 2 : 10,
        rb: isLastThree ? 2 : 8,
      }),
      createRow("ネオアイムジャグラーEX", dt, 11, {
        diff: isPre ? -2500 : isLastThree ? 1400 : 400,
        games: 5800,
        bb: 24,
        rb: 22,
      }),
    );

    atRows.push(
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", dt, 60, {
        diff: isPre ? 3000 : isLastThree ? -1800 : -200,
        games: 4600,
        bb: 18,
        rb: 8,
      }),
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", dt, 61, {
        diff: isPre ? -3000 : isLastThree ? 2200 : 300,
        games: 900,
        bb: 10,
        rb: 5,
      }),
    );
  }

  // 10暦日超空白リセット（ジャグ・ATともに空白後単独実行と完全一致）
  const checkGapDate = postDates[4];
  const mixed = [...jugRows, ...atRows];
  const fullAtGap = buildHuntScoreSnapshots(mixed, mixed, "SLOT玉屋222中尾", TAMAYA_222_NAKAO_LOGIC_KEY, "minrepo", {
    targetDate: checkGapDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const postOnlyAtGap = buildHuntScoreSnapshots(
    mixed.filter((r) => r.target_date >= postDates[0]),
    mixed.filter((r) => r.target_date >= postDates[0]),
    "SLOT玉屋222中尾",
    TAMAYA_222_NAKAO_LOGIC_KEY,
    "minrepo",
    { targetDate: checkGapDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    fullAtGap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    postOnlyAtGap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 単日90暦日切出し & 単機種==混在完全一致
  const fullTarget = buildHuntScoreSnapshots(mixed, mixed, "SLOT玉屋222中尾", TAMAYA_222_NAKAO_LOGIC_KEY, "minrepo", {
    includeMachineEvaluationMetrics: false,
  }).find((s) => s.baseDate === targetDate);
  const cutoffDate = new Date(Date.parse(`${targetDate}T00:00:00.000Z`) - 89 * 86400000)
    .toISOString()
    .slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(sliced, sliced, "SLOT玉屋222中尾", TAMAYA_222_NAKAO_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const singleAt = buildHuntScoreSnapshots(atRows, atRows, "SLOT玉屋222中尾", TAMAYA_222_NAKAO_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows
      .filter((r) => r.machineName === "スマスロ 甲鉄城のカバネリ 海門決戦")
      .map((r) => [r.slotNumber, r.huntScore]),
    singleAt.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.equal(singleAt.rows[0].slotNumber, "60");
  assert.ok(singleAt.rows[0].huntScore > singleAt.rows[1].huntScore);
});
