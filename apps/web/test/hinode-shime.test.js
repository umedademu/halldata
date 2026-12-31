import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  HINODE_SHIME_LOGIC_KEY,
  getHinodeShimeMachineCategory,
  isHinodeShimeSignOnlyMachineDay,
} from "../lib/store-common-logics/hinode-shime.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb, rb, extra = {} }) {
  return {
    machine_name: machineName,
    target_date: targetDate,
    slot_number: String(slotNumber),
    difference_value: diff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
    ...extra,
  };
}

function buildDates(startDate, count) {
  const startMs = Date.parse(`${startDate}T00:00:00.000Z`);
  return Array.from({ length: count }, (_, i) =>
    new Date(startMs + i * 86400000).toISOString().slice(0, 10),
  );
}

test("HINODE志免店の既定共通ロジックがHINODE志免式に設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("HINODE志免店"), HINODE_SHIME_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("ヒノデ志免店"), HINODE_SHIME_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(HINODE_SHIME_LOGIC_KEY);
  assert.equal(detail.key, "hinode-shime");
  assert.equal(detail.name, "HINODE志免式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "hinode-shime" && o.name === "HINODE志免式"));

  assert.equal(getHinodeShimeMachineCategory("ネオアイムジャグラーEX"), "juggler");
  assert.equal(getHinodeShimeMachineCategory("沖ドキ!ゴージャス 30Φ"), "okidoki");
  assert.equal(getHinodeShimeMachineCategory("パチスロ　ケロット４"), "atype");
  assert.equal(getHinodeShimeMachineCategory("スマスロ ハナビ"), "atype");
  assert.equal(getHinodeShimeMachineCategory("スマスロモンキーターンV"), "at");

  assert.equal(
    isHinodeShimeSignOnlyMachineDay([
      { games_count: 2500, difference_value: -1 },
      { games_count: 2800, difference_value: 1 },
    ]),
    true,
  );
  assert.equal(
    isHinodeShimeSignOnlyMachineDay([
      { games_count: 2500, difference_value: 0 },
      { games_count: 2800, difference_value: 0 },
    ]),
    true,
  );
});

test("HINODE志免式は4分野分岐・14暦日超空白リセット・符号日退避不変・履歴5日未満上限50・単機種==混在・単日90暦日切出し一致を満たす", () => {
  const preDates = buildDates("2026-01-01", 20);
  const postDates = buildDates("2026-03-01", 95);
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const okiRows = [];
  const atRows = [];
  const atypeRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isSign = i >= allDates.length - 15;
    const isPre = i < preDates.length;

    jugRows.push(
      createRow("マイジャグラーV", dt, 801, {
        diff: isPre ? 2000 : isSign ? -1 : -900,
        games: 4000,
        bb: 9,
        rb: 11,
        extra: isSign ? { bonus_difference_value: -850 } : {},
      }),
      createRow("マイジャグラーV", dt, 802, {
        diff: isPre ? -2000 : isSign ? 1 : 1200,
        games: 4500,
        bb: 22,
        rb: 16,
        extra: isSign ? { bonus_difference_value: 1100 } : {},
      }),
    );

    okiRows.push(
      createRow("沖ドキ!ゴージャス 30Φ", dt, 901, {
        diff: isSign ? -1 : -1600,
        games: isSign ? 2100 : 3200,
        bb: 6,
        rb: 4,
      }),
      createRow("沖ドキ!ゴージャス 30Φ", dt, 902, {
        diff: isSign ? 1 : 1800,
        games: isSign ? 2200 : 3200,
        bb: 18,
        rb: 10,
      }),
    );

    atRows.push(
      createRow("スマスロモンキーターンV", dt, 1001, {
        diff: isSign ? -1 : -2000,
        games: isSign ? 2400 : 3800,
        bb: 10,
        rb: 4,
      }),
      createRow("スマスロモンキーターンV", dt, 1002, {
        diff: isSign ? 1 : 2200,
        games: isSign ? 1800 : 3400,
        bb: 22,
        rb: 8,
      }),
    );

    atypeRows.push(
      createRow("スマスロ ハナビ", dt, 1101, {
        diff: isSign ? -1 : -700,
        games: 2200,
        bb: 5,
        rb: 6,
      }),
      createRow("スマスロ ハナビ", dt, 1102, {
        diff: isSign ? 1 : 800,
        games: 3800,
        bb: 16,
        rb: 12,
      }),
    );
  }

  // 14暦日超空白リセット + 履歴5日未満上限50
  const postDay2 = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { targetDate: postDates[1], includeMachineEvaluationMetrics: false },
  )[0];
  assert.ok(postDay2.rows.every((r) => r.huntScore <= 50));

  const postOnlyDay2 = buildHuntScoreSnapshots(
    jugRows.filter((r) => r.target_date >= postDates[0]),
    jugRows.filter((r) => r.target_date >= postDates[0]),
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { targetDate: postDates[1], includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    postDay2.rows.map((r) => [r.slotNumber, r.huntScore]),
    postOnlyDay2.rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // プレースホルダ退避不変 & 単日90暦日切出し & 単機種==混在完全一致
  const mixed = [...jugRows, ...okiRows, ...atRows, ...atypeRows];
  const fallbackMixed = mixed.map((r) =>
    r.machine_name === "マイジャグラーV" && Math.abs(r.difference_value) === 1
      ? { ...r, raw_difference_value: r.difference_value, difference_value: null }
      : r,
  );
  const fullTarget = buildHuntScoreSnapshots(
    mixed,
    mixed,
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  ).find((s) => s.baseDate === targetDate);
  const fallbackTarget = buildHuntScoreSnapshots(
    fallbackMixed,
    fallbackMixed,
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    fallbackTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  const cutoffDate = new Date(Date.parse(`${targetDate}T00:00:00.000Z`) - 89 * 86400000)
    .toISOString()
    .slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(
    sliced,
    sliced,
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const singleOki = buildHuntScoreSnapshots(
    okiRows,
    okiRows,
    "HINODE志免店",
    HINODE_SHIME_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows
      .filter((r) => r.machineName === "沖ドキ!ゴージャス 30Φ")
      .map((r) => [r.slotNumber, r.huntScore]),
    singleOki.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.equal(singleOki.rows[0].slotNumber, "901");
  assert.ok(singleOki.rows[0].huntScore > singleOki.rows[1].huntScore);
});
