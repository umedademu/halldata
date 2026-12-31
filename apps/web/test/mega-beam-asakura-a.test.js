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
  MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
  classifyMegaBeamAsakuraAMode,
  isMegaBeamAsakuraASignOnlyMachineDay,
} from "../lib/store-common-logics/mega-beam-asakura-a.js";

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

test("メガビーム朝倉999の既定共通ロジック設定と崩壊旧専用3店舗(メガビーム朝倉・キング2・那珂川キング本店)の既定解除を検証する", () => {
  assert.equal(getDefaultHuntScoreLogicKey("メガビーム朝倉999"), MEGA_BEAM_ASAKURA_A_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("メガビーム朝倉９９９"), MEGA_BEAM_ASAKURA_A_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(MEGA_BEAM_ASAKURA_A_LOGIC_KEY);
  assert.equal(detail.key, "mega-beam-asakura-a");
  assert.equal(detail.name, "メガビーム朝倉式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "mega-beam-asakura-a" && o.name === "メガビーム朝倉式"));

  assert.equal(classifyMegaBeamAsakuraAMode("ネオアイムジャグラーEX"), "juggler");
  assert.equal(classifyMegaBeamAsakuraAMode("新ハナビ"), "atype");
  assert.equal(classifyMegaBeamAsakuraAMode("パチスロ　ディスクアップ２"), "atype");
  assert.equal(classifyMegaBeamAsakuraAMode("L東京喰種"), "at");
  assert.equal(classifyMegaBeamAsakuraAMode("キングハナハナ"), "at");

  // 因果的符号日判定
  assert.equal(
    isMegaBeamAsakuraASignOnlyMachineDay([
      { games_count: 2500, difference_value: -1 },
      { games_count: 3200, difference_value: 1 },
    ]),
    true,
  );
  assert.equal(
    isMegaBeamAsakuraASignOnlyMachineDay([
      { games_count: 2500, difference_value: -150 },
      { games_count: 3200, difference_value: 300 },
    ]),
    false,
  );

  // 非推奨旧専用ロジックの既定解除（メガビーム朝倉・キング2・那珂川キング本店）
  for (const storeName of ["メガビーム朝倉999", "キング2", "那珂川キング本店"]) {
    const meSettings = buildStoreMachineEvaluationSettings(storeName, ["ネオアイムジャグラーEX"]);
    assert.equal(meSettings.length, 1);
    assert.equal(meSettings[0].defaultLogicKey, "", `${storeName} の旧専用既定が解除されていること`);
    assert.equal(meSettings[0].logicKey, "");
  }
});

test("メガビーム朝倉式は3モード分岐・10暦日超空白リセット・符号日退避不変・単機種==混在・単日90暦日切出し一致を満たす", () => {
  const preDates = buildDates("2026-01-01", 20);
  const postDates = buildDates("2026-02-10", 95);
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const atRows = [];
  const atypeRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isLastTen = i >= allDates.length - 10; // 勝敗符号のみ期間を模擬
    const isLastThree = i >= allDates.length - 3;

    // ジャグラー: 1001が低稼働・低ボナ・連敗、1002が高稼働・連勝
    jugRows.push(
      createRow("ネオアイムジャグラーEX", dt, 1001, {
        diff: isLastTen ? -1 : -800,
        games: isLastThree ? 600 : 2800,
        bb: isLastThree ? 1 : 10,
        rb: isLastThree ? 1 : 8,
        extra: isLastTen ? { bonus_difference_value: -700 } : {},
      }),
      createRow("ネオアイムジャグラーEX", dt, 1002, {
        diff: isLastTen ? 1 : 1200,
        games: 4800,
        bb: 20,
        rb: 19,
        extra: isLastTen ? { bonus_difference_value: 1100 } : {},
      }),
    );

    // AT: 2001が14日健全・5日高稼働・前日控えめ、2002が14日大沈み・前日大勝
    atRows.push(
      createRow("L東京喰種", dt, 2001, {
        diff: isLastTen ? (i === allDates.length - 1 ? -1 : 1) : i === allDates.length - 1 ? -200 : 400,
        games: 4200,
        bb: 14,
        rb: 12,
      }),
      createRow("L東京喰種", dt, 2002, {
        diff: isLastTen ? (i === allDates.length - 1 ? 1 : -1) : i === allDates.length - 1 ? 2600 : -600,
        games: 1800,
        bb: 8,
        rb: 6,
      }),
    );

    // その他Aタイプ: 3001が高稼働・高RB継続、3002が低稼働
    atypeRows.push(
      createRow("新ハナビ", dt, 3001, {
        diff: isLastTen ? 1 : 500,
        games: 5200,
        bb: 18,
        rb: 16,
      }),
      createRow("新ハナビ", dt, 3002, {
        diff: isLastTen ? -1 : -400,
        games: 800,
        bb: 2,
        rb: 1,
      }),
    );
  }

  // 空白直後の2日目までは履歴3日未満で除外されること
  const day2Snap = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "メガビーム朝倉999",
    MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
    "minrepo",
    { targetDate: postDates[1], includeMachineEvaluationMetrics: false },
  );
  assert.equal(day2Snap.length, 0);

  // プレースホルダ退避（difference_value=null & raw_difference_value=±1）しても完全一致
  const mixed = [...jugRows, ...atRows, ...atypeRows];
  const fallbackMixed = mixed.map((r) =>
    r.machine_name === "ネオアイムジャグラーEX" && Math.abs(r.difference_value) === 1
      ? { ...r, raw_difference_value: r.difference_value, difference_value: null }
      : r,
  );
  const fullTarget = buildHuntScoreSnapshots(
    mixed,
    mixed,
    "メガビーム朝倉999",
    MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  ).find((s) => s.baseDate === targetDate);
  const fallbackTarget = buildHuntScoreSnapshots(
    fallbackMixed,
    fallbackMixed,
    "メガビーム朝倉999",
    MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    fallbackTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 単日90暦日切出し & 単機種==混在完全一致
  const cutoffDate = new Date(Date.parse(`${targetDate}T00:00:00.000Z`) - 89 * 86400000)
    .toISOString()
    .slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(
    sliced,
    sliced,
    "メガビーム朝倉999",
    MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const singleJug = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "メガビーム朝倉999",
    MEGA_BEAM_ASAKURA_A_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows
      .filter((r) => r.machineName === "ネオアイムジャグラーEX")
      .map((r) => [r.slotNumber, r.huntScore]),
    singleJug.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.equal(singleJug.rows[0].slotNumber, "1001");
  assert.ok(singleJug.rows[0].huntScore > singleJug.rows[1].huntScore);
});
