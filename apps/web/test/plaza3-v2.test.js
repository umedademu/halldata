import test from "node:test";
import assert from "node:assert/strict";

import {
  attachHuntScores,
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import {
  PLAZA3_V2_LOGIC_KEY,
  getPlaza3V2MachineCategory,
} from "../lib/store-common-logics/plaza3-v2.js";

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

test("プラザ3の既定共通ロジックがプラザ3式v2へ昇格しネオアイム専用スポット式も維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ3"), PLAZA3_V2_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("プラザ３"), PLAZA3_V2_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA3"), PLAZA3_V2_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(PLAZA3_V2_LOGIC_KEY);
  assert.equal(detail.key, "plaza3-v2");
  assert.equal(detail.name, "プラザ3式v2");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "plaza3-v2" && o.name === "プラザ3式v2"));
  assert.ok(options.some((o) => o.key === "plaza3" && o.name === "プラザ3式"));

  assert.equal(getPlaza3V2MachineCategory("マイジャグラーV"), "juggler");
  assert.equal(getPlaza3V2MachineCategory("L東京喰種"), "smaslo_at");
  assert.equal(getPlaza3V2MachineCategory("沖ドキ！ＢＬＡＣＫ"), "okislo");
  assert.equal(getPlaza3V2MachineCategory("新ハナビ"), "other_a");

  const meSettings = buildStoreMachineEvaluationSettings("プラザ3", ["ネオアイムジャグラーEX"]);
  assert.equal(meSettings[0].defaultLogicKey, "plaza3-neo-aim");
});

test("プラザ3式v2は4モード分岐・10暦日超空白リセット・単機種==混在・単日90暦日切出し一致・attachHuntScores動的機種補完を満たす", () => {
  const preDates = buildDates("2026-01-01", 25);
  const postDates = buildDates("2026-02-10", 95);
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const atRows = [];
  const okiRows = [];
  const oaRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isLast = i === allDates.length - 1;
    const isPre = i < preDates.length;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", dt, 601, {
        diff: isPre ? 3000 : isLast ? -2800 : -400,
        games: 4200,
        bb: isLast ? 7 : 14,
        rb: isLast ? 7 : 12,
      }),
      createRow("ネオアイムジャグラーEX", dt, 602, {
        diff: isPre ? -3000 : isLast ? 2400 : 300,
        games: 5000,
        bb: 22,
        rb: 18,
      }),
    );

    atRows.push(
      createRow("L東京喰種", dt, 801, {
        diff: isLast ? -5200 : -200,
        games: 4800,
        bb: 0,
        rb: 14,
      }),
      createRow("L東京喰種", dt, 802, {
        diff: isLast ? 3500 : 200,
        games: 4800,
        bb: 0,
        rb: 24,
      }),
    );

    okiRows.push(
      createRow("沖ドキ!ゴージャス 30Φ", dt, 701, {
        diff: isLast ? -3200 : -300,
        games: 3500,
        bb: 8,
        rb: 5,
      }),
      createRow("沖ドキ!ゴージャス 30Φ", dt, 702, {
        diff: isLast ? 3100 : 300,
        games: 3500,
        bb: 20,
        rb: 12,
      }),
    );

    // その他Aタイプは稼働＋7日プラス継続を高評価
    oaRows.push(
      createRow("新ハナビ", dt, 901, {
        diff: 450,
        games: 5800,
        bb: 20,
        rb: 18,
      }),
      createRow("新ハナビ", dt, 902, {
        diff: -450,
        games: 1200,
        bb: 2,
        rb: 2,
      }),
    );
  }

  // 10暦日超空白リセット確認（ジャグラー空白直後）
  const gapCheckDate = postDates[1];
  const fullGap = buildHuntScoreSnapshots(jugRows, jugRows, "プラザ3", PLAZA3_V2_LOGIC_KEY, "minrepo", {
    targetDate: gapCheckDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const postOnlyGap = buildHuntScoreSnapshots(
    jugRows.filter((r) => r.target_date >= postDates[0]),
    jugRows.filter((r) => r.target_date >= postDates[0]),
    "プラザ3",
    PLAZA3_V2_LOGIC_KEY,
    "minrepo",
    { targetDate: gapCheckDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.deepEqual(
    fullGap.rows.map((r) => [r.slotNumber, r.huntScore]),
    postOnlyGap.rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // 単日90暦日切出し & 単機種==混在完全一致
  const mixed = [...jugRows, ...atRows, ...okiRows, ...oaRows];
  const fullTarget = buildHuntScoreSnapshots(mixed, mixed, "プラザ3", PLAZA3_V2_LOGIC_KEY, "minrepo", {
    includeMachineEvaluationMetrics: false,
  }).find((s) => s.baseDate === targetDate);
  const cutoffDate = new Date(Date.parse(`${targetDate}T00:00:00.000Z`) - 89 * 86400000)
    .toISOString()
    .slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(sliced, sliced, "プラザ3", PLAZA3_V2_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const singleOa = buildHuntScoreSnapshots(oaRows, oaRows, "プラザ3", PLAZA3_V2_LOGIC_KEY, "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows.filter((r) => r.machineName === "新ハナビ").map((r) => [r.slotNumber, r.huntScore]),
    singleOa.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.equal(singleOa.rows[0].slotNumber, "901");
  assert.ok(singleOa.rows[0].huntScore > singleOa.rows[1].huntScore);

  // attachHuntScores がスペース入りの動的未登録機種にも hunt_score を正しく付与すること
  const dynamicRows = buildDates("2026-06-01", 5).map((dt) =>
    createRow("Lテスト 動的機種 X", dt, 501, { diff: -1500, games: 4000, bb: 8, rb: 6 }),
  );
  attachHuntScores(dynamicRows, dynamicRows, "プラザ3", PLAZA3_V2_LOGIC_KEY, "minrepo");
  assert.ok(Number.isFinite(dynamicRows.at(-1).hunt_score));
});
