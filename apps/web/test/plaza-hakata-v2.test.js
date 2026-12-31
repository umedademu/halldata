import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  PLAZA_HAKATA_V2_LOGIC_KEY,
  PLAZA_HAKATA_V2_LOGIC_NAME,
  calculatePlazaHakataV2HuntScore,
  isPlazaHakataV2RbMachine,
} from "../lib/store-common-logics/plaza-hakata-v2.js";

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

test("プラザ博多式が選択肢として維持されており既定はプラザ博多式v3へ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ博多"), "plaza-hakata-v3");
  assert.equal(getDefaultHuntScoreLogicKey("プラザ博多店"), "plaza-hakata-v3");
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA博多"), "plaza-hakata-v3");
  assert.equal(getDefaultHuntScoreLogicKey("ＰＬＡＺＡ博多"), "plaza-hakata-v3");

  const detail = getHuntScoreLogicDetail(PLAZA_HAKATA_V2_LOGIC_KEY);
  assert.equal(detail.key, PLAZA_HAKATA_V2_LOGIC_KEY);
  assert.equal(detail.name, PLAZA_HAKATA_V2_LOGIC_NAME);
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 7);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === PLAZA_HAKATA_V2_LOGIC_KEY && option.name === PLAZA_HAKATA_V2_LOGIC_NAME,
    ),
  );
});

test("プラザ博多式のRB対象機種判定がジャグラー・Aタイプ系とAT・スマスロ・沖ドキ系を正しく分ける", () => {
  assert.equal(isPlazaHakataV2RbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isPlazaHakataV2RbMachine("マイジャグラーV"), true);
  assert.equal(isPlazaHakataV2RbMachine("ゴーゴージャグラー３"), true);
  assert.equal(isPlazaHakataV2RbMachine("スマート沖スロ ドラゴンハナハナ～閃光～"), true);
  assert.equal(isPlazaHakataV2RbMachine("スマスロ ハナビ"), true);
  assert.equal(isPlazaHakataV2RbMachine("スマスロ サンダーV"), true);
  assert.equal(isPlazaHakataV2RbMachine("LBパチスロ ヱヴァンゲリヲン～約束の扉～"), true);
  assert.equal(isPlazaHakataV2RbMachine("マタドールⅢ"), true);
  assert.equal(
    isPlazaHakataV2RbMachine("クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver."),
    true,
  );

  assert.equal(isPlazaHakataV2RbMachine("L東京喰種"), false);
  assert.equal(isPlazaHakataV2RbMachine("Lパチスロ革命機ヴァルヴレイヴ2"), false);
  assert.equal(isPlazaHakataV2RbMachine("Lスマスロ北斗の拳"), false);
  assert.equal(isPlazaHakataV2RbMachine("スマスロモンキーターンV"), false);
  assert.equal(isPlazaHakataV2RbMachine("沖ドキ!ゴージャス 30Φ"), false);
  assert.equal(isPlazaHakataV2RbMachine("沖ドキ！ＧＯＬＤ-30"), false);
  assert.equal(isPlazaHakataV2RbMachine("チバリヨ2"), false);
  assert.equal(isPlazaHakataV2RbMachine("Lパチスロ シン・エヴァンゲリオン"), false);
});

test("プラザ博多式は前日大凹み・急降下・不発強RB据え置き・BB偏りダマシ勝ちを仕様通り点数化する", () => {
  // 前日 -3000枚 / 5000G -> angle = -600 -> 20 + 50 + 20 = 90点
  assert.equal(
    calculatePlazaHakataV2HuntScore({
      machineName: "ネオアイムジャグラーEX",
      todayDifference: -3000,
      previousGames: 5000,
      previousRbCount: 10,
    }),
    90,
  );

  // 不発強RB据え置き: 前日 -500枚 / 5000G / RB 20回 (1/250)
  // diff: +500/60 = 8.3333, angle: -100 -> +100/30 = 3.3333, wd: 1, rbStr: (310-250)/8 = 7.5
  // 20 + 8.3333 + 3.3333 + 7.5 = 39.1667 -> 39点
  assert.equal(
    calculatePlazaHakataV2HuntScore({
      machineName: "ネオアイムジャグラーEX",
      todayDifference: -500,
      previousGames: 5000,
      previousRbCount: 20,
    }),
    39,
  );

  // BB偏りダマシ勝ち: 前日 +500枚 / 5000G / RB 10回 (1/500 >= 360)
  // 20 - 5 - 2.5 - 8 = 4.5 -> 5点
  assert.equal(
    calculatePlazaHakataV2HuntScore({
      machineName: "ネオアイムジャグラーEX",
      todayDifference: 500,
      previousGames: 5000,
      previousRbCount: 10,
    }),
    5,
  );

  // AT機ではRB項（不発加点・BB偏り減点）を適用しない
  // 前日 +500枚 / 5000G / RB 10回 -> 20 - 5 - 2.5 = 12.5 -> 13点
  assert.equal(
    calculatePlazaHakataV2HuntScore({
      machineName: "L東京喰種",
      todayDifference: 500,
      previousGames: 5000,
      previousRbCount: 10,
    }),
    13,
  );
  // 前日 -500枚 / 5000G / RB 20回 -> 20 + 8.3333 + 3.3333 = 31.6667 -> 32点
  assert.equal(
    calculatePlazaHakataV2HuntScore({
      machineName: "L東京喰種",
      todayDifference: -500,
      previousGames: 5000,
      previousRbCount: 20,
    }),
    32,
  );
});

test("プラザ博多式は推定モード・機種別指標有無・単機種/混在・単日/全期間の切替えで点数が完全一致する", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
    "2026-06-07",
    "2026-06-08",
  ];
  const neoRows = [];
  const otherRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isTarget = i === dates.length - 1;
    // ネオアイム 292: 基準日に大凹み急降下（1位候補）
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 292, {
        diff: isTarget ? -2800 : 100 * (i % 3 - 1),
        games: isTarget ? 4800 : 6000,
        bb: isTarget ? 8 : 22,
        rb: isTarget ? 10 : 18,
      }),
    );
    // ネオアイム 293: 基準日に不発強RB
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 293, {
        diff: isTarget ? -300 : -200,
        games: isTarget ? 5200 : 5800,
        bb: isTarget ? 15 : 20,
        rb: isTarget ? 22 : 17,
      }),
    );
    // ネオアイム 294: 基準日にBB偏りダマシ勝ち（低スコア）
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 294, {
        diff: isTarget ? 1400 : 300,
        games: isTarget ? 6000 : 6100,
        bb: isTarget ? 30 : 24,
        rb: isTarget ? 12 : 16,
      }),
    );
    // 非ジャグラー L東京喰種
    otherRows.push(
      createRow("L東京喰種", d, 601, {
        diff: isTarget ? -3500 : 200,
        games: isTarget ? 5000 : 5500,
        bb: 20,
        rb: 10,
      }),
    );
    otherRows.push(
      createRow("L東京喰種", d, 602, {
        diff: isTarget ? 1800 : -400,
        games: isTarget ? 6200 : 5500,
        bb: 40,
        rb: 5,
      }),
    );
  }

  const targetDate = "2026-06-08";
  const allRows = [...neoRows, ...otherRows];

  const singleNeoBonusFalse = buildHuntScoreSnapshots(
    neoRows,
    neoRows,
    "プラザ博多",
    PLAZA_HAKATA_V2_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );
  const singleNeoGrapeTrue = buildHuntScoreSnapshots(
    neoRows,
    neoRows,
    "プラザ博多",
    PLAZA_HAKATA_V2_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  const fullPeriodMixed = buildHuntScoreSnapshots(
    allRows,
    allRows,
    "プラザ博多",
    PLAZA_HAKATA_V2_LOGIC_KEY,
    "minrepo",
    {
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );
  const mixedTargetSnap = fullPeriodMixed.find((snap) => snap.baseDate === targetDate);
  const singleDaySlicedRows = allRows.filter((row) => row.target_date === targetDate);
  const singleDaySlicedSnap = buildHuntScoreSnapshots(
    singleDaySlicedRows,
    singleDaySlicedRows,
    "プラザ博多",
    PLAZA_HAKATA_V2_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(singleNeoBonusFalse.length, 1);
  assert.equal(singleNeoBonusFalse[0].rows[0].slotNumber, "292");
  assert.equal(singleNeoBonusFalse[0].rows[1].slotNumber, "293");
  assert.equal(singleNeoBonusFalse[0].rows[2].slotNumber, "294");
  assert.ok(singleNeoBonusFalse[0].rows[0].huntScore >= 85);
  assert.equal(singleNeoBonusFalse[0].rows[2].huntScore, 0);

  // bonus/false vs grape/true
  assert.deepEqual(
    singleNeoBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    singleNeoGrapeTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // 単機種 vs 複数機種混在（全期間）
  assert.ok(mixedTargetSnap);
  const mixedNeoScores = mixedTargetSnap.rows
    .filter((r) => r.machineName === "ネオアイムジャグラーEX")
    .map((r) => [r.slotNumber, r.huntScore]);
  assert.deepEqual(
    singleNeoBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    mixedNeoScores,
  );

  // 全期間混在 vs 単日切出し混在（ジャグラー・非ジャグラー両方）
  assert.equal(singleDaySlicedSnap.length, 1);
  assert.deepEqual(
    mixedTargetSnap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleDaySlicedSnap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
});
