import test from "node:test";
import assert from "node:assert/strict";

import {
  attachHuntScores,
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  calculatePlazaHakataV2HuntScore,
} from "../lib/store-common-logics/plaza-hakata-v2.js";
import {
  PLAZA_HAKATA_V3_LOGIC_KEY,
  PLAZA_HAKATA_V3_LOGIC_NAME,
  calculatePlazaHakataV3HuntScore,
  isPlazaHakataV3RbMachine,
} from "../lib/store-common-logics/plaza-hakata-v3.js";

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

test("プラザ博多の既定共通ロジックが プラザ博多式v3 に設定され主力対象機種3機種も網羅されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ博多"), PLAZA_HAKATA_V3_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("プラザ博多店"), PLAZA_HAKATA_V3_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA博多"), PLAZA_HAKATA_V3_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("ＰＬＡＺＡ博多"), PLAZA_HAKATA_V3_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(PLAZA_HAKATA_V3_LOGIC_KEY);
  assert.equal(detail.key, PLAZA_HAKATA_V3_LOGIC_KEY);
  assert.equal(detail.name, PLAZA_HAKATA_V3_LOGIC_NAME);
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 7);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === PLAZA_HAKATA_V3_LOGIC_KEY && option.name === PLAZA_HAKATA_V3_LOGIC_NAME,
    ),
  );

  // 静的対象機種の網羅確認（L戦国乙女5・スマスロ リコリス・リコイル・スマスロ タコスロ）
  assert.equal(isHuntScoreTargetMachine("L戦国乙女5 業火を穿つ宿焔の双刃", "プラザ博多"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ リコリス・リコイル", "プラザ博多"), true);
  assert.equal(isHuntScoreTargetMachine("スマスロ タコスロ", "プラザ博多"), true);
});

test("プラザ博多式v3のRB対象機種判定がスマスロ タコスロを含めて正しく分ける", () => {
  assert.equal(isPlazaHakataV3RbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isPlazaHakataV3RbMachine("マイジャグラーV"), true);
  assert.equal(isPlazaHakataV3RbMachine("ゴーゴージャグラー３"), true);
  assert.equal(isPlazaHakataV3RbMachine("スマート沖スロ ドラゴンハナハナ～閃光～"), true);
  assert.equal(isPlazaHakataV3RbMachine("スマスロ ハナビ"), true);
  assert.equal(isPlazaHakataV3RbMachine("スマスロ タコスロ"), true);
  assert.equal(isPlazaHakataV3RbMachine("スマスロタコスロ"), true);
  assert.equal(isPlazaHakataV3RbMachine("スマスロ サンダーV"), true);
  assert.equal(isPlazaHakataV3RbMachine("LBパチスロ ヱヴァンゲリヲン～約束の扉～"), true);

  assert.equal(isPlazaHakataV3RbMachine("L東京喰種"), false);
  assert.equal(isPlazaHakataV3RbMachine("Lパチスロ革命機ヴァルヴレイヴ2"), false);
  assert.equal(isPlazaHakataV3RbMachine("スマスロモンキーターンV"), false);
  assert.equal(isPlazaHakataV3RbMachine("スマスロ ミリオンゴッド"), false);
  assert.equal(isPlazaHakataV3RbMachine("L戦国乙女5 業火を穿つ宿焔の双刃"), false);
  assert.equal(isPlazaHakataV3RbMachine("スマスロ リコリス・リコイル"), false);
  assert.equal(isPlazaHakataV3RbMachine("沖ドキ!ゴージャス 30Φ"), false);
  assert.equal(isPlazaHakataV3RbMachine("沖ドキ!ゴージャス 25Φ"), false);
});

test("プラザ博多式v3は非RB系の100点カンスト同点を解消し、シュリンク角度と0G放置ガードを適用する", () => {
  // 旧v2では両方100点カンスト同点になっていたスマスロ大凹み2台
  const atMidLoss = {
    machineName: "L東京喰種",
    todayDifference: -4000,
    previousGames: 5000,
    previousRbCount: 10,
  };
  const atDeepLoss = {
    machineName: "L東京喰種",
    todayDifference: -6000,
    previousGames: 5000,
    previousRbCount: 10,
  };
  assert.equal(calculatePlazaHakataV2HuntScore(atMidLoss), 100);
  assert.equal(calculatePlazaHakataV2HuntScore(atDeepLoss), 100);

  // v3では明確に差がつき非飽和になる
  // -4000 / 5000G: 20 + 4000/140(28.5714) + min(22, (4000/7000*1000)/55=10.3896) = 58.961 -> 59
  // -6000 / 5000G: 20 + 6000/140(42.8571) + min(22, (6000/7000*1000)/55=15.5844) = 78.4416 -> 78
  const v3Mid = calculatePlazaHakataV3HuntScore(atMidLoss);
  const v3Deep = calculatePlazaHakataV3HuntScore(atDeepLoss);
  assert.equal(v3Mid, 59);
  assert.equal(v3Deep, 78);
  assert.ok(v3Deep > v3Mid && v3Deep < 100);

  // 沖スロでも同様に100点カンストを解消し、短稼働ノイズはシュリンク角度(g+2000)で抑制
  // -2000 / 500G: 20 + 2000/140(14.2857) + (2000/2500*1000)/55(14.5455) = 48.83 -> 49
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "沖ドキ!ゴージャス 25Φ",
      todayDifference: -2000,
      previousGames: 500,
      previousRbCount: 1,
    }),
    49,
  );

  // 非RB系プラス台: +2200 / 5000G -> 20 - 10 - (2200/7000*1000)/70(4.4898) = 5.51 -> 6
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "Lパチスロ革命機ヴァルヴレイヴ2",
      todayDifference: 2200,
      previousGames: 5000,
      previousRbCount: 10,
    }),
    6,
  );

  // RB系（ジャグラー・タコスロ）はv2の精密スケール＋不発強RB据え置き＋BB偏りダマシ勝ち減点を継承
  // タコスロ 不発強RB: -500 / 5000G / RB 20回 (1/250) -> 20 + 8.3333 + 3.3333 + 7.5 = 39.17 -> 39
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "スマスロ タコスロ",
      todayDifference: -500,
      previousGames: 5000,
      previousRbCount: 20,
    }),
    39,
  );
  // タコスロ BB偏りダマシ勝ち: +500 / 5000G / RB 10回 (1/500) -> 20 - 5 - 2.5 - 8 = 4.5 -> 5
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "スマスロ タコスロ",
      todayDifference: 500,
      previousGames: 5000,
      previousRbCount: 10,
    }),
    5,
  );

  // 前日0G放置台ガード (-8点): RB系・非RB系ともに 20 - 8 = 12点（RB系0GはprevDiff=0, prevRbRate=9999>=360でさらに-8→4点）
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "L東京喰種",
      todayDifference: 0,
      previousGames: 0,
      previousRbCount: 0,
    }),
    12,
  );
  assert.equal(
    calculatePlazaHakataV3HuntScore({
      machineName: "ネオアイムジャグラーEX",
      todayDifference: 0,
      previousGames: 0,
      previousRbCount: 0,
    }),
    4,
  );
});

test("プラザ博多式v3は既定ロジック適用・単日/全期間・単機種/混在・空白期間後・推定モード切替で完全一致する", () => {
  // 2026-09-02 → 2026-09-18（16暦日空白）を含むデータ構成
  const dates = [
    "2026-08-31",
    "2026-09-01",
    "2026-09-02",
    "2026-09-18",
    "2026-09-19",
    "2026-09-20",
  ];
  const jugRows = [];
  const atRows = [];
  const tacoRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isTarget = d === "2026-09-19";

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 292, {
        diff: isTarget ? -2800 : 100 * ((i % 3) - 1),
        games: isTarget ? 4800 : 6000,
        bb: isTarget ? 8 : 22,
        rb: isTarget ? 10 : 18,
      }),
      createRow("ネオアイムジャグラーEX", d, 293, {
        diff: isTarget ? -300 : -200,
        games: isTarget ? 5200 : 5800,
        bb: isTarget ? 15 : 20,
        rb: isTarget ? 22 : 17,
      }),
      createRow("ネオアイムジャグラーEX", d, 294, {
        diff: isTarget ? 0 : 300,
        games: isTarget ? 0 : 6100,
        bb: isTarget ? 0 : 24,
        rb: isTarget ? 0 : 16,
      }),
    );

    atRows.push(
      createRow("L東京喰種", d, 601, {
        diff: isTarget ? -6200 : 400,
        games: isTarget ? 5500 : 5000,
        bb: 20,
        rb: 10,
      }),
      createRow("L東京喰種", d, 602, {
        diff: isTarget ? -4100 : -500,
        games: isTarget ? 5500 : 5000,
        bb: 25,
        rb: 12,
      }),
      createRow("L東京喰種", d, 603, {
        diff: isTarget ? 0 : -2000,
        games: isTarget ? 0 : 5000,
        bb: 0,
        rb: 0,
      }),
    );

    tacoRows.push(
      createRow("スマスロ タコスロ", d, 701, {
        diff: isTarget ? -600 : 200,
        games: isTarget ? 5000 : 4500,
        bb: 12,
        rb: isTarget ? 20 : 12,
      }),
      createRow("スマスロ タコスロ", d, 702, {
        diff: isTarget ? 800 : -300,
        games: isTarget ? 5000 : 4500,
        bb: 25,
        rb: isTarget ? 10 : 14,
      }),
    );
  }

  const targetDate = "2026-09-19";
  const allRows = [...jugRows, ...atRows, ...tacoRows];

  // 店舗既定ロジック("")で自動適用されること
  const defaultSnaps = buildHuntScoreSnapshots(allRows, allRows, "プラザ博多", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const targetDefault = defaultSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(targetDefault);

  // L東京喰種: 601(-6200) > 602(-4100) > 603(0G=12点) で両方100点未満かつ明確に順位分離
  const atTargetRows = targetDefault.rows.filter((r) => r.machineName === "L東京喰種");
  assert.deepEqual(
    atTargetRows.map((r) => r.slotNumber),
    ["601", "602", "603"],
  );
  assert.ok(atTargetRows[0].huntScore > atTargetRows[1].huntScore);
  assert.ok(atTargetRows[0].huntScore < 100);
  assert.equal(atTargetRows[2].huntScore, 12);

  // 単日孤立切出し（空白後・grapeモード・機種別指標ON）との完全一致（空白汚染 0%）
  const singleDayRows = allRows.filter((row) => row.target_date === targetDate);
  const singleDaySnap = buildHuntScoreSnapshots(
    singleDayRows,
    singleDayRows,
    "プラザ博多",
    PLAZA_HAKATA_V3_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(singleDaySnap.length, 1);
  assert.deepEqual(
    targetDefault.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleDaySnap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 単機種単独実行 vs 複数機種混在実行の完全一致（タコスロ）
  const tacoSingleSnap = buildHuntScoreSnapshots(
    tacoRows,
    tacoRows,
    "プラザ博多",
    PLAZA_HAKATA_V3_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const tacoMixedRows = targetDefault.rows.filter((r) => r.machineName === "スマスロ タコスロ");
  assert.deepEqual(
    tacoSingleSnap.rows.map((r) => [r.slotNumber, r.huntScore]),
    tacoMixedRows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // attachHuntScores でも欠落なく同一スコアが付与されること
  const attachedRows = singleDayRows.map((row) => ({ ...row }));
  attachHuntScores(attachedRows, singleDayRows, "プラザ博多", "", "minrepo");
  const expectedScoreMap = new Map(
    targetDefault.rows.map((r) => [`${r.machineName}\u0000${r.slotNumber}`, r.huntScore]),
  );
  for (const row of attachedRows) {
    assert.equal(row.hunt_score, expectedScoreMap.get(`${row.machine_name}\u0000${row.slot_number}`));
  }
});
