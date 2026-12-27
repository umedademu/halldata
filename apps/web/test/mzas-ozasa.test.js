import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  MZAS_OZASA_HISTORY_WINDOW_DAYS,
  MZAS_OZASA_LOGIC_KEY,
  MZAS_OZASA_LOGIC_NAME,
  MZAS_OZASA_WINDOW_DAYS,
  calculateMzasOzasaHuntScore,
  isMzasOzasaBonusHighContentMachine,
  isMzasOzasaPreviousHighContent,
} from "../lib/store-common-logics/mzas-ozasa.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb = 0, rb = 0 }) {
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

function generateFiveAndEightDates(year, months) {
  const dates = [];
  for (const month of months) {
    const mm = String(month).padStart(2, "0");
    for (const day of [5, 8, 15, 18, 25, 28]) {
      dates.push(`${year}-${mm}-${String(day).padStart(2, "0")}`);
    }
  }
  return dates;
}

test("エムザス小笹店の既定共通ロジックが エムザス小笹式 に設定され既存のAパーク春日式も維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("エムザス小笹店"), MZAS_OZASA_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("エムザス小笹"), MZAS_OZASA_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(MZAS_OZASA_LOGIC_KEY, "エムザス小笹店");
  assert.equal(detail.key, MZAS_OZASA_LOGIC_KEY);
  assert.equal(detail.name, MZAS_OZASA_LOGIC_NAME);
  assert.equal(detail.windowDays, MZAS_OZASA_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, MZAS_OZASA_HISTORY_WINDOW_DAYS);
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 7);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === MZAS_OZASA_LOGIC_KEY && option.name === MZAS_OZASA_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark" && option.name === "Aパーク春日式"));
});

test("エムザス小笹式の前日高内容対象機種判定がジャグラー・Aタイプ系とAT・スマスロ・沖ドキ系を正しく分ける", () => {
  assert.equal(isMzasOzasaBonusHighContentMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("マイジャグラーV"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("ハッピージャグラーＶＩＩＩ"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("ジャグラーガールズSS"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("新ハナビ"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("バーサスリヴァイズ"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("ニューパルサーSP4 with 太鼓の達人"), true);
  assert.equal(isMzasOzasaBonusHighContentMachine("ファミスタ回胴版！！"), true);
  assert.equal(
    isMzasOzasaBonusHighContentMachine("LBパチスロ ヱヴァンゲリヲン～約束の扉～"),
    true,
  );
  assert.equal(
    isMzasOzasaBonusHighContentMachine(
      "クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver.",
    ),
    true,
  );

  assert.equal(isMzasOzasaBonusHighContentMachine("Lスマスロ北斗の拳"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("スマスロ北斗の拳 転生の章2"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("スマスロモンキーターンV"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("L東京喰種"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("沖ドキ！ＧＯＬＤ-30"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("スマスロ 沖ドキ!DUO アンコール"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("チバリヨ2プラス"), false);
  assert.equal(isMzasOzasaBonusHighContentMachine("Lパチスロ シン・エヴァンゲリオン"), false);
});

test("エムザス小笹式は全加点4項目・減点3項目と機種区分別高内容判定を仕様通り厳密に計算する", () => {
  // 満点帯: netTotal=-2500 (+55), lossDays=6 (+25), streak=3 (+10), compRate=0 (+10), 前日マイナスかつ500G以上 -> 100点
  assert.equal(
    calculateMzasOzasaHuntScore({
      machineName: "ネオアイムジャグラーEX",
      netTotal: -2500,
      lossDays: 6,
      streak: 3,
      compensationRate: 0,
      todayDifference: -400,
      previousGames: 2200,
      previousBbCount: 5,
      previousRbCount: 5,
    }),
    100,
  );

  // 7敗・5連敗以上の抑え + 返済率0.4 + 極低稼働(-4):
  // diff7: (1250/2500)*55 = 27.5, lossDays=7 -> +14, streak=7 -> +3, comp: (1-0.4)*10 = 6, lowG: -4
  // raw = 27.5 + 14 + 3 + 6 - 4 = 46.5 -> 47点
  assert.equal(
    calculateMzasOzasaHuntScore({
      machineName: "ネオアイムジャグラーEX",
      netTotal: -1250,
      lossDays: 7,
      streak: 7,
      compensationRate: 0.4,
      todayDifference: -100,
      previousGames: 300,
      previousBbCount: 1,
      previousRbCount: 0,
    }),
    47,
  );

  // ジャグラーで前日差枚はマイナス(-100)だが、前日高内容(3000G, BB10/RB10 -> RB 1/300, 合算 1/150)で -20点減点
  // diff7: (2000/2500)*55 = 44, lossDays=5 -> +20, streak=2 -> +10, comp=0.2 -> +8, prevHighContent: -20
  // raw = 44 + 20 + 10 + 8 - 20 = 62点
  const highContentMetrics = {
    machineName: "ネオアイムジャグラーEX",
    netTotal: -2000,
    lossDays: 5,
    streak: 2,
    compensationRate: 0.2,
    todayDifference: -100,
    previousGames: 3000,
    previousBbCount: 10,
    previousRbCount: 10,
  };
  assert.equal(isMzasOzasaPreviousHighContent(highContentMetrics), true);
  assert.equal(calculateMzasOzasaHuntScore(highContentMetrics), 62);

  // AT機ではボーナス高内容判定を行わないため、同じ入力でも -20点減点が入らない (82点)
  const atSameMetrics = {
    ...highContentMetrics,
    machineName: "スマスロモンキーターンV",
  };
  assert.equal(isMzasOzasaPreviousHighContent(atSameMetrics), false);
  assert.equal(calculateMzasOzasaHuntScore(atSameMetrics), 82);

  // AT機でも前日+500枚以上は -20点、0〜+499枚は -6点、7日+1000枚以上はさらに -15点（下限0点クリップ）
  assert.equal(
    calculateMzasOzasaHuntScore({
      machineName: "L東京喰種",
      netTotal: -1000,
      lossDays: 4,
      streak: 0,
      compensationRate: 0.5,
      todayDifference: 500,
      previousGames: 2000,
      previousBbCount: 0,
      previousRbCount: 0,
    }),
    // 22 + 9 + 0 + 5 - 20 = 16
    16,
  );
  assert.equal(
    calculateMzasOzasaHuntScore({
      machineName: "L東京喰種",
      netTotal: -1000,
      lossDays: 4,
      streak: 0,
      compensationRate: 0.5,
      todayDifference: 0,
      previousGames: 2000,
      previousBbCount: 0,
      previousRbCount: 0,
    }),
    // 22 + 9 + 0 + 5 - 6 = 30
    30,
  );
  assert.equal(
    calculateMzasOzasaHuntScore({
      machineName: "L東京喰種",
      netTotal: 1500,
      lossDays: 3,
      streak: 1,
      compensationRate: 999,
      todayDifference: 800,
      previousGames: 2500,
      previousBbCount: 0,
      previousRbCount: 0,
    }),
    // 0 + 4 + 5 + 0 - 20 - 15 = -26 -> 0
    0,
  );
});

test("エムザス小笹式は推定モード・機種別指標有無・単機種/混在・単日(35日/90日切出し)/全期間で点数が完全一致する", () => {
  // エムザス小笹店の実態（5・8の付く日営業）と同じ間隔で4ヶ月分（24営業日）を生成
  const dates = generateFiveAndEightDates(2026, [2, 3, 4, 5]);
  const neoRows = [];
  const hanabiRows = [];
  const atRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    // ネオアイム 234: 直近7営業日で6敗・3連敗・大凹み（高得点1位候補）
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 234, {
        diff: i === dates.length - 4 ? 100 : -450,
        games: 1800,
        bb: 5,
        rb: 4,
      }),
    );
    // ネオアイム 235: 前日高内容不発（減点対象）
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 235, {
        diff: i === dates.length - 1 ? -150 : -350,
        games: i === dates.length - 1 ? 3000 : 1600,
        bb: i === dates.length - 1 ? 11 : 4,
        rb: i === dates.length - 1 ? 11 : 4,
      }),
    );
    // ネオアイム 236: 7日プラス・前日+700（低得点）
    neoRows.push(
      createRow("ネオアイムジャグラーEX", d, 236, {
        diff: i === dates.length - 1 ? 700 : 250,
        games: 2800,
        bb: 12,
        rb: 9,
      }),
    );
    // 新ハナビ 301/302（Aタイプ）
    hanabiRows.push(
      createRow("新ハナビ", d, 301, {
        diff: -380,
        games: 2100,
        bb: 6,
        rb: 5,
      }),
    );
    hanabiRows.push(
      createRow("新ハナビ", d, 302, {
        diff: i % 2 === 0 ? 600 : -150,
        games: 2500,
        bb: 10,
        rb: 9,
      }),
    );
    // スマスロモンキーターンV 501/502（AT機）
    atRows.push(
      createRow("スマスロモンキーターンV", d, 501, {
        diff: -600,
        games: 3200,
        bb: 15,
        rb: 12,
      }),
    );
    atRows.push(
      createRow("スマスロモンキーターンV", d, 502, {
        diff: 900,
        games: 3500,
        bb: 22,
        rb: 10,
      }),
    );
  }

  const allRows = [...neoRows, ...hanabiRows, ...atRows];
  const targetDate = dates.at(-1); // 2026-05-28

  // 1. bonus/false vs grape/true(+60d)
  const fullBonusFalse = buildHuntScoreSnapshots(allRows, allRows, "エムザス小笹店", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const fullGrapeTrue60 = buildHuntScoreSnapshots(
    allRows,
    allRows,
    "エムザス小笹店",
    MZAS_OZASA_LOGIC_KEY,
    "minrepo",
    {
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
      machineEvaluationHistoryWindowDays: 60,
    },
  );

  assert.equal(fullBonusFalse.length, dates.length);
  const fullScoreMap = new Map(
    fullBonusFalse.flatMap((snap) => snap.rows.map((row) => [row.rowKey, row.huntScore])),
  );
  for (const snap of fullGrapeTrue60) {
    for (const row of snap.rows) {
      assert.equal(fullScoreMap.get(row.rowKey), row.huntScore);
    }
  }

  // 2. 単機種呼び出し vs 複数機種混在呼び出し（全24営業日）
  for (const machineRows of [neoRows, hanabiRows, atRows]) {
    const singleSnaps = buildHuntScoreSnapshots(
      machineRows,
      allRows,
      "エムザス小笹店",
      MZAS_OZASA_LOGIC_KEY,
      "minrepo",
      {
        settingEstimateMode: "bonus",
        includeMachineEvaluationMetrics: false,
      },
    );
    for (const snap of singleSnaps) {
      for (const row of snap.rows) {
        assert.equal(fullScoreMap.get(row.rowKey), row.huntScore);
      }
    }
  }

  // 3. 単日切出し（35暦日・90暦日）vs 全期間（最終日および履歴不足の初期日も含め複数日で一致確認）
  for (const checkDate of [dates[0], dates[3], dates[11], targetDate]) {
    const fullSnap = fullBonusFalse.find((s) => s.baseDate === checkDate);
    assert.ok(fullSnap);

    for (const lookbackDays of [35, 90]) {
      const cut = new Date(`${checkDate}T00:00:00Z`);
      cut.setUTCDate(cut.getUTCDate() - lookbackDays);
      const cutStr = cut.toISOString().slice(0, 10);
      const sliced = allRows.filter((r) => r.target_date >= cutStr && r.target_date <= checkDate);

      const singleDaySnaps = buildHuntScoreSnapshots(
        sliced,
        sliced,
        "エムザス小笹店",
        MZAS_OZASA_LOGIC_KEY,
        "minrepo",
        {
          targetDate: checkDate,
          settingEstimateMode: "grape",
          includeMachineEvaluationMetrics: true,
          machineEvaluationHistoryWindowDays: 60,
        },
      );
      assert.equal(singleDaySnaps.length, 1);
      assert.deepEqual(
        fullSnap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
        singleDaySnaps[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
      );
    }
  }

  // 4. 最終日のネオアイム順位確認（234 > 235 > 236）
  const lastNeoRows = fullBonusFalse
    .find((s) => s.baseDate === targetDate)
    .rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.deepEqual(
    lastNeoRows.map((r) => r.slotNumber),
    ["234", "235", "236"],
  );
  assert.ok(lastNeoRows[0].huntScore > lastNeoRows[1].huntScore);
  assert.ok(lastNeoRows[1].huntScore > lastNeoRows[2].huntScore);
});
