import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";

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

function addDays(baseDateStr, offsetDays) {
  const date = new Date(`${baseDateStr}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + offsetDays);
  return date.toISOString().slice(0, 10);
}

test("GOGO式v2が選択肢として維持されており既定はGOGO式v3へ引き継がれ既存 GOGO式 も残っている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("GOGOアリーナ天神"), "gogo-v3");
  assert.equal(getDefaultHuntScoreLogicKey("ＧＯＧＯアリーナ天神"), "gogo-v3");

  const detail = getHuntScoreLogicDetail("gogo-v2");
  assert.equal(detail.key, "gogo-v2");
  assert.equal(detail.name, "GOGO式v2");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const legacyDetail = getHuntScoreLogicDetail("gogo");
  assert.equal(legacyDetail.key, "gogo");
  assert.equal(legacyDetail.name, "GOGO式");

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "gogo-v2" && option.name === "GOGO式v2"));
  assert.ok(options.some((option) => option.key === "gogo" && option.name === "GOGO式"));
});

test("GOGO式v2はジャグラー系の月間沈み×直近未露出と不発加点を計算し推定モードと機種別指標有無に依存しない", () => {
  const dates = Array.from({ length: 30 }, (_, i) => addDays("2026-05-01", i));
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isLast = i === dates.length - 1;
    // 台101: 30日間しっかり沈み＋低稼働＋前日は高内容(3000G, BB12, RB12 -> 合算1/125, RB1/250)なのに差枚マイナス不発
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 101, {
        diff: isLast ? -300 : -260,
        games: isLast ? 3000 : 2800,
        bb: isLast ? 12 : 7,
        rb: isLast ? 12 : 6,
      }),
    );
    // 台102: 30日間プラス＋高稼働＋高内容多発＋前日大勝ち
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 102, {
        diff: isLast ? 2400 : 300,
        games: 6800,
        bb: 26,
        rb: 25,
      }),
    );
  }

  const targetDate = dates[dates.length - 1];
  const combos = [
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false, logicKey: "gogo-v2" },
    { settingEstimateMode: "grape", includeMachineEvaluationMetrics: false, logicKey: "gogo-v2" },
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: true, logicKey: "gogo-v2" },
    { settingEstimateMode: "grape", includeMachineEvaluationMetrics: true, logicKey: "gogo-v2" },
  ];

  const results = combos.map(({ settingEstimateMode, includeMachineEvaluationMetrics, logicKey }) =>
    buildHuntScoreSnapshots(rows, rows, "GOGOアリーナ天神", logicKey, "minrepo", {
      targetDate,
      settingEstimateMode,
      includeMachineEvaluationMetrics,
    }),
  );

  const baseline = results[0];
  assert.equal(baseline.length, 1);
  assert.equal(baseline[0].rows[0].slotNumber, "101");
  assert.ok(baseline[0].rows[0].huntScore >= 85);
  assert.equal(baseline[0].rows[1].slotNumber, "102");
  assert.equal(baseline[0].rows[1].huntScore, 0);

  for (const snap of results.slice(1)) {
    assert.deepEqual(
      baseline[0].rows.map((row) => [row.slotNumber, row.huntScore]),
      snap[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    );
  }

  // 既存 GOGO式 も引き続き計算できること
  const legacySnaps = buildHuntScoreSnapshots(rows, rows, "GOGOアリーナ天神", "gogo", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  assert.equal(legacySnaps.length, 1);
  assert.equal(legacySnaps[0].rows.length, 2);
});

test("GOGO式v2は非ジャグラー(AT・Aタイプ)の90暦日基準と5営業日空きリセットで単日切出しと全期間が完全一致する", () => {
  const rows = [];
  // 120暦日の中に休店日（15日ごと）を含める
  const openDates = [];
  for (let day = 0; day < 120; day += 1) {
    if (day > 0 && day % 15 === 0) {
      continue;
    }
    openDates.push(addDays("2026-01-01", day));
  }

  for (let idx = 0; idx < openDates.length; idx += 1) {
    const date = openDates[idx];
    const isLast = idx === openDates.length - 1;

    // AT機 台701: 継続稼働＋月間深沈み＋低稼働＋前日高初当たり不発
    rows.push(
      createRow("スマスロモンキーターンV", date, 701, {
        diff: isLast ? -400 : -350,
        games: isLast ? 3200 : 2800,
        bb: isLast ? 36 : 20,
        rb: isLast ? 14 : 6,
      }),
    );
    // AT機 台702: 序盤大沈みだが中盤で6営業日空白後に復帰（5営業日空きリセットが効く）
    const inGap = idx >= openDates.length - 12 && idx <= openDates.length - 7;
    if (!inGap) {
      const afterReset = idx > openDates.length - 7;
      rows.push(
        createRow("スマスロモンキーターンV", date, 702, {
          diff: afterReset ? 600 : -900,
          games: afterReset ? 5200 : 3000,
          bb: 24,
          rb: 8,
        }),
      );
    }

    // Aタイプ機 台801(沈み) / 台802(好調)
    rows.push(
      createRow("新ハナビ", date, 801, {
        diff: isLast ? -200 : -220,
        games: isLast ? 3200 : 2700,
        bb: isLast ? 14 : 8,
        rb: isLast ? 12 : 7,
      }),
    );
    rows.push(
      createRow("新ハナビ", date, 802, {
        diff: 450,
        games: 5600,
        bb: 22,
        rb: 18,
      }),
    );
  }

  const targetDate = openDates[openDates.length - 1];
  const fullSnaps = buildHuntScoreSnapshots(rows, rows, "GOGOアリーナ天神", "gogo-v2", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullTarget = fullSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(fullTarget);

  // 台701が台702より高スコア（台702は5営業日空きリセットにより過去の深沈みが切れている）
  const monkeyRows = fullTarget.rows.filter((r) => r.machineName === "スマスロモンキーターンV");
  assert.equal(monkeyRows[0].slotNumber, "701");
  assert.ok(monkeyRows[0].huntScore > monkeyRows[1].huntScore);

  const hanabiRows = fullTarget.rows.filter((r) => r.machineName === "新ハナビ");
  assert.equal(hanabiRows[0].slotNumber, "801");
  assert.ok(hanabiRows[0].huntScore > hanabiRows[1].huntScore);

  // 単日切り出し①: 直近90暦日（targetDate - 89日〜targetDate）
  const cal90Start = addDays(targetDate, -89);
  const slicedCal90 = rows.filter((row) => row.target_date >= cal90Start && row.target_date <= targetDate);
  const singleCal90 = buildHuntScoreSnapshots(
    slicedCal90,
    slicedCal90,
    "GOGOアリーナ天神",
    "gogo-v2",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(singleCal90.length, 1);
  assert.deepEqual(
    fullTarget.rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
    singleCal90[0].rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
  );

  // 単日切り出し②: 直近90営業日
  const bday90Start = openDates[Math.max(0, openDates.length - 90)];
  const slicedBday90 = rows.filter((row) => row.target_date >= bday90Start && row.target_date <= targetDate);
  const singleBday90 = buildHuntScoreSnapshots(
    slicedBday90,
    slicedBday90,
    "GOGOアリーナ天神",
    "gogo-v2",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(singleBday90.length, 1);
  assert.deepEqual(
    fullTarget.rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
    singleBday90[0].rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
  );
});

test("GOGO式v2は単機種呼び出しと複数機種混在呼び出しで全営業日・全台の点数が完全一致する", () => {
  const dates = Array.from({ length: 45 }, (_, i) => addDays("2026-04-01", i));
  const neoRows = [];
  const tokyoRows = [];
  const hanabiRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    neoRows.push(createRow("ネオアイムジャグラーEX", date, 201, { diff: -280, games: 3100, bb: 9, rb: 8 }));
    neoRows.push(createRow("ネオアイムジャグラーEX", date, 202, { diff: 320, games: 5200, bb: 20, rb: 19 }));

    // L東京喰種は2日だけ欠損日を入れて、他機種と営業日がズレても一致することを検証
    if (i !== 10 && i !== 25) {
      tokyoRows.push(createRow("L東京喰種", date, 601, { diff: -500, games: 3000, bb: 22, rb: 7 }));
      tokyoRows.push(createRow("L東京喰種", date, 602, { diff: 700, games: 5400, bb: 35, rb: 12 }));
    }

    hanabiRows.push(createRow("新ハナビ", date, 801, { diff: -180, games: 2900, bb: 10, rb: 8 }));
    hanabiRows.push(createRow("新ハナビ", date, 802, { diff: 260, games: 4900, bb: 18, rb: 16 }));
  }

  const mixedRows = [...neoRows, ...tokyoRows, ...hanabiRows];
  const mixedSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "GOGOアリーナ天神",
    "gogo-v2",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const mixedMap = new Map();
  for (const snap of mixedSnaps) {
    for (const row of snap.rows) {
      mixedMap.set(`${snap.baseDate}|${row.machineName}|${row.slotNumber}`, row.huntScore);
    }
  }

  for (const singleRows of [neoRows, tokyoRows, hanabiRows]) {
    const singleSnaps = buildHuntScoreSnapshots(
      singleRows,
      singleRows,
      "GOGOアリーナ天神",
      "gogo-v2",
      "minrepo",
      { includeMachineEvaluationMetrics: false },
    );
    for (const snap of singleSnaps) {
      for (const row of snap.rows) {
        assert.equal(
          mixedMap.get(`${snap.baseDate}|${row.machineName}|${row.slotNumber}`),
          row.huntScore,
        );
      }
    }
  }
});
