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

function shiftDate(dateText, days) {
  const date = new Date(`${dateText}T00:00:00Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

test("玉屋雑餉隈式v2が選択肢として維持されており既定は玉屋雑餉隈式v3へ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("玉屋409雑餉隈"), "tamaya-zasshonokuma-v3");
  assert.equal(getDefaultHuntScoreLogicKey("玉屋雑餉隈"), "tamaya-zasshonokuma-v3");
  assert.equal(getDefaultHuntScoreLogicKey("玉屋雑餉隈店"), "tamaya-zasshonokuma-v3");

  const detail = getHuntScoreLogicDetail("tamaya-zasshonokuma-v2");
  assert.equal(detail.key, "tamaya-zasshonokuma-v2");
  assert.equal(detail.name, "玉屋雑餉隈式v2");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const legacyDetail = getHuntScoreLogicDetail("tamaya-zasshonokuma");
  assert.equal(legacyDetail.key, "tamaya-zasshonokuma");
  assert.equal(legacyDetail.name, "玉屋雑餉隈式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === "tamaya-zasshonokuma-v2" && option.name === "玉屋雑餉隈式v2",
    ),
  );
  assert.ok(
    options.some((option) => option.key === "tamaya-zasshonokuma" && option.name === "玉屋雑餉隈式"),
  );
});

test("玉屋雑餉隈式v2はジャグラー系の2-3日前急沈み・4日前高内容3連敗・処遇完了減点を計算し設定推定モードに依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
    "2026-06-07",
  ];
  const rows = [];

  // 台69: 4日前(6/4)に高内容、その後3連敗・2-3日前急沈み・3日適正稼働・前日不発良RB
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 69, { diff: -400, games: 2000, bb: 6, rb: 5 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 69, { diff: -300, games: 1800, bb: 5, rb: 4 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 69, { diff: -200, games: 1900, bb: 6, rb: 5 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[3], 69, { diff: 400, games: 4200, bb: 16, rb: 16 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[4], 69, { diff: -1200, games: 2000, bb: 4, rb: 4 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[5], 69, { diff: -1100, games: 1800, bb: 3, rb: 4 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[6], 69, { diff: -400, games: 1600, bb: 3, rb: 6 }));

  // 台70: 直近高内容・大勝ち・過剰稼働（処遇完了で低スコア）
  for (let i = 0; i < 5; i += 1) {
    rows.push(createRow("ネオアイムジャグラーEX", dates[i], 70, { diff: 200, games: 4000, bb: 15, rb: 12 }));
  }
  rows.push(createRow("ネオアイムジャグラーEX", dates[5], 70, { diff: 1600, games: 5500, bb: 24, rb: 22 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[6], 70, { diff: 1200, games: 5200, bb: 22, rb: 20 }));

  // 台71: 履歴2日のみ（履歴3日未満の上限50点）
  rows.push(createRow("ネオアイムジャグラーEX", dates[5], 71, { diff: -1500, games: 2500, bb: 4, rb: 3 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[6], 71, { diff: -1200, games: 2200, bb: 3, rb: 3 }));

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "玉屋409雑餉隈", "tamaya-zasshonokuma-v2", "minrepo", {
    targetDate: "2026-06-07",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "玉屋409雑餉隈",
    "tamaya-zasshonokuma-v2",
    "minrepo",
    {
      targetDate: "2026-06-07",
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]));
  assert.ok(bySlot.get("69") >= 80, `台69のスコアが期待より低い: ${bySlot.get("69")}`);
  assert.equal(bySlot.get("70"), 0);
  assert.ok(bySlot.get("71") <= 50, `履歴2日台が上限50点を超過: ${bySlot.get("71")}`);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("玉屋雑餉隈式v2は7日超の空白を履歴リセットし履歴2日上限を適用する", () => {
  const rows = [
    createRow("SアイムジャグラーＥＸ", "2026-05-01", 69, { diff: -1000, games: 2200, bb: 5, rb: 4 }),
    createRow("SアイムジャグラーＥＸ", "2026-05-02", 69, { diff: -1100, games: 2200, bb: 4, rb: 4 }),
    createRow("SアイムジャグラーＥＸ", "2026-05-03", 69, { diff: -1200, games: 2200, bb: 4, rb: 4 }),
    // 10日空白後に再登場（2日間しか連続履歴がないため上限50点になるはず）
    createRow("SアイムジャグラーＥＸ", "2026-05-14", 69, { diff: -1800, games: 2500, bb: 3, rb: 3 }),
    createRow("SアイムジャグラーＥＸ", "2026-05-15", 69, { diff: -1500, games: 2200, bb: 3, rb: 3 }),
  ];

  const snaps = buildHuntScoreSnapshots(rows, rows, "玉屋409雑餉隈", "tamaya-zasshonokuma-v2", "minrepo", {
    targetDate: "2026-05-15",
    includeMachineEvaluationMetrics: false,
  });

  assert.equal(snaps.length, 1);
  assert.ok(snaps[0].rows[0].huntScore <= 50);
});

test("玉屋雑餉隈式v2は非ジャグラー機種でも直近90暦日ローリング平均を使い単日切出し・複数機種混在と全期間が完全一致する", () => {
  const atRows = [];
  const atypeRows = [];
  const jugRows = [];
  const startDate = "2026-01-01";
  const businessDates = [];

  // 店休日（15日ごと）を含めて120暦日分を生成
  for (let day = 0; day < 120; day += 1) {
    if (day % 15 === 7) {
      continue;
    }
    const dateStr = shiftDate(startDate, day);
    businessDates.push(dateStr);
    const isLastFive = day >= 115;

    // スマスロモンキーターンV（AT枠）
    atRows.push(
      createRow("スマスロモンキーターンV", dateStr, 201, {
        diff: isLastFive ? -1300 : day % 2 === 0 ? 500 : -400,
        games: isLastFive ? 1800 : 3800,
        bb: isLastFive ? 4 : 18,
        rb: isLastFive ? 3 : 12,
      }),
    );
    atRows.push(
      createRow("スマスロモンキーターンV", dateStr, 202, {
        diff: isLastFive ? 1600 : day % 2 === 0 ? -300 : 400,
        games: isLastFive ? 5200 : 4000,
        bb: isLastFive ? 28 : 20,
        rb: isLastFive ? 16 : 12,
      }),
    );

    // スマスロ ハナビ（非ジャグAタイプ枠）
    atypeRows.push(
      createRow("スマスロ ハナビ", dateStr, 127, {
        diff: isLastFive ? -900 : day % 2 === 0 ? 300 : -200,
        games: isLastFive ? 1700 : 2800,
        bb: isLastFive ? 3 : 10,
        rb: isLastFive ? 4 : 8,
      }),
    );
    atypeRows.push(
      createRow("スマスロ ハナビ", dateStr, 128, {
        diff: isLastFive ? 1100 : -150,
        games: isLastFive ? 4800 : 2600,
        bb: isLastFive ? 18 : 9,
        rb: isLastFive ? 16 : 7,
      }),
    );

    // ネオアイム（ジャグラー枠）
    jugRows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 69, {
        diff: isLastFive ? -800 : 100,
        games: 2000,
        bb: 5,
        rb: 4,
      }),
    );
  }

  const targetDate = businessDates.at(-1);
  const mixedRows = [...atRows, ...atypeRows, ...jugRows];

  // 1. 全期間（単機種 vs 複数機種混在）
  const fullAt = buildHuntScoreSnapshots(atRows, atRows, "玉屋409雑餉隈", "tamaya-zasshonokuma-v2", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullAtype = buildHuntScoreSnapshots(
    atypeRows,
    atypeRows,
    "玉屋409雑餉隈",
    "tamaya-zasshonokuma-v2",
    "minrepo",
    {
      includeMachineEvaluationMetrics: false,
    },
  );
  const fullMixed = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "玉屋409雑餉隈",
    "tamaya-zasshonokuma-v2",
    "minrepo",
    {
      includeMachineEvaluationMetrics: false,
    },
  );

  const fullAtTarget = fullAt.find((s) => s.baseDate === targetDate);
  const fullAtypeTarget = fullAtype.find((s) => s.baseDate === targetDate);
  const fullMixedTarget = fullMixed.find((s) => s.baseDate === targetDate);

  assert.ok(fullAtTarget);
  assert.ok(fullAtypeTarget);
  assert.ok(fullMixedTarget);

  // 単機種 vs 混在で完全一致
  assert.deepEqual(
    fullAtTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
    fullMixedTarget.rows
      .filter((r) => r.machineName === "スマスロモンキーターンV")
      .map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullAtypeTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
    fullMixedTarget.rows
      .filter((r) => r.machineName === "スマスロ ハナビ")
      .map((r) => [r.slotNumber, r.huntScore]),
  );

  // 2. 直近90暦日切り出し単日実行 vs 全期間
  const calStart = shiftDate(targetDate, -90);
  const calSlicedAt = atRows.filter((r) => r.target_date >= calStart && r.target_date <= targetDate);
  const singleCalAt = buildHuntScoreSnapshots(
    calSlicedAt,
    calSlicedAt,
    "玉屋409雑餉隈",
    "tamaya-zasshonokuma-v2",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(singleCalAt.length, 1);
  assert.equal(singleCalAt[0].rows[0].slotNumber, "201");
  assert.ok(singleCalAt[0].rows[0].huntScore > singleCalAt[0].rows[1].huntScore);
  assert.deepEqual(
    fullAtTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
    singleCalAt[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // 3. 直近90営業日切り出し単日実行 vs 全期間（非ジャグAタイプ）
  const bizStart = businessDates[Math.max(0, businessDates.length - 90)];
  const bizSlicedAtype = atypeRows.filter((r) => r.target_date >= bizStart && r.target_date <= targetDate);
  const singleBizAtype = buildHuntScoreSnapshots(
    bizSlicedAtype,
    bizSlicedAtype,
    "玉屋409雑餉隈",
    "tamaya-zasshonokuma-v2",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(singleBizAtype.length, 1);
  assert.equal(singleBizAtype[0].rows[0].slotNumber, "127");
  assert.ok(singleBizAtype[0].rows[0].huntScore > singleBizAtype[0].rows[1].huntScore);
  assert.deepEqual(
    fullAtypeTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
    singleBizAtype[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});
