import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";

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

test("プラザ3式が選択肢として維持されており既定はプラザ3式v2へ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ3"), "plaza3-v2");
  assert.equal(getDefaultHuntScoreLogicKey("プラザ３"), "plaza3-v2");
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA3"), "plaza3-v2");

  const detail = getHuntScoreLogicDetail("plaza3");
  assert.equal(detail.key, "plaza3");
  assert.equal(detail.name, "プラザ3式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "plaza3" && option.name === "プラザ3式"));
  assert.ok(options.some((option) => option.key === "apark"));
  assert.ok(options.some((option) => option.key === "apark-kai"));
});

test("プラザ3式はジャグラー系の5本柱を正しく計算し設定推定モード・事前計算済み設定・機種別指標有無に依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
  ];
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isLast = i === dates.length - 1;
    const isTwoDaysAgo = i === dates.length - 2;

    // 台601: 前日大凹み(-2500枚)＋重いボーナス(4500G BB9 RB9 → 合算1/250 BB1/500)
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 601, {
        diff: isLast ? -2500 : -400,
        games: isLast ? 4500 : 4000,
        bb: isLast ? 9 : 14,
        rb: isLast ? 9 : 10,
        extra: {
          setting_estimate_average: 1.5,
          setting_estimate_version: 8,
          setting_estimate_grape_average: 1.8,
          setting_estimate_grape_version: 7,
        },
      }),
    );

    // 台602: 前日高内容(6000G BB24 RB26 → p56>=0.5)だが差枚マイナス(-300枚)の不発リトライ
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 602, {
        diff: isLast ? -300 : -100,
        games: isLast ? 6000 : 4000,
        bb: isLast ? 24 : 14,
        rb: isLast ? 26 : 11,
        extra: {
          setting_estimate_average: 5.5,
          setting_estimate_version: 8,
          setting_estimate_grape_average: 5.2,
          setting_estimate_grape_version: 7,
        },
      }),
    );

    // 台603: 2日前に高内容(中1日冷却対象)かつ前日は浅い凹み(-800枚)
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 603, {
        diff: isTwoDaysAgo ? 1500 : isLast ? -800 : 100,
        games: isTwoDaysAgo ? 6000 : 4000,
        bb: isTwoDaysAgo ? 24 : 13,
        rb: isTwoDaysAgo ? 26 : 11,
        extra: {
          setting_estimate_average: isTwoDaysAgo ? 5.5 : 2.1,
          setting_estimate_version: 8,
        },
      }),
    );

    // 台604: 前日大勝(+3500枚)かつ7日大勝(+5000枚以上)
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 604, {
        diff: isLast ? 3500 : 500,
        games: 6500,
        bb: 30,
        rb: 24,
      }),
    );

    // 台605: 前日極低稼働(500G)
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 605, {
        diff: isLast ? -400 : 0,
        games: isLast ? 500 : 3500,
        bb: isLast ? 1 : 13,
        rb: isLast ? 1 : 10,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "プラザ3", "plaza3", "minrepo", {
    targetDate: "2026-06-06",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(rows, rows, "プラザ3", "plaza3", "minrepo", {
    targetDate: "2026-06-06",
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]));

  // 台601: 基礎16 + 浅凹14 + 深凹(1000/1700)*34=20 + 合算((250-165)/100)*16=13.6 + BB((500-300)/200)*8=8 + d2(2900->1.44) + d7(4500->2.5) = 75.54 -> 76
  assert.equal(bySlot.get("601"), 76);
  // 台602: 基礎16 + 浅凹(300/1500)*14=2.8 + 不発リトライ16 = 34.8 -> 35
  assert.equal(bySlot.get("602"), 35);
  // 台603: 中1日冷却(-8点)が効いて低め
  assert.ok(bySlot.get("603") < bySlot.get("602"));
  // 台604: 前日大勝(-8点)＋7日大勝(-3点) -> 16 - 8 - 3 = 5
  assert.equal(bySlot.get("604"), 5);
  // 台605: 極低稼働(-6点)が効く
  assert.ok(bySlot.get("605") < bySlot.get("602"));

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("プラザ3式は非ジャグラーAT機で直近90営業日平均換算を行い全期間・単日切出し・複数機種混在で点数差分0件になる", () => {
  const atRows = [];
  const jugRows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");

  for (let day = 0; day < 110; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isTarget = day === 109;
    const isTwoDaysAgo = day === 108;

    // L東京喰種: 平均当たり約1/150 (4500Gで30回)
    atRows.push(
      createRow("L東京喰種", dateStr, 801, {
        diff: isTarget ? -5200 : day % 2 === 0 ? 400 : -400,
        games: 4500,
        bb: 0,
        rb: isTarget ? 18 : 30,
      }),
    );
    atRows.push(
      createRow("L東京喰種", dateStr, 802, {
        diff: isTarget ? -400 : isTwoDaysAgo ? 3800 : 200,
        games: 4500,
        bb: 0,
        rb: isTarget ? 40 : 30,
      }),
    );
    atRows.push(
      createRow("L東京喰種", dateStr, 803, {
        diff: isTarget ? 4200 : 300,
        games: 4500,
        bb: 0,
        rb: 34,
      }),
    );

    // 混在実行用のマイジャグラーV
    jugRows.push(
      createRow("マイジャグラーV", dateStr, 501, {
        diff: isTarget ? -2400 : -200,
        games: 5000,
        bb: isTarget ? 10 : 18,
        rb: isTarget ? 11 : 15,
      }),
    );
    jugRows.push(
      createRow("マイジャグラーV", dateStr, 502, {
        diff: isTarget ? 2200 : 200,
        games: 5000,
        bb: 22,
        rb: 17,
      }),
    );
  }

  const targetDate = "2026-04-20"; // day 109
  const fullAtSnaps = buildHuntScoreSnapshots(atRows, atRows, "プラザ3", "plaza3", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullAtTarget = fullAtSnaps.find((snap) => snap.baseDate === targetDate);

  // 基準日から直近90営業日（day 20〜109: 2026-01-21〜2026-04-20）のみ渡す単日実行
  const slicedAtRows = atRows.filter(
    (row) => row.target_date >= "2026-01-21" && row.target_date <= targetDate,
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    slicedAtRows,
    slicedAtRows,
    "プラザ3",
    "plaza3",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );

  // 複数機種混在実行
  const mixedRows = [...atRows, ...jugRows];
  const mixedSnaps = buildHuntScoreSnapshots(mixedRows, mixedRows, "プラザ3", "plaza3", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });
  const fullJugTarget = buildHuntScoreSnapshots(jugRows, jugRows, "プラザ3", "plaza3", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.ok(fullAtTarget);
  assert.equal(singleAtSnaps.length, 1);
  assert.equal(singleAtSnaps[0].rows[0].slotNumber, "801");
  assert.ok(singleAtSnaps[0].rows[0].huntScore > singleAtSnaps[0].rows[1].huntScore);
  assert.ok(singleAtSnaps[0].rows[1].huntScore > singleAtSnaps[0].rows[2].huntScore);

  // 全期間 vs 直近90日切出し単日実行: 完全一致
  assert.deepEqual(
    fullAtTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    singleAtSnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );

  // 単機種 vs 複数機種混在実行: 完全一致（AT・ジャグラー両方）
  const mixedAtRows = mixedSnaps[0].rows.filter((row) => row.machineName === "L東京喰種");
  const mixedJugRows = mixedSnaps[0].rows.filter((row) => row.machineName === "マイジャグラーV");
  assert.deepEqual(
    fullAtTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    mixedAtRows.map((row) => [row.slotNumber, row.huntScore]),
  );
  assert.deepEqual(
    fullJugTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    mixedJugRows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("プラザ3式はAタイプ・BT機（設定表あり／なし）および21日以上高内容なし減点を正しく処理する", () => {
  const rows = [];
  const baseDate = new Date("2026-05-01T00:00:00Z");
  for (let day = 0; day < 25; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isLast = day === 24;

    // クレアの秘宝伝BT（設定表なし→フォールバック高内容判定: G>=3000 & 合算<=145 & RB<=330）
    // 台901: 前日高内容(4000G BB20 RB15 -> 合算1/114.3 RB1/266.7)かつ差枚マイナス(-200) → 不発リトライ+16
    rows.push(
      createRow("クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver.", dateStr, 901, {
        diff: isLast ? -200 : -100,
        games: 4000,
        bb: isLast ? 20 : 12,
        rb: isLast ? 15 : 8,
      }),
    );
    // 台902: 25日間高内容なし（21日以上高内容なし減点 -3 が発動）
    rows.push(
      createRow("クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver.", dateStr, 902, {
        diff: isLast ? -200 : -100,
        games: 4000,
        bb: 12,
        rb: 8,
      }),
    );
  }

  const targetDate = "2026-05-25";
  const snaps = buildHuntScoreSnapshots(rows, rows, "プラザ3", "plaza3", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  });
  assert.equal(snaps.length, 1);
  const bySlot = new Map(snaps[0].rows.map((row) => [row.slotNumber, row.huntScore]));
  assert.ok(bySlot.get("901") > bySlot.get("902"));
  // 台901: 基礎16 + 浅凹(200/1500)*14(1.8667) + 不発リトライ16 = 33.87 -> 34
  assert.equal(bySlot.get("901"), 34);
  // 台902: 基礎16 + 浅凹1.8667 + 合算(200->5.6) + BB(333.33->1.3333) - 長期放置3 = 21.8 -> 22
  assert.equal(bySlot.get("902"), 22);
});
