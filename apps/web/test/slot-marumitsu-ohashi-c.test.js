import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";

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

test("スロットまるみつ大橋店の既定共通ロジックが スロットまるみつ大橋式C に設定され既存ロジックも維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("スロットまるみつ大橋店"), "slot-marumitsu-ohashi-c");
  assert.equal(getDefaultHuntScoreLogicKey("スロットまるみつ大橋"), "slot-marumitsu-ohashi-c");
  assert.equal(getDefaultHuntScoreLogicKey("まるみつ大橋店"), "slot-marumitsu-ohashi-c");

  const detail = getHuntScoreLogicDetail("slot-marumitsu-ohashi-c");
  assert.equal(detail.key, "slot-marumitsu-ohashi-c");
  assert.equal(detail.name, "スロットまるみつ大橋式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === "slot-marumitsu-ohashi-c" && option.name === "スロットまるみつ大橋式C",
    ),
  );
  assert.ok(options.some((option) => option.key === "slot-marumitsu-ohashi-a"));
  assert.ok(options.some((option) => option.key === "slot-marumitsu-ohashi-b"));

  // 崩壊した旧ネオアイム専用(v1)は既定割当を解除し式C一本化されている
  const meSettings = buildStoreMachineEvaluationSettings("スロットまるみつ大橋店", [
    "ネオアイムジャグラーEX",
  ]);
  assert.equal(meSettings.length, 1);
  assert.equal(meSettings[0].defaultLogicKey, "");
  assert.equal(meSettings[0].logicKey, "");
});

test("スロットまるみつ大橋式Cはジャグラー系の連敗・急沈み・好調後冷却を正しく計算し推定モードや事前計算列に依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
  ];
  const rows = [];

  // 台1017: 5連敗・3日合計-4500枚・4日角度-375/1000G・3日合算1/240 -> 24+40+16+12+8 = 100点
  for (const date of dates) {
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 1017, {
        diff: -1500,
        games: 4000,
        bb: 9,
        rb: 7,
        extra: { setting_estimate_average: 1.2, setting_estimate_version: 8 },
      }),
    );
  }

  // 台1018: 2日前(step=3)に3500G以上かつボーナス設定5・6推定率50%以上（BB16/RB16 @ 4000G）→ 冷却-6、前日+1500 → -20
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 1018, { diff: -400, games: 4000, bb: 14, rb: 10 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 1018, { diff: -300, games: 4000, bb: 14, rb: 10 }));
  rows.push(
    createRow("ネオアイムジャグラーEX", dates[2], 1018, {
      diff: 1200,
      games: 4000,
      bb: 16,
      rb: 16,
      extra: { setting_estimate_average: 5.1, setting_estimate_version: 8 },
    }),
  );
  rows.push(createRow("ネオアイムジャグラーEX", dates[3], 1018, { diff: -500, games: 4000, bb: 14, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[4], 1018, { diff: 1600, games: 5000, bb: 22, rb: 14 }));

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "スロットまるみつ大橋店", "", "minrepo", {
    targetDate: "2026-06-05",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "スロットまるみつ大橋店",
    "slot-marumitsu-ohashi-c",
    "minrepo",
    {
      targetDate: "2026-06-05",
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "1017");
  assert.equal(snapsBonusFalse[0].rows[0].huntScore, 100);
  assert.equal(snapsBonusFalse[0].rows[1].slotNumber, "1018");
  assert.equal(snapsBonusFalse[0].rows[1].huntScore, 0);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("スロットまるみつ大橋式Cは非ジャグラー機種でも直近90日ローリング基準で単日切出し・複数機種混在と完全一致する", () => {
  const hokutoRows = [];
  const jugglerRows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");

  for (let day = 0; day < 115; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    // ジャグラーは全日稼働、北斗は30日ごとに1日休止日を入れて営業日配列が異なる状況も検証
    jugglerRows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1017, {
        diff: day % 3 === 0 ? 500 : -400,
        games: 4200,
        bb: 15,
        rb: 12,
      }),
    );
    if (day === 15 || day === 60) {
      continue;
    }

    const isLastFive = day >= 110;
    hokutoRows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 701, {
        diff: isLastFive ? -1800 : day % 2 === 0 ? 1200 : -900,
        games: isLastFive ? 3400 : 4500,
        bb: isLastFive ? 18 : 38,
        rb: isLastFive ? 4 : 10,
      }),
    );
    hokutoRows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 702, {
        diff: isLastFive ? 2400 : day % 2 === 0 ? -900 : 1200,
        games: 5200,
        bb: 46,
        rb: 12,
      }),
    );
  }

  const targetDate = "2026-04-25"; // day 114
  const fullSingleSnaps = buildHuntScoreSnapshots(
    hokutoRows,
    hokutoRows,
    "スロットまるみつ大橋店",
    "slot-marumitsu-ohashi-c",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const fullTarget = fullSingleSnaps.find((snap) => snap.baseDate === targetDate);

  // 複数機種混在呼び出し（営業日配列にジャグラーのみ稼働日が含まれる）
  const mixedRows = [...jugglerRows, ...hokutoRows];
  const mixedSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "スロットまるみつ大橋店",
    "slot-marumitsu-ohashi-c",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: true },
  );
  const mixedHokutoRows = mixedSnaps[0].rows.filter((row) => row.machineName === "Lスマスロ北斗の拳");

  // 基準日から直近90暦日（2026-01-26〜2026-04-25）だけ渡した単日実行
  const slicedRows = hokutoRows.filter(
    (row) => row.target_date >= "2026-01-26" && row.target_date <= targetDate,
  );
  const singleSnaps = buildHuntScoreSnapshots(
    slicedRows,
    slicedRows,
    "スロットまるみつ大橋店",
    "slot-marumitsu-ohashi-c",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );

  assert.ok(fullTarget);
  assert.equal(singleSnaps.length, 1);
  assert.equal(singleSnaps[0].rows[0].slotNumber, "701");
  assert.ok(singleSnaps[0].rows[0].huntScore > singleSnaps[0].rows[1].huntScore);

  assert.deepEqual(
    fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    singleSnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    mixedHokutoRows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("スロットまるみつ大橋式Cは14日超の空白後に履歴をリセットし過去の連敗を引き継がない", () => {
  const rows = [
    // 空白前の4連敗
    createRow("ネオアイムジャグラーEX", "2026-05-01", 1017, { diff: -1200, games: 4000, bb: 10, rb: 8 }),
    createRow("ネオアイムジャグラーEX", "2026-05-02", 1017, { diff: -1200, games: 4000, bb: 10, rb: 8 }),
    createRow("ネオアイムジャグラーEX", "2026-05-03", 1017, { diff: -1200, games: 4000, bb: 10, rb: 8 }),
    createRow("ネオアイムジャグラーEX", "2026-05-04", 1017, { diff: -1200, games: 4000, bb: 10, rb: 8 }),
    // 20日空いた後の1敗（リセットにより1連敗扱い）
    createRow("ネオアイムジャグラーEX", "2026-05-24", 1017, { diff: -500, games: 4000, bb: 14, rb: 12 }),
    // 比較用: 空白後の1敗だけの台
    createRow("ネオアイムジャグラーEX", "2026-05-24", 1018, { diff: -500, games: 4000, bb: 14, rb: 12 }),
  ];

  const snaps = buildHuntScoreSnapshots(
    rows,
    rows,
    "スロットまるみつ大橋店",
    "slot-marumitsu-ohashi-c",
    "minrepo",
    { targetDate: "2026-05-24", includeMachineEvaluationMetrics: false },
  );

  assert.equal(snaps.length, 1);
  const bySlot = new Map(snaps[0].rows.map((row) => [row.slotNumber, row.huntScore]));
  assert.equal(bySlot.get("1017"), bySlot.get("1018"));
});
