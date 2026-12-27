import assert from "node:assert/strict";
import test from "node:test";

import {
  buildCombinedHuntScoreSnapshots,
  buildHuntScoreSnapshots,
} from "../lib/hunt-score.js";
import { buildHuntScoreBacktestDetail } from "../lib/hunt-backtest.js";

function buildSlotRow({
  date,
  slotNumber,
  machineName,
  differenceValue = -500,
  gamesCount = 4000,
  bbCount = 10,
  rbCount = 10,
}) {
  return {
    target_date: date,
    slot_number: String(slotNumber),
    machine_name: machineName,
    difference_value: differenceValue,
    games_count: gamesCount,
    bb_count: bbCount,
    rb_count: rbCount,
  };
}

test("includeBreakdowns: false でも全合算と機種別集計の結果は完全一致し、内訳計算だけを省略する", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
    "2026-06-07",
    "2026-06-08",
    "2026-06-09",
    "2026-06-10",
  ];
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    rows.push(
      buildSlotRow({
        date,
        slotNumber: 101,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 3 === 0 ? 1200 : -800,
        gamesCount: 5200,
        bbCount: dayIndex % 3 === 0 ? 25 : 12,
        rbCount: dayIndex % 3 === 0 ? 22 : 10,
      }),
      buildSlotRow({
        date,
        slotNumber: 102,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 2 === 0 ? -1000 : 600,
        gamesCount: 4800,
        bbCount: 16,
        rbCount: 15,
      }),
      buildSlotRow({
        date,
        slotNumber: 201,
        machineName: "ゴーゴージャグラー３",
        differenceValue: dayIndex % 4 === 0 ? 1800 : -400,
        gamesCount: 4500,
        bbCount: 18,
        rbCount: 16,
      }),
    );
  }

  const snapshots = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark", "minrepo", {
    targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-10" },
  });
  const sharedOptions = {
    periodMode: "range",
    startDate: "2026-06-05",
    endDate: "2026-06-10",
    rankMin: 1,
    rankMax: 2,
    scoreMin: 0,
    dayTails: [0, 5],
    weekdays: [0, 6],
  };

  const fullDetail = buildHuntScoreBacktestDetail(snapshots, sharedOptions);
  const compactDetail = buildHuntScoreBacktestDetail(snapshots, {
    ...sharedOptions,
    includeBreakdowns: false,
  });

  assert.equal(fullDetail.breakdowns.length, 5);
  assert.equal(compactDetail.breakdowns.length, 1);
  assert.equal(compactDetail.breakdowns[0].key, "all");
  assert.deepEqual(compactDetail.total, fullDetail.total);
  assert.deepEqual(compactDetail.summaries, fullDetail.summaries);
  assert.deepEqual(compactDetail.graphPoints, fullDetail.graphPoints);
  assert.equal(compactDetail.actualRowCount, fullDetail.actualRowCount);
  assert.equal(compactDetail.matchedDateCount, fullDetail.matchedDateCount);
  assert.equal(compactDetail.targetDateCount, fullDetail.targetDateCount);
});

test("slot-number-gap 方式の店舗でグループ境界と台番距離の隣接判定が正しく計算される", () => {
  // 金時蒲田東口店のグループ定義: [651, 664] と [703, 708]
  const rows = [
    // 651番台と652番台は同グループ距離1、653番台は距離2、655番台は距離4（対象外）
    buildSlotRow({
      date: "2026-06-01",
      slotNumber: 651,
      machineName: "ネオアイムジャグラーEX",
      differenceValue: -500,
      gamesCount: 5000,
      bbCount: 12,
      rbCount: 10,
    }),
    buildSlotRow({
      date: "2026-06-01",
      slotNumber: 652,
      machineName: "ネオアイムジャグラーEX",
      differenceValue: 2200,
      gamesCount: 6000,
      bbCount: 28,
      rbCount: 28,
    }),
    buildSlotRow({
      date: "2026-06-01",
      slotNumber: 653,
      machineName: "ネオアイムジャグラーEX",
      differenceValue: 1800,
      gamesCount: 5500,
      bbCount: 25,
      rbCount: 25,
    }),
    buildSlotRow({
      date: "2026-06-01",
      slotNumber: 655,
      machineName: "ネオアイムジャグラーEX",
      differenceValue: 3000,
      gamesCount: 7000,
      bbCount: 35,
      rbCount: 30,
    }),
    // 別グループ [703, 708] の台
    buildSlotRow({
      date: "2026-06-01",
      slotNumber: 703,
      machineName: "ネオアイムジャグラーEX",
      differenceValue: 2500,
      gamesCount: 6500,
      bbCount: 30,
      rbCount: 30,
    }),
  ];

  const snapshots = buildHuntScoreSnapshots(rows, rows, "金時蒲田東口店", "apark", "minrepo");
  assert.equal(snapshots.length, 1);
  const bySlot = new Map(snapshots[0].rows.map((row) => [String(row.slotNumber), row]));

  const slot651 = bySlot.get("651").machineEvaluationMetrics;
  assert.equal(slot651.previousAdjacentMachineRowCount, 1);
  assert.equal(slot651.previousAdjacentMachineNetTotal, 2200);
  assert.equal(slot651.previousAdjacentMachineNetTotalNear2, 4000);
  assert.equal(slot651.previousAdjacentMachineHighContentCount, 1);
  assert.equal(slot651.previousAdjacentMachineHighContentCountNear2, 2);

  const slot655 = bySlot.get("655").machineEvaluationMetrics;
  // 653とは台番差2なので距離2には入るが距離1には入らない。703は別グループのため対象外。
  assert.equal(slot655.previousAdjacentMachineRowCount, 0);
  assert.equal(slot655.previousAdjacentMachineNetTotalNear2, 1800);

  const slot703 = bySlot.get("703").machineEvaluationMetrics;
  assert.equal(slot703.previousAdjacentMachineRowCount, 0);
  assert.equal(slot703.previousAdjacentMachineNetTotalNear2, 0);
});

test("targetDateRange で対象期間を絞って生成したスナップショットは全期間生成後の絞り込みと一致する", () => {
  const dates = Array.from({ length: 20 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    for (const [slotNumber, machineName] of [
      [101, "マイジャグラーV"],
      [102, "マイジャグラーV"],
      [103, "ネオアイムジャグラーEX"],
    ]) {
      rows.push(
        buildSlotRow({
          date,
          slotNumber,
          machineName,
          differenceValue: ((dayIndex * 7 + slotNumber) % 5 - 2) * 600,
          gamesCount: 3500 + ((dayIndex * 300 + slotNumber * 17) % 3000),
          bbCount: 12 + ((dayIndex + slotNumber) % 15),
          rbCount: 10 + ((dayIndex * 2 + slotNumber) % 14),
        }),
      );
    }
  }

  const allSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "minrepo",
  );
  const rangedSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "minrepo",
    {
      targetDateRange: { startDate: "2026-06-11", endDate: "2026-06-20" },
    },
  );

  const backtestOptions = {
    periodMode: "range",
    startDate: "2026-06-11",
    endDate: "2026-06-20",
    rankMin: 1,
    rankMax: 2,
    scoreMin: 50,
    includeBreakdowns: false,
  };
  const fromAll = buildHuntScoreBacktestDetail(allSnapshots, backtestOptions);
  const fromRanged = buildHuntScoreBacktestDetail(rangedSnapshots, backtestOptions);

  assert.deepEqual(fromRanged.total, fromAll.total);
  assert.deepEqual(fromRanged.summaries, fromAll.summaries);
  assert.equal(fromRanged.actualRowCount, fromAll.actualRowCount);
  assert.equal(fromRanged.matchedDateCount, fromAll.matchedDateCount);
});
