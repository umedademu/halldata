import assert from "node:assert/strict";
import test from "node:test";

import {
  buildMachineEvaluationSettingsSignature,
  buildPrecomputedBacktestDataVersion,
  buildPrecomputedBacktestSnapshotPath,
  combinePrecomputedLogicSnapshots,
  filterPrecomputedSnapshotsForRequest,
  isPrecomputedBacktestPayloadValid,
  listDefaultPrecomputeLogicKeysForStore,
  unpackPrecomputedBacktestPayload,
} from "../lib/backtest-precompute.js";
import { withEffectiveBonusCounts } from "../lib/bonus-counts.js";
import {
  getHuntMachineCategory,
  isHuntJugglerMachine,
} from "../lib/hunt-machine-display.js";
import {
  buildCombinedHuntScoreSnapshots,
  buildHuntScoreSnapshots,
} from "../lib/hunt-score.js";
import { buildHuntScoreBacktestDetail } from "../lib/hunt-backtest.js";
import {
  buildPrecomputedSnapshotCacheKey,
  buildStaticStoreEntryCacheKey,
  createTtlLruCache,
} from "../lib/server-memory-cache.js";
import {
  CROSS_STORE_MACHINE_INDEX_VERSION,
  buildCrossStoreMachineIndexRecord,
  buildLightweightStaticStoreFromIndexRecord,
  isCrossStoreMachineIndexRecordFresh,
  mergeCrossStoreMachineIndexPayload,
} from "../lib/cross-store-machine-index.js";
import {
  canFilterCrossStoreRowsOnClient,
  filterAndRankCrossStoreBacktestRows,
  parseCrossStoreOptionsFromFormData,
} from "../lib/cross-store-backtest-client.js";
import { computePrecomputedFilesForStore } from "../scripts/precompute-backtest-snapshots.mjs";
import {
  canReaggregateBacktestOnClient,
  packSnapshotsForClientBacktest,
  parseBacktestOptionsFromFormData,
  reaggregateBacktestOnClient,
  unpackSnapshotsForClientBacktest,
} from "../lib/hunt-backtest-client.js";
import {
  calculateEstimatedCoinHoldDifferenceValue,
} from "../lib/machine-difference.js";
import {
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
} from "../lib/machine-evaluation.js";
import {
  calculateSettingEstimate,
  getSettingEstimateDefinition,
  SETTING_ESTIMATE_VALUE_VERSION,
} from "../lib/setting-estimates.js";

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

test("includeMachineEvaluationMetrics: false と machineEvaluationMachineNames 指定でも狙い度・機種別評価・バックテスト結果が一致する", () => {
  const dates = Array.from({ length: 16 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    for (const [slotNumber, machineName] of [
      [101, "マイジャグラーV"],
      [102, "マイジャグラーV"],
      [201, "ネオアイムジャグラーEX"],
      [202, "ネオアイムジャグラーEX"],
      [301, "L北斗の拳"],
      [302, "L北斗の拳"],
    ]) {
      rows.push(
        buildSlotRow({
          date,
          slotNumber,
          machineName,
          differenceValue: ((dayIndex * 5 + slotNumber) % 7 - 3) * 550,
          gamesCount: 3800 + ((dayIndex * 410 + slotNumber * 29) % 3600),
          bbCount: 14 + ((dayIndex * 3 + slotNumber) % 16),
          rbCount: 12 + ((dayIndex * 2 + slotNumber) % 15),
        }),
      );
    }
  }

  const targetDateRange = { startDate: "2026-06-10", endDate: "2026-06-16" };
  const targetMachineNames = ["マイジャグラーV", "ネオアイムジャグラーEX", "L北斗の拳"];
  const evalSettings = buildStoreMachineEvaluationSettings("Aパーク春日店", targetMachineNames);
  const definedMachineNames = evalSettings
    .filter((setting) => setting.hasDefinition)
    .map((setting) => setting.machineName);

  const fullSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "bonus",
    {
      targetDateRange,
      machineEvaluationHistoryWindowDays: 60,
    },
  );
  const selectiveSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "bonus",
    {
      targetDateRange,
      machineEvaluationHistoryWindowDays: 60,
      machineEvaluationMachineNames: definedMachineNames,
    },
  );
  const lightSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "bonus",
    {
      targetDateRange,
      includeMachineEvaluationMetrics: false,
    },
  );

  assert.equal(lightSnapshots.length, fullSnapshots.length);
  for (let i = 0; i < fullSnapshots.length; i += 1) {
    assert.equal(lightSnapshots[i].rows.length, fullSnapshots[i].rows.length);
    for (let j = 0; j < fullSnapshots[i].rows.length; j += 1) {
      assert.equal(lightSnapshots[i].rows[j].rowKey, fullSnapshots[i].rows[j].rowKey);
      assert.equal(lightSnapshots[i].rows[j].huntScore, fullSnapshots[i].rows[j].huntScore);
      assert.equal(lightSnapshots[i].rows[j].rank, fullSnapshots[i].rows[j].rank);
    }
  }

  const decoratedFull = decorateSnapshotsWithMachineEvaluation(fullSnapshots, evalSettings, {
    storeName: "Aパーク春日店",
  });
  const decoratedSelective = decorateSnapshotsWithMachineEvaluation(
    selectiveSnapshots,
    evalSettings,
    { storeName: "Aパーク春日店" },
  );

  for (let i = 0; i < decoratedFull.length; i += 1) {
    for (let j = 0; j < decoratedFull[i].rows.length; j += 1) {
      assert.deepEqual(
        decoratedSelective[i].rows[j].machineEvaluation,
        decoratedFull[i].rows[j].machineEvaluation,
      );
    }
  }

  const backtestOptions = {
    periodMode: "range",
    startDate: "2026-06-10",
    endDate: "2026-06-16",
    machineOrder: targetMachineNames,
    settingDistribution: "show",
    machineEvaluationMode: "and",
    dayTails: [1, 5],
    weekdays: [0, 6],
  };
  assert.deepEqual(
    buildHuntScoreBacktestDetail(decoratedSelective, backtestOptions),
    buildHuntScoreBacktestDetail(decoratedFull, backtestOptions),
  );
  assert.deepEqual(
    buildHuntScoreBacktestDetail(lightSnapshots, { ...backtestOptions, machineEvaluationMode: "common" }),
    buildHuntScoreBacktestDetail(fullSnapshots, { ...backtestOptions, machineEvaluationMode: "common" }),
  );
});

test("単一走査の内訳集計は通常日と特定日合算の和が全合算と一致し、設定分布表示も正しく集計される", () => {
  const dates = Array.from({ length: 12 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    rows.push(
      buildSlotRow({
        date,
        slotNumber: 101,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 2 === 0 ? 1500 : -600,
        gamesCount: 6000,
        bbCount: dayIndex % 2 === 0 ? 27 : 15,
        rbCount: dayIndex % 2 === 0 ? 25 : 14,
      }),
      buildSlotRow({
        date,
        slotNumber: 102,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 3 === 0 ? 900 : -900,
        gamesCount: 5400,
        bbCount: 18,
        rbCount: 17,
      }),
    );
  }

  const snapshots = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark", "bonus", {
    targetDateRange: { startDate: "2026-06-03", endDate: "2026-06-11" },
  });
  const detail = buildHuntScoreBacktestDetail(snapshots, {
    periodMode: "range",
    startDate: "2026-06-03",
    endDate: "2026-06-11",
    machineRankMin: 1,
    machineRankMax: 1,
    settingDistribution: "show",
    settingEstimateMode: "grape",
    dayTails: [5],
    weekdays: [0, 6],
  });

  const byKey = Object.fromEntries(detail.breakdowns.map((entry) => [entry.key, entry]));
  assert.equal(detail.breakdowns.length, 5);
  assert.equal(
    byKey.normal.actualRowCount + byKey.eventTotal.actualRowCount,
    byKey.all.actualRowCount,
  );
  assert.equal(
    byKey.normal.total.differenceTotal + byKey.eventTotal.total.differenceTotal,
    byKey.all.total.differenceTotal,
  );
  assert.equal(
    byKey.normal.total.nonmatchingSummary.actualRowCount +
      byKey.eventTotal.total.nonmatchingSummary.actualRowCount,
    byKey.all.total.nonmatchingSummary.actualRowCount,
  );
  assert.ok(byKey.all.total.settingEstimateSampleCount > 0);
  assert.ok(Number.isFinite(byKey.all.total.averageSetting));
});

test("保存済み推定差枚の高速経路と設定推定計算が整合する", () => {
  const rowWithCurrentPrecomputed = {
    machine_name: "マイジャグラーV",
    games_count: 6000,
    bb_count: 24,
    rb_count: 24,
    difference_value: 1500,
    estimated_difference_value: 1432,
    estimated_difference_version: SETTING_ESTIMATE_VALUE_VERSION,
    setting_estimate_version: SETTING_ESTIMATE_VALUE_VERSION,
  };
  assert.equal(
    calculateEstimatedCoinHoldDifferenceValue(rowWithCurrentPrecomputed, "マイジャグラーV"),
    1432,
  );

  const rowWithOldVersion = {
    ...rowWithCurrentPrecomputed,
    estimated_difference_value: 99999,
    estimated_difference_version: SETTING_ESTIMATE_VALUE_VERSION - 1,
  };
  const recomputed = calculateEstimatedCoinHoldDifferenceValue(rowWithOldVersion, "マイジャグラーV");
  assert.ok(Number.isFinite(recomputed));
  assert.notEqual(recomputed, 99999);

  const definition = getSettingEstimateDefinition("マイジャグラーV");
  const bonusEstimate = calculateSettingEstimate(definition, rowWithCurrentPrecomputed, {
    mode: "bonus",
  });
  const grapeEstimate = calculateSettingEstimate(definition, rowWithCurrentPrecomputed, {
    mode: "grape",
  });
  assert.ok(bonusEstimate && Number.isFinite(bonusEstimate.average));
  assert.ok(grapeEstimate && Number.isFinite(grapeEstimate.average));
  assert.ok(bonusEstimate.average >= 1 && bonusEstimate.average <= 6);
  assert.ok(grapeEstimate.average >= 1 && grapeEstimate.average <= 6);
});

test("ブラウザ内再集計の圧縮復元と再集計結果がサーバー集計と完全一致する", () => {
  const dates = Array.from({ length: 14 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    rows.push(
      buildSlotRow({
        date,
        slotNumber: 101,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 2 === 0 ? 1100 : -700,
        gamesCount: 5500,
        bbCount: 22,
        rbCount: 20,
      }),
      buildSlotRow({
        date,
        slotNumber: 102,
        machineName: "ネオアイムジャグラーEX",
        differenceValue: dayIndex % 3 === 0 ? 1600 : -500,
        gamesCount: 5000,
        bbCount: 20,
        rbCount: 19,
      }),
    );
    // 後半7日だけ存在する機種（絞り込み時の対象集計日一致を確認）
    if (dayIndex >= 7) {
      rows.push(
        buildSlotRow({
          date,
          slotNumber: 201,
          machineName: "新ハナビ",
          differenceValue: 800,
          gamesCount: 4200,
          bbCount: 16,
          rbCount: 14,
        }),
      );
    }
  }

  const machineOrder = ["マイジャグラーV", "ネオアイムジャグラーEX", "新ハナビ"];
  const evalSettings = buildStoreMachineEvaluationSettings("Aパーク春日店", machineOrder);
  const baseSnapshots = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "bonus",
    {
      targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-14" },
      machineEvaluationHistoryWindowDays: 60,
    },
  );
  const decoratedSnapshots = decorateSnapshotsWithMachineEvaluation(baseSnapshots, evalSettings, {
    storeName: "Aパーク春日店",
  });

  // 上限超過時は安全に null を返してサーバー実行へフォールバックする
  assert.equal(packSnapshotsForClientBacktest(decoratedSnapshots, { maxRows: 5 }), null);

  const packed = packSnapshotsForClientBacktest(decoratedSnapshots);
  assert.ok(packed);
  const unpacked = unpackSnapshotsForClientBacktest(JSON.parse(JSON.stringify(packed)));

  const loadedScope = {
    hasCompactSnapshots: true,
    loadedStartDate: "2026-06-05",
    loadedEndDate: "2026-06-14",
    storeLatestDate: "2026-06-14",
    loadedMachineNames: machineOrder,
    machineOrder,
    machineSlotCounts: { マイジャグラーV: 1, ネオアイムジャグラーEX: 1, 新ハナビ: 1 },
    allMachineOptions: [
      { name: "マイジャグラーV", earliestDate: "2026-06-01", latestDate: "2026-06-14", slotCount: 1 },
      { name: "ネオアイムジャグラーEX", earliestDate: "2026-06-01", latestDate: "2026-06-14", slotCount: 1 },
      { name: "新ハナビ", earliestDate: "2026-06-08", latestDate: "2026-06-14", slotCount: 1 },
    ],
    huntScoreLogic: { key: "apark", name: "Aパーク" },
    huntScoreLogics: [
      { key: "apark", name: "Aパーク" },
      { key: "loss-days-5", name: "5日凹み" },
    ],
    huntScoreLogicKeys: ["apark", "loss-days-5"],
    scoreDifferenceMode: "bonus",
    settingEstimateMode: "bonus",
    beamHikariNeoSpatialSelectionEnabled: false,
  };

  // 条件・差枚基準・設定分布・複数ロジックAND・機種絞り込み・期間縮小は全てブラウザ内再集計可能
  const eligibleOptions = parseBacktestOptionsFromFormData([
    ["periodMode", "range"],
    ["startDate", "2026-06-06"],
    ["endDate", "2026-06-13"],
    ["machineTouched", "1"],
    ["machine", "マイジャグラーV"],
    ["machine", "ネオアイムジャグラーEX"],
    ["huntScoreLogicKey", "apark"],
    ["huntScoreLogicKey", "loss-days-5"],
    ["logicConditionMode", "and"],
    ["machineEvaluationMode", "and"],
    ["scoreDifferenceMode", "bonus"],
    ["differenceMode", "estimated"],
    ["settingEstimateMode", "bonus"],
    ["settingDistribution", "show"],
    ["machineRankMin", "1"],
    ["machineRankMax", "2"],
    ["backtestEventTouched", "1"],
    ["backtestDayTail", "6"],
    ["backtestWeekday", "6"],
  ]);
  assert.equal(canReaggregateBacktestOnClient(eligibleOptions, loadedScope), true);

  const clientResult = reaggregateBacktestOnClient(unpacked, eligibleOptions, loadedScope);
  const serverResult = buildHuntScoreBacktestDetail(decoratedSnapshots, {
    ...eligibleOptions,
    huntScoreLogicKeys: loadedScope.huntScoreLogicKeys,
    huntScoreLogics: loadedScope.huntScoreLogics,
    scoreDifferenceMode: loadedScope.scoreDifferenceMode,
    settingEstimateMode: loadedScope.settingEstimateMode,
    machineSlotCounts: loadedScope.machineSlotCounts,
    machineOrder: loadedScope.machineOrder,
  });
  assert.deepEqual(clientResult.backtest.breakdowns, serverResult.breakdowns);
  assert.deepEqual(clientResult.backtest.total, serverResult.total);

  // 新ハナビだけに絞った場合は、新ハナビが存在する日数だけに targetDateCount が一致する
  const narrowedMachineOptions = parseBacktestOptionsFromFormData([
    ["periodMode", "range"],
    ["startDate", "2026-06-05"],
    ["endDate", "2026-06-14"],
    ["machineTouched", "1"],
    ["machine", "新ハナビ"],
    ["huntScoreLogicKey", "apark"],
    ["huntScoreLogicKey", "loss-days-5"],
    ["scoreDifferenceMode", "bonus"],
    ["settingEstimateMode", "bonus"],
    ["backtestEventTouched", "1"],
  ]);
  assert.equal(canReaggregateBacktestOnClient(narrowedMachineOptions, loadedScope), true);
  const narrowedClient = reaggregateBacktestOnClient(unpacked, narrowedMachineOptions, loadedScope);
  assert.equal(narrowedClient.backtest.targetDateCount, 7);

  // 期間拡大・ロジック変更・狙い度差枚基準変更・設定推定基準変更・未読込機種追加・空間選定切替はサーバーへ戻す
  assert.equal(
    canReaggregateBacktestOnClient(
      { ...eligibleOptions, startDate: "2026-06-01", endDate: "2026-06-14" },
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canReaggregateBacktestOnClient(
      { ...eligibleOptions, huntScoreLogicKeys: ["apark"] },
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canReaggregateBacktestOnClient(
      { ...eligibleOptions, scoreDifferenceMode: "minrepo" },
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canReaggregateBacktestOnClient(
      { ...eligibleOptions, settingEstimateMode: "grape" },
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canReaggregateBacktestOnClient(
      { ...eligibleOptions, beamHikariNeoSpatialSelection: "on" },
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canReaggregateBacktestOnClient(
      {
        ...eligibleOptions,
        machineNames: ["ゴーゴージャグラー3"],
      },
      {
        ...loadedScope,
        allMachineOptions: [
          ...loadedScope.allMachineOptions,
          { name: "ゴーゴージャグラー3", earliestDate: "2026-06-01", latestDate: "2026-06-14", slotCount: 1 },
        ],
      },
    ),
    false,
  );
});

test("事前計算スナップショットの生成・検証・複数ロジック結合がライブ計算と完全一致する", () => {
  const dates = Array.from({ length: 16 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    for (const [slotNumber, machineName] of [
      [101, "マイジャグラーV"],
      [102, "マイジャグラーV"],
      [201, "ネオアイムジャグラーEX"],
      [202, "ネオアイムジャグラーEX"],
      [301, "ファンキージャグラー２ＫＴ"],
      [302, "ファンキージャグラー２ＫＴ"],
    ]) {
      rows.push(
        buildSlotRow({
          date,
          slotNumber,
          machineName,
          differenceValue: ((dayIndex * 7 + slotNumber) % 9 - 4) * 420,
          gamesCount: 3600 + ((dayIndex * 370 + slotNumber * 31) % 3800),
          bbCount: 13 + ((dayIndex * 3 + slotNumber) % 16),
          rbCount: 11 + ((dayIndex * 2 + slotNumber) % 15),
        }),
      );
    }
  }

  const staticStore = {
    store: {
      id: "store-test-apark",
      storeName: "Aパーク春日店",
      eventDayTails: [0],
      eventWeekdays: [0, 6],
    },
    summary: {
      latestDate: "2026-06-16",
      recordCount: rows.length,
      machineCount: 3,
      closedDateCount: 0,
    },
    machines: [
      { machineName: "マイジャグラーV", earliestDate: "2026-06-01", latestDate: "2026-06-16", slotCount: 2 },
      { machineName: "ネオアイムジャグラーEX", earliestDate: "2026-06-01", latestDate: "2026-06-16", slotCount: 2 },
      { machineName: "ファンキージャグラー２ＫＴ", earliestDate: "2026-06-01", latestDate: "2026-06-16", slotCount: 2 },
    ],
  };

  assert.deepEqual(listDefaultPrecomputeLogicKeysForStore("ビームヒカリ"), [
    "beam-hikari-store-common-v2",
  ]);
  assert.equal(
    buildPrecomputedBacktestSnapshotPath("store-test-apark", "apark", "bonus", "bonus"),
    "stores/store-test-apark/backtest-snapshots/v1/apark__bonus__bonus.json",
  );
  assert.deepEqual(buildPrecomputedBacktestDataVersion(staticStore), {
    latestDate: "2026-06-16",
    recordCount: rows.length,
    machineCount: 3,
    closedDateCount: 0,
  });

  const precomputedFiles = computePrecomputedFilesForStore({
    staticStore,
    records: rows,
    logicKeys: ["apark", "loss-days-5"],
    scoreDifferenceModes: ["bonus"],
    settingEstimateModes: ["bonus"],
    days: 180,
  });
  assert.equal(precomputedFiles.length, 2);
  const [aparkFile, lossDaysFile] = precomputedFiles;
  const defaultEvalSettings = buildStoreMachineEvaluationSettings(
    "Aパーク春日店",
    ["マイジャグラーV", "ネオアイムジャグラーEX", "ファンキージャグラー２ＫＴ"],
    {},
  );
  const expectedEvalSig = buildMachineEvaluationSettingsSignature(defaultEvalSettings);

  // 鮮度・範囲・バージョン検証（全期間カバーなので開始日が古くても有効）
  assert.equal(
    isPrecomputedBacktestPayloadValid(aparkFile.payload, {
      staticStore,
      logicKey: "apark",
      scoreDifferenceMode: "bonus",
      settingEstimateMode: "bonus",
      targetDateRange: { startDate: "2026-01-01", endDate: "2026-06-16" },
      requireAllTargetMachines: true,
      requireDefaultMachineEvaluation: true,
      expectedMachineEvaluationSignature: expectedEvalSig,
    }),
    true,
  );
  // レコード数変化・店休日数変化・差枚基準不一致・署名不一致は確実に無効化される
  assert.equal(
    isPrecomputedBacktestPayloadValid(aparkFile.payload, {
      staticStore: { ...staticStore, summary: { ...staticStore.summary, recordCount: rows.length + 1 } },
      logicKey: "apark",
      scoreDifferenceMode: "bonus",
      settingEstimateMode: "bonus",
    }),
    false,
  );
  assert.equal(
    isPrecomputedBacktestPayloadValid(aparkFile.payload, {
      staticStore: { ...staticStore, summary: { ...staticStore.summary, closedDateCount: 1 } },
      logicKey: "apark",
      scoreDifferenceMode: "bonus",
      settingEstimateMode: "bonus",
    }),
    false,
  );
  assert.equal(
    isPrecomputedBacktestPayloadValid(aparkFile.payload, {
      staticStore,
      logicKey: "apark",
      scoreDifferenceMode: "minrepo",
      settingEstimateMode: "bonus",
    }),
    false,
  );
  assert.equal(
    isPrecomputedBacktestPayloadValid(aparkFile.payload, {
      staticStore,
      logicKey: "apark",
      scoreDifferenceMode: "bonus",
      settingEstimateMode: "bonus",
      requireDefaultMachineEvaluation: true,
      expectedMachineEvaluationSignature: "mismatch",
    }),
    false,
  );

  // 単一ロジック（共通モード＆機種別ANDモード）の完全一致確認
  const liveSingle = decorateSnapshotsWithMachineEvaluation(
    buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark", "bonus", {
      targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-16" },
      machineEvaluationHistoryWindowDays: 60,
    }),
    defaultEvalSettings,
    {
      storeName: "Aパーク春日店",
      eventFilters: { dayTails: [0], monthDays: [], weekdays: [0, 6], zoro: false, isActive: true },
    },
  );
  const precomputedSingle = filterPrecomputedSnapshotsForRequest(
    unpackPrecomputedBacktestPayload(JSON.parse(JSON.stringify(aparkFile.payload))),
    { targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-16" } },
  );
  const singleOpts = {
    periodMode: "range",
    startDate: "2026-06-05",
    endDate: "2026-06-16",
    machineEvaluationMode: "and",
    settingDistribution: "show",
    dayTails: [0],
    weekdays: [0, 6],
  };
  assert.deepEqual(
    buildHuntScoreBacktestDetail(precomputedSingle, singleOpts),
    buildHuntScoreBacktestDetail(liveSingle, singleOpts),
  );

  // 複数ロジック結合（合計点＆各ロジックAND＆機種絞り込み）の完全一致確認
  const liveCombined = buildCombinedHuntScoreSnapshots(
    rows,
    rows,
    "Aパーク春日店",
    ["apark", "loss-days-5"],
    "bonus",
    {
      targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-16" },
      includeMachineEvaluationMetrics: false,
    },
  );
  const mergedPrecomputed = filterPrecomputedSnapshotsForRequest(
    combinePrecomputedLogicSnapshots(
      [
        unpackPrecomputedBacktestPayload(JSON.parse(JSON.stringify(aparkFile.payload))),
        unpackPrecomputedBacktestPayload(JSON.parse(JSON.stringify(lossDaysFile.payload))),
      ],
      ["apark", "loss-days-5"],
      "Aパーク春日店",
    ),
    {
      targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-16" },
      allowedMachineNames: ["マイジャグラーV", "ネオアイムジャグラーEX"],
    },
  );
  const multiOpts = {
    periodMode: "range",
    startDate: "2026-06-05",
    endDate: "2026-06-16",
    machineNames: ["マイジャグラーV", "ネオアイムジャグラーEX"],
    machineOrder: ["マイジャグラーV", "ネオアイムジャグラーEX", "ファンキージャグラー２ＫＴ"],
    machineTouched: true,
    huntScoreLogicKeys: ["apark", "loss-days-5"],
    logicConditionMode: "and",
    machineRankMin: 1,
    machineRankMax: 2,
    settingDistribution: "show",
  };
  assert.deepEqual(
    buildHuntScoreBacktestDetail(mergedPrecomputed, multiOpts),
    buildHuntScoreBacktestDetail(liveCombined, multiOpts),
  );
});

test("データ版数連動メモリキャッシュは期限・容量・更新検知を正しく制御する", () => {
  const cache = createTtlLruCache({
    maxEntries: 2,
    ttlMs: 1000,
    maxWeight: 10,
    getWeight: (value) => value.weight,
  });

  assert.equal(cache.set("a", { id: "a", weight: 4 }, 100), true);
  assert.equal(cache.set("b", { id: "b", weight: 4 }, 200), true);
  // a を参照して直近使用へ更新したあと c を入れると b が追い出される
  assert.equal(cache.get("a", 300)?.id, "a");
  assert.equal(cache.set("c", { id: "c", weight: 5 }, 350), true);
  assert.equal(cache.get("b", 400), undefined);
  assert.equal(cache.get("a", 400)?.id, "a");
  assert.equal(cache.get("c", 400)?.id, "c");
  // TTL超過で自動失効
  assert.equal(cache.get("a", 1200), undefined);
  // 上限重量を超えるエントリは保存しない
  assert.equal(cache.set("huge", { id: "huge", weight: 11 }, 1200), false);

  const baseEntry = {
    id: "store-1",
    storeName: "Aパーク春日店",
    dataFile: "stores/store-1.json",
    latestDate: "2026-09-01",
    recordCount: 1000,
    machineCount: 20,
    closedDateCount: 0,
    eventDayTails: [0],
    eventMonthDays: [],
    eventZoro: false,
    eventWeekdays: [0, 6],
  };
  const key1 = buildStaticStoreEntryCacheKey(baseEntry);
  assert.equal(key1, buildStaticStoreEntryCacheKey({ ...baseEntry }));
  assert.notEqual(key1, buildStaticStoreEntryCacheKey({ ...baseEntry, latestDate: "2026-09-02" }));
  assert.notEqual(key1, buildStaticStoreEntryCacheKey({ ...baseEntry, recordCount: 1001 }));
  assert.notEqual(key1, buildStaticStoreEntryCacheKey({ ...baseEntry, closedDateCount: 1 }));
  assert.notEqual(key1, buildStaticStoreEntryCacheKey({ ...baseEntry, eventDayTails: [0, 5] }));

  const snapKey1 = buildPrecomputedSnapshotCacheKey(
    "stores/store-1/backtest-snapshots/v1/apark__bonus__bonus.json",
    { latestDate: "2026-09-01", recordCount: 1000, machineCount: 20, closedDateCount: 0 },
    { resetHistoryGapDays: null, resetHistoryDates: [], slotHistoryStartDates: [] },
  );
  const snapKey2 = buildPrecomputedSnapshotCacheKey(
    "stores/store-1/backtest-snapshots/v1/apark__bonus__bonus.json",
    { latestDate: "2026-09-02", recordCount: 1000, machineCount: 20, closedDateCount: 0 },
    { resetHistoryGapDays: null, resetHistoryDates: [], slotHistoryStartDates: [] },
  );
  assert.notEqual(snapKey1, snapKey2);
});

test("ボーナス加算と機種カテゴリ判定の高速化は再呼び出し・変更コピーとも整合する", () => {
  const raw = {
    machine_name: "Lパチスロ北斗の拳",
    games_count: 5000,
    bb_count: 10,
    rb_count: 0,
    at_count: 15,
    at_display_slot: "rb",
    at_source: "daidata_online",
  };
  const first = withEffectiveBonusCounts(raw);
  const second = withEffectiveBonusCounts(first);
  assert.equal(second, first);
  assert.equal(first.rb_count, 15);
  // スプレッドで値を変えたコピーは非列挙マークが外れて正しく再計算される
  const modified = withEffectiveBonusCounts({ ...first, at_count: 20 });
  assert.notEqual(modified, first);
  assert.equal(modified.rb_count, 20);
  // JSON出力へ内部マークが漏れない
  assert.equal(Object.keys(first).every((k) => typeof k === "string"), true);

  assert.equal(isHuntJugglerMachine("マイジャグラーV"), true);
  assert.equal(isHuntJugglerMachine("マイジャグラーＶ"), true);
  assert.equal(isHuntJugglerMachine("L北斗の拳"), false);
  assert.equal(getHuntMachineCategory("新ハナビ"), "hanabi");
});

test("店舗横断用の軽量機種インデックスは鮮度判定・軽量復元・差分マージを正しく行う", () => {
  const storeEntry = {
    id: "store-alpha",
    storeName: "テスト店舗A",
    storeUrl: "https://example.test/a",
    prefectureName: "福岡県",
    areaName: "福岡市",
    latestDate: "2026-10-15",
    recordCount: 12345,
    machineCount: 2,
    closedDateCount: 1,
    dataFile: "stores/store-alpha.json",
  };
  const staticStore = {
    store: {
      id: "store-alpha",
      storeName: "テスト店舗A",
      storeUrl: "https://example.test/a",
      prefectureName: "福岡県",
      areaName: "福岡市",
    },
    summary: {
      latestDate: "2026-10-15",
      recordCount: 12345,
      machineCount: 2,
      closedDateCount: 1,
    },
    machines: [
      {
        machineName: "マイジャグラーV",
        earliestDate: "2026-01-01",
        latestDate: "2026-10-15",
        slotCount: 18,
        dataFile: "stores/store-alpha/machines/myjug.json",
      },
      {
        machineName: "ネオアイムジャグラーEX",
        earliestDate: "2026-05-01",
        latestDate: "2026-10-15",
        slotCount: 24,
        dataFile: "stores/store-alpha/machines/neoim.json",
      },
    ],
  };

  const record = buildCrossStoreMachineIndexRecord(staticStore, storeEntry);
  assert.ok(record);
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, storeEntry), true);

  // 最新日・件数・機種数・店休日数・店舗名のいずれかが変わったら即座に再取得対象になる
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, { ...storeEntry, latestDate: "2026-10-16" }), false);
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, { ...storeEntry, recordCount: 12346 }), false);
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, { ...storeEntry, machineCount: 3 }), false);
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, { ...storeEntry, closedDateCount: 2 }), false);
  assert.equal(isCrossStoreMachineIndexRecordFresh(record, { ...storeEntry, storeName: "テスト店舗A改" }), false);

  const lightweight = buildLightweightStaticStoreFromIndexRecord(storeEntry, record);
  assert.equal(lightweight._fromCrossStoreMachineIndex, true);
  assert.equal(lightweight.store.id, "store-alpha");
  assert.equal(lightweight.store.prefectureName, "福岡県");
  assert.equal(lightweight.summary.latestDate, "2026-10-15");
  assert.deepEqual(
    lightweight.machines.map((m) => ({
      machineName: m.machineName,
      earliestDate: m.earliestDate,
      latestDate: m.latestDate,
      slotCount: m.slotCount,
      dataFile: m.dataFile,
    })),
    [
      {
        machineName: "マイジャグラーV",
        earliestDate: "2026-01-01",
        latestDate: "2026-10-15",
        slotCount: 18,
        dataFile: "",
      },
      {
        machineName: "ネオアイムジャグラーEX",
        earliestDate: "2026-05-01",
        latestDate: "2026-10-15",
        slotCount: 24,
        dataFile: "",
      },
    ],
  );

  const merged = mergeCrossStoreMachineIndexPayload(
    { version: CROSS_STORE_MACHINE_INDEX_VERSION, stores: { "store-old": { v: "x", n: "旧", l: null, m: [] } } },
    { "store-alpha": record },
  );
  assert.equal(merged.version, CROSS_STORE_MACHINE_INDEX_VERSION);
  assert.ok(merged.stores["store-old"]);
  assert.ok(Array.isArray(merged.names));
  assert.ok(Array.isArray(merged.dates));
  // 辞書圧縮された状態から元と完全一致で復元でき、再マージしても壊れない
  const restoredFromMerged = buildLightweightStaticStoreFromIndexRecord(
    storeEntry,
    merged.stores["store-alpha"],
    merged,
  );
  assert.deepEqual(restoredFromMerged.machines, lightweight.machines);
  const reMerged = mergeCrossStoreMachineIndexPayload(merged, {});
  const restoredAfterReMerge = buildLightweightStaticStoreFromIndexRecord(
    storeEntry,
    reMerged.stores["store-alpha"],
    reMerged,
  );
  assert.deepEqual(restoredAfterReMerge.machines, lightweight.machines);
});

test("店舗横断バックテストのブラウザ内即時再集計は判定・絞込・順位付けを厳密に行う", () => {
  const loadedScope = {
    hasClientRows: true,
    huntScoreLogicKeys: ["apark"],
    periodMode: "recent",
    recentDays: 30,
    startDate: null,
    endDate: null,
    availableMachineNames: ["マイジャグラーV", "ゴーゴージャグラー３", "SアイムジャグラーＥＸ", "ネオアイムジャグラーEX"],
    selectedMachineNames: ["マイジャグラーV", "SアイムジャグラーＥＸ", "ネオアイムジャグラーEX"],
    combineAimJuggler: true,
    combineHanabi: true,
    scoreDifferenceMode: "bonus",
    differenceMode: "bonus",
    settingEstimateMode: "bonus",
    settingDistribution: "show",
    eventFilters: { dayTails: [], zoro: false, weekdays: [], monthDays: [] },
    scoreMaxLimit: 100,
    machineRankMin: 1,
    machineRankMax: 3,
    selectedRankMin: null,
    selectedRankMax: null,
    scoreMin: 70,
    scoreMax: null,
    machineUpperGapMin: null,
    machineUpperGapMax: null,
    machineNextGapMin: null,
    machineNextGapMax: null,
    selectedUpperGapMin: null,
    selectedUpperGapMax: null,
    selectedNextGapMin: null,
    selectedNextGapMax: null,
    machineRankRequired: true,
    selectedRankRequired: true,
    scoreRequired: true,
    machineUpperGapRequired: false,
    machineNextGapRequired: false,
    selectedUpperGapRequired: false,
    selectedNextGapRequired: false,
    loadedMinSlotCount: 10,
    loadedMaxSlotCount: 100,
    loadedPrefectures: ["福岡県", "熊本県"],
    loadedAreaKeys: [],
    scannedStoreCount: 4,
    scannedStoreLocations: [
      ["福岡県", "福岡市"],
      ["福岡県", "北九州市"],
      ["熊本県", "熊本市"],
      ["熊本県", "八代市"],
    ],
  };

  const baseFormEntries = [
    ["logicKey", "apark"],
    ["periodMode", "recent"],
    ["recentDays", "30"],
    ["startDate", ""],
    ["endDate", ""],
    ["machineTouched", "1"],
    ["machine", "アイムジャグラーEX"],
    ["machine", "マイジャグラーV"],
    ["scoreDifferenceMode", "bonus"],
    ["differenceMode", "bonus"],
    ["settingEstimateMode", "bonus"],
    ["settingDistribution", "show"],
    ["machineRankMin", "1"],
    ["machineRankMax", "3"],
    ["selectedRankMin", ""],
    ["selectedRankMax", ""],
    ["machineRankRequired", "0"],
    ["machineRankRequired", "1"],
    ["selectedRankRequired", "0"],
    ["selectedRankRequired", "1"],
    ["scoreMin", "70"],
    ["scoreMax", ""],
    ["scoreRequired", "0"],
    ["scoreRequired", "1"],
    ["machineUpperGapMin", ""],
    ["machineUpperGapMax", ""],
    ["machineUpperGapRequired", "0"],
    ["machineNextGapMin", ""],
    ["machineNextGapMax", ""],
    ["machineNextGapRequired", "0"],
    ["selectedUpperGapMin", ""],
    ["selectedUpperGapMax", ""],
    ["selectedUpperGapRequired", "0"],
    ["selectedNextGapMin", ""],
    ["selectedNextGapMax", ""],
    ["selectedNextGapRequired", "0"],
    ["prefecture", "福岡県"],
    ["prefecture", "熊本県"],
    ["minActualRows", "10"],
    ["minMatchedDateCount", "3"],
    ["minSlotCount", "10"],
    ["maxSlotCount", "100"],
    ["limit", "100"],
    ["rankingMetric", "payoutRate"],
  ];

  const withOverrides = (overrides) => {
    const map = new Map();
    for (const [k, v] of baseFormEntries) {
      if (!map.has(k)) map.set(k, []);
      map.get(k).push(v);
    }
    for (const [k, v] of Object.entries(overrides)) {
      if (v === null) map.delete(k);
      else map.set(k, Array.isArray(v) ? v : [v]);
    }
    return [...map.entries()].flatMap(([k, vals]) => vals.map((v) => [k, v]));
  };

  // 即時切替OKケース: 基準切替・件数変更・最低台数/日数変更・設置数狭め・地域狭め・設定分布非表示
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(
        withOverrides({
          rankingMetric: "differenceTotal",
          limit: "20",
          minActualRows: "25",
          minMatchedDateCount: "5",
          minSlotCount: "15",
          maxSlotCount: "60",
          prefecture: ["福岡県"],
          area: ["福岡県 / 福岡市"],
          settingDistribution: "hide",
        }),
      ),
      loadedScope,
    ),
    true,
  );

  // 即時切替NGケース: 設置数広げ・地域広げ・期間/機種/ロジック/狙い度変更・非表示→表示
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ minSlotCount: "5" })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ maxSlotCount: "" })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ prefecture: null })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ prefecture: ["東京都"] })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ recentDays: "60" })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ scoreMin: "80" })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ machine: ["マイジャグラーV"] })),
      loadedScope,
    ),
    false,
  );
  assert.equal(
    canFilterCrossStoreRowsOnClient(
      parseCrossStoreOptionsFromFormData(withOverrides({ settingDistribution: "show" })),
      { ...loadedScope, settingDistribution: "hide" },
    ),
    false,
  );

  // 実際の絞り込み・並び替え・対象店舗数カウント検証
  const allRows = [
    {
      store: { id: "s1", storeName: "福岡A", prefectureName: "福岡県", areaName: "福岡市" },
      slotCount: 30,
      actualRowCount: 40,
      matchedDateCount: 10,
      payoutRate: 103.5,
      differenceTotal: 15000,
    },
    {
      store: { id: "s2", storeName: "北九州B", prefectureName: "福岡県", areaName: "北九州市" },
      slotCount: 25,
      actualRowCount: 8,
      matchedDateCount: 4,
      payoutRate: 108.0,
      differenceTotal: 9000,
    },
    {
      store: { id: "s3", storeName: "福岡C", prefectureName: "福岡県", areaName: "福岡市" },
      slotCount: 50,
      actualRowCount: 60,
      matchedDateCount: 12,
      payoutRate: 102.1,
      differenceTotal: 32000,
    },
    {
      store: { id: "s4", storeName: "熊本D", prefectureName: "熊本県", areaName: "熊本市" },
      slotCount: 40,
      actualRowCount: 30,
      matchedDateCount: 8,
      payoutRate: 104.2,
      differenceTotal: 20000,
    },
  ];

  const byDiffInFukuoka = filterAndRankCrossStoreBacktestRows(
    allRows,
    parseCrossStoreOptionsFromFormData(
      withOverrides({
        prefecture: ["福岡県"],
        rankingMetric: "differenceTotal",
        minActualRows: "5",
        limit: "2",
      }),
    ),
    loadedScope,
  );
  assert.equal(byDiffInFukuoka.scannedStoreCount, 2);
  assert.equal(byDiffInFukuoka.rankedStoreCount, 2);
  assert.equal(byDiffInFukuoka.rankingMetric, "differenceTotal");
  assert.deepEqual(
    byDiffInFukuoka.rows.map((r) => [r.rank, r.store.id]),
    [
      [1, "s3"],
      [2, "s1"],
    ],
  );

  // minSlotCount > maxSlotCount は data.js と同じく 0 件になる
  const invalidSlots = filterAndRankCrossStoreBacktestRows(
    allRows,
    parseCrossStoreOptionsFromFormData(
      withOverrides({ minSlotCount: "60", maxSlotCount: "20" }),
    ),
    loadedScope,
  );
  assert.equal(invalidSlots.rows.length, 0);
});
