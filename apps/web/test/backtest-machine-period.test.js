import assert from "node:assert/strict";
import test from "node:test";

import {
  aggregateCrossStoreTargetDateMachines,
  filterMachinesForBacktestPeriod,
  filterMachinesForTargetDate,
  resolveBacktestPeriodDateRange,
  resolveNextSelectedMachineNamesOnPeriodChange,
  resolveTargetDateActiveRange,
} from "../lib/backtest-machine-period.js";

const SAMPLE_MACHINES = [
  {
    name: "ファンキージャグラー２ＫＴ",
    earliestDate: "2025-01-01",
    latestDate: "2026-12-26",
  },
  {
    name: "ネオアイムジャグラーEX",
    earliestDate: "2025-10-01",
    latestDate: "2026-09-17",
  },
  {
    name: "マイジャグラーV",
    earliestDate: "2025-01-01",
    latestDate: "2026-09-17",
  },
  {
    name: "6月撤去機種",
    earliestDate: "2025-01-01",
    latestDate: "2026-06-15",
  },
  {
    name: "4月撤去機種",
    earliestDate: "2025-01-01",
    latestDate: "2026-04-20",
  },
  {
    name: "8月新台機種",
    earliestDate: "2026-08-04",
    latestDate: "2026-09-17",
  },
  {
    name: "最古日未記録機種",
    latestDate: "2026-09-17",
  },
];

test("直近日数モードでは店舗の最新日から7日以内の機種だけを返す", () => {
  const result = filterMachinesForBacktestPeriod(SAMPLE_MACHINES, {
    periodMode: "recent",
    startDate: "2026-05-01",
    endDate: "2026-07-31",
  });

  assert.deepEqual(
    result.map((machine) => machine.name),
    ["ファンキージャグラー２ＫＴ"],
  );
});

test("日付範囲モードでは指定期間に存在した機種だけを返し、期間前の撤去機種と期間後の新台を除外する", () => {
  const result = filterMachinesForBacktestPeriod(SAMPLE_MACHINES, {
    periodMode: "range",
    startDate: "2026-05-01",
    endDate: "2026-07-31",
  });

  assert.deepEqual(
    result.map((machine) => machine.name),
    [
      "ファンキージャグラー２ＫＴ",
      "ネオアイムジャグラーEX",
      "マイジャグラーV",
      "6月撤去機種",
      "最古日未記録機種",
    ],
  );
});

test("日付範囲の開始日と終了日が逆順でも正しく正規化して判定する", () => {
  assert.deepEqual(
    resolveBacktestPeriodDateRange({
      periodMode: "range",
      startDate: "2026-07-31",
      endDate: "2026-05-01",
    }),
    {
      startDate: "2026-05-01",
      endDate: "2026-07-31",
    },
  );
});

test("日付範囲モードで片方だけ指定した場合はその1日を対象期間として扱う", () => {
  const result = filterMachinesForBacktestPeriod(SAMPLE_MACHINES, {
    periodMode: "range",
    startDate: "2026-06-20",
    endDate: "",
  });

  assert.deepEqual(
    result.map((machine) => machine.name),
    [
      "ファンキージャグラー２ＫＴ",
      "ネオアイムジャグラーEX",
      "マイジャグラーV",
      "最古日未記録機種",
    ],
  );
});

test("日付範囲モードでも開始日・終了日が両方空欄なら直近7日以内の機種へ戻す", () => {
  const result = filterMachinesForBacktestPeriod(SAMPLE_MACHINES, {
    periodMode: "range",
    startDate: "",
    endDate: "",
  });

  assert.deepEqual(
    result.map((machine) => machine.name),
    ["ファンキージャグラー２ＫＴ"],
  );
});

test("期間切替時に直前が全選択状態なら新しい期間も全選択を維持し、個別絞り込み中は選択を引き継ぐ", () => {
  assert.deepEqual(
    resolveNextSelectedMachineNamesOnPeriodChange({
      previousVisibleNames: ["ファンキージャグラー２ＫＴ"],
      nextVisibleNames: [
        "ファンキージャグラー２ＫＴ",
        "ネオアイムジャグラーEX",
        "マイジャグラーV",
      ],
      selectedNames: ["ファンキージャグラー２ＫＴ"],
    }),
    ["ファンキージャグラー２ＫＴ", "ネオアイムジャグラーEX", "マイジャグラーV"],
  );

  assert.deepEqual(
    resolveNextSelectedMachineNamesOnPeriodChange({
      previousVisibleNames: [
        "ファンキージャグラー２ＫＴ",
        "ネオアイムジャグラーEX",
        "マイジャグラーV",
      ],
      nextVisibleNames: ["ファンキージャグラー２ＫＴ", "ネオアイムジャグラーEX"],
      selectedNames: ["ネオアイムジャグラーEX"],
    }),
    ["ネオアイムジャグラーEX"],
  );

  assert.deepEqual(
    resolveNextSelectedMachineNamesOnPeriodChange({
      previousVisibleNames: [
        "ファンキージャグラー２ＫＴ",
        "ネオアイムジャグラーEX",
      ],
      nextVisibleNames: [
        "ファンキージャグラー２ＫＴ",
        "ネオアイムジャグラーEX",
        "マイジャグラーV",
      ],
      selectedNames: [],
    }),
    [],
  );
});

test("狙い度ランキングで最新日を指定した時は直近7日以内の現役機種だけを返す", () => {
  const result = filterMachinesForTargetDate(SAMPLE_MACHINES, {
    targetDate: "2026-12-26",
  });

  assert.deepEqual(
    result.map((machine) => machine.name),
    ["ファンキージャグラー２ＫＴ"],
  );
});

test("狙い度ランキングで過去日を指定した時はその時期の設置機種を返し、撤去済みと未導入を除外する", () => {
  const sepResult = filterMachinesForTargetDate(SAMPLE_MACHINES, {
    targetDate: "2026-09-17",
  });
  assert.deepEqual(
    sepResult.map((machine) => machine.name),
    [
      "ファンキージャグラー２ＫＴ",
      "ネオアイムジャグラーEX",
      "マイジャグラーV",
      "8月新台機種",
      "最古日未記録機種",
    ],
  );

  const julResult = filterMachinesForTargetDate(SAMPLE_MACHINES, {
    targetDate: "2026-07-15",
  });
  assert.deepEqual(
    julResult.map((machine) => machine.name),
    [
      "ファンキージャグラー２ＫＴ",
      "ネオアイムジャグラーEX",
      "マイジャグラーV",
      "最古日未記録機種",
    ],
  );

  const junResult = filterMachinesForTargetDate(SAMPLE_MACHINES, {
    targetDate: "2026-06-10",
  });
  assert.deepEqual(
    junResult.map((machine) => machine.name),
    [
      "ファンキージャグラー２ＫＴ",
      "ネオアイムジャグラーEX",
      "マイジャグラーV",
      "6月撤去機種",
      "最古日未記録機種",
    ],
  );
});

test("狙い度ランキングで1日欠損した現役機種は7日以内の許容範囲として残し、日付未指定時は直近7日へ戻す", () => {
  const machinesWithOneDayGap = [
    {
      name: "ファンキージャグラー２ＫＴ",
      earliestDate: "2025-01-01",
      latestDate: "2026-12-26",
    },
    {
      name: "前日のみ記録機種",
      earliestDate: "2025-01-01",
      latestDate: "2026-12-25",
    },
    {
      name: "古い撤去機種",
      earliestDate: "2025-01-01",
      latestDate: "2026-09-17",
    },
  ];

  assert.deepEqual(
    filterMachinesForTargetDate(machinesWithOneDayGap, {
      targetDate: "2026-12-26",
    }).map((machine) => machine.name),
    ["ファンキージャグラー２ＫＴ", "前日のみ記録機種"],
  );

  assert.deepEqual(
    filterMachinesForTargetDate(machinesWithOneDayGap, {
      targetDate: "",
    }).map((machine) => machine.name),
    ["ファンキージャグラー２ＫＴ", "前日のみ記録機種"],
  );
});

test("店舗横断狙い度ランキングでは各店舗の最新日を超えた指定日を店舗最新日へ丸めて集計し、過去日ではその時期の機種へ切り替える", () => {
  assert.deepEqual(
    resolveTargetDateActiveRange({
      targetDate: "2026-12-26",
      storeLatestDate: "2026-12-10",
      clampToStoreLatest: true,
    }),
    {
      targetDate: "2026-12-10",
      activeStartDate: "2026-12-04",
    },
  );

  const storeEntries = [
    {
      storeId: "store-kasuga",
      storeLatestDate: "2026-12-26",
      staticAlwaysVisible: false,
      machines: [
        {
          name: "ファンキージャグラー２ＫＴ",
          slotCount: 10,
          earliestDate: "2025-01-01",
          latestDate: "2026-12-26",
        },
        {
          name: "ネオアイムジャグラーEX",
          slotCount: 29,
          earliestDate: "2025-10-01",
          latestDate: "2026-09-17",
        },
        {
          name: "6月撤去ジャグラー",
          slotCount: 6,
          earliestDate: "2025-01-01",
          latestDate: "2026-06-15",
        },
      ],
    },
    {
      storeId: "store-other",
      storeLatestDate: "2026-12-10",
      staticAlwaysVisible: false,
      machines: [
        {
          name: "ネオアイムジャグラーEX",
          slotCount: 20,
          earliestDate: "2025-10-01",
          latestDate: "2026-12-10",
        },
      ],
    },
  ];

  assert.deepEqual(
    aggregateCrossStoreTargetDateMachines(storeEntries, {
      targetDate: "2026-12-26",
      clampToStoreLatest: true,
    }),
    [
      { name: "ファンキージャグラー２ＫＴ", slotCount: 10, storeCount: 1 },
      { name: "ネオアイムジャグラーEX", slotCount: 20, storeCount: 1 },
    ],
  );

  assert.deepEqual(
    aggregateCrossStoreTargetDateMachines(storeEntries, {
      targetDate: "2026-09-17",
      clampToStoreLatest: true,
    }),
    [
      { name: "ファンキージャグラー２ＫＴ", slotCount: 10, storeCount: 1 },
      { name: "ネオアイムジャグラーEX", slotCount: 49, storeCount: 2 },
    ],
  );
});
