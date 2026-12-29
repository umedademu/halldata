import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { getHinodeOnojoEMachineCategory } from "../lib/store-common-logics/hinode-onojo-e.js";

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

test("HINODE大野城式Eが選択肢として維持されており既定はHINODE大野城式Fへ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("HINODE大野城店"), "hinode-onojo-f");
  assert.equal(getDefaultHuntScoreLogicKey("HINODE大野城"), "hinode-onojo-f");

  const detail = getHuntScoreLogicDetail("hinode-onojo-e", "HINODE大野城店");
  assert.equal(detail.key, "hinode-onojo-e");
  assert.equal(detail.name, "HINODE大野城式E");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of [
    "hinode-onojo",
    "hinode-onojo-a",
    "hinode-onojo-b",
    "hinode-onojo-c",
    "hinode-onojo-d",
    "hinode-onojo-e",
    "hinode-onojo-f",
  ]) {
    assert.ok(options.some((option) => option.key === key), `missing option: ${key}`);
  }
  assert.ok(
    options.some((option) => option.key === "hinode-onojo-e" && option.name === "HINODE大野城式E"),
  );
});

test("HINODE大野城式Eの機種区分判定がジャグラー・沖ドキ・Aタイプ・ATを正しく分類する", () => {
  assert.equal(getHinodeOnojoEMachineCategory("ネオアイムジャグラーEX"), "juggler");
  assert.equal(getHinodeOnojoEMachineCategory("マイジャグラーV"), "juggler");
  assert.equal(getHinodeOnojoEMachineCategory("ウルトラミラクルジャグラー"), "juggler");
  assert.equal(getHinodeOnojoEMachineCategory("沖ドキ！ＢＬＡＣＫ"), "okidoki");
  assert.equal(getHinodeOnojoEMachineCategory("沖ドキ!ゴージャス 25Φ"), "okidoki");
  assert.equal(getHinodeOnojoEMachineCategory("新ハナビ"), "atype");
  assert.equal(getHinodeOnojoEMachineCategory("パチスロ　ケロット４"), "atype");
  assert.equal(getHinodeOnojoEMachineCategory("ニューパルサーＤＸ３"), "atype");
  assert.equal(
    getHinodeOnojoEMachineCategory("LBパチスロ ヱヴァンゲリヲン～約束の扉～"),
    "atype",
  );
  assert.equal(getHinodeOnojoEMachineCategory("スマスロ北斗の拳 転生の章2"), "at");
  assert.equal(getHinodeOnojoEMachineCategory("L東京喰種"), "at");
  assert.equal(getHinodeOnojoEMachineCategory("スマスロ ミリオンゴッド"), "at");
  assert.equal(getHinodeOnojoEMachineCategory("L ULTRAMAN"), "at");
});

test("HINODE大野城式EはジャグラーのBB不足・未返済凹み・連勝減点・履歴5日未満上限50を正しく計算し推定モードに依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
  ];
  const rows = [];

  // 台1751: 6連敗・直近4日BB大不足・前日RB本物不発（高スコア本命）
  for (let index = 0; index < dates.length; index += 1) {
    const isLast = index === dates.length - 1;
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[index], 1751, {
        diff: -1100,
        games: 4500,
        bb: 11,
        rb: isLast ? 18 : 11,
      }),
    );
  }
  // 台1752: 3連勝かつ直近3日+1500枚以上・BB上振れ（0点）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 1752, { diff: -200, games: 4000, bb: 14, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 1752, { diff: -100, games: 4000, bb: 15, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 1752, { diff: -100, games: 4000, bb: 15, rb: 12 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[3], 1752, { diff: 600, games: 5000, bb: 24, rb: 16 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[4], 1752, { diff: 900, games: 5500, bb: 26, rb: 18 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[5], 1752, { diff: 1200, games: 6000, bb: 30, rb: 20 }));

  // 台1753: 履歴4営業日のみ（深く凹んでも上限50点）
  for (let index = 2; index < dates.length; index += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[index], 1753, {
        diff: -1500,
        games: 5000,
        bb: 10,
        rb: 12,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "HINODE大野城店", "", "minrepo", {
    targetDate: "2026-06-06",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "HINODE大野城店",
    "hinode-onojo-e",
    "minrepo",
    {
      targetDate: "2026-06-06",
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
      machineEvaluationHistoryWindowDays: 120,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]));
  assert.ok(bySlot.get("1751") >= 90);
  assert.equal(bySlot.get("1753"), 50);
  assert.equal(bySlot.get("1752"), 0);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("HINODE大野城式Eは非ジャグラー機種でも直近90日基準で自動換算し、単日切出し・全期間・単機種・複数機種混在が完全一致する", () => {
  const rowsByMachine = {
    "ネオアイムジャグラーEX": [],
    "L東京喰種": [],
    "沖ドキ！ＢＬＡＣＫ": [],
    "新ハナビ": [],
  };
  const baseDate = new Date("2026-01-01T00:00:00Z");

  for (let day = 0; day < 115; day += 1) {
    const dateStr = new Date(baseDate.getTime() + day * 86400000).toISOString().slice(0, 10);
    const isLastFive = day >= 110;

    // ネオアイム（全営業日）
    rowsByMachine["ネオアイムジャグラーEX"].push(
      createRow("ネオアイムジャグラーEX", dateStr, 1751, {
        diff: isLastFive ? -900 : day % 2 === 0 ? 500 : -400,
        games: 4200,
        bb: isLastFive ? 11 : 16,
        rb: 12,
      }),
    );

    // L東京喰種（AT機：あえて途中に1日欠損日を入れて複数機種混在の一貫性も検証）
    if (day !== 60) {
      rowsByMachine["L東京喰種"].push(
        createRow("L東京喰種", dateStr, 1101, {
          diff: isLastFive ? -2400 : day % 2 === 0 ? 1800 : -1500,
          games: 4000,
          bb: 0,
          rb: isLastFive ? 14 : 10,
        }),
        createRow("L東京喰種", dateStr, 1102, {
          diff: isLastFive ? 1900 : day % 2 === 0 ? -1500 : 1800,
          games: 4500,
          bb: 0,
          rb: 15,
        }),
      );
    }

    // 沖ドキ！ＢＬＡＣＫ（沖ドキ系）
    rowsByMachine["沖ドキ！ＢＬＡＣＫ"].push(
      createRow("沖ドキ！ＢＬＡＣＫ", dateStr, 1201, {
        diff: isLastFive ? -1800 : day % 2 === 0 ? 1400 : -1200,
        games: 3500,
        bb: isLastFive ? 8 : 16,
        rb: isLastFive ? 4 : 9,
      }),
      createRow("沖ドキ！ＢＬＡＣＫ", dateStr, 1202, {
        diff: isLastFive ? 1600 : day % 2 === 0 ? -1200 : 1400,
        games: 3500,
        bb: 20,
        rb: 12,
      }),
    );

    // 新ハナビ（Aタイプ系）
    rowsByMachine["新ハナビ"].push(
      createRow("新ハナビ", dateStr, 1301, {
        diff: isLastFive ? -1000 : day % 2 === 0 ? 600 : -500,
        games: 3400,
        bb: isLastFive ? 6 : 12,
        rb: 10,
      }),
      createRow("新ハナビ", dateStr, 1302, {
        diff: isLastFive ? 900 : day % 2 === 0 ? -500 : 600,
        games: 3400,
        bb: 16,
        rb: 12,
      }),
    );
  }

  const targetDate = "2026-04-25"; // day 114
  const cutoffDate = "2026-01-26"; // targetDate - 89 days (90日窓)
  const mixedRows = Object.values(rowsByMachine).flat();

  const mixedFullSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "HINODE大野城店",
    "hinode-onojo-e",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const mixedTarget = mixedFullSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(mixedTarget);

  for (const [machineName, singleRows] of Object.entries(rowsByMachine)) {
    const singleFullSnaps = buildHuntScoreSnapshots(
      singleRows,
      singleRows,
      "HINODE大野城店",
      "hinode-onojo-e",
      "minrepo",
      { includeMachineEvaluationMetrics: false },
    );
    const singleTarget = singleFullSnaps.find((snap) => snap.baseDate === targetDate);
    assert.ok(singleTarget);

    const slicedRows = singleRows.filter(
      (row) => row.target_date >= cutoffDate && row.target_date <= targetDate,
    );
    const singleDaySnaps = buildHuntScoreSnapshots(
      slicedRows,
      slicedRows,
      "HINODE大野城店",
      "hinode-onojo-e",
      "minrepo",
      { targetDate, includeMachineEvaluationMetrics: false },
    );
    assert.equal(singleDaySnaps.length, 1);

    const canonicalName = singleTarget.rows[0]?.machineName ?? machineName;
    const expectedPairs = singleTarget.rows.map((row) => [row.slotNumber, row.huntScore]);
    const singleDayPairs = singleDaySnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]);
    const mixedPairs = mixedTarget.rows
      .filter((row) => row.machineName === canonicalName)
      .map((row) => [row.slotNumber, row.huntScore]);

    assert.deepEqual(singleDayPairs, expectedPairs, `${machineName}: single-day mismatch`);
    assert.deepEqual(mixedPairs, expectedPairs, `${machineName}: mixed-machine mismatch`);

    if (singleTarget.rows.length >= 2) {
      assert.ok(
        singleTarget.rows[0].huntScore > singleTarget.rows[1].huntScore,
        `${machineName}: dip slot should outscore winning slot`,
      );
    }
  }
});
