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

function addUtcDays(isoDate, days) {
  const ms = Date.parse(`${isoDate}T00:00:00.000Z`) + days * 86400000;
  return new Date(ms).toISOString().slice(0, 10);
}

test("ワンダーランド南ヶ丘式Cが選択肢として維持されており既定はワンダーランド南ヶ丘式Dへ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南ヶ丘店"), "wonderland-minamigaoka-d");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南ヶ丘"), "wonderland-minamigaoka-d");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南が丘店"), "wonderland-minamigaoka-d");

  const detail = getHuntScoreLogicDetail("wonderland-minamigaoka-c");
  assert.equal(detail.key, "wonderland-minamigaoka-c");
  assert.equal(detail.name, "ワンダーランド南ヶ丘式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === "wonderland-minamigaoka-c" && option.name === "ワンダーランド南ヶ丘式C",
    ),
  );
  assert.ok(
    options.some(
      (option) => option.key === "wonderland-minamigaoka-d" && option.name === "ワンダーランド南ヶ丘式D",
    ),
  );
  assert.ok(options.some((option) => option.key === "wonderland-minamigaoka-a"));
  assert.ok(options.some((option) => option.key === "wonderland-minamigaoka-b"));
});

test("ワンダーランド南ヶ丘式Cはジャグラー系の7本柱・0G除外・履歴不足上限を正しく計算し推定モードと機種別評価有無に依存しない", () => {
  const rows = [];
  const startDate = "2026-05-01";
  // 25営業日分を生成（途中に0G・差枚0の停止日を1日挟む）
  for (let day = 0; day < 25; day += 1) {
    const dateStr = addUtcDays(startDate, day);
    const isLastFive = day >= 20;
    const isZeroDay = day === 18;

    // 台1301: 21日以上高内容なし・非角(平均2500G)・直近5連敗・7日適正沈み角度・10日合算重め（高スコア候補）
    rows.push(
      createRow(
        "ネオアイムジャグラーEX",
        dateStr,
        1301,
        isZeroDay
          ? { diff: 0, games: 0, bb: 0, rb: 0 }
          : isLastFive
            ? { diff: -350, games: 2400, bb: 7, rb: 6 }
            : { diff: -200, games: 2400, bb: 7, rb: 6 },
      ),
    );

    // 台1302: 常時高稼働角台型(平均3600G)・直近7日+3500枚・強合算の処遇完了台（低スコア）
    rows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1302, {
        diff: day >= 18 ? 600 : 100,
        games: 3600,
        bb: 16,
        rb: 13,
      }),
    );

    // 台1303: 履歴5営業日のみの増台直後（上限55点キャップ対象）
    if (day >= 20) {
      rows.push(
        createRow("ネオアイムジャグラーEX", dateStr, 1303, {
          diff: -350,
          games: 2400,
          bb: 7,
          rb: 6,
        }),
      );
    }
  }

  const targetDate = addUtcDays(startDate, 24);
  const snapsBonusFalse = buildHuntScoreSnapshots(
    rows,
    rows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-c",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-c",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
      machineEvaluationHistoryWindowDays: 60,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]));
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "1301");
  assert.ok(bySlot.get("1301") >= 85);
  assert.ok(bySlot.get("1302") <= 10);
  assert.ok(bySlot.get("1303") <= 55);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("ワンダーランド南ヶ丘式Cは非ジャグラーAタイプとAT機でも直近90日基準で自動換算し単日切出し・全期間・単機種・複数機種混在が完全一致する", () => {
  const hanaRows = [];
  const atRows = [];
  const jugRows = [];
  const startDate = "2026-01-01";

  for (let day = 0; day < 115; day += 1) {
    // 月1回の店休日を模擬（day 30, 60, 90 は全機種休み）
    if (day === 30 || day === 60 || day === 90) {
      continue;
    }
    const dateStr = addUtcDays(startDate, day);
    const isRecentSink = day >= 108;

    // ニューキングハナハナ（非ジャグラーAタイプ: 設定表あり）
    hanaRows.push(
      createRow("ニューキングハナハナ", dateStr, 1701, {
        diff: isRecentSink ? -350 : -120,
        games: 2500,
        bb: isRecentSink ? 6 : 8,
        rb: isRecentSink ? 4 : 5,
      }),
    );
    hanaRows.push(
      createRow("ニューキングハナハナ", dateStr, 1702, {
        diff: isRecentSink ? 900 : 100,
        games: 3400,
        bb: 16,
        rb: 11,
      }),
    );

    // Lスマスロ北斗の拳（AT機: 設定表なし、荒さ倍率・平均初当たり確率で自動換算）
    atRows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1601, {
        diff: isRecentSink ? -600 : day % 2 === 0 ? 700 : -650,
        games: isRecentSink ? 2800 : 3000,
        bb: isRecentSink ? 20 : 32,
        rb: isRecentSink ? 8 : 14,
      }),
    );
    atRows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1602, {
        diff: isRecentSink ? 1800 : day % 2 === 0 ? -500 : 600,
        games: 4400,
        bb: 58,
        rb: 24,
      }),
    );

    // ネオアイム（別機種混在チェック用・導入開始日を少しずらす）
    if (day >= 10) {
      jugRows.push(
        createRow("ネオアイムジャグラーEX", dateStr, 1310, {
          diff: isRecentSink ? -300 : -100,
          games: 2600,
          bb: 8,
          rb: 7,
        }),
      );
    }
  }

  const targetDate = addUtcDays(startDate, 114);
  const sliceStart90Cal = addUtcDays(targetDate, -89);

  for (const [machineName, singleRows] of [
    ["ニューキングハナハナ", hanaRows],
    ["Lスマスロ北斗の拳", atRows],
  ]) {
    const fullSingle = buildHuntScoreSnapshots(
      singleRows,
      singleRows,
      "ワンダーランド南ヶ丘店",
      "wonderland-minamigaoka-c",
      "minrepo",
      { includeMachineEvaluationMetrics: false },
    );
    const fullTarget = fullSingle.find((snap) => snap.baseDate === targetDate);
    assert.ok(fullTarget);

    // 90暦日切出しの単日実行
    const slicedRows = singleRows.filter(
      (row) => row.target_date >= sliceStart90Cal && row.target_date <= targetDate,
    );
    const singleDay = buildHuntScoreSnapshots(
      slicedRows,
      slicedRows,
      "ワンダーランド南ヶ丘店",
      "wonderland-minamigaoka-c",
      "minrepo",
      {
        targetDate,
        includeMachineEvaluationMetrics: false,
      },
    );
    assert.equal(singleDay.length, 1);
    assert.equal(singleDay[0].rows[0].slotNumber, machineName === "ニューキングハナハナ" ? "1701" : "1601");
    assert.ok(singleDay[0].rows[0].huntScore > singleDay[0].rows[1].huntScore);
    assert.deepEqual(
      fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
      singleDay[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    );
  }

  // 単機種呼び出し vs 3機種混在呼び出しで全機種スコア完全一致
  const mixedRows = [...jugRows, ...hanaRows, ...atRows];
  const mixedSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-c",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(mixedSnaps.length, 1);

  for (const [machineName, singleRows] of [
    ["ネオアイムジャグラーEX", jugRows],
    ["ニューキングハナハナ", hanaRows],
    ["Lスマスロ北斗の拳", atRows],
  ]) {
    const singleSnaps = buildHuntScoreSnapshots(
      singleRows,
      singleRows,
      "ワンダーランド南ヶ丘店",
      "wonderland-minamigaoka-c",
      "minrepo",
      {
        targetDate,
        includeMachineEvaluationMetrics: false,
      },
    );
    const mixedForMachine = mixedSnaps[0].rows
      .filter((row) => row.machineName === machineName)
      .map((row) => [row.slotNumber, row.huntScore]);
    const singleForMachine = singleSnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]);
    assert.deepEqual(mixedForMachine, singleForMachine);
  }
});
