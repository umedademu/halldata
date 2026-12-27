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

test("荒江プラザの既定共通ロジックが 荒江プラザ式 に設定され既存ロジックも保持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("荒江プラザ"), "arae-plaza");
  assert.equal(getDefaultHuntScoreLogicKey("荒江プラザ店"), "arae-plaza");
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA荒江"), "arae-plaza");
  assert.equal(getDefaultHuntScoreLogicKey("ＰＬＡＺＡ荒江"), "arae-plaza");

  const detail = getHuntScoreLogicDetail("arae-plaza");
  assert.equal(detail.key, "arae-plaza");
  assert.equal(detail.name, "荒江プラザ式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "arae-plaza" && option.name === "荒江プラザ式"));
  assert.ok(options.some((option) => option.key === "apark"));
  assert.ok(options.some((option) => option.key === "apark-kai"));
});

test("荒江プラザ式は低稼働・合算重・急落・中度連敗・中期RB枯れ・周期戻りを高評価し過熱・連勝・誤爆を低く評価する", () => {
  const dates = [
    "2026-05-01",
    "2026-05-02",
    "2026-05-03",
    "2026-05-04",
    "2026-05-05",
    "2026-05-06",
    "2026-05-07",
  ];
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isLast = i === dates.length - 1;
    const isFourAgo = i === dates.length - 4; // dsHigh === 4
    const isTwoAgo = i === dates.length - 2; // dsHigh === 2

    // 台1016 (独立ブロック): 前日低稼働(500G)・合算激重(BB0 RB1)・2日急落・3連敗・7日RB枯れ・4日前高内容
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 1016, {
        diff: isFourAgo ? 1200 : isLast ? -600 : i >= 4 ? -700 : -200,
        games: isFourAgo ? 4200 : isLast ? 500 : 2000,
        bb: isFourAgo ? 17 : isLast ? 0 : 4,
        rb: isFourAgo ? 16 : isLast ? 1 : 2,
        extra: {
          setting_estimate_average: 1.5,
          setting_estimate_version: 8,
          setting_estimate_grape_average: 1.9,
          setting_estimate_grape_version: 7,
        },
      }),
    );

    // 台1030 (別ブロック): 過熱・2連勝・2日プラス+2000枚・2日13000G
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 1030, {
        diff: isLast ? 1400 : i === dates.length - 2 ? 900 : 200,
        games: isLast || isTwoAgo ? 6500 : 4000,
        bb: 26,
        rb: 22,
      }),
    );

    // 台1126 (別ブロック): 2日前高内容(dsHigh==2)・前日BB先行誤爆(3000G BB15 RB5)だが差枚マイナスで連勝・2日プラス減点なし
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 1126, {
        diff: isTwoAgo ? 300 : isLast ? -100 : -400,
        games: isTwoAgo ? 4500 : isLast ? 3000 : 3500,
        bb: isTwoAgo ? 18 : isLast ? 15 : 13,
        rb: isTwoAgo ? 17 : isLast ? 5 : 10,
      }),
    );

    // 台1150 (別ブロック): 前日低稼働プラス(1000G +200枚)
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 1150, {
        diff: isLast ? 200 : -100,
        games: isLast ? 1000 : 3000,
        bb: isLast ? 5 : 11,
        rb: isLast ? 3 : 8,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "荒江プラザ", "", "minrepo", {
    targetDate: "2026-05-07",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(rows, rows, "荒江プラザ", "arae-plaza", "minrepo", {
    targetDate: "2026-05-07",
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });

  assert.equal(snapsBonusFalse.length, 1);
  const rankedSlots = snapsBonusFalse[0].rows.map((row) => row.slotNumber);
  assert.equal(rankedSlots[0], "1016");
  assert.equal(rankedSlots.at(-1), "1030");
  assert.ok(snapsBonusFalse[0].rows[0].huntScore >= 90);
  assert.ok(snapsBonusFalse[0].rows[0].huntScore > snapsBonusFalse[0].rows[1].huntScore);

  // 設定推定モード (bonus/grape)・機種別評価指標有無 (false/true) で点数・順位が完全一致
  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
  );
});

test("荒江プラザ式の空間配置統合は同ブロック隣り合わせの強候補競合を反発し孤立有力台を上位に押し上げる", () => {
  const dates = ["2026-05-01", "2026-05-02", "2026-05-03", "2026-05-04", "2026-05-05"];
  const rows = [];

  // 16台構成: ブロックA(1016..1025) の 1016・1017・1018 が3台連続の強候補、ブロックB(1150..1158) の 1150 が孤立した有力台
  // 1017は単体スコアでは1150より僅かに上だが、両隣(1016・1018)とも強候補のため距離1反発を受け、孤立台1150が上位になる
  const slotsA = [1016, 1017, 1018, 1020, 1021, 1022, 1023, 1025];
  const slotsB = [1150, 1151, 1152, 1153, 1155, 1156, 1157, 1158];
  const allSlots = [...slotsA, ...slotsB];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isLast = i === dates.length - 1;
    for (const slot of allSlots) {
      if (slot === 1016) {
        rows.push(
          createRow("ゴーゴージャグラー３", date, slot, {
            diff: isLast ? -900 : -600,
            games: isLast ? 550 : 1800,
            bb: isLast ? 0 : 4,
            rb: isLast ? 1 : 2,
          }),
        );
      } else if (slot === 1017) {
        rows.push(
          createRow("ゴーゴージャグラー３", date, slot, {
            diff: isLast ? -780 : -550,
            games: isLast ? 680 : 1800,
            bb: isLast ? 1 : 4,
            rb: isLast ? 1 : 2,
          }),
        );
      } else if (slot === 1018) {
        rows.push(
          createRow("ゴーゴージャグラー３", date, slot, {
            diff: isLast ? -760 : -540,
            games: isLast ? 700 : 1800,
            bb: isLast ? 1 : 4,
            rb: isLast ? 1 : 2,
          }),
        );
      } else if (slot === 1150) {
        rows.push(
          createRow("ゴーゴージャグラー３", date, slot, {
            diff: isLast ? -720 : -520,
            games: isLast ? 760 : 1800,
            bb: isLast ? 0 : 4,
            rb: isLast ? 1 : 2,
          }),
        );
      } else {
        rows.push(
          createRow("ゴーゴージャグラー３", date, slot, {
            diff: 600,
            games: 5000,
            bb: 21,
            rb: 18,
          }),
        );
      }
    }
  }

  const snaps = buildHuntScoreSnapshots(rows, rows, "荒江プラザ", "arae-plaza", "minrepo", {
    targetDate: "2026-05-05",
    includeMachineEvaluationMetrics: false,
  });
  assert.equal(snaps.length, 1);

  const rankBySlot = new Map(snaps[0].rows.map((row) => [row.slotNumber, row.rank]));
  // 1017は両隣(1016・1018)の強候補と隣接して距離1反発を2辺受けるため、孤立有力台1150が1017より上位になる
  assert.ok(rankBySlot.get("1150") < rankBySlot.get("1017"));
  // 上位台の点数は順位に沿って単調非増加である
  for (let i = 1; i < snaps[0].rows.length; i += 1) {
    assert.ok(snaps[0].rows[i - 1].huntScore >= snaps[0].rows[i].huntScore);
  }
});

test("荒江プラザ式は非ジャグラーAT機で直近90暦日ローリング平均換算を行い全期間・単日切出し・複数機種混在で点数・順位差分0件になる", () => {
  const atRows = [];
  const jugRows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");

  for (let day = 0; day < 115; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isTarget = day === 114;
    const isRecent = day >= 111;

    // L東京喰種 (4台): 序盤(day<20)と直近90日で当たり確率を変えて90暦日ローリング窓を検証
    const baseHits = day < 20 ? 50 : 25;
    atRows.push(
      createRow("L東京喰種", dateStr, 801, {
        diff: isTarget ? -1800 : isRecent ? -900 : -200,
        games: isTarget ? 900 : 3500,
        bb: 0,
        rb: isTarget ? 2 : baseHits,
      }),
    );
    atRows.push(
      createRow("L東京喰種", dateStr, 802, {
        diff: isTarget ? 2800 : 400,
        games: 5500,
        bb: 0,
        rb: baseHits + 8,
      }),
    );
    atRows.push(
      createRow("L東京喰種", dateStr, 803, {
        diff: isTarget ? -600 : 100,
        games: 3200,
        bb: 0,
        rb: baseHits - 2,
      }),
    );
    atRows.push(
      createRow("L東京喰種", dateStr, 805, {
        diff: isTarget ? -1200 : isRecent ? -500 : 100,
        games: isTarget ? 1200 : 3400,
        bb: 0,
        rb: isTarget ? 3 : baseHits - 1,
      }),
    );

    // 混在実行用のマイジャグラーV (4台)
    for (const [slot, diffVal, gVal, bbVal, rbVal] of [
      [1050, isTarget ? -900 : isRecent ? -600 : -100, isTarget ? 700 : 2400, isTarget ? 1 : 8, isTarget ? 1 : 5],
      [1051, isTarget ? 1800 : 500, 6500, 27, 22],
      [1052, isTarget ? -300 : -200, 2800, 10, 7],
      [1055, isTarget ? -400 : 100, 3200, 12, 9],
    ]) {
      jugRows.push(
        createRow("マイジャグラーV", dateStr, slot, {
          diff: diffVal,
          games: gVal,
          bb: bbVal,
          rb: rbVal,
        }),
      );
    }
  }

  const targetDate = "2026-04-25"; // day 114
  const fullAtSnaps = buildHuntScoreSnapshots(atRows, atRows, "荒江プラザ", "arae-plaza", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullAtTarget = fullAtSnaps.find((snap) => snap.baseDate === targetDate);

  // 基準日から直近90暦日 (2026-01-26〜2026-04-25) と 91暦日 (2026-01-25〜2026-04-25) の単日切出し
  const sliced90At = atRows.filter(
    (row) => row.target_date >= "2026-01-26" && row.target_date <= targetDate,
  );
  const sliced91At = atRows.filter(
    (row) => row.target_date >= "2026-01-25" && row.target_date <= targetDate,
  );
  const single90At = buildHuntScoreSnapshots(
    sliced90At,
    sliced90At,
    "荒江プラザ",
    "arae-plaza",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const single91At = buildHuntScoreSnapshots(
    sliced91At,
    sliced91At,
    "荒江プラザ",
    "arae-plaza",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  // 複数機種混在実行
  const mixedRows = [...atRows, ...jugRows];
  const mixedTarget = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "荒江プラザ",
    "arae-plaza",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
      machineEvaluationHistoryWindowDays: 60,
    },
  )[0];
  const singleJugTarget = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "荒江プラザ",
    "arae-plaza",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  assert.ok(fullAtTarget);
  assert.ok(single90At);
  assert.ok(single91At);
  assert.equal(fullAtTarget.rows[0].slotNumber, "801");
  assert.equal(fullAtTarget.rows.at(-1).slotNumber, "802");

  // 全期間 vs 直近90暦日切出し vs 直近91暦日切出し: 点数・順位完全一致
  assert.deepEqual(
    fullAtTarget.rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
    single90At.rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
  );
  assert.deepEqual(
    fullAtTarget.rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
    single91At.rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
  );

  // 単機種 vs 複数機種混在: 機種内の点数・順位順序が完全一致
  const mixedAt = mixedTarget.rows.filter((row) => row.machineName === "L東京喰種");
  const mixedJug = mixedTarget.rows.filter((row) => row.machineName === "マイジャグラーV");
  assert.deepEqual(
    fullAtTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    mixedAt.map((row) => [row.slotNumber, row.huntScore]),
  );
  assert.deepEqual(
    singleJugTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    mixedJug.map((row) => [row.slotNumber, row.huntScore]),
  );
});
