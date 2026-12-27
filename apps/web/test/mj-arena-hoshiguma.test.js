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

function buildConsecutiveDates(startDate, count) {
  const baseMs = Date.parse(`${startDate}T00:00:00.000Z`);
  return Array.from({ length: count }, (_, idx) =>
    new Date(baseMs + idx * 86400000).toISOString().slice(0, 10),
  );
}

test("MJアリーナ干隈店の既定共通ロジックが MJアリーナ干隈式 に設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ干隈店"), "mj-arena-hoshiguma");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ干隈"), "mj-arena-hoshiguma");
  assert.equal(getDefaultHuntScoreLogicKey("ＭＪアリーナ干隈店"), "mj-arena-hoshiguma");
  assert.equal(getDefaultHuntScoreLogicKey("ＭＪアリーナ干隈"), "mj-arena-hoshiguma");

  const detail = getHuntScoreLogicDetail("mj-arena-hoshiguma");
  assert.equal(detail.key, "mj-arena-hoshiguma");
  assert.equal(detail.name, "MJアリーナ干隈式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === "mj-arena-hoshiguma" && option.name === "MJアリーナ干隈式",
    ),
  );
});

test("MJアリーナ干隈式はジャグラー系の28日・14日長期凹み・稼働・直近不発を加点し過熱・返済済みを減点する", () => {
  const dates = buildConsecutiveDates("2026-05-01", 35);
  const targetDate = dates.at(-1);
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isRecent7 = i >= dates.length - 7;
    const isLast = i === dates.length - 1;
    // 台106: 28日・14日とも深い凹み＋高稼働＋直近7日RB先行・BB欠損＋前日RB良好（高スコア）
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 106, {
        diff: -550,
        games: 6200,
        bb: isRecent7 ? 17 : 20,
        rb: isLast ? 26 : isRecent7 ? 24 : 18,
      }),
    );
    // 台107: 28日プラス過熱＋7日+1500枚超＋前日BB偏り大勝ち＋高稼働プラス（低スコア）
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 107, {
        diff: isLast ? 1600 : 400,
        games: isLast ? 6800 : 4500,
        bb: isLast ? 32 : 20,
        rb: isLast ? 10 : 12,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "MJアリーナ干隈店", "", "minrepo", {
    targetDate,
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "106");
  assert.ok(snapsBonusFalse[0].rows[0].huntScore >= 85);
  assert.equal(snapsBonusFalse[0].rows[1].slotNumber, "107");
  assert.ok(snapsBonusFalse[0].rows[1].huntScore <= 15);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
  );
});

test("MJアリーナ干隈式は非ジャグラー機種で直近90日基準を過去のみで計算し単日切出し・複数機種混在と完全一致する", () => {
  const dates = buildConsecutiveDates("2026-01-01", 115);
  const targetDate = dates[109]; // day 109 (2026-04-20)
  const atRows = [];
  const otherMachineRows = [];

  for (let day = 0; day < dates.length; day += 1) {
    const dateStr = dates[day];
    // 意図的に非ジャグラー機に1日欠損を混ぜ、複数機種混在時との差が出ないことも検証する
    if (day !== 60) {
      const isLast28 = day >= 82 && day <= 109;
      // 台240: 28日・14日とも大幅凹み＋稼働十分（高スコア）
      atRows.push(
        createRow("Lスマスロ北斗の拳", dateStr, 240, {
          diff: isLast28 ? -1400 : 100,
          games: 5200,
          bb: 38,
          rb: 12,
        }),
      );
      // 台241: 28日プラス過熱＋前日+3500枚（低スコア）
      atRows.push(
        createRow("Lスマスロ北斗の拳", dateStr, 241, {
          diff: day === 109 ? 3500 : isLast28 ? 900 : -200,
          games: 6600,
          bb: 65,
          rb: 20,
        }),
      );
    }
    // 別機種は全日存在
    otherMachineRows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 106, {
        diff: day % 2 === 0 ? -300 : 200,
        games: 4500,
        bb: 16,
        rb: 14,
      }),
    );
  }

  // 全期間（単機種）
  const fullSingleSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const fullTarget = fullSingleSnaps.find((snap) => snap.baseDate === targetDate);

  // 全期間（複数機種混在）
  const mixedRows = [...atRows, ...otherMachineRows];
  const fullMixedSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    { includeMachineEvaluationMetrics: true, settingEstimateMode: "grape" },
  );
  const mixedTargetAtRows = fullMixedSnaps
    .find((snap) => snap.baseDate === targetDate)
    ?.rows.filter((row) => row.machineName === "Lスマスロ北斗の拳");

  // 単日ランキング想定：基準日を含む直近90暦日（day 20〜109）だけ切り出し
  const cutoffDate = dates[20];
  const slicedAtRows = atRows.filter(
    (row) => row.target_date >= cutoffDate && row.target_date <= targetDate,
  );
  const singleDaySnaps = buildHuntScoreSnapshots(
    slicedAtRows,
    slicedAtRows,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );

  assert.ok(fullTarget);
  assert.ok(Array.isArray(mixedTargetAtRows) && mixedTargetAtRows.length === 2);
  assert.equal(singleDaySnaps.length, 1);
  assert.equal(singleDaySnaps[0].rows[0].slotNumber, "240");
  assert.ok(singleDaySnaps[0].rows[0].huntScore > singleDaySnaps[0].rows[1].huntScore);

  const expected = fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]);
  assert.deepEqual(
    singleDaySnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    expected,
  );
  assert.deepEqual(
    mixedTargetAtRows.map((row) => [row.slotNumber, row.huntScore]),
    expected,
  );
});

test("MJアリーナ干隈式は30暦日超のブランクを挟んだ再利用台番の履歴を自動リセットする", () => {
  const earlyDates = buildConsecutiveDates("2026-01-01", 20);
  const lateDates = buildConsecutiveDates("2026-03-10", 5); // 48暦日ブランク後
  const targetDate = lateDates.at(-1);

  const rowsWithOldHistory = [
    ...earlyDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 240, { diff: -2500, games: 6000, bb: 25, rb: 10 }),
    ),
    ...lateDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 240, { diff: -500, games: 4000, bb: 35, rb: 10 }),
    ),
    ...earlyDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 241, { diff: 100, games: 4000, bb: 40, rb: 12 }),
    ),
    ...lateDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 241, { diff: 100, games: 4000, bb: 40, rb: 12 }),
    ),
  ];

  // 台240の古い履歴を除いてlateDatesだけにしたケース（ベースライン同一にするため台241は残す）
  const rowsFreshSlot = [
    ...earlyDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 240, { diff: 2500, games: 6000, bb: 25, rb: 10 }),
    ),
    ...lateDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 240, { diff: -500, games: 4000, bb: 35, rb: 10 }),
    ),
    ...earlyDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 241, { diff: 100, games: 4000, bb: 40, rb: 12 }),
    ),
    ...lateDates.map((date) =>
      createRow("Lスマスロ北斗の拳", date, 241, { diff: 100, games: 4000, bb: 40, rb: 12 }),
    ),
  ];

  const snapA = buildHuntScoreSnapshots(
    rowsWithOldHistory,
    rowsWithOldHistory,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const snapB = buildHuntScoreSnapshots(
    rowsFreshSlot,
    rowsFreshSlot,
    "MJアリーナ干隈店",
    "mj-arena-hoshiguma",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  const scoreA = snapA.rows.find((row) => row.slotNumber === "240")?.huntScore;
  const scoreB = snapB.rows.find((row) => row.slotNumber === "240")?.huntScore;
  assert.equal(scoreA, scoreB);
});
