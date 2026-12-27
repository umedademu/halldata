import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  isNakagawaKingATypeMachine,
  isNakagawaKingJugglerMachine,
} from "../lib/store-common-logics/nakagawa-king.js";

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

test("那珂川キング本店の既定共通ロジックが 那珂川キング本店式 に設定され、既存Aパーク春日式も残っている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("那珂川キング本店"), "nakagawa-king");
  assert.equal(getDefaultHuntScoreLogicKey("那珂川キング"), "nakagawa-king");
  assert.equal(getDefaultHuntScoreLogicKey("キング本店"), "nakagawa-king");
  assert.equal(getDefaultHuntScoreLogicKey("キング本店那珂川"), "nakagawa-king");

  const detail = getHuntScoreLogicDetail("nakagawa-king");
  assert.equal(detail.key, "nakagawa-king");
  assert.equal(detail.name, "那珂川キング本店式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === "nakagawa-king" && option.name === "那珂川キング本店式",
    ),
  );
  assert.ok(
    options.some((option) => option.key === "apark" && option.name === "Aパーク春日式"),
  );
});

test("那珂川キング本店式の機種区分判定がジャグラー・Aタイプ・AT機を正しく分類する", () => {
  assert.equal(isNakagawaKingJugglerMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isNakagawaKingJugglerMachine("マイジャグラーV"), true);
  assert.equal(isNakagawaKingJugglerMachine("ゴーゴージャグラー３"), true);
  assert.equal(isNakagawaKingJugglerMachine("沖ドキ!ゴージャス 30Φ"), false);
  assert.equal(isNakagawaKingJugglerMachine("新ハナビ"), false);

  assert.equal(isNakagawaKingATypeMachine("新ハナビ"), true);
  assert.equal(isNakagawaKingATypeMachine("スマスロ ハナビ"), true);
  assert.equal(isNakagawaKingATypeMachine("ニューパルサーSP4 with 太鼓の達人"), true);
  assert.equal(isNakagawaKingATypeMachine("パチスロ　ディスクアップ２"), true);
  assert.equal(isNakagawaKingATypeMachine("スマスロ サンダーV"), true);
  assert.equal(isNakagawaKingATypeMachine("ネオアイムジャグラーEX"), false);
  assert.equal(isNakagawaKingATypeMachine("スマスロ北斗の拳 転生の章2"), false);
  assert.equal(isNakagawaKingATypeMachine("沖ドキ!ゴージャス 30Φ"), false);
});

test("那珂川キング本店式はジャグラー系の5本柱（深沈み・合算冷え・11-14日周期・隣接スライド・稼働信頼）を高評価し罠台を減点する", () => {
  const dates = buildConsecutiveDates("2026-05-01", 21);
  const targetDate = dates.at(-1);
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const date = dates[i];
    const isLast = i === dates.length - 1;
    const is12DaysBack = i === dates.length - 12; // dsHi = 12 (11..14の黄金帯)
    const is3DaysBack = i === dates.length - 3; // dsHi = 3 (2..4の休み期間)

    // 台2700: 前日高内容（台2701へ隣接スライドを発生させる役）
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 2700, {
        diff: isLast ? 1400 : -200,
        games: isLast ? 5000 : 3500,
        bb: isLast ? 22 : 12,
        rb: isLast ? 22 : 9,
      }),
    );

    // 台2701: 7日差枚-3150（スイート沈み）、14日-4900、7日合算約1/175、12日前高内容、隣(2700)前日高内容、前日3500G
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 2701, {
        diff: is12DaysBack ? 1800 : -450,
        games: is12DaysBack ? 5500 : 3500,
        bb: is12DaysBack ? 24 : 13,
        rb: is12DaysBack ? 24 : 7,
      }),
    );

    // 台2702: 7日プラス過熱＋BB好調＋3日前高内容（休養期間）＋低稼働
    rows.push(
      createRow("ネオアイムジャグラーEX", date, 2702, {
        diff: is3DaysBack ? 2200 : 350,
        games: is3DaysBack ? 5000 : isLast ? 1200 : 3000,
        bb: is3DaysBack ? 22 : isLast ? 6 : 14,
        rb: is3DaysBack ? 22 : isLast ? 2 : 6,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(
    rows,
    rows,
    "那珂川キング本店",
    "",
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
    "那珂川キング本店",
    "nakagawa-king",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "2701");
  assert.ok(
    snapsBonusFalse[0].rows[0].huntScore >= 85,
    `expected >= 85, got ${snapsBonusFalse[0].rows[0].huntScore}`,
  );
  const weakRow = snapsBonusFalse[0].rows.find((row) => row.slotNumber === "2702");
  assert.ok(weakRow && weakRow.huntScore <= 20, `expected <= 20, got ${weakRow?.huntScore}`);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore, row.rank]),
  );
});

test("那珂川キング本店式はジャグラー・非ジャグラー（勝敗符号のみAT機・Aタイプ）で90暦日単日切出し・複数機種混在・設定推定切替と完全一致する", () => {
  const dates = buildConsecutiveDates("2026-01-01", 115);
  const targetDate = dates[109]; // day 109 (2026-04-20)
  const jugglerRows = [];
  const atRows = [];
  const aTypeRows = [];

  for (let day = 0; day < dates.length; day += 1) {
    const dateStr = dates[day];
    const isTarget = day === 109;
    const is12DaysBeforeTarget = day === 98; // dsHi = 12 on day 109
    const is3DaysBeforeTarget = day === 107; // dsHi = 3 on day 109

    // ジャグラー（全日存在）
    jugglerRows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 2701, {
        diff: is12DaysBeforeTarget ? 1500 : -400,
        games: 3600,
        bb: is12DaysBeforeTarget ? 18 : 13,
        rb: is12DaysBeforeTarget ? 18 : 7,
      }),
    );
    jugglerRows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 2702, {
        diff: is3DaysBeforeTarget ? 1800 : 300,
        games: isTarget ? 1100 : 3600,
        bb: is3DaysBeforeTarget ? 19 : 16,
        rb: is3DaysBeforeTarget ? 19 : 8,
      }),
    );

    // AT機（勝敗符号 -1 / +1 のみ、意図的に day 60 を欠損させて混在呼び出しの一致も検証）
    if (day !== 60) {
      // 台2500: 前日高内容（台2501への隣スライド役）
      atRows.push(
        createRow("スマスロ北斗の拳 転生の章2", dateStr, 2500, {
          diff: isTarget ? 1 : -1,
          games: 4200,
          bb: 0,
          rb: isTarget ? 18 : 8,
        }),
      );
      // 台2501: 7日負け越し・当たり重め・12日前高内容・前日高稼働（高スコア）
      atRows.push(
        createRow("スマスロ北斗の拳 転生の章2", dateStr, 2501, {
          diff: is12DaysBeforeTarget ? 1 : day % 5 === 0 ? 1 : -1,
          games: 4000,
          bb: 0,
          rb: is12DaysBeforeTarget ? 17 : 7,
        }),
      );
      // 台2502: 7日勝ち越し・当たり軽め・3日前高内容・前日低稼働（低スコア）
      atRows.push(
        createRow("スマスロ北斗の拳 転生の章2", dateStr, 2502, {
          diff: day >= 103 ? 1 : -1,
          games: isTarget ? 1000 : 4000,
          bb: 0,
          rb: is3DaysBeforeTarget ? 18 : isTarget ? 5 : 13,
        }),
      );
    }

    // Aタイプ（設定推測定義あり）
    aTypeRows.push(
      createRow("新ハナビ", dateStr, 2801, {
        diff: day % 3 === 0 ? 1 : -1,
        games: 3500,
        bb: 11,
        rb: 9,
      }),
    );
    aTypeRows.push(
      createRow("新ハナビ", dateStr, 2802, {
        diff: day >= 105 ? 1 : -1,
        games: 3500,
        bb: 16,
        rb: 11,
      }),
    );
  }

  const cutoffDate = dates[20]; // 90 calendar days ending at targetDate (dates[20]..dates[109])

  // 全期間（単機種）
  const fullAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  );
  const fullJugSnaps = buildHuntScoreSnapshots(
    jugglerRows,
    jugglerRows,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  );
  const fullATypeSnaps = buildHuntScoreSnapshots(
    aTypeRows,
    aTypeRows,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  );

  // 全期間（3機種混在 + grape + includeMachineEvaluationMetrics: true）
  const mixedRows = [...jugglerRows, ...atRows, ...aTypeRows];
  const mixedSnaps = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { settingEstimateMode: "grape", includeMachineEvaluationMetrics: true },
  );
  const mixedTargetSnap = mixedSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(mixedTargetSnap);

  // 単日90暦日切出し（各機種）
  const slicedAt = atRows.filter(
    (row) => row.target_date >= cutoffDate && row.target_date <= targetDate,
  );
  const singleAtSnap = buildHuntScoreSnapshots(
    slicedAt,
    slicedAt,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { targetDate, settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  )[0];

  const slicedJug = jugglerRows.filter(
    (row) => row.target_date >= cutoffDate && row.target_date <= targetDate,
  );
  const singleJugSnap = buildHuntScoreSnapshots(
    slicedJug,
    slicedJug,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { targetDate, settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  )[0];

  const slicedAType = aTypeRows.filter(
    (row) => row.target_date >= cutoffDate && row.target_date <= targetDate,
  );
  const singleATypeSnap = buildHuntScoreSnapshots(
    slicedAType,
    slicedAType,
    "那珂川キング本店",
    "nakagawa-king",
    "bonus",
    { targetDate, settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  )[0];

  // AT機の序列確認: 2501が1位で2502より明確に高い
  assert.equal(singleAtSnap.rows[0].slotNumber, "2501");
  const at2502 = singleAtSnap.rows.find((row) => row.slotNumber === "2502");
  assert.ok(at2502 && singleAtSnap.rows[0].huntScore > at2502.huntScore + 30);

  // 全期間単機種 vs 単日90日切出し vs 全期間複数機種混在 の完全一致（差分0件）
  for (const [machineName, fullSnaps, singleSnap] of [
    ["ネオアイムジャグラーEX", fullJugSnaps, singleJugSnap],
    ["スマスロ北斗の拳 転生の章2", fullAtSnaps, singleAtSnap],
    ["新ハナビ", fullATypeSnaps, singleATypeSnap],
  ]) {
    const fullTarget = fullSnaps.find((snap) => snap.baseDate === targetDate);
    assert.ok(fullTarget, `missing fullTarget for ${machineName}`);
    const canonicalName = fullTarget.rows[0]?.machineName;
    const expected = fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]);
    const singleActual = singleSnap.rows.map((row) => [row.slotNumber, row.huntScore]);
    const mixedActual = mixedTargetSnap.rows
      .filter((row) => row.machineName === canonicalName)
      .map((row) => [row.slotNumber, row.huntScore]);

    assert.deepEqual(singleActual, expected, `single-day mismatch on ${machineName}`);
    assert.deepEqual(mixedActual, expected, `mixed-machine mismatch on ${machineName}`);
  }
});
