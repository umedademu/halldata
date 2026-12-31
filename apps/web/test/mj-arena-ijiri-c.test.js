import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb = 0, rb = 0 }) {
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

function generateDates(startIso, count) {
  const base = new Date(`${startIso}T00:00:00Z`);
  return Array.from({ length: count }, (_, idx) => {
    const d = new Date(base.getTime() + idx * 86400000);
    return d.toISOString().slice(0, 10);
  });
}

test("MJアリーナ井尻式Cが選択肢として維持されており既定はMJアリーナ井尻式Dへ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ井尻店"), "mj-arena-ijiri-d");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ井尻"), "mj-arena-ijiri-d");
  assert.equal(getDefaultHuntScoreLogicKey("ＭＪアリーナ井尻店"), "mj-arena-ijiri-d");

  const detail = getHuntScoreLogicDetail("mj-arena-ijiri-c", "MJアリーナ井尻店");
  assert.equal(detail.key, "mj-arena-ijiri-c");
  assert.equal(detail.name, "MJアリーナ井尻式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 14);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-d" && o.name === "MJアリーナ井尻式D"));
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-c" && o.name === "MJアリーナ井尻式C"));
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-a" && o.name === "MJアリーナ井尻式A"));
  assert.ok(options.some((o) => o.key === "mj-arena-ijiri-b" && o.name === "MJアリーナ井尻式B"));
});

test("MJアリーナ井尻式Cは全9項目の加減点を厳密に計算し推定モード・機種別指標の有無に依存しない", () => {
  const dates = generateDates("2026-06-01", 14);
  const rows = [];

  // 台539: 14日連続 -500枚 / 4000G（前日のみ -1200枚）
  // d14 = -7700, g14 = 56000 -> as14 = -7700 / 59000 * 1000 = -130.50847... -> clamp(0.725047, -0.8, 1.2) * 15 = 10.8757
  // d10 = -5700, g10 = 40000 -> as10 = -5700 / 43000 * 1000 = -132.55813... -> clamp(0.662791, -0.8, 1.2) * 12.5 = 8.2849
  // d14 term: clamp(7700 / 5000, -0.6, 1.2) * 10 = 12
  // d7 = -4200 -> clamp(4200 / 3500, -0.6, 1.2) * 10 = 12
  // ls = 14 (>=5 -> +10), lr7 = 1.0 (>=0.85 -> +5), c7 = 0 (<=0.30 -> +5), mw7 = 0 (<=300 -> +5), d1 = -1200 (<= -1000 -> +4)
  // raw = 25 + 10.8757 + 8.2849 + 12 + 12 + 10 + 5 + 5 + 5 + 4 = 97.1606 -> round = 97
  for (let i = 0; i < 14; i += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 539, {
        diff: i === 13 ? -1200 : -500,
        games: 4000,
        bb: 12,
        rb: 11,
      }),
    );
  }

  // 台540: 中位（直近14日トータル小マイナス、3連敗、7日中5敗、最大勝ち600、前日-200）
  const diffs540 = [200, -300, 100, -200, 300, -100, -400, 600, -500, -300, 200, -400, -300, -200];
  for (let i = 0; i < 14; i += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 540, {
        diff: diffs540[i],
        games: 3500,
        bb: 13,
        rb: 10,
      }),
    );
  }

  // 台541: 14日プラス圏かつ前日 +2200枚の大勝ち処遇完了（0点へクリップ）
  for (let i = 0; i < 14; i += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 541, {
        diff: i === 13 ? 2200 : 600,
        games: 5000,
        bb: 22,
        rb: 18,
      }),
    );
  }

  const targetDate = dates[13];
  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "MJアリーナ井尻店", "", "minrepo", {
    targetDate,
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(rows, rows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    targetDate,
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]));
  assert.equal(bySlot.get("539"), 97);
  assert.equal(bySlot.get("541"), 0);
  assert.ok(bySlot.get("539") > bySlot.get("540"));
  assert.ok(bySlot.get("540") > bySlot.get("541"));

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapsGrapeTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});

test("MJアリーナ井尻式Cは欠損日を含む非ジャグラー機種でも全期間・単日切出し・機種別指標60日拡張で完全一致する", () => {
  const dates = generateDates("2026-01-01", 110);
  const rows = [];
  const allStoreRows = dates.map((d) => ({ target_date: d, difference_value: 0 }));

  for (let day = 0; day < dates.length; day += 1) {
    const d = dates[day];
    // 台701: 欠損日あり（直近14営業日の中に休止日を混ぜ、さらに90日以前に大きなマイナス履歴を置く）
    if (day < 96 || day >= 104) {
      rows.push(
        createRow("L東京喰種", d, 701, {
          diff: day >= 104 ? -900 : -1500,
          games: 3800,
          bb: 20,
          rb: 8,
        }),
      );
    }
    // 台702: 毎日稼働・直近でプラス
    rows.push(
      createRow("L東京喰種", d, 702, {
        diff: day >= 105 ? 800 : -200,
        games: 4500,
        bb: 32,
        rb: 12,
      }),
    );
  }

  const targetDate = dates[109]; // 2026-04-20
  const fullFalse = buildHuntScoreSnapshots(rows, allStoreRows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullEval60 = buildHuntScoreSnapshots(rows, allStoreRows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });
  const fullTarget = fullFalse.find((s) => s.baseDate === targetDate);
  const fullTargetEval60 = fullEval60.find((s) => s.baseDate === targetDate);

  // 35暦日切出し（単日ランキングの最小バッファ相当）と 90暦日切出し
  for (const lookbackDays of [35, 90]) {
    const startIdx = Math.max(0, 109 - lookbackDays);
    const startDate = dates[startIdx];
    const slicedRows = rows.filter((r) => r.target_date >= startDate && r.target_date <= targetDate);
    const slicedStoreRows = allStoreRows.filter((r) => r.target_date >= startDate && r.target_date <= targetDate);

    const singleSnaps = buildHuntScoreSnapshots(
      slicedRows,
      slicedStoreRows,
      "MJアリーナ井尻店",
      "mj-arena-ijiri-c",
      "minrepo",
      {
        targetDate,
        includeMachineEvaluationMetrics: false,
      },
    );

    assert.equal(singleSnaps.length, 1);
    assert.deepEqual(
      fullTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
      singleSnaps[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    );
  }

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
    fullTargetEval60.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.equal(fullTarget.rows[0].slotNumber, "701");
  assert.ok(fullTarget.rows[0].huntScore > fullTarget.rows[1].huntScore);
});

test("MJアリーナ井尻式Cは単機種呼び出しと複数機種混在呼び出しで点数が完全一致する", () => {
  const dates = generateDates("2026-05-01", 20);
  const allStoreRows = dates.map((d) => ({ target_date: d, difference_value: 0 }));
  const neoRows = [];
  const kabaneriRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    neoRows.push(createRow("ネオアイムジャグラーEX", d, 539, { diff: -450 - i * 20, games: 4100, bb: 12, rb: 11 }));
    neoRows.push(createRow("ネオアイムジャグラーEX", d, 540, { diff: i % 3 === 0 ? 900 : -200, games: 4800, bb: 17, rb: 14 }));
    kabaneriRows.push(createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 801, { diff: -1100, games: 3900, bb: 15, rb: 6 }));
    kabaneriRows.push(createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 802, { diff: 600, games: 5200, bb: 30, rb: 10 }));
  }

  const neoSingle = buildHuntScoreSnapshots(neoRows, allStoreRows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const kabSingle = buildHuntScoreSnapshots(kabaneriRows, allStoreRows, "MJアリーナ井尻店", "mj-arena-ijiri-c", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const mixed = buildHuntScoreSnapshots(
    [...neoRows, ...kabaneriRows],
    allStoreRows,
    "MJアリーナ井尻店",
    "mj-arena-ijiri-c",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );

  const mixedMap = new Map(mixed.flatMap((s) => s.rows.map((r) => [r.rowKey, r.huntScore])));
  for (const single of [neoSingle, kabSingle]) {
    for (const snap of single) {
      for (const row of snap.rows) {
        assert.equal(mixedMap.get(row.rowKey), row.huntScore);
      }
    }
  }
});
