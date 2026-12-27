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

test("スーパーハリウッド1120の既定共通ロジックが スーパーハリウッド1120式 に設定され既存ロジックも残っている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("スーパーハリウッド1120"), "super-hollywood-1120");
  assert.equal(getDefaultHuntScoreLogicKey("スーパーハリウッド1120店"), "super-hollywood-1120");
  assert.equal(getDefaultHuntScoreLogicKey("スーパーハリウッド１１２０"), "super-hollywood-1120");
  assert.equal(getDefaultHuntScoreLogicKey("SUPER HOLLYWOOD1120"), "super-hollywood-1120");

  const detail = getHuntScoreLogicDetail("super-hollywood-1120");
  assert.equal(detail.key, "super-hollywood-1120");
  assert.equal(detail.name, "スーパーハリウッド1120式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === "super-hollywood-1120" && option.name === "スーパーハリウッド1120式",
    ),
  );
  assert.ok(options.some((option) => option.key === "apark" && option.name === "Aパーク春日式"));
  assert.ok(options.some((option) => option.key === "apark-kai" && option.name === "Aパーク春日式v2.0"));
});

test("スーパーハリウッド1120式はネオアイムの2〜3連好RB・4連一巡減点・物理同ブロック近隣を評価し推定モードや機種別指標有無に依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
    "2026-06-07",
    "2026-06-08",
  ];
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast2 = i >= 6;
    const isLast4 = i >= 4;

    // ブロック1 (1710, 1711, 1712): 1712は2日連続好RBだが、1760とは物理ブロックが異なるため近隣加点を受けない
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1710, { diff: -200, games: 3500, bb: 12, rb: 9 }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1711, { diff: -100, games: 3500, bb: 13, rb: 9 }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1712, {
        diff: isLast2 ? 600 : -200,
        games: 4000,
        bb: isLast2 ? 16 : 13,
        rb: isLast2 ? 16 : 10,
      }),
    );

    // ブロック2 (1760, 1761, 1762, 1763, 1765): 1760は前日高内容、1761は1712と完全同一履歴で左隣1760のみ高内容(+3点)
    // 1762は緩衝台（非高内容）、1763は4日連続好RB（据え置き終了警戒の-8点）、1765は高稼働×低RB回収台
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1760, {
        diff: i === 7 ? 1500 : -100,
        games: i === 7 ? 5000 : 3500,
        bb: i === 7 ? 22 : 12,
        rb: i === 7 ? 22 : 9,
      }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1761, {
        diff: isLast2 ? 600 : -200,
        games: 4000,
        bb: isLast2 ? 16 : 13,
        rb: isLast2 ? 16 : 10,
      }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1762, {
        diff: -150,
        games: 3500,
        bb: 12,
        rb: 9,
      }),
    );
    // 1763: 4日連続好RB（据え置き終了警戒の-8点＋連続加点0で1712より明確に下がる）
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1763, {
        diff: isLast4 ? 700 : -100,
        games: 4000,
        bb: isLast4 ? 16 : 13,
        rb: isLast4 ? 16 : 10,
      }),
    );

    // 1765: 高稼働×低RB回収台＋5連敗＋低内容連続（低スコア）
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 1765, {
        diff: -900,
        games: 5500,
        bb: 16,
        rb: 11,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "スーパーハリウッド1120", "", "minrepo", {
    targetDate: "2026-06-08",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    {
      targetDate: "2026-06-08",
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  const snapsBonusTrue = buildHuntScoreSnapshots(
    rows,
    rows,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    {
      targetDate: "2026-06-08",
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: true,
    },
  );

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]));

  // 2連好RB＋同ブロック左隣のみ前日高内容の1761が、同一履歴だが他ブロック端の1712よりちょうど+3点高い
  assert.equal(bySlot.get("1761") - bySlot.get("1712"), 3);
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "1761");
  // 4連好RB（一巡警戒）の1763は2連好RBの1712より明確に低い
  assert.ok(bySlot.get("1712") > bySlot.get("1763"));
  // 高稼働低RB回収台の1765は明確に低スコア
  assert.ok(bySlot.get("1765") <= 20, `Expected slot 1765 <= 20, got ${bySlot.get("1765")}`);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapsGrapeTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapsBonusTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});

test("スーパーハリウッド1120式は14日超の空白期間で履歴をリセットする", () => {
  const rows = [];
  // 第1期（2025年4月）: 1001番台は連日激弱・低内容、1002番台は好RB連発
  for (let day = 1; day <= 10; day += 1) {
    const d = `2025-04-${String(day).padStart(2, "0")}`;
    rows.push(createRow("マイジャグラーV", d, 1001, { diff: -1500, games: 5500, bb: 14, rb: 8 }));
    rows.push(createRow("マイジャグラーV", d, 1002, { diff: 1200, games: 4000, bb: 18, rb: 18 }));
  }
  // 1年空白後の第2期（2026年5月）: 1001と1002はまったく同一の成績
  for (let day = 7; day <= 9; day += 1) {
    const d = `2026-05-${String(day).padStart(2, "0")}`;
    rows.push(createRow("マイジャグラーV", d, 1001, { diff: 300, games: 4000, bb: 16, rb: 15 }));
    rows.push(createRow("マイジャグラーV", d, 1002, { diff: 300, games: 4000, bb: 16, rb: 15 }));
  }

  const snaps = buildHuntScoreSnapshots(
    rows,
    rows,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { targetDate: "2026-05-09", includeMachineEvaluationMetrics: false },
  );
  assert.equal(snaps.length, 1);
  const bySlot = new Map(snaps[0].rows.map((r) => [r.slotNumber, r.huntScore]));
  // 第1期の履歴は14日超空白でリセットされているため、第2期同一成績の2台は完全同点になる
  assert.equal(bySlot.get("1001"), bySlot.get("1002"));
});

test("スーパーハリウッド1120式は店休日を含む直近90暦日切出し単日実行と全期間実行が全カテゴリで完全一致する", () => {
  const rows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");

  for (let day = 0; day < 115; day += 1) {
    // 14日以内（10日ごと）に店休日を挟んで暦日飛びを再現
    if (day > 0 && day % 10 === 0) {
      continue;
    }
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isLast2 = day >= 113;

    // 1) ネオアイムジャグラーEX
    rows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1850, {
        diff: isLast2 ? 800 : -200,
        games: 4200,
        bb: isLast2 ? 17 : 14,
        rb: isLast2 ? 17 : 11,
      }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1851, {
        diff: -600,
        games: 5000,
        bb: 16,
        rb: 10,
      }),
    );

    // 2) 他ジャグラー（マイジャグラーV）
    rows.push(
      createRow("マイジャグラーV", dateStr, 2102, {
        diff: isLast2 ? 900 : -150,
        games: 4500,
        bb: isLast2 ? 19 : 15,
        rb: isLast2 ? 18 : 12,
      }),
    );
    rows.push(
      createRow("マイジャグラーV", dateStr, 2103, {
        diff: -700,
        games: 5200,
        bb: 16,
        rb: 11,
      }),
    );

    // 3) 非ジャグラーAタイプ（差枚あり未登録: ニューパルサーＳＰＩＩＩ、差枚なし登録済: スマスロ ハナビ）
    rows.push(
      createRow("ニューパルサーＳＰＩＩＩ", dateStr, 1901, {
        diff: isLast2 ? 600 : -300,
        games: 3800,
        bb: isLast2 ? 15 : 12,
        rb: isLast2 ? 13 : 8,
      }),
    );
    rows.push(
      createRow("ニューパルサーＳＰＩＩＩ", dateStr, 1902, {
        diff: -500,
        games: 4100,
        bb: 12,
        rb: 7,
      }),
    );
    rows.push(
      createRow("スマスロ ハナビ", dateStr, 1911, {
        diff: null,
        games: 3600,
        bb: isLast2 ? 14 : 11,
        rb: isLast2 ? 12 : 8,
      }),
    );
    rows.push(
      createRow("スマスロ ハナビ", dateStr, 1912, {
        diff: null,
        games: 3900,
        bb: 11,
        rb: 7,
      }),
    );

    // 4) AT/スマスロ（Lスマスロ北斗の拳）
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1501, {
        diff: isLast2 ? 1800 : -400,
        games: 4600,
        bb: 40,
        rb: 14,
      }),
    );
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1502, {
        diff: -1600,
        games: 5200,
        bb: 22,
        rb: 8,
      }),
    );
  }

  const allDates = [...new Set(rows.map((r) => r.target_date))].sort();
  const targetDate = allDates.at(-1);

  const fullSnaps = buildHuntScoreSnapshots(
    rows,
    rows,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const fullTarget = fullSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(fullTarget);
  const fullByKey = new Map(fullTarget.rows.map((r) => [`${r.machineName}|${r.slotNumber}`, r.huntScore]));

  for (const offsetDays of [89, 90]) {
    const cutoffDate = new Date(`${targetDate}T00:00:00Z`);
    cutoffDate.setUTCDate(cutoffDate.getUTCDate() - offsetDays);
    const minCalDate = cutoffDate.toISOString().slice(0, 10);
    const slicedRows = rows.filter((r) => r.target_date >= minCalDate && r.target_date <= targetDate);

    const singleSnaps = buildHuntScoreSnapshots(
      slicedRows,
      slicedRows,
      "スーパーハリウッド1120",
      "super-hollywood-1120",
      "minrepo",
      { targetDate, includeMachineEvaluationMetrics: false },
    );
    assert.equal(singleSnaps.length, 1);
    const singleByKey = new Map(
      singleSnaps[0].rows.map((r) => [`${r.machineName}|${r.slotNumber}`, r.huntScore]),
    );
    assert.deepEqual(singleByKey, fullByKey);
  }

  // 各カテゴリで2日連続好調台が不調台を上回ることを確認
  assert.ok(fullByKey.get("ネオアイムジャグラーEX|1850") > fullByKey.get("ネオアイムジャグラーEX|1851"));
  assert.ok(fullByKey.get("マイジャグラーV|2102") > fullByKey.get("マイジャグラーV|2103"));
  assert.ok(fullByKey.get("ニューパルサーＳＰＩＩＩ|1901") > fullByKey.get("ニューパルサーＳＰＩＩＩ|1902"));
  assert.ok(fullByKey.get("スマスロ ハナビ|1911") > fullByKey.get("スマスロ ハナビ|1912"));
  assert.ok(fullByKey.get("Lスマスロ北斗の拳|1501") > fullByKey.get("Lスマスロ北斗の拳|1502"));
});

test("スーパーハリウッド1120式は単機種呼び出しと複数機種混在呼び出しで点数差分0件になる", () => {
  const rowsNeo = [];
  const rowsJug = [];
  const rowsAt = [];
  const baseDate = new Date("2026-05-01T00:00:00Z");

  for (let day = 0; day < 24; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);

    rowsNeo.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1850, {
        diff: day >= 22 ? 700 : -200,
        games: 4100,
        bb: 16,
        rb: day >= 22 ? 17 : 11,
      }),
    );
    rowsNeo.push(
      createRow("ネオアイムジャグラーEX", dateStr, 1851, {
        diff: -500,
        games: 4700,
        bb: 15,
        rb: 10,
      }),
    );

    if (day !== 10) {
      rowsJug.push(
        createRow("ゴーゴージャグラー３", dateStr, 2081, {
          diff: day >= 22 ? 800 : -100,
          games: 4200,
          bb: 17,
          rb: day >= 22 ? 18 : 12,
        }),
      );
      rowsJug.push(
        createRow("ゴーゴージャグラー３", dateStr, 2082, {
          diff: -400,
          games: 4600,
          bb: 15,
          rb: 11,
        }),
      );
    }

    if (day >= 4 && day !== 15) {
      rowsAt.push(
        createRow("沖ドキ!ゴージャス 25Φ", dateStr, 1601, {
          diff: day >= 22 ? 2000 : -500,
          games: 3900,
          bb: 25,
          rb: 10,
        }),
      );
      rowsAt.push(
        createRow("沖ドキ!ゴージャス 25Φ", dateStr, 1602, {
          diff: -1500,
          games: 4200,
          bb: 14,
          rb: 6,
        }),
      );
    }
  }

  const mixedRows = [...rowsNeo, ...rowsJug, ...rowsAt];
  const singleNeo = buildHuntScoreSnapshots(
    rowsNeo,
    rowsNeo,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleJug = buildHuntScoreSnapshots(
    rowsJug,
    rowsJug,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAt = buildHuntScoreSnapshots(
    rowsAt,
    rowsAt,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const mixed = buildHuntScoreSnapshots(
    mixedRows,
    mixedRows,
    "スーパーハリウッド1120",
    "super-hollywood-1120",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );

  const toScoreMap = (snaps, machineName) => {
    const map = new Map();
    for (const snap of snaps) {
      for (const row of snap.rows) {
        if (row.machineName === machineName) {
          map.set(`${snap.baseDate}|${row.slotNumber}`, row.huntScore);
        }
      }
    }
    return map;
  };

  assert.deepEqual(
    toScoreMap(singleNeo, "ネオアイムジャグラーEX"),
    toScoreMap(mixed, "ネオアイムジャグラーEX"),
  );
  assert.deepEqual(
    toScoreMap(singleJug, "ゴーゴージャグラー３"),
    toScoreMap(mixed, "ゴーゴージャグラー３"),
  );
  assert.deepEqual(
    toScoreMap(singleAt, "沖ドキ!ゴージャス 25Φ"),
    toScoreMap(mixed, "沖ドキ!ゴージャス 25Φ"),
  );
});
