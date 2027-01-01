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

test("プラザ天神式が選択肢として維持されており既定はプラザ天神式v2へ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("プラザ天神"), "plaza-tenjin-v2");
  assert.equal(getDefaultHuntScoreLogicKey("プラザ天神店"), "plaza-tenjin-v2");
  assert.equal(getDefaultHuntScoreLogicKey("PLAZA天神"), "plaza-tenjin-v2");

  const detail = getHuntScoreLogicDetail("plaza-tenjin");
  assert.equal(detail.key, "plaza-tenjin");
  assert.equal(detail.name, "プラザ天神式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "plaza-tenjin" && option.name === "プラザ天神式"));
  assert.ok(options.some((option) => option.key === "apark" && option.name === "Aパーク春日式"));
  assert.ok(options.some((option) => option.key === "apark-kai" && option.name === "Aパーク春日式v2.0"));
});

test("プラザ天神式はジャグラーの短期BIG欠損・角度・不発・両隣補正を計算し推定モードや機種別指標有無に依存しない", () => {
  const dates = ["2026-06-01", "2026-06-02", "2026-06-03"];
  const rows = [];

  // 台651: 3日前プラス → 直近2日で大幅凹み＆BIG欠損（本命候補・両隣なし側）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 651, { diff: 800, games: 5500, bb: 22, rb: 19 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 651, { diff: -1600, games: 4500, bb: 9, rb: 16 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 651, { diff: -2200, games: 5000, bb: 9, rb: 21 }));

  // 台652: 平凡台（651と653の間の緩衝台）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 652, { diff: 100, games: 5000, bb: 19, rb: 15 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 652, { diff: 50, games: 5000, bb: 19, rb: 15 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 652, { diff: 100, games: 5000, bb: 19, rb: 15 }));

  // 台653: 651と完全同一履歴だが、右隣655が前日RBヒット（3000G以上かつRB1/290以下）のため減点される
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 653, { diff: 800, games: 5500, bb: 22, rb: 19 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 653, { diff: -1600, games: 4500, bb: 9, rb: 16 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 653, { diff: -2200, games: 5000, bb: 9, rb: 21 }));

  // 台655: 前日RBヒット＆誤爆でない高内容勝ち台（653の右隣）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 655, { diff: -200, games: 4000, bb: 15, rb: 12 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 655, { diff: 200, games: 4500, bb: 17, rb: 14 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 655, { diff: 2200, games: 6000, bb: 28, rb: 26 }));

  // 台656: 前日低内容の誤爆大勝ち台（低スコア）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 656, { diff: -300, games: 4000, bb: 14, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 656, { diff: 1000, games: 5000, bb: 23, rb: 12 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 656, { diff: 2600, games: 5500, bb: 31, rb: 10 }));

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "プラザ天神", "plaza-tenjin", "minrepo", {
    targetDate: "2026-06-03",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(rows, rows, "プラザ天神", "plaza-tenjin", "minrepo", {
    targetDate: "2026-06-03",
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
  });
  const snapsBonusTrue = buildHuntScoreSnapshots(rows, rows, "プラザ天神", "plaza-tenjin", "minrepo", {
    targetDate: "2026-06-03",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: true,
  });

  assert.equal(snapsBonusFalse.length, 1);
  const bySlot = new Map(snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]));

  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "651");
  assert.ok(bySlot.get("651") >= 80, `Expected slot 651 >= 80, got ${bySlot.get("651")}`);
  // 台653は台651と同一履歴だが、右隣655が前日RBヒットのため点数が下がる
  assert.ok(bySlot.get("651") > bySlot.get("653"), "Neighbor RB hit penalty should lower slot 653 below 651");
  // 台656は誤爆大勝ちのため低スコア
  assert.ok(bySlot.get("656") <= 20, `Expected slot 656 <= 20, got ${bySlot.get("656")}`);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapsGrapeTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    snapsBonusFalse[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapsBonusTrue[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});

test("プラザ天神式は非ジャグラー機種の直近90日参照窓で店休日を含む単日切出しと全期間が完全一致する", () => {
  const rows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");
  for (let day = 0; day < 115; day += 1) {
    // 15日ごとに店休日を入れて暦日飛びを再現
    if (day > 0 && day % 15 === 0) {
      continue;
    }
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isLastTwo = day >= 113;
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 801, {
        diff: isLastTwo ? -3200 : (day % 2 === 0 ? 1800 : -1500),
        games: isLastTwo ? 3600 : 4800,
        bb: isLastTwo ? 12 : 42,
        rb: isLastTwo ? 5 : 14,
      }),
    );
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 802, {
        diff: isLastTwo ? 2800 : (day % 2 === 0 ? -1200 : 1600),
        games: 5600,
        bb: isLastTwo ? 64 : 38,
        rb: isLastTwo ? 19 : 13,
      }),
    );
    rows.push(
      createRow("スマスロ ハナビ", dateStr, 901, {
        diff: isLastTwo ? -1400 : (day % 3 === 0 ? 700 : -400),
        games: 4200,
        bb: isLastTwo ? 6 : 15,
        rb: isLastTwo ? 13 : 11,
      }),
    );
    rows.push(
      createRow("スマスロ ハナビ", dateStr, 902, {
        diff: isLastTwo ? 1500 : (day % 3 === 0 ? -500 : 600),
        games: 4800,
        bb: isLastTwo ? 24 : 16,
        rb: isLastTwo ? 9 : 12,
      }),
    );
  }

  const allDates = [...new Set(rows.map((r) => r.target_date))].sort();
  const targetDate = allDates.at(-1);

  const fullSnaps = buildHuntScoreSnapshots(rows, rows, "プラザ天神", "plaza-tenjin", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullTarget = fullSnaps.find((snap) => snap.baseDate === targetDate);
  assert.ok(fullTarget);

  // 直近90暦日（targetDate - 89日〜targetDate）切出し単日呼び出し
  const cutoffDate = new Date(`${targetDate}T00:00:00Z`);
  cutoffDate.setUTCDate(cutoffDate.getUTCDate() - 89);
  const minCalDate = cutoffDate.toISOString().slice(0, 10);
  const slicedRows = rows.filter((r) => r.target_date >= minCalDate && r.target_date <= targetDate);

  const singleSnaps = buildHuntScoreSnapshots(
    slicedRows,
    slicedRows,
    "プラザ天神",
    "plaza-tenjin",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );
  assert.equal(singleSnaps.length, 1);

  const fullByKey = new Map(fullTarget.rows.map((r) => [`${r.machineName}|${r.slotNumber}`, r.huntScore]));
  const singleByKey = new Map(singleSnaps[0].rows.map((r) => [`${r.machineName}|${r.slotNumber}`, r.huntScore]));
  assert.deepEqual(singleByKey, fullByKey);

  // 凹み台が勝ち台を上回ることを確認
  assert.ok(singleByKey.get("Lスマスロ北斗の拳|801") > singleByKey.get("Lスマスロ北斗の拳|802"));
  assert.ok(singleByKey.get("スマスロ ハナビ|901") > singleByKey.get("スマスロ ハナビ|902"));
});

test("プラザ天神式は単機種呼び出しと複数機種混在呼び出しで点数差分0件になる", () => {
  const rowsJuggler = [];
  const rowsAt = [];
  const baseDate = new Date("2026-04-01T00:00:00Z");

  for (let day = 0; day < 25; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    rowsJuggler.push(
      createRow("マイジャグラーV", dateStr, 601, {
        diff: day >= 23 ? -1800 : 200,
        games: 4600,
        bb: day >= 23 ? 9 : 18,
        rb: day >= 23 ? 16 : 14,
      }),
    );
    rowsJuggler.push(
      createRow("マイジャグラーV", dateStr, 602, {
        diff: day >= 23 ? 1400 : -200,
        games: 5200,
        bb: day >= 23 ? 26 : 17,
        rb: day >= 23 ? 12 : 14,
      }),
    );

    // AT機は途中導入かつ休止日を挟んで営業日集合をわざとずらす
    if (day >= 5 && day !== 18) {
      rowsAt.push(
        createRow("沖ドキ!ゴージャス 25Φ", dateStr, 751, {
          diff: day >= 23 ? -2500 : 900,
          games: 3800,
          bb: day >= 23 ? 10 : 28,
          rb: day >= 23 ? 4 : 12,
        }),
      );
      rowsAt.push(
        createRow("沖ドキ!ゴージャス 25Φ", dateStr, 752, {
          diff: day >= 23 ? 2400 : -700,
          games: 4100,
          bb: day >= 23 ? 35 : 19,
          rb: day >= 23 ? 14 : 9,
        }),
      );
    }
  }

  const mixedRows = [...rowsJuggler, ...rowsAt];
  const singleJuggler = buildHuntScoreSnapshots(rowsJuggler, rowsJuggler, "プラザ天神", "plaza-tenjin", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const singleAt = buildHuntScoreSnapshots(rowsAt, rowsAt, "プラザ天神", "plaza-tenjin", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const mixed = buildHuntScoreSnapshots(mixedRows, mixedRows, "プラザ天神", "plaza-tenjin", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });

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
    toScoreMap(singleJuggler, "マイジャグラーV"),
    toScoreMap(mixed, "マイジャグラーV"),
  );
  assert.deepEqual(
    toScoreMap(singleAt, "沖ドキ!ゴージャス 25Φ"),
    toScoreMap(mixed, "沖ドキ!ゴージャス 25Φ"),
  );
});
