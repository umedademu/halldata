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

test("Aパーク春日式v3.0が選択肢として維持されており既定はAパーク春日式v3.1へ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("Aパーク春日店"), "apark-v31");

  const detail = getHuntScoreLogicDetail("apark-v3");
  assert.equal(detail.key, "apark-v3");
  assert.equal(detail.name, "Aパーク春日式v3.0");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 30);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "apark-v3" && option.name === "Aパーク春日式v3.0"));
  assert.ok(options.some((option) => option.key === "apark" && option.name === "Aパーク春日式"));
  assert.ok(options.some((option) => option.key === "apark-kai" && option.name === "Aパーク春日式v2.0"));
});

test("Aパーク春日式v3.0はジャグラー系の連敗・未返済・BIG欠損・処遇済み減点を計算し推定モードと評価指標有無に依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
    "2026-06-07",
  ];
  const rows = [];

  // 台821: 7連敗・累計-5600枚・3日BIG重め・前日マイナス高稼働RB良好（高スコア候補）
  for (let i = 0; i < dates.length; i += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 821, {
        diff: -800,
        games: i === 6 ? 4000 : 3000,
        bb: 7,
        rb: i === 6 ? 16 : 8,
      }),
    );
  }
  // 台822・823: 同列の連続性を保つ中立台（RB好調なし）
  for (let i = 0; i < dates.length; i += 1) {
    rows.push(createRow("ネオアイムジャグラーEX", dates[i], 822, { diff: -100, games: 2500, bb: 8, rb: 6 }));
    rows.push(createRow("ネオアイムジャグラーEX", dates[i], 823, { diff: -100, games: 2500, bb: 8, rb: 6 }));
  }
  // 台825: 7日間プラス中心かつ前日+1800枚の処遇済み（同列で821と距離3・空間波及なし・0点）
  for (let i = 0; i < dates.length; i += 1) {
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 825, {
        diff: i === 6 ? 1800 : 500,
        games: 5000,
        bb: 22,
        rb: 18,
      }),
    );
  }

  const snapsBonusFalse = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v3", "minrepo", {
    targetDate: "2026-06-07",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrapeTrue = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v3", "minrepo", {
    targetDate: "2026-06-07",
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
    machineEvaluationHistoryWindowDays: 60,
  });

  assert.equal(snapsBonusFalse.length, 1);
  assert.equal(snapsBonusFalse[0].rows[0].slotNumber, "821");
  assert.ok(snapsBonusFalse[0].rows[0].huntScore >= 90);
  const slot825 = snapsBonusFalse[0].rows.find((row) => row.slotNumber === "825");
  assert.ok(slot825);
  assert.equal(slot825.huntScore, 0);

  assert.deepEqual(
    snapsBonusFalse[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrapeTrue[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("Aパーク春日式v3.0は4・9欠番の物理隣接（838↔850）によるRBスライド波と2列混雑度バランスを正しく反映する", () => {
  const dates = ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04"];
  const rows = [];

  // A列: 836, 837, 838, 850, 851（4・9欠番のため838と850は物理距離1のすぐ隣）
  // 837と850を全く同じ連敗履歴にし、838だけ直近3日すべてRB1/250好調（3回）にする
  // -> 837(距離1=838)と850(距離1=838)がともに波及加点を受け、836(距離2=838)と851(距離2=838)は距離2減点を受ける
  for (const date of dates) {
    rows.push(createRow("ネオアイムジャグラーEX", date, 836, { diff: -700, games: 3000, bb: 8, rb: 7 }));
    rows.push(createRow("ネオアイムジャグラーEX", date, 837, { diff: -700, games: 3000, bb: 8, rb: 7 }));
    rows.push(createRow("ネオアイムジャグラーEX", date, 838, { diff: 1200, games: 5000, bb: 20, rb: 22 }));
    rows.push(createRow("ネオアイムジャグラーEX", date, 850, { diff: -700, games: 3000, bb: 8, rb: 7 }));
    rows.push(createRow("ネオアイムジャグラーEX", date, 851, { diff: -700, games: 3000, bb: 8, rb: 7 }));
    // B列: 858, 860（B列は高得点台が858の1台だけで空いている）
    rows.push(createRow("ネオアイムジャグラーEX", date, 858, { diff: -700, games: 3000, bb: 8, rb: 7 }));
    rows.push(createRow("ネオアイムジャグラーEX", date, 860, { diff: 1200, games: 5000, bb: 20, rb: 7 }));
  }

  const snaps = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v3", "minrepo", {
    targetDate: "2026-06-04",
    includeMachineEvaluationMetrics: false,
  });
  const bySlot = new Map(snaps[0].rows.map((row) => [row.slotNumber, row.huntScore]));

  // 838の直近3日RB好調により、物理距離1の837と850は完全対称で同じ高得点になり、距離2の836・851を上回る
  assert.equal(bySlot.get("837"), bySlot.get("850"));
  assert.equal(bySlot.get("836"), bySlot.get("851"));
  assert.ok(bySlot.get("850") > bySlot.get("851"));
  // A列の方が高得点台が密集しているため、同履歴のB列858は混雑度バランスでA列836より高くなる
  assert.ok(bySlot.get("858") > bySlot.get("836"));
});

test("Aパーク春日式v3.0は14暦日超の空白で履歴をリセットし単機種・複数機種混在・単日切出しで完全一致する", () => {
  const rows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");
  for (let day = 0; day < 110; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isLastFive = day >= 105;

    // ファンキー台727: day 80〜99は欠場（20暦日空白→day 100で履歴リセット）
    if (day < 80 || day >= 100) {
      rows.push(
        createRow("ファンキージャグラー２ＫＴ", dateStr, 727, {
          diff: isLastFive ? -1000 : -400,
          games: 3500,
          bb: 9,
          rb: 8,
        }),
      );
    }
    rows.push(
      createRow("ファンキージャグラー２ＫＴ", dateStr, 728, {
        diff: day % 2 === 0 ? 500 : -300,
        games: 4000,
        bb: 16,
        rb: 12,
      }),
    );

    // AT機（Lスマスロ北斗の拳）: 位置なし共通コア版（隣台の高差枚に影響されない）
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1005, {
        diff: isLastFive ? -1500 : (day % 2 === 0 ? 400 : -300),
        games: 3200,
        bb: 20,
        rb: 5,
      }),
    );
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 1006, {
        diff: isLastFive ? 2200 : (day % 2 === 0 ? -300 : 400),
        games: 5200,
        bb: 40,
        rb: 12,
      }),
    );
  }

  const targetDate = "2026-04-20"; // day 109
  const fullMixed = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v3", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullTarget = fullMixed.find((snap) => snap.baseDate === targetDate);
  assert.ok(fullTarget);

  // 単機種呼び出しとの一致（ジャグラー・AT機ともズレ0件）
  const funkyOnlyRows = rows.filter((row) => row.machine_name === "ファンキージャグラー２ＫＴ");
  const hokutoOnlyRows = rows.filter((row) => row.machine_name === "Lスマスロ北斗の拳");
  const funkySingle = buildHuntScoreSnapshots(
    funkyOnlyRows,
    funkyOnlyRows,
    "Aパーク春日店",
    "apark-v3",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );
  const hokutoSingle = buildHuntScoreSnapshots(
    hokutoOnlyRows,
    hokutoOnlyRows,
    "Aパーク春日店",
    "apark-v3",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );

  assert.deepEqual(
    fullTarget.rows
      .filter((row) => row.machineName === "ファンキージャグラー２ＫＴ")
      .map((row) => [row.slotNumber, row.huntScore]),
    funkySingle[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows
      .filter((row) => row.machineName === "Lスマスロ北斗の拳")
      .map((row) => [row.slotNumber, row.huntScore]),
    hokutoSingle[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );

  // 直近90日切出し単日呼び出しとの一致（ズレ0件）
  const sliced90 = rows.filter((row) => row.target_date >= "2026-01-20" && row.target_date <= targetDate);
  const singleDay90 = buildHuntScoreSnapshots(
    sliced90,
    sliced90,
    "Aパーク春日店",
    "apark-v3",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );
  assert.deepEqual(
    fullTarget.rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
    singleDay90[0].rows.map((row) => [row.machineName, row.slotNumber, row.huntScore]),
  );

  // AT機（Lスマスロ北斗の拳）では隣台1006の大勝ちの有無で1005の点数が変わらない（空間補正なし）
  const hokutoModified = hokutoOnlyRows.map((row) =>
    row.slot_number === "1006" ? { ...row, difference_value: -500, games_count: 1000 } : row,
  );
  const hokutoModifiedSnap = buildHuntScoreSnapshots(
    hokutoModified,
    hokutoModified,
    "Aパーク春日店",
    "apark-v3",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  );
  const score1005Orig = hokutoSingle[0].rows.find((row) => row.slotNumber === "1005")?.huntScore;
  const score1005Mod = hokutoModifiedSnap[0].rows.find((row) => row.slotNumber === "1005")?.huntScore;
  assert.equal(score1005Orig, score1005Mod);
  assert.ok(score1005Orig > 60);
});
