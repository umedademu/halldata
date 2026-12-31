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

test("Aパーク屋形原式Cが選択肢として維持されており既定はAパーク屋形原式Dへ引き継がれている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("A-PARK屋形原"), "apark-yakatabaru-d");
  assert.equal(getDefaultHuntScoreLogicKey("Aパーク屋形原店"), "apark-yakatabaru-d");

  const detail = getHuntScoreLogicDetail("apark-yakatabaru-c");
  assert.equal(detail.key, "apark-yakatabaru-c");
  assert.equal(detail.name, "Aパーク屋形原式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((option) => option.key === "apark-yakatabaru-c" && option.name === "Aパーク屋形原式C"));
});

test("Aパーク屋形原式Cはジャグラー系の連敗急落・稼働余力・処遇済み減点を正しく計算し推定モードに依存しない", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    "2026-06-03",
    "2026-06-04",
    "2026-06-05",
    "2026-06-06",
  ];
  const rows = [];

  // 台501: 6連敗・急落・中低稼働（高スコア候補）
  for (const date of dates) {
    rows.push(createRow("ネオアイムジャグラーEX", date, 501, { diff: -900, games: 3200, bb: 8, rb: 7 }));
  }
  // 台502: 2連勝かつ前日+1500枚の高内容処遇済み（低スコア）
  rows.push(createRow("ネオアイムジャグラーEX", dates[0], 502, { diff: -400, games: 4000, bb: 14, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[1], 502, { diff: -300, games: 4000, bb: 14, rb: 11 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[2], 502, { diff: -200, games: 4000, bb: 14, rb: 12 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[3], 502, { diff: -100, games: 4000, bb: 15, rb: 12 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[4], 502, { diff: 600, games: 6000, bb: 24, rb: 22 }));
  rows.push(createRow("ネオアイムジャグラーEX", dates[5], 502, { diff: 1500, games: 6000, bb: 25, rb: 27 }));

  const snapsBonus = buildHuntScoreSnapshots(rows, rows, "A-PARK屋形原", "apark-yakatabaru-c", "minrepo", {
    targetDate: "2026-06-06",
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapsGrape = buildHuntScoreSnapshots(rows, rows, "A-PARK屋形原", "apark-yakatabaru-c", "minrepo", {
    targetDate: "2026-06-06",
    settingEstimateMode: "grape",
    includeMachineEvaluationMetrics: true,
  });

  assert.equal(snapsBonus.length, 1);
  assert.equal(snapsBonus[0].rows[0].slotNumber, "501");
  assert.ok(snapsBonus[0].rows[0].huntScore >= 85);
  assert.equal(snapsBonus[0].rows[1].slotNumber, "502");
  assert.equal(snapsBonus[0].rows[1].huntScore, 0);

  assert.deepEqual(
    snapsBonus[0].rows.map((row) => [row.slotNumber, row.huntScore]),
    snapsGrape[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});

test("Aパーク屋形原式Cは非ジャグラー機種でも直近90営業日平均で自動換算し単日切出しと全期間が一致する", () => {
  const rows = [];
  const baseDate = new Date("2026-01-01T00:00:00Z");
  for (let day = 0; day < 110; day += 1) {
    const d = new Date(baseDate.getTime() + day * 86400000);
    const dateStr = d.toISOString().slice(0, 10);
    const isLastFive = day >= 105;
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 701, {
        diff: isLastFive ? -1400 : (day % 2 === 0 ? 400 : -300),
        games: isLastFive ? 3000 : 4200,
        bb: isLastFive ? 18 : 35,
        rb: isLastFive ? 5 : 10,
      }),
    );
    rows.push(
      createRow("Lスマスロ北斗の拳", dateStr, 702, {
        diff: isLastFive ? 1200 : (day % 2 === 0 ? -300 : 400),
        games: 5600,
        bb: 50,
        rb: 15,
      }),
    );
  }

  const targetDate = "2026-04-20"; // day 109
  const fullSnaps = buildHuntScoreSnapshots(rows, rows, "A-PARK屋形原", "apark-yakatabaru-c", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const fullTarget = fullSnaps.find((snap) => snap.baseDate === targetDate);

  // 基準日から直近90営業日（day 20〜109）だけ渡した単日実行
  const slicedRows = rows.filter((row) => row.target_date >= "2026-01-21" && row.target_date <= targetDate);
  const singleSnaps = buildHuntScoreSnapshots(
    slicedRows,
    slicedRows,
    "A-PARK屋形原",
    "apark-yakatabaru-c",
    "minrepo",
    {
      targetDate,
      includeMachineEvaluationMetrics: false,
    },
  );

  assert.ok(fullTarget);
  assert.equal(singleSnaps.length, 1);
  assert.equal(singleSnaps[0].rows[0].slotNumber, "701");
  assert.ok(singleSnaps[0].rows[0].huntScore > singleSnaps[0].rows[1].huntScore);
  assert.deepEqual(
    fullTarget.rows.map((row) => [row.slotNumber, row.huntScore]),
    singleSnaps[0].rows.map((row) => [row.slotNumber, row.huntScore]),
  );
});
