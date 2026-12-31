import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import { getMjArenaAirportCMachineCategory } from "../lib/store-common-logics/mj-arena-airport-c.js";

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

function addUtcDays(isoDate, days) {
  const ms = Date.parse(`${isoDate}T00:00:00.000Z`) + days * 86400000;
  return new Date(ms).toISOString().slice(0, 10);
}

test("MJアリーナ空港店の既定共通ロジックが MJアリーナ空港式C に刷新され既存A・B維持かつネオアイム専用既定が解除されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ空港店"), "mj-arena-airport-c");
  assert.equal(getDefaultHuntScoreLogicKey("MJアリーナ空港"), "mj-arena-airport-c");

  const detail = getHuntScoreLogicDetail("mj-arena-airport-c", "MJアリーナ空港店");
  assert.equal(detail.key, "mj-arena-airport-c");
  assert.equal(detail.name, "MJアリーナ空港式C");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of ["mj-arena-airport-a", "mj-arena-airport-b", "mj-arena-airport-c"]) {
    assert.ok(options.some((opt) => opt.key === key), `missing option: ${key}`);
  }

  const meSettings = buildStoreMachineEvaluationSettings("MJアリーナ空港店", [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "L東京喰種",
  ]);
  assert.equal(meSettings.filter((s) => s.logicKey).length, 0);
});

test("MJアリーナ空港式Cの機種カテゴリ分類がジャグラー・沖ドキ・Aタイプ・ATを正確に判別する", () => {
  assert.equal(getMjArenaAirportCMachineCategory("ネオアイムジャグラーEX"), "juggler");
  assert.equal(getMjArenaAirportCMachineCategory("沖ドキ！ＢＬＡＣＫ"), "okidoki");
  assert.equal(getMjArenaAirportCMachineCategory("ニューパルサーSP4 with 太鼓の達人"), "atype");
  assert.equal(getMjArenaAirportCMachineCategory("スマスロ ハナビ"), "atype");
  assert.equal(getMjArenaAirportCMachineCategory("L戦国乙女5 業火を穿つ宿焔の双刃"), "at");
  assert.equal(getMjArenaAirportCMachineCategory("スマスロ リコリス・リコイル"), "at");
});

test("MJアリーナ空港式Cは5台以上角台回避・AT隣接大勝回避・14日空白リセット・単日90暦日切出し完全一致を満たす", () => {
  const dates = Array.from({ length: 105 }, (_, i) => addUtcDays("2026-06-01", i));
  const rows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast = i === dates.length - 1;
    // 5台連番のAT機種（301〜305）：301と305が角台(-4)、304が前日+2500大勝→303に隣接回避(-4)
    for (let slot = 301; slot <= 305; slot += 1) {
      let diff = -600;
      if (slot === 304 && isLast) diff = 2500;
      if (slot === 305 && i >= 80 && i <= 97) continue; // 18日欠番→台番不在リセットで履歴短キャップ(<=64)
      rows.push(createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, slot, { diff, games: 3500 }));
    }
    // 5台連番のジャグラー（501〜505）：501と505が角台(-3)、502〜504が内台
    for (let slot = 501; slot <= 505; slot += 1) {
      rows.push(
        createRow("ネオアイムジャグラーEX", d, slot, {
          diff: -400,
          games: 3200,
          bb: 9,
          rb: 8,
        }),
      );
    }
  }

  const targetDate = dates.at(-1);
  const full = buildHuntScoreSnapshots(rows, rows, "MJアリーナ空港店", "", "minrepo");
  const snap = full.find((s) => s.baseDate === targetDate);

  const atBySlot = new Map(
    snap.rows
      .filter((r) => r.machineName === "L戦国乙女5 業火を穿つ宿焔の双刃")
      .map((r) => [r.slotNumber, r.huntScore]),
  );
  // 302(内台・隣接大勝なし) > 301(角台-4) かつ 302 > 303(304大勝の隣-4)
  assert.equal(atBySlot.get("302") - atBySlot.get("301"), 4);
  assert.equal(atBySlot.get("302") - atBySlot.get("303"), 4);

  const jugBySlot = new Map(
    snap.rows
      .filter((r) => r.machineName === "ネオアイムジャグラーEX")
      .map((r) => [r.slotNumber, r.huntScore]),
  );
  // 502(内台) - 501(角台) === 3
  assert.equal(jugBySlot.get("502") - jugBySlot.get("501"), 3);

  // 14暦日超ギャップリセット確認：空白後の初日〜4日目は上限64点以下かつ空白前履歴に汚染されない
  const gapDates = [
    ...Array.from({ length: 10 }, (_, i) => addUtcDays("2026-08-01", i)),
    ...Array.from({ length: 4 }, (_, i) => addUtcDays("2026-08-30", i)),
  ];
  const gapRows = [];
  for (const d of gapDates) {
    gapRows.push(createRow("ネオアイムジャグラーEX", d, 601, { diff: -1200, games: 4000, bb: 8, rb: 8 }));
    gapRows.push(createRow("ネオアイムジャグラーEX", d, 602, { diff: -1200, games: 4000, bb: 8, rb: 8 }));
  }
  const postOnlyRows = gapRows.filter((r) => r.target_date >= "2026-08-30");
  const snapWithPre = buildHuntScoreSnapshots(gapRows, gapRows, "MJアリーナ空港店", "mj-arena-airport-c", "minrepo", {
    targetDate: "2026-09-02",
  });
  const snapPostOnly = buildHuntScoreSnapshots(postOnlyRows, postOnlyRows, "MJアリーナ空港店", "mj-arena-airport-c", "minrepo", {
    targetDate: "2026-09-02",
  });
  assert.deepEqual(
    snapWithPre[0].rows.map((r) => [r.slotNumber, r.huntScore]),
    snapPostOnly[0].rows.map((r) => [r.slotNumber, r.huntScore]),
  );
  assert.ok(snapWithPre[0].rows[0].huntScore <= 64);

  // 単機種・単日90暦日切出し完全一致
  const cutoff = addUtcDays(targetDate, -89);
  for (const mn of ["ネオアイムジャグラーEX", "L戦国乙女5 業火を穿つ宿焔の双刃"]) {
    const sliced = rows.filter((r) => r.machine_name === mn && r.target_date >= cutoff && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(sliced, sliced, "MJアリーナ空港店", "mj-arena-airport-c", "minrepo", {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    });
    const mixed = snap.rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixed.length);
    for (const row of mixed) {
      assert.equal(singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber)?.huntScore, row.huntScore);
    }
  }
});
