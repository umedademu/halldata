import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  ESPACE_600_KUKO_LOGIC_KEY,
  classifyEspace600KukoCategory,
} from "../lib/store-common-logics/espace-600-kuko.js";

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

function buildDates(startDate, count) {
  const startMs = Date.parse(`${startDate}T00:00:00.000Z`);
  return Array.from({ length: count }, (_, i) =>
    new Date(startMs + i * 86400000).toISOString().slice(0, 10),
  );
}

test("Eスペース600空港店の既定共通ロジックがEスペース600空港式に設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("Eスペース600空港店"), ESPACE_600_KUKO_LOGIC_KEY);
  assert.equal(getDefaultHuntScoreLogicKey("Eスペース福岡東店"), ESPACE_600_KUKO_LOGIC_KEY);

  const detail = getHuntScoreLogicDetail(ESPACE_600_KUKO_LOGIC_KEY);
  assert.equal(detail.key, "espace-600-kuko");
  assert.equal(detail.name, "Eスペース600空港式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(options.some((o) => o.key === "espace-600-kuko" && o.name === "Eスペース600空港式"));

  assert.equal(classifyEspace600KukoCategory("ネオアイムジャグラーEX"), "JUG");
  assert.equal(classifyEspace600KukoCategory("Lスマスロ北斗の拳"), "AT");
  assert.equal(classifyEspace600KukoCategory("沖ドキ！ＧＯＬＤ-30"), "OKI");
  assert.equal(classifyEspace600KukoCategory("新ハナビ"), "A");
});

test("Eスペース600空港式は4・9欠番隣接AT高内容回避・0Gガード・14日空白リセット・単機種==混在・単日90暦日切出し一致を満たす", () => {
  const preDates = buildDates("2026-01-01", 20);
  const postDates = buildDates("2026-02-20", 95);
  const allDates = [...preDates, ...postDates];
  const targetDate = postDates.at(-1);
  const jugRows = [];
  const atRows = [];

  for (let i = 0; i < allDates.length; i += 1) {
    const dt = allDates[i];
    const isPre = i < preDates.length;
    const isLast = i === allDates.length - 1;

    jugRows.push(
      createRow("マイジャグラーV", dt, 301, {
        diff: isPre ? 2500 : -600,
        games: 3500,
        bb: 10,
        rb: 9,
      }),
      createRow("マイジャグラーV", dt, 302, {
        diff: isPre ? -2500 : 500,
        games: 3500,
        bb: 16,
        rb: 13,
      }),
    );

    // 末尾4・9欠番: 503の右隣は505（504欠番）、507は505から2つ離れ
    // 503を前日3000G & +2000枚の高内容にして、505(隣接)と507(非隣接)に同履歴を与え -6pt 差を検証
    atRows.push(
      createRow("Lスマスロ北斗の拳", dt, 503, {
        diff: isLast ? 2000 : 200,
        games: isLast ? 3500 : 2500,
        bb: 25,
        rb: 10,
      }),
      createRow("Lスマスロ北斗の拳", dt, 505, {
        diff: -800,
        games: 2500,
        bb: 10,
        rb: 4,
      }),
      createRow("Lスマスロ北斗の拳", dt, 506, {
        diff: 0,
        games: isLast ? 0 : 2000,
        bb: 0,
        rb: 0,
      }),
      createRow("Lスマスロ北斗の拳", dt, 507, {
        diff: -800,
        games: 2500,
        bb: 10,
        rb: 4,
      }),
    );
  }

  // 14日空白リセット & 履歴5日未満上限58
  const gapDate = postDates[2];
  const fullGap = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "Eスペース600空港店",
    ESPACE_600_KUKO_LOGIC_KEY,
    "minrepo",
    { targetDate: gapDate, includeMachineEvaluationMetrics: false },
  )[0];
  const postOnlyGap = buildHuntScoreSnapshots(
    jugRows.filter((r) => r.target_date >= postDates[0]),
    jugRows.filter((r) => r.target_date >= postDates[0]),
    "Eスペース600空港店",
    ESPACE_600_KUKO_LOGIC_KEY,
    "minrepo",
    { targetDate: gapDate, includeMachineEvaluationMetrics: false },
  )[0];
  assert.ok(fullGap.rows.every((r) => r.huntScore <= 58));
  assert.deepEqual(
    fullGap.rows.map((r) => [r.slotNumber, r.huntScore]),
    postOnlyGap.rows.map((r) => [r.slotNumber, r.huntScore]),
  );

  // 4・9欠番隣接前日HC回避 (-6pt): 507(非隣接) - 505(503と物理隣接) === 6
  const atTarget = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "Eスペース600空港店",
    ESPACE_600_KUKO_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const atMap = new Map(atTarget.rows.map((r) => [r.slotNumber, r.huntScore]));
  assert.equal(atMap.get("507") - atMap.get("505"), 6);

  // 単日90暦日切出し & 単機種==混在完全一致
  const mixed = [...jugRows, ...atRows];
  const fullTarget = buildHuntScoreSnapshots(
    mixed,
    mixed,
    "Eスペース600空港店",
    ESPACE_600_KUKO_LOGIC_KEY,
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  ).find((s) => s.baseDate === targetDate);
  const cutoffDate = new Date(Date.parse(`${targetDate}T00:00:00.000Z`) - 90 * 86400000)
    .toISOString()
    .slice(0, 10);
  const sliced = mixed.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
  const singleSlice = buildHuntScoreSnapshots(
    sliced,
    sliced,
    "Eスペース600空港店",
    ESPACE_600_KUKO_LOGIC_KEY,
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];

  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    singleSlice.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  assert.deepEqual(
    fullTarget.rows
      .filter((r) => r.machineName === "Lスマスロ北斗の拳")
      .map((r) => [r.slotNumber, r.huntScore]),
    atTarget.rows.map((r) => [r.slotNumber, r.huntScore]),
  );
});
