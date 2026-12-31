import assert from "node:assert/strict";
import test from "node:test";

import {
  buildHuntScoreSnapshots,
  canonicalHuntScoreTargetMachineName,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
} from "../lib/hunt-score.js";
import { resolveNakagawaGoldenLuckyCategory } from "../lib/store-common-logics/nakagawa-golden-lucky.js";

function buildRow(date, slotNumber, machineName, diff, games = 3000, bb = 12, rb = 10) {
  return {
    target_date: date,
    slot_number: String(slotNumber),
    machine_name: machineName,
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

test("那珂川ゴールデンラッキーの専用設定・既定ロジック・沖ドキDUO25φ/30φ分離・現役主力AT補完が正しい", () => {
  assert.equal(getDefaultHuntScoreLogicKey("那珂川ゴールデンラッキー"), "nakagawa-golden-lucky");

  const detail = getHuntScoreLogicDetail("nakagawa-golden-lucky", "那珂川ゴールデンラッキー");
  assert.equal(detail.key, "nakagawa-golden-lucky");
  assert.equal(detail.name, "那珂川ゴールデンラッキー式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 60);

  // 沖ドキDUO-30 と 沖ドキDUO が別機種として維持される
  assert.equal(canonicalHuntScoreTargetMachineName("沖ドキ！DUO-30", "那珂川ゴールデンラッキー"), "沖ドキ！DUO-30");
  assert.equal(canonicalHuntScoreTargetMachineName("沖ドキ！DUO", "那珂川ゴールデンラッキー"), "沖ドキ！DUO");
  assert.equal(canonicalHuntScoreTargetMachineName("いざ！番長", "那珂川ゴールデンラッキー"), "いざ！番長");
  assert.equal(canonicalHuntScoreTargetMachineName("L真打吉宗", "那珂川ゴールデンラッキー"), "L真打吉宗");
});

test("那珂川ゴールデンラッキー式は沖ドキ・AT長期据え置き追従・ジャグ58点/ハナ54点隔離・14日空白リセット・単日60日切出し完全一致を満たす", () => {
  assert.equal(resolveNakagawaGoldenLuckyCategory("沖ドキ！ＧＯＬＤ-30"), "okidoki");
  assert.equal(resolveNakagawaGoldenLuckyCategory("ハナハナホウオウ"), "hanahana");
  assert.equal(resolveNakagawaGoldenLuckyCategory("ニューパルサーSP4 with 太鼓の達人"), "other_a");
  assert.equal(resolveNakagawaGoldenLuckyCategory("ネオアイムジャグラーEX"), "juggler");
  assert.equal(resolveNakagawaGoldenLuckyCategory("スマスロモンキーターンV"), "at_smaslo");

  const dates = generateDates("2026-02-01", 80);
  const okiRows = [];
  const atRows = [];
  const jugRows = [];
  const hanaRows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    okiRows.push(
      buildRow(d, 661, "沖ドキ！ＧＯＬＤ-30", 500, 3000, 20, 14),
      buildRow(d, 662, "沖ドキ！ＧＯＬＤ-30", -600, 3000, 12, 4),
    );
    atRows.push(
      buildRow(d, 877, "スマスロモンキーターンV", 900, 4000, 0, 12),
      buildRow(d, 878, "スマスロモンキーターンV", -800, 4000, 0, 8),
    );
    // 14日超空白リセット検証台
    if (i < 40 || i >= 60) {
      atRows.push(buildRow(d, 879, "スマスロモンキーターンV", i < 40 ? 2500 : -900, 4000, 0, 10));
    }
    jugRows.push(buildRow(d, 501, "ネオアイムジャグラーEX", -1200, 5000, 10, 6));
    hanaRows.push(buildRow(d, 670, "ハナハナホウオウ", -1200, 4000, 8, 5));
  }
  const allRows = [...okiRows, ...atRows, ...jugRows, ...hanaRows];
  const targetDate = dates[79];
  const sliceStart = dates[79 - 59];

  const mixed = buildHuntScoreSnapshots(allRows, allRows, "那珂川ゴールデンラッキー", "nakagawa-golden-lucky", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];
  const sliced = buildHuntScoreSnapshots(
    allRows.filter((r) => r.target_date >= sliceStart),
    allRows.filter((r) => r.target_date >= sliceStart),
    "那珂川ゴールデンラッキー",
    "nakagawa-golden-lucky",
    "minrepo",
    { targetDate, includeMachineEvaluationMetrics: false },
  )[0];
  const atSingle = buildHuntScoreSnapshots(atRows, allRows, "那珂川ゴールデンラッキー", "nakagawa-golden-lucky", "minrepo", {
    targetDate,
    includeMachineEvaluationMetrics: false,
  })[0];

  assert.deepEqual(
    mixed.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    sliced.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );
  for (const r of atSingle.rows) {
    const m = mixed.rows.find((x) => x.machineName === r.machineName && x.slotNumber === r.slotNumber);
    assert.equal(m.huntScore, r.huntScore);
  }

  // 順張り長期据え置き優位 & 見送り安全キャップ確認
  const r661 = mixed.rows.find((r) => r.slotNumber === "661");
  const r662 = mixed.rows.find((r) => r.slotNumber === "662");
  assert.ok(r661.huntScore > r662.huntScore);
  const r877 = mixed.rows.find((r) => r.slotNumber === "877");
  const r878 = mixed.rows.find((r) => r.slotNumber === "878");
  const r879 = mixed.rows.find((r) => r.slotNumber === "879");
  assert.ok(r877.huntScore > r878.huntScore);
  assert.ok(r879.huntScore < 50, `14日超空白リセット後は直近マイナスのみ反映: ${r879.huntScore}`);

  const jugRow = mixed.rows.find((r) => r.slotNumber === "501");
  const hanaRow = mixed.rows.find((r) => r.slotNumber === "670");
  assert.ok(jugRow.huntScore <= 58, `ジャグラー58点上限: ${jugRow.huntScore}`);
  assert.ok(hanaRow.huntScore <= 54, `ハナハナ54点上限: ${hanaRow.huntScore}`);
});
