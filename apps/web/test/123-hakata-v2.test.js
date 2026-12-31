import test from "node:test";
import assert from "node:assert/strict";

import { buildHuntScoreBacktestDetail } from "../lib/hunt-backtest.js";
import {
  attachHuntScores,
  buildHuntScoreSnapshots,
  findHuntScoreStoreConfig,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  HAKATA_123_V2_HISTORY_WINDOW_DAYS,
  HAKATA_123_V2_LOGIC_KEY,
  HAKATA_123_V2_LOGIC_NAME,
  HAKATA_123_V2_WINDOW_DAYS,
  buildHakata123V2Metrics,
  calculateHakata123V2HuntScore,
  calculateHakata123V2RawScore,
  classifyHakata123V2Category,
  resolveHakata123V2TargetDate,
  sliceContinuousSlotSegment,
} from "../lib/store-common-logics/123-hakata-v2.js";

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

test("123博多店の既定ロジック設定・対象機種全18機種・旧ロジック互換維持が正しく構成されている", () => {
  for (const name of ["123博多店", "123博多", "１２３博多店", "１２３博多"]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), HAKATA_123_V2_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("123博多店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "123-hakata");
  assert.equal(storeConfig.defaultLogicKey, HAKATA_123_V2_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);

  const detail = getHuntScoreLogicDetail(HAKATA_123_V2_LOGIC_KEY);
  assert.equal(detail.key, HAKATA_123_V2_LOGIC_KEY);
  assert.equal(detail.name, HAKATA_123_V2_LOGIC_NAME);
  assert.equal(detail.windowDays, HAKATA_123_V2_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, HAKATA_123_V2_HISTORY_WINDOW_DAYS);

  // 旧123-hakata / 123-hakata-aの定義も既存テスト互換のため維持されていること
  assert.equal(getHuntScoreLogicDetail("123-hakata").key, "123-hakata");
  assert.equal(getHuntScoreLogicDetail("123-hakata-a").key, "123-hakata-a");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === HAKATA_123_V2_LOGIC_KEY && option.name === HAKATA_123_V2_LOGIC_NAME,
    ),
  );

  // 主力18機種すべてが123博多店の静的対象機種として認識されること
  const main18 = [
    "ゴーゴージャグラー３",
    "マイジャグラーV",
    "ネオアイムジャグラーEX",
    "ファンキージャグラー２ＫＴ",
    "ハッピージャグラーＶＩＩＩ",
    "ミスタージャグラー",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロモンキーターンV",
    "スマスロ ミリオンゴッド",
    "スロット ソードアート・オンラインⅡ",
    "Lスマスロ北斗の拳",
    "スマスロ リコリス・リコイル",
    "スマスロ獣王",
    "沖ドキ！ＢＬＡＣＫ",
    "スマスロ 沖ドキ!DUO アンコール",
    "A-SLOT+ ディスクアップ ULTRAREMIX",
    "スマスロ ハナビ",
  ];
  for (const machineName of main18) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "123博多店"),
      true,
      `${machineName} が123博多店の対象機種として認識されること`,
    );
  }
});

test("4分野自動判定・日付末尾一致ボーナス・100点カンスト0%・前日0Gガードが正しく動作する", () => {
  assert.equal(classifyHakata123V2Category("ネオアイムジャグラーEX"), "juggler");
  assert.equal(classifyHakata123V2Category("マイジャグラーVI"), "juggler");
  assert.equal(classifyHakata123V2Category("L東京喰種"), "at");
  assert.equal(classifyHakata123V2Category("スマスロ獣王"), "at");
  assert.equal(classifyHakata123V2Category("沖ドキ！ＢＬＡＣＫ"), "okislo");
  assert.equal(classifyHakata123V2Category("スマスロ 沖ドキ!DUO アンコール"), "okislo");
  assert.equal(classifyHakata123V2Category("A-SLOT+ ディスクアップ ULTRAREMIX"), "other_a");
  assert.equal(classifyHakata123V2Category("スマスロ ハナビ"), "other_a");

  // 4分野別の日付末尾一致ボーナス差（JUG+40 / AT+28 / A+24 / OKI 0）
  const neutralHistory = [{ target_date: "2026-12-20", differenceValue: -500, games: 4000 }];
  const ctxTail1 = { baseDate: "2026-12-20", nextBusinessDate: "2026-12-21" };
  for (const [machineName, expectedBonus] of [
    ["マイジャグラーV", 40],
    ["L東京喰種", 28],
    ["スマスロ ハナビ", 24],
    ["沖ドキ！ＢＬＡＣＫ", 0],
  ]) {
    const m = buildHakata123V2Metrics(neutralHistory, machineName);
    const matched = calculateHakata123V2RawScore(
      { slotNumber: "701", hakata123V2: m },
      ctxTail1,
    );
    const unmatched = calculateHakata123V2RawScore(
      { slotNumber: "702", hakata123V2: m },
      ctxTail1,
    );
    assert.ok(
      Math.abs(matched - unmatched - expectedBonus) < 1e-9,
      `${machineName}: 末尾一致ボーナスが ${expectedBonus} であること`,
    );
  }

  // 極端な7日連続大凹み＋日付末尾一致でも上限99で100点カンスト0%であること
  const deepLossHistory = Array.from({ length: 7 }, (_, i) => ({
    target_date: `2026-10-0${i + 1}`,
    differenceValue: -3500,
    games: 1500,
  }));
  const deepJug = buildHakata123V2Metrics(deepLossHistory, "マイジャグラーV");
  const deepRaw = calculateHakata123V2RawScore(
    { slotNumber: "688", hakata123V2: deepJug },
    { baseDate: "2026-10-07", nextBusinessDate: "2026-10-08" },
  );
  const deepInt = calculateHakata123V2HuntScore(
    { slotNumber: "688", hakata123V2: deepJug },
    { baseDate: "2026-10-07", nextBusinessDate: "2026-10-08" },
  );
  assert.ok(deepRaw <= 99 && deepInt <= 99, "最大でも99点で100点カンストしないこと");

  // 前日0Gガード: 稼働あり(0枚)と比べて-6点＋低稼働ボーナス遮断により明確に低評価になること
  const activeZero = buildHakata123V2Metrics(
    [
      { target_date: "2026-10-01", differenceValue: 0, games: 4500 },
      { target_date: "2026-10-02", differenceValue: 0, games: 4500 },
    ],
    "L東京喰種",
  );
  const idleZero = buildHakata123V2Metrics(
    [
      { target_date: "2026-10-01", differenceValue: 0, games: 4500 },
      { target_date: "2026-10-02", differenceValue: 0, games: 0 },
    ],
    "L東京喰種",
  );
  assert.equal(activeZero.histScore - idleZero.histScore, 6);
});

test("最新日（nextBusinessDate===null）でbaseDate+1暦日へ正常フォールバックし、1日ズレバグが再発しない", () => {
  assert.equal(
    resolveHakata123V2TargetDate({ baseDate: "2026-12-30", nextBusinessDate: null }),
    "2026-12-31",
  );
  assert.equal(
    resolveHakata123V2TargetDate({ baseDate: "2026-12-31", nextBusinessDate: null }),
    "2027-01-01",
  );
  assert.equal(
    resolveHakata123V2TargetDate({ baseDate: "2026-12-28", nextBusinessDate: "2026-12-30" }),
    "2026-12-30",
  );

  // 最新日 2026-12-30 のスナップショット（nextBusinessDate=null）では明日12/31の末尾1が1位になること
  const rows = [
    createRow("ネオアイムジャグラーEX", "2026-12-30", 720, { diff: -1200, games: 5500, bb: 14, rb: 12 }),
    createRow("ネオアイムジャグラーEX", "2026-12-30", 721, { diff: -200, games: 5500, bb: 18, rb: 16 }),
    createRow("ネオアイムジャグラーEX", "2026-12-30", 722, { diff: -800, games: 5500, bb: 15, rb: 13 }),
  ];
  const snaps = buildHuntScoreSnapshots(rows, rows, "123博多店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  assert.equal(snaps.length, 1);
  assert.equal(snaps[0].baseDate, "2026-12-30");
  assert.equal(snaps[0].nextBusinessDate, null);
  assert.equal(snaps[0].rows[0].slotNumber, "721");
  assert.ok(snaps[0].rows[0].huntScore > snaps[0].rows[1].huntScore + 20);
});

test("14暦日超空白の内部リセット（sliceContinuousSlotSegment）と境界動作を検証する", () => {
  const withGap = [
    { target_date: "2026-06-01", differenceValue: -2500, games: 5000 },
    { target_date: "2026-06-02", differenceValue: -2500, games: 5000 },
    // 109暦日ギャップ（6/3〜7/3欠損＋7/4〜9/18未取得空白）
    { target_date: "2026-09-19", differenceValue: 400, games: 4000 },
    { target_date: "2026-09-20", differenceValue: -600, games: 4500 },
  ];
  assert.deepEqual(
    sliceContinuousSlotSegment(withGap).map((r) => r.target_date),
    ["2026-09-19", "2026-09-20"],
  );

  // 14日ちょうどは継続、15日はリセット
  assert.equal(
    sliceContinuousSlotSegment([
      { target_date: "2026-09-01", differenceValue: -500, games: 3000 },
      { target_date: "2026-09-15", differenceValue: -500, games: 3000 },
    ]).length,
    2,
  );
  assert.deepEqual(
    sliceContinuousSlotSegment([
      { target_date: "2026-09-01", differenceValue: -500, games: 3000 },
      { target_date: "2026-09-16", differenceValue: -500, games: 3000 },
    ]).map((r) => r.target_date),
    ["2026-09-16"],
  );
});

test("空白汚染0%・単日90暦日切出し・単機種==複数機種・小数順位付け・公式集計照合が完全一致する", () => {
  const dates = [
    "2026-06-01",
    "2026-06-02",
    // 109暦日空白
    "2026-09-19",
    "2026-09-20",
    "2026-09-21",
    "2026-09-22",
    "2026-09-23",
    "2026-09-24",
  ];

  const jugRows = [];
  const atRows = [];

  for (const d of dates) {
    const isOld = d <= "2026-06-02";
    // ジャグラー3台（700, 710, 703）：9/19→9/20予測は末尾0の700/710が接戦（小数順位付け確認）、9/22→9/23特定日は末尾3の703が1位
    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 700, {
        diff: isOld ? -2500 : d === "2026-09-19" ? -800 : 400,
        games: 5000,
        bb: 18,
        rb: 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 710, {
        diff: isOld ? 2000 : d === "2026-09-19" ? -840 : -300,
        games: 5000,
        bb: 16,
        rb: 15,
      }),
      createRow("ネオアイムジャグラーEX", d, 703, {
        diff: isOld ? -1200 : d === "2026-09-23" ? 2100 : -400,
        games: 5200,
        bb: 22,
        rb: 20,
      }),
    );

    // スマスロAT 3台（800, 801, 803）
    atRows.push(
      createRow("L東京喰種", d, 800, {
        diff: isOld ? -5000 : d === "2026-09-19" ? -1800 : 1200,
        games: 5600,
        bb: 4,
        rb: 14,
      }),
      createRow("L東京喰種", d, 801, {
        diff: isOld ? 3000 : d === "2026-09-20" ? -2400 : -900,
        games: 5200,
        bb: 2,
        rb: 10,
      }),
      createRow("L東京喰種", d, 803, {
        diff: isOld ? -1500 : d === "2026-09-23" ? 3600 : -1100,
        games: 5800,
        bb: 6,
        rb: 18,
      }),
    );
  }

  const allRows = [...jugRows, ...atRows];
  const newOnlyRows = allRows.filter((r) => r.target_date >= "2026-09-19");

  // 1. 空白汚染 0%（全期間スナップショット vs 空白後単独スナップショット完全一致）
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "123博多店", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const newOnlySnaps = buildHuntScoreSnapshots(
    newOnlyRows,
    newOnlyRows,
    "123博多店",
    "",
    "minrepo",
    { settingEstimateMode: "bonus", includeMachineEvaluationMetrics: false },
  );
  for (const newSnap of newOnlySnaps) {
    const fullSnap = fullSnaps.find((s) => s.baseDate === newSnap.baseDate);
    assert.ok(fullSnap, `${newSnap.baseDate} のスナップショットが存在すること`);
    assert.deepEqual(
      fullSnap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
      newSnap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
      `${newSnap.baseDate}: 空白前データで汚染されていないこと`,
    );
  }

  // 2. 2026-09-19（翌日9/20＝末尾0）: 710(-840) と 700(-800) は丸め後同点でも小数順位で 710 > 700 となること
  const sep19Jug = fullSnaps
    .find((s) => s.baseDate === "2026-09-19")
    .rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(sep19Jug[0].slotNumber, "710");
  assert.equal(sep19Jug[1].slotNumber, "700");
  assert.ok(sep19Jug[0].huntScore <= 99);

  // 3. 2026-09-22（翌日9/23＝3のつく日・末尾3）: ジャグラー703・AT803がそれぞれ1位
  const sep22 = fullSnaps.find((s) => s.baseDate === "2026-09-22");
  assert.equal(
    sep22.rows.find((r) => r.machineName === "ネオアイムジャグラーEX").slotNumber,
    "703",
  );
  assert.equal(sep22.rows.find((r) => r.machineName === "L東京喰種").slotNumber, "803");

  // 4. 単日90暦日切出し（grapeモード・機種別指標ON）との完全一致
  const targetDate = "2026-09-22";
  const single90Rows = allRows.filter(
    (r) => r.target_date >= "2026-06-25" && r.target_date <= targetDate,
  );
  const single90Snap = buildHuntScoreSnapshots(
    single90Rows,
    single90Rows,
    "123博多店",
    HAKATA_123_V2_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(single90Snap.length, 1);
  // single90Rows に 9/23 がないため nextBusinessDate=null だが baseDate+1=9/23 で同一末尾3が参照されること！
  assert.deepEqual(
    sep22.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    single90Snap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 5. 単機種単独実行 == 複数機種混在実行の完全一致
  const atSingleSnaps = buildHuntScoreSnapshots(atRows, atRows, "123博多店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  for (const s of atSingleSnaps) {
    const mixedRows = fullSnaps
      .find((fs) => fs.baseDate === s.baseDate)
      .rows.filter((r) => r.machineName === "L東京喰種");
    assert.deepEqual(
      s.rows.map((r) => [r.slotNumber, r.huntScore]),
      mixedRows.map((r) => [r.slotNumber, r.huntScore]),
    );
  }

  // 6. attachHuntScores との完全一致
  const cloned = newOnlyRows.map((r) => ({ ...r }));
  attachHuntScores(cloned, newOnlyRows, "123博多店", "", "minrepo");
  const expectedMap = new Map();
  for (const s of newOnlySnaps) {
    for (const r of s.rows) {
      expectedMap.set(`${s.baseDate}\u0000${r.machineName}\u0000${r.slotNumber}`, r.huntScore);
    }
  }
  for (const row of cloned) {
    assert.equal(
      row.hunt_score,
      expectedMap.get(`${row.target_date}\u0000${row.machine_name}\u0000${row.slot_number}`),
    );
  }

  // 7. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：3のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(newOnlySnaps, {
    periodMode: "range",
    startDate: "2026-09-19",
    endDate: "2026-09-23",
    machineNames: ["ネオアイムジャグラーEX", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [3],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(newOnlySnaps, {
    periodMode: "range",
    startDate: "2026-09-19",
    endDate: "2026-09-23",
    machineNames: ["ネオアイムジャグラーEX", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [3],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });

  // 予測日 9/19..9/23（実績日 9/20..9/24）: 全5日×2機種=10件（特定日9/23=2件・通常日4日=8件）
  const ev1 = detailRank1.breakdowns.find((b) => b.key === "eventTotal").total;
  const nm1 = detailRank1.breakdowns.find((b) => b.key === "normal").total;
  const all1 = detailRank1.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev1.actualRowCount, 2);
  assert.equal(nm1.actualRowCount, 8);
  assert.equal(all1.actualRowCount, 10);
  assert.equal(ev1.differenceTotal, 2100 + 3600);
  assert.equal(ev1.gamesTotal + nm1.gamesTotal, all1.gamesTotal);

  const ev2 = detailRank2.breakdowns.find((b) => b.key === "eventTotal").total;
  const all2 = detailRank2.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev2.actualRowCount, 2);
  assert.equal(all2.actualRowCount, 10);
  assert.ok(Number.isFinite(all1.payoutRate) && Number.isFinite(all2.payoutRate));
});
