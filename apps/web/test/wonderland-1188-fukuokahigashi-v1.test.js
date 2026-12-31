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
  WONDERLAND_1188_FUKUOKAHIGASHI_HISTORY_WINDOW_DAYS,
  WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY,
  WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_NAME,
  WONDERLAND_1188_FUKUOKAHIGASHI_WINDOW_DAYS,
  buildWonderland1188FukuokahigashiMetrics,
  calculateWonderland1188FukuokahigashiHuntScore,
  isWonderland1188FukuokahigashiRbMachine,
  sliceContinuousSlotSegment,
} from "../lib/store-common-logics/wonderland-1188-fukuokahigashi-v1.js";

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

test("ワンダーランド1188福岡東店の既定ロジック設定と静的対象機種が正しく登録されている", () => {
  for (const name of [
    "ワンダーランド1188福岡東店",
    "ワンダーランド1188福岡東",
    "ワンダーランド１１８８福岡東店",
    "ワンダーランド１１８８福岡東",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("ワンダーランド1188福岡東店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "wonderland-1188-fukuokahigashi");
  assert.equal(storeConfig.defaultLogicKey, WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);

  const detail = getHuntScoreLogicDetail(WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY);
  assert.equal(detail.key, WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY);
  assert.equal(detail.name, WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_NAME);
  assert.equal(detail.windowDays, WONDERLAND_1188_FUKUOKAHIGASHI_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, WONDERLAND_1188_FUKUOKAHIGASHI_HISTORY_WINDOW_DAYS);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY &&
        option.name === WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_NAME,
    ),
  );

  // 主力18機種（特に静的漏れ候補だった3機種を含む）の網羅確認
  const main18 = [
    "ネオアイムジャグラーEX",
    "ゴーゴージャグラー３",
    "ファンキージャグラー２ＫＴ",
    "マイジャグラーV",
    "ジャグラーガールズSS",
    "ミスタージャグラー",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロ ミリオンゴッド",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "スマスロ リコリス・リコイル",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "スロット ソードアート・オンラインⅡ",
    "スマスロモンキーターンV",
    "沖ドキ！ＢＬＡＣＫ",
    "沖ドキ!ゴージャス 30Φ",
    "スマスロ サンダーV",
    "スマスロ ハナビ",
  ];
  for (const machineName of main18) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "ワンダーランド1188福岡東店"),
      true,
      `${machineName} が対象機種として認識されること`,
    );
  }
});

test("RB系／非RB系の2系統判定、双曲線飽和による100点カンスト0%、前日0G放置ガードが正しく機能する", () => {
  assert.equal(isWonderland1188FukuokahigashiRbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("マイジャグラーVI"), true);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("スマスロ サンダーV"), true);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("スマスロ ハナビ"), true);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("スマスロ タコスロ"), true);

  assert.equal(isWonderland1188FukuokahigashiRbMachine("L戦国乙女5 業火を穿つ宿焔の双刃"), false);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("L東京喰種"), false);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("沖ドキ！ＢＬＡＣＫ"), false);
  assert.equal(isWonderland1188FukuokahigashiRbMachine("沖ドキ!ゴージャス 30Φ"), false);

  // 実戦最大級の7日連続大凹みでも双曲線飽和により100点カンストせず、凹みの深さで厳密に順位差がつくこと
  const makeDeepLossHistory = (dailyDiff, dailyGames) =>
    Array.from({ length: 7 }, (_, i) => ({
      target_date: `2026-10-0${i + 1}`,
      differenceValue: dailyDiff,
      games: dailyGames,
    }));

  const deepAtA = buildWonderland1188FukuokahigashiMetrics(makeDeepLossHistory(-2000, 7000), "L東京喰種");
  const deepAtB = buildWonderland1188FukuokahigashiMetrics(makeDeepLossHistory(-3500, 7000), "L東京喰種");
  const deepJug = buildWonderland1188FukuokahigashiMetrics(makeDeepLossHistory(-1000, 6000), "マイジャグラーV");

  const scoreAtA = calculateWonderland1188FukuokahigashiHuntScore(deepAtA);
  const scoreAtB = calculateWonderland1188FukuokahigashiHuntScore(deepAtB);
  const scoreJug = calculateWonderland1188FukuokahigashiHuntScore(deepJug);

  assert.ok(scoreAtA < 100 && scoreAtB < 100 && scoreJug < 100, "100点カンストしないこと");
  assert.ok(Math.round(scoreAtB) < 100, "丸め後も100点カンストしないこと");
  assert.ok(scoreAtB > scoreAtA, "より深い凹みが厳密に上位になること");

  // 前日0G放置台ガード (-6点): 同一0枚・前日稼働あり台と比べて正確に6点低いこと
  const activeZeroDiff = buildWonderland1188FukuokahigashiMetrics(
    [
      { target_date: "2026-10-01", differenceValue: -1000, games: 4000 },
      { target_date: "2026-10-02", differenceValue: 0, games: 3000 },
    ],
    "L東京喰種",
  );
  const idleZeroGame = buildWonderland1188FukuokahigashiMetrics(
    [
      { target_date: "2026-10-01", differenceValue: -1000, games: 4000 },
      { target_date: "2026-10-02", differenceValue: 0, games: 0 },
    ],
    "L東京喰種",
  );
  // games7変化によるang7の微小差を考慮しても0Gガード(-6点)が大きく効くこと
  assert.ok(activeZeroDiff.rawScore - idleZeroGame.rawScore > 5);

  // 2日連続0枚（1日目稼働あり・2日目稼働あり vs 0G）なら他項が完全同一のため厳密に6点差
  const zeroDiffActive = buildWonderland1188FukuokahigashiMetrics(
    [
      { target_date: "2026-10-01", differenceValue: 0, games: 1000 },
      { target_date: "2026-10-02", differenceValue: 0, games: 1000 },
    ],
    "L東京喰種",
  );
  const zeroDiffIdle = buildWonderland1188FukuokahigashiMetrics(
    [
      { target_date: "2026-10-01", differenceValue: 0, games: 1000 },
      { target_date: "2026-10-02", differenceValue: 0, games: 0 },
    ],
    "L東京喰種",
  );
  assert.equal(zeroDiffActive.rawScore - zeroDiffIdle.rawScore, 6);
});

test("14暦日超空白の内部リセット（sliceContinuousSlotSegment）と空白跨ぎ汚染0%を検証する", () => {
  const historyWithGap = [
    { target_date: "2026-06-18", differenceValue: -3000, games: 5000 },
    { target_date: "2026-06-19", differenceValue: -3000, games: 5000 },
    { target_date: "2026-06-20", differenceValue: -3000, games: 5000 },
    // 89暦日ギャップ
    { target_date: "2026-09-17", differenceValue: 500, games: 4000 },
    { target_date: "2026-09-18", differenceValue: -800, games: 4500 },
  ];
  const sliced = sliceContinuousSlotSegment(historyWithGap);
  assert.deepEqual(
    sliced.map((r) => r.target_date),
    ["2026-09-17", "2026-09-18"],
  );

  // 14日ちょうどはリセットされず継続、15日はリセット
  const exact14 = sliceContinuousSlotSegment([
    { target_date: "2026-09-01", differenceValue: -500, games: 3000 },
    { target_date: "2026-09-15", differenceValue: -500, games: 3000 },
  ]);
  assert.equal(exact14.length, 2);

  const gap15 = sliceContinuousSlotSegment([
    { target_date: "2026-09-01", differenceValue: -500, games: 3000 },
    { target_date: "2026-09-16", differenceValue: -500, games: 3000 },
  ]);
  assert.deepEqual(
    gap15.map((r) => r.target_date),
    ["2026-09-16"],
  );
});

test("既定ロジック適用・空白汚染0%・単日90暦日切出し・単機種==複数機種・小数順位付け・公式集計照合が完全一致する", () => {
  // 2026-06-18..20 と 89暦日空白後の 2026-09-17..22（2026-09-18=8のつく日・2026-09-21=1/11/21日を含む）
  const dates = [
    "2026-06-18",
    "2026-06-19",
    "2026-06-20",
    "2026-09-17",
    "2026-09-18",
    "2026-09-19",
    "2026-09-20",
    "2026-09-21",
    "2026-09-22",
  ];

  const jugRows = [];
  const atRows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isOld = d <= "2026-06-20";
    // ジャグラー3台（2001, 2002, 2003）
    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 2001, {
        diff: isOld ? -2500 : d === "2026-09-17" ? -1200 : d === "2026-09-18" ? 1800 : -600,
        games: 5500,
        bb: 20,
        rb: 18,
      }),
      createRow("ネオアイムジャグラーEX", d, 2002, {
        diff: isOld ? 1500 : d === "2026-09-17" ? -1240 : d === "2026-09-18" ? -900 : -1100,
        games: 5200,
        bb: 16,
        rb: 14,
      }),
      createRow("ネオアイムジャグラーEX", d, 2003, {
        diff: isOld ? -1000 : d === "2026-09-17" ? 0 : 300,
        games: d === "2026-09-17" ? 0 : 4800,
        bb: d === "2026-09-17" ? 0 : 18,
        rb: d === "2026-09-17" ? 0 : 15,
      }),
    );

    // スマスロAT 3台（2101, 2102, 2103）
    atRows.push(
      createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 2101, {
        diff: isOld ? -6000 : d === "2026-09-17" ? -3500 : d === "2026-09-18" ? 4200 : -2000,
        games: 6000,
        bb: 0,
        rb: 15,
      }),
      createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 2102, {
        diff: isOld ? 4000 : d === "2026-09-17" ? -1800 : d === "2026-09-18" ? -2500 : -3200,
        games: 5800,
        bb: 0,
        rb: 12,
      }),
      createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 2103, {
        diff: isOld ? -2000 : d === "2026-09-17" ? 0 : 1200,
        games: d === "2026-09-17" ? 0 : 5000,
        bb: 0,
        rb: d === "2026-09-17" ? 0 : 10,
      }),
    );
  }

  const allRows = [...jugRows, ...atRows];
  const newOnlyRows = allRows.filter((r) => r.target_date >= "2026-09-17");

  // 1. 既定自動適用スナップショット（全期間） vs 空白後単独スナップショット（空白汚染 0%）
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "ワンダーランド1188福岡東店", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const newOnlySnaps = buildHuntScoreSnapshots(
    newOnlyRows,
    newOnlyRows,
    "ワンダーランド1188福岡東店",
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

  // 2. 2026-09-17 のネオアイム: 2002(-1240) と 2001(-1200) は丸め後同点でも小数順位で 2002 > 2001 となり、0Gの 2003 は最下位
  const sep17Snap = fullSnaps.find((s) => s.baseDate === "2026-09-17");
  const sep17Jug = sep17Snap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.deepEqual(
    sep17Jug.map((r) => r.slotNumber),
    ["2002", "2001", "2003"],
  );
  assert.ok(sep17Jug[0].huntScore < 100);

  // 3. 単日90暦日切出し（grapeモード・機種別指標ON）との完全一致
  const targetDate = "2026-09-20";
  const single90Rows = allRows.filter((r) => r.target_date >= "2026-06-23" && r.target_date <= targetDate);
  const single90Snap = buildHuntScoreSnapshots(
    single90Rows,
    single90Rows,
    "ワンダーランド1188福岡東店",
    WONDERLAND_1188_FUKUOKAHIGASHI_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(single90Snap.length, 1);
  const fullTarget = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.deepEqual(
    fullTarget.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    single90Snap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 4. 単機種単独実行 == 複数機種混在実行の完全一致
  const atSingleSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "ワンダーランド1188福岡東店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  for (const s of atSingleSnaps) {
    const mixedRows = fullSnaps
      .find((fs) => fs.baseDate === s.baseDate)
      .rows.filter((r) => r.machineName === "L戦国乙女5 業火を穿つ宿焔の双刃");
    assert.deepEqual(
      s.rows.map((r) => [r.slotNumber, r.huntScore]),
      mixedRows.map((r) => [r.slotNumber, r.huntScore]),
    );
  }

  // 5. attachHuntScores との完全一致
  const cloned = newOnlyRows.map((r) => ({ ...r }));
  attachHuntScores(cloned, newOnlyRows, "ワンダーランド1188福岡東店", "", "minrepo");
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

  // 6. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（特定日：8付＋1/11/21）
  const detailRank1 = buildHuntScoreBacktestDetail(newOnlySnaps, {
    periodMode: "range",
    startDate: "2026-09-17",
    endDate: "2026-09-21",
    machineNames: ["ネオアイムジャグラーEX", "L戦国乙女5 業火を穿つ宿焔の双刃"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [8],
    monthDays: [1, 11, 21],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(newOnlySnaps, {
    periodMode: "range",
    startDate: "2026-09-17",
    endDate: "2026-09-21",
    machineNames: ["ネオアイムジャグラーEX", "L戦国乙女5 業火を穿つ宿焔の双刃"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [8],
    monthDays: [1, 11, 21],
    zoro: "0",
    weekdays: [],
  });

  // 予測日 9/17..9/21（実績日 9/18..9/22）: 全5日×2機種=10件（特定日：9/18・9/21＝2日×2機種=4件、通常日：3日×2機種=6件）
  const ev1 = detailRank1.breakdowns.find((b) => b.key === "eventTotal").total;
  const nm1 = detailRank1.breakdowns.find((b) => b.key === "normal").total;
  const all1 = detailRank1.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev1.actualRowCount, 4);
  assert.equal(nm1.actualRowCount, 6);
  assert.equal(all1.actualRowCount, 10);
  assert.equal(ev1.gamesTotal + nm1.gamesTotal, all1.gamesTotal);
  assert.equal(ev1.differenceTotal + nm1.differenceTotal, all1.differenceTotal);

  const ev2 = detailRank2.breakdowns.find((b) => b.key === "eventTotal").total;
  const all2 = detailRank2.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev2.actualRowCount, 4);
  assert.equal(all2.actualRowCount, 10);
  assert.ok(Number.isFinite(all1.payoutRate) && Number.isFinite(all2.payoutRate));
});
