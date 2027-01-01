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
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
} from "../lib/machine-evaluation.js";
import {
  BOOM_TENJIN_V2_GAP_RESET_DAYS,
  BOOM_TENJIN_V2_HISTORY_WINDOW_DAYS,
  BOOM_TENJIN_V2_LOGIC_KEY,
  BOOM_TENJIN_V2_LOGIC_NAME,
  BOOM_TENJIN_V2_WINDOW_DAYS,
  buildBoomTenjinV2CandidateKey,
  buildBoomTenjinV2ScoreByDate,
  calculateBoomTenjinV2HuntScore,
  computeBoomTenjinV2SlotScore,
  isBoomTenjinV2RbMachine,
} from "../lib/store-common-logics/boom-tenjin-v2.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb = 15, rb = 12 }) {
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

test("BOOM天神本店の既定ロジック設定・表記揺れ・主力18機種対象認識・旧ロジック互換・旧崩壊機種別の自動適用解除を確認する", () => {
  for (const name of [
    "BOOM天神本店",
    "BOOM天神店",
    "BOOM天神",
    "ＢＯＯＭ天神本店",
    "ＢＯＯＭ天神店",
    "ＢＯＯＭ天神",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), BOOM_TENJIN_V2_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("BOOM天神本店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "boom-tenjin");
  assert.equal(storeConfig.defaultLogicKey, BOOM_TENJIN_V2_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(BOOM_TENJIN_V2_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(BOOM_TENJIN_V2_LOGIC_KEY);
  assert.equal(detail.key, BOOM_TENJIN_V2_LOGIC_KEY);
  assert.equal(detail.name, BOOM_TENJIN_V2_LOGIC_NAME);
  assert.equal(detail.windowDays, BOOM_TENJIN_V2_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, BOOM_TENJIN_V2_HISTORY_WINDOW_DAYS);

  // 旧定義 boom-tenjin は互換維持として残っていること
  const legacyDetail = getHuntScoreLogicDetail("boom-tenjin");
  assert.equal(legacyDetail.key, "boom-tenjin");
  assert.equal(legacyDetail.name, "BOOM天神式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === BOOM_TENJIN_V2_LOGIC_KEY && option.name === BOOM_TENJIN_V2_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "boom-tenjin"));

  // 主力4分野18機種すべてが静的対象機種として認識されること
  const main18 = [
    "マイジャグラーV",
    "ネオアイムジャグラーEX",
    "ファンキージャグラー２ＫＴ",
    "ゴーゴージャグラー３",
    "ハッピージャグラーＶＩＩＩ",
    "ウルトラミラクルジャグラー",
    "L東京喰種",
    "スマスロモンキーターンV",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロ ミリオンゴッド",
    "スマスロ北斗の拳 転生の章2",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "Lスマスロ北斗の拳",
    "スロット ソードアート・オンラインⅡ",
    "沖ドキ！ＢＬＡＣＫ",
    "沖ドキ!ゴージャス 30Φ",
    "新ハナビ",
    "スマスロ ハナビ",
  ];
  for (const machineName of main18) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "BOOM天神本店"),
      true,
      `${machineName} がBOOM天神本店の静的対象機種として認識されること`,
    );
  }

  // 崩壊が確認された旧機種別（boom-tenjin-my / boom-tenjin-neo-aim 系）は自動既定適用されないこと
  const meSettings = buildStoreMachineEvaluationSettings("BOOM天神本店", main18, {});
  for (const setting of meSettings) {
    assert.equal(
      setting.logicKey,
      "",
      `${setting.machineName}: BOOM天神本店で旧機種別評価が自動適用されないこと`,
    );
    assert.equal(setting.defaultLogicKey, "");
  }

  // 日別専用評価（boom-tenjin-neo-aim-event / -normal）も自動適用されないこと
  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-07", 618, { diff: -900, games: 5200, bb: 14, rb: 14 }),
    createRow("ネオアイムジャグラーEX", "2026-12-08", 618, { diff: 1200, games: 6100, bb: 24, rb: 22 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(sampleRows, sampleRows, "BOOM天神本店", "", "minrepo");
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "BOOM天神本店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("RB/非RB分類・6項目対称tanh採点・100点カンスト0%・固定台番優遇ゼロ・特定日直接加点ゼロを検証する", () => {
  assert.equal(isBoomTenjinV2RbMachine("マイジャグラーV"), true);
  assert.equal(isBoomTenjinV2RbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isBoomTenjinV2RbMachine("新ハナビ"), true);
  assert.equal(isBoomTenjinV2RbMachine("スマスロ ハナビ"), true);
  assert.equal(isBoomTenjinV2RbMachine("L東京喰種"), false);
  assert.equal(isBoomTenjinV2RbMachine("スマスロモンキーターンV"), false);
  assert.equal(isBoomTenjinV2RbMachine("沖ドキ！ＢＬＡＣＫ"), false);

  // 極端な大凹み・合算0でも99.0以下で100点カンストしないこと
  const extremeColdHist = Array.from({ length: 14 }, (_, idx) => ({
    date: `2026-12-${String(14 - idx).padStart(2, "0")}`,
    slotNumber: "601",
    games: 8000,
    diff: -6000,
    bb: 0,
    rb: 0,
  }));
  const extremeHotHist = Array.from({ length: 14 }, (_, idx) => ({
    date: `2026-12-${String(14 - idx).padStart(2, "0")}`,
    slotNumber: "602",
    games: 8000,
    diff: 6000,
    bb: 60,
    rb: 60,
  }));
  const coldScore = computeBoomTenjinV2SlotScore(extremeColdHist, { vs: 1.0, anchorCom: 6.5 });
  const hotScore = computeBoomTenjinV2SlotScore(extremeHotHist, { vs: 1.0, anchorCom: 6.5 });
  assert.ok(coldScore <= 99.0 && coldScore > 85.0, `極大凹みスコアが(85, 99.0]に収まること: ${coldScore}`);
  assert.ok(hotScore >= 0.0 && hotScore < 15.0, `極大勝ちスコアが[0, 15)に収まること: ${hotScore}`);
  assert.equal(computeBoomTenjinV2SlotScore([], { vs: 1.0, anchorCom: 6.5 }), 50.0);

  // 固定台番優遇ゼロ（旧優遇632番 vs 旧弱814番に同一履歴を与えると完全同点）
  const sameHistDates = ["2026-12-01", "2026-12-02", "2026-12-03"];
  const fixedCheckMap = new Map();
  for (const d of sameHistDates) {
    fixedCheckMap.set(d, [
      createRow("マイジャグラーV", d, 632, { diff: -1200, games: 4500, bb: 11, rb: 10 }),
      createRow("マイジャグラーV", d, 814, { diff: -1200, games: 4500, bb: 11, rb: 10 }),
    ]);
  }
  const fixedOut = buildBoomTenjinV2ScoreByDate(sameHistDates, [2], fixedCheckMap).get("2026-12-03");
  const s632 = fixedOut.get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  const s814 = fixedOut.get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "814"));
  assert.equal(s632, s814, "固定台番優遇ゼロで同一履歴なら完全同点であること");

  // 特定日直接加点ゼロ（翌日8のつく日=12/08 vs 通常日=12/05で同一履歴なら完全同点）
  const evDates = ["2026-12-06", "2026-12-07"];
  const nmDates = ["2026-12-03", "2026-12-04"];
  const evMap = new Map([
    ["2026-12-06", [createRow("マイジャグラーV", "2026-12-06", 632, { diff: -900, games: 4800, bb: 12, rb: 11 })]],
    ["2026-12-07", [createRow("マイジャグラーV", "2026-12-07", 632, { diff: -700, games: 4600, bb: 11, rb: 12 })]],
  ]);
  const nmMap = new Map([
    ["2026-12-03", [createRow("マイジャグラーV", "2026-12-03", 632, { diff: -900, games: 4800, bb: 12, rb: 11 })]],
    ["2026-12-04", [createRow("マイジャグラーV", "2026-12-04", 632, { diff: -700, games: 4600, bb: 11, rb: 12 })]],
  ]);
  const scBeforeEv8 = buildBoomTenjinV2ScoreByDate(evDates, [1], evMap)
    .get("2026-12-07")
    .get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  const scBeforeNm = buildBoomTenjinV2ScoreByDate(nmDates, [1], nmMap)
    .get("2026-12-04")
    .get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  assert.equal(scBeforeEv8, scBeforeNm, "特定日直接加点ゼロで同一履歴なら完全同点であること");

  // calculateBoomTenjinV2HuntScore が両context形式（ByCandidateKey / ByDate）をサポートすること
  assert.equal(
    calculateBoomTenjinV2HuntScore(
      { machineName: "マイジャグラーV", slotNumber: "632" },
      { boomTenjinV2ScoreByCandidateKey: fixedOut },
    ),
    s632,
  );
  assert.equal(
    calculateBoomTenjinV2HuntScore(
      { machineName: "マイジャグラーV", slotNumber: "632" },
      { baseDate: "2026-12-03", boomTenjinV2ScoreByDate: new Map([["2026-12-03", fixedOut]]) },
    ),
    s632,
  );
  assert.equal(
    calculateBoomTenjinV2HuntScore({ machineName: "マイジャグラーV", slotNumber: "632" }, {}),
    null,
  );
});

test("14暦日超の空白リセット（境界14日継続 vs 15日切断）と9/2〜9/16未取得空白の完全遮断を検証する", () => {
  // 1. 境界検証：14暦日ちょうどは継続、15暦日ギャップは完全リセットされて単日初日と一致
  const boundary14 = new Map([
    ["2026-09-01", [createRow("マイジャグラーV", "2026-09-01", 632, { diff: -3500, games: 6000, bb: 10, rb: 8 })]],
    ["2026-09-15", [createRow("マイジャグラーV", "2026-09-15", 632, { diff: -600, games: 4000, bb: 12, rb: 10 })]],
  ]);
  const boundary15 = new Map([
    ["2026-09-01", [createRow("マイジャグラーV", "2026-09-01", 632, { diff: -3500, games: 6000, bb: 10, rb: 8 })]],
    ["2026-09-16", [createRow("マイジャグラーV", "2026-09-16", 632, { diff: -600, games: 4000, bb: 12, rb: 10 })]],
  ]);
  const singleOnly = new Map([
    ["2026-09-16", [createRow("マイジャグラーV", "2026-09-16", 632, { diff: -600, games: 4000, bb: 12, rb: 10 })]],
  ]);
  const s14 = buildBoomTenjinV2ScoreByDate(["2026-09-01", "2026-09-15"], [1], boundary14)
    .get("2026-09-15")
    .get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  const s15 = buildBoomTenjinV2ScoreByDate(["2026-09-01", "2026-09-16"], [1], boundary15)
    .get("2026-09-16")
    .get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  const s1 = buildBoomTenjinV2ScoreByDate(["2026-09-16"], [0], singleOnly)
    .get("2026-09-16")
    .get(buildBoomTenjinV2CandidateKey("マイジャグラーV", "632"));
  assert.equal(s15, s1, "15暦日ギャップは完全リセットされて単日初日と一致すること");
  assert.ok(s14 > s15, "14暦日ちょうどは継続されて前履歴の凹みが反映されること");

  // 2. 実運用と同じ 2026-09-01 → 2026-09-17（16暦日空白）で空白前の大凹み・大勝ちに一切汚染されないこと
  const oldDates = ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01"];
  const postGapDates = ["2026-09-17", "2026-09-18"];
  const allRows = [];
  for (const d of oldDates) {
    allRows.push(
      createRow("L東京喰種", d, 701, { diff: -4500, games: 5200, bb: 4, rb: 6 }),
      createRow("L東京喰種", d, 702, { diff: 5000, games: 6800, bb: 18, rb: 22 }),
    );
  }
  for (const d of postGapDates) {
    allRows.push(
      createRow("L東京喰種", d, 701, { diff: 300, games: 4000, bb: 8, rb: 10 }),
      createRow("L東京喰種", d, 702, { diff: -1100, games: 4200, bb: 5, rb: 7 }),
    );
  }

  const postOnlyRows = allRows.filter((r) => r.target_date >= "2026-09-17");
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "BOOM天神本店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postOnlySnaps = buildHuntScoreSnapshots(
    postOnlyRows,
    postOnlyRows,
    "BOOM天神本店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );

  for (const ps of postOnlySnaps) {
    const fs = fullSnaps.find((s) => s.baseDate === ps.baseDate);
    assert.ok(fs);
    assert.deepEqual(
      fs.rows.map((r) => [r.slotNumber, r.huntScore]),
      ps.rows.map((r) => [r.slotNumber, r.huntScore]),
      `${ps.baseDate}: 14日超空白前の過去履歴で汚染されていないこと`,
    );
  }
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const dates = [
    "2026-12-02",
    "2026-12-03",
    "2026-12-04",
    "2026-12-05",
    "2026-12-06",
    "2026-12-07",
    "2026-12-08",
  ];
  const jugRows = [];
  const atRows = [];

  for (const d of dates) {
    // 12/07（翌日12/08＝8のつく日）で601/602を僅差にして小数順位付けを確認
    jugRows.push(
      createRow("マイジャグラーV", d, 601, {
        diff: d === "2026-12-07" ? -1120 : d === "2026-12-08" ? 2800 : -600,
        games: 5400,
        bb: d === "2026-12-08" ? 28 : 13,
        rb: d === "2026-12-08" ? 24 : 11,
      }),
      createRow("マイジャグラーV", d, 602, {
        diff: d === "2026-12-07" ? -1080 : d === "2026-12-08" ? 1500 : -600,
        games: 5400,
        bb: d === "2026-12-08" ? 22 : 13,
        rb: d === "2026-12-08" ? 20 : 11,
      }),
      createRow("マイジャグラーV", d, 603, {
        diff: d === "2026-12-08" ? -700 : 1600,
        games: 5800,
        bb: 24,
        rb: 22,
      }),
    );

    atRows.push(
      createRow("L東京喰種", d, 701, {
        diff: d === "2026-12-08" ? 4200 : -1800,
        games: 6000,
        bb: 10,
        rb: 12,
      }),
      createRow("L東京喰種", d, 702, {
        diff: d === "2026-12-08" ? 2100 : -1000,
        games: 5600,
        bb: 12,
        rb: 14,
      }),
      createRow("L東京喰種", d, 703, {
        diff: d === "2026-12-08" ? -1500 : 2500,
        games: 5800,
        bb: 22,
        rb: 26,
      }),
    );
  }

  const allRows = [...jugRows, ...atRows];
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "BOOM天神本店", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });

  // 1. 2026-12-07（翌日12/08）で601(-1120)が602(-1080)を上回り、100点カンストしないこと
  const dec07Jug = fullSnaps
    .find((s) => s.baseDate === "2026-12-07")
    .rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(dec07Jug[0].slotNumber, "601");
  assert.equal(dec07Jug[1].slotNumber, "602");
  assert.ok(dec07Jug[0].huntScore < 100);

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const atSingleSnaps = buildHuntScoreSnapshots(atRows, atRows, "BOOM天神本店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  for (const s of atSingleSnaps) {
    const mixed = fullSnaps
      .find((fs) => fs.baseDate === s.baseDate)
      .rows.filter((r) => r.machineName === "L東京喰種");
    assert.deepEqual(
      s.rows.map((r) => [r.slotNumber, r.huntScore]),
      mixed.map((r) => [r.slotNumber, r.huntScore]),
    );
  }

  // 3. 単日90暦日切出し（grapeモード・機種別指標ON）との完全一致
  const targetDate = "2026-12-07";
  const single90Rows = allRows.filter((r) => r.target_date <= targetDate);
  const single90Snap = buildHuntScoreSnapshots(
    single90Rows,
    single90Rows,
    "BOOM天神本店",
    BOOM_TENJIN_V2_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(single90Snap.length, 1);
  const fullDec07 = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.deepEqual(
    fullDec07.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    single90Snap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 4. attachHuntScores との完全一致
  const cloned = allRows.map((r) => ({ ...r }));
  attachHuntScores(cloned, allRows, "BOOM天神本店", "", "minrepo");
  const expectedMap = new Map();
  for (const s of fullSnaps) {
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：3・8のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: "2026-12-02",
    endDate: "2026-12-08",
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [3, 8],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: "2026-12-02",
    endDate: "2026-12-08",
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [3, 8],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });

  const ev1 = detailRank1.breakdowns.find((b) => b.key === "eventTotal").total;
  const nm1 = detailRank1.breakdowns.find((b) => b.key === "normal").total;
  const all1 = detailRank1.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev1.actualRowCount, 4); // 12/03 (2 machines) + 12/08 (2 machines)
  assert.equal(ev1.actualRowCount + nm1.actualRowCount, all1.actualRowCount);
  assert.equal(ev1.gamesTotal + nm1.gamesTotal, all1.gamesTotal);

  const ev2 = detailRank2.breakdowns.find((b) => b.key === "eventTotal").total;
  assert.equal(ev2.actualRowCount, 4);
  assert.ok(ev1.differenceTotal > ev2.differenceTotal);
});
