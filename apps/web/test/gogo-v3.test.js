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
  GOGO_V3_GAP_RESET_DAYS,
  GOGO_V3_HISTORY_WINDOW_DAYS,
  GOGO_V3_LOGIC_KEY,
  GOGO_V3_LOGIC_NAME,
  GOGO_V3_WINDOW_DAYS,
  buildGogoV3CandidateKey,
  buildGogoV3ScoreByDate,
  calculateGogoV3HuntScore,
  isGogoV3RbMachine,
} from "../lib/store-common-logics/gogo-v3.js";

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

function addDays(baseDateStr, offsetDays) {
  const date = new Date(`${baseDateStr}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + offsetDays);
  return date.toISOString().slice(0, 10);
}

test("GOGOアリーナ天神の既定ロジック設定・表記揺れ・主力16機種対象認識・旧ロジック互換・旧機種別2方式の自動適用解除を確認する", () => {
  for (const name of [
    "GOGOアリーナ天神",
    "GOGOアリーナ天神店",
    "ＧＯＧＯアリーナ天神",
    "ＧＯＧＯアリーナ天神店",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), GOGO_V3_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("GOGOアリーナ天神");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "gogo-arena-tenjin");
  assert.equal(storeConfig.defaultLogicKey, GOGO_V3_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(GOGO_V3_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(GOGO_V3_LOGIC_KEY);
  assert.equal(detail.key, GOGO_V3_LOGIC_KEY);
  assert.equal(detail.name, GOGO_V3_LOGIC_NAME);
  assert.equal(detail.windowDays, GOGO_V3_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, GOGO_V3_HISTORY_WINDOW_DAYS);

  // 旧定義 gogo / gogo-v2 はテスト互換のため維持されていること
  const legacyV2 = getHuntScoreLogicDetail("gogo-v2");
  assert.equal(legacyV2.key, "gogo-v2");
  assert.equal(legacyV2.name, "GOGO式v2");
  const legacyV1 = getHuntScoreLogicDetail("gogo");
  assert.equal(legacyV1.key, "gogo");
  assert.equal(legacyV1.name, "GOGO式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) => option.key === GOGO_V3_LOGIC_KEY && option.name === GOGO_V3_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "gogo-v2"));
  assert.ok(options.some((option) => option.key === "gogo"));

  // 主力4分野16機種（未登録漏れだった L ToLOVEるダークネス 含む）すべてが静的対象機種として認識されること
  const main16 = [
    "ネオアイムジャグラーEX",
    "ゴーゴージャグラー３",
    "マイジャグラーV",
    "ジャグラーガールズSS",
    "ファンキージャグラー２ＫＴ",
    "ミスタージャグラー",
    "スマスロモンキーターンV",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "L東京喰種",
    "Lパチスロ革命機ヴァルヴレイヴ",
    "スマスロ リコリス・リコイル",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "L ToLOVEるダークネス",
    "沖ドキ！ＧＯＬＤ-30",
    "新ハナビ",
  ];
  for (const machineName of main16) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "GOGOアリーナ天神"),
      true,
      `${machineName} がGOGOアリーナ天神の静的対象機種として認識されること`,
    );
  }

  // 劣化・廃止確定の旧機種別2方式（gogo-tenjin-my / gogo-tenjin-neo-aim）は自動既定適用されないこと
  const meSettings = buildStoreMachineEvaluationSettings("GOGOアリーナ天神", main16, {});
  for (const setting of meSettings) {
    assert.equal(
      setting.logicKey,
      "",
      `${setting.machineName}: GOGOアリーナ天神で旧機種別評価が自動適用されないこと`,
    );
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-24", 101, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-25", 101, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
    createRow("マイジャグラーV", "2026-12-07", 201, { diff: -2000, games: 5500, bb: 11, rb: 18 }),
    createRow("マイジャグラーV", "2026-12-08", 201, { diff: 1900, games: 6200, bb: 27, rb: 22 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(sampleRows, sampleRows, "GOGOアリーナ天神", "", "minrepo");
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "GOGOアリーナ天神",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("RB/非RB分類・30日累積凹み返済・高稼働信頼度・100点カンスト0%・固定台番優遇ゼロ・特定日直接加点ゼロを検証する", () => {
  assert.equal(isGogoV3RbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isGogoV3RbMachine("マイジャグラーV"), true);
  assert.equal(isGogoV3RbMachine("新ハナビ"), true);
  assert.equal(isGogoV3RbMachine("交響詩篇エウレカセブン HI-EVOLUTION ZERO TYPE-ART"), true);
  assert.equal(isGogoV3RbMachine("マタドールⅢ"), true);
  assert.equal(isGogoV3RbMachine("スマスロモンキーターンV"), false);
  assert.equal(isGogoV3RbMachine("L東京喰種"), false);
  assert.equal(isGogoV3RbMachine("L ToLOVEるダークネス"), false);
  assert.equal(isGogoV3RbMachine("沖ドキ！ＧＯＬＤ-30"), false);

  const dates = Array.from({ length: 30 }, (_, i) => addDays("2026-10-01", i));
  const rowsByDate = new Map();
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast = i === dates.length - 1;
    rowsByDate.set(d, [
      // RB系：30日累積深凹み＋高稼働＋前日良RB不発
      createRow("ネオアイムジャグラーEX", d, 101, {
        diff: isLast ? -900 : -600,
        games: 6000,
        bb: isLast ? 10 : 16,
        rb: isLast ? 28 : 16,
      }),
      // RB系：30日累積深凹みだが低稼働（高稼働信頼度が効いて101より低くなること）
      createRow("ネオアイムジャグラーEX", d, 102, {
        diff: isLast ? -900 : -600,
        games: 1500,
        bb: isLast ? 2 : 4,
        rb: isLast ? 7 : 4,
      }),
      // RB系：30日大幅プラス＋直近7日返済済み
      createRow("ネオアイムジャグラーEX", d, 103, {
        diff: 900,
        games: 6000,
        bb: 30,
        rb: 10,
      }),
      // 非RB系：極端な30日深凹み vs 極端な大勝ち
      createRow("L ToLOVEるダークネス", d, 301, {
        diff: -2200,
        games: 6000,
        bb: 18,
        rb: 6,
      }),
      createRow("L ToLOVEるダークネス", d, 302, {
        diff: 2500,
        games: 6000,
        bb: 48,
        rb: 18,
      }),
    ]);
  }

  const lastDate = dates.at(-1);
  const scored = buildGogoV3ScoreByDate(dates, [dates.length - 1], rowsByDate).get(lastDate);
  const rbDeepHighG = scored.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "101"));
  const rbDeepLowG = scored.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "102"));
  const rbHot = scored.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "103"));
  assert.ok(rbDeepHighG <= 99.0 && rbDeepHighG > 75.0, `RB大凹み高稼働が(75, 99.0]に収まること: ${rbDeepHighG}`);
  assert.ok(rbDeepHighG > rbDeepLowG, `高稼働凹み(${rbDeepHighG})が低稼働凹み(${rbDeepLowG})を上回ること`);
  assert.ok(rbHot >= 0.0 && rbHot < 30.0, `RB大幅プラスが低スコアに収まること: ${rbHot}`);

  const atCold = scored.get(buildGogoV3CandidateKey("L ToLOVEるダークネス", "301"));
  const atHot = scored.get(buildGogoV3CandidateKey("L ToLOVEるダークネス", "302"));
  assert.ok(atCold <= 99.0 && atCold > 75.0, `非RB極大凹みが(75, 99.0]に収まること: ${atCold}`);
  assert.ok(atHot >= 0.0 && atHot < 30.0, `非RB大勝ちが低スコアに収まること: ${atHot}`);

  // 固定台番優遇ゼロ（異なる台番へ同一履歴を与えると完全同点）
  const d0 = "2026-12-20";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("ネオアイムジャグラーEX", d0, 1, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
        createRow("ネオアイムジャグラーEX", d0, 380, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
      ],
    ],
  ]);
  const fixedOut = buildGogoV3ScoreByDate([d0], [0], fixedMap).get(d0);
  const s1 = fixedOut.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "1"));
  const s380 = fixedOut.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "380"));
  assert.equal(s1, s380, "固定台番優遇ゼロで同一履歴なら完全同点であること");

  // 特定日直接加点ゼロ（翌日0/5/ゾロ目の前日 vs 通常日の前日で同一履歴なら完全同点）
  const beforeEvDate = "2026-12-04"; // 翌日12/05＝5のつく日
  const beforeNmDate = "2026-12-02"; // 翌日12/03＝通常日
  const evOut = buildGogoV3ScoreByDate(
    [beforeEvDate],
    [0],
    new Map([
      [
        beforeEvDate,
        [createRow("ネオアイムジャグラーEX", beforeEvDate, 101, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeEvDate);
  const nmOut = buildGogoV3ScoreByDate(
    [beforeNmDate],
    [0],
    new Map([
      [
        beforeNmDate,
        [createRow("ネオアイムジャグラーEX", beforeNmDate, 101, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeNmDate);
  assert.equal(
    evOut.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "101")),
    nmOut.get(buildGogoV3CandidateKey("ネオアイムジャグラーEX", "101")),
    "特定日直接加点ゼロで同一履歴なら完全同点であること",
  );

  // calculateGogoV3HuntScore が両context形式をサポートすること
  assert.equal(
    calculateGogoV3HuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "1" },
      { gogoV3ScoreByCandidateKey: fixedOut },
    ),
    s1,
  );
  assert.equal(
    calculateGogoV3HuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "1" },
      { baseDate: d0, gogoV3ScoreByDate: new Map([[d0, fixedOut]]) },
    ),
    s1,
  );
  assert.equal(
    calculateGogoV3HuntScore({ machineName: "ネオアイムジャグラーEX", slotNumber: "1" }, {}),
    null,
  );
});

test("14暦日超空白リセット・移設自動検知(Jaccard<0.5)・台番不在停止・明示リセット日を検証する", () => {
  // 1. 14暦日超空白リセット（2026-09-02 → 2026-09-18 = 16暦日差）
  const gapRows = [];
  for (const d of ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    gapRows.push(
      createRow("ネオアイムジャグラーEX", d, 101, { diff: -2500, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 102, { diff: 2500, games: 6000, bb: 30, rb: 18 }),
    );
  }
  // 空白明け（16暦日差）は立場が逆転（102が凹み、101が勝ち）
  gapRows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-18", 101, { diff: 1800, games: 5500, bb: 26, rb: 15 }),
    createRow("ネオアイムジャグラーEX", "2026-09-18", 102, { diff: -1800, games: 5500, bb: 10, rb: 21 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "GOGOアリーナ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-18");
  assert.ok(postGapSnap);
  // 16暦日空白で空白前の累積履歴が遮断されているため、102が1位になること
  assert.equal(postGapSnap.rows[0].slotNumber, "102");
  assert.equal(postGapSnap.rows[1].slotNumber, "101");

  // 2. 移設自動検知（Jaccard < 0.5：台番集合 [101,102,103,104] → [101,202,203,204] で inter/union = 1/7 < 0.5）
  const relocRows = [];
  for (const d of ["2026-06-05", "2026-06-06", "2026-06-07", "2026-06-08", "2026-06-09"]) {
    relocRows.push(
      createRow("L東京喰種", d, 101, { diff: -3500, games: 6000, bb: 12, rb: 5 }),
      createRow("L東京喰種", d, 102, { diff: 1500, games: 5500, bb: 32, rb: 12 }),
      createRow("L東京喰種", d, 103, { diff: 1200, games: 5500, bb: 30, rb: 11 }),
      createRow("L東京喰種", d, 104, { diff: 1000, games: 5500, bb: 28, rb: 10 }),
    );
  }
  // 6/10に移設（101だけ番号が偶然残ったが他3台が新台番へ移設 → 101の過去大凹みは引き継がれず6/10の履歴のみで評価）
  relocRows.push(
    createRow("L東京喰種", "2026-06-10", 101, { diff: 1800, games: 5500, bb: 35, rb: 13 }),
    createRow("L東京喰種", "2026-06-10", 202, { diff: -1800, games: 5500, bb: 16, rb: 6 }),
    createRow("L東京喰種", "2026-06-10", 203, { diff: 200, games: 5000, bb: 24, rb: 9 }),
    createRow("L東京喰種", "2026-06-10", 204, { diff: -200, games: 5000, bb: 22, rb: 8 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(relocRows, relocRows, "GOGOアリーナ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-06-10");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "202");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "101");

  // 3. 台番不在停止（中日に1日だけ不在だった台番は、その前の大凹み履歴を遡らないこと）
  const absentDates = ["2026-07-01", "2026-07-02", "2026-07-03", "2026-07-04", "2026-07-05"];
  const absentByDate = new Map();
  for (const d of absentDates) {
    const dayRows = [
      createRow("マイジャグラーV", d, 201, { diff: d === "2026-07-05" ? -100 : -2000, games: 5500, bb: 12, rb: 15 }),
      createRow("マイジャグラーV", d, 202, { diff: -500, games: 5500, bb: 15, rb: 16 }),
      createRow("マイジャグラーV", d, 203, { diff: 500, games: 5500, bb: 22, rb: 18 }),
    ];
    // 2026-07-04 のみ台番201を不在にする（台番集合Jaccard=2/3 >= 0.5なので機種移設は起きない）
    absentByDate.set(
      d,
      d === "2026-07-04" ? dayRows.filter((r) => r.slot_number !== "201") : dayRows,
    );
  }
  const absentScored = buildGogoV3ScoreByDate(absentDates, [4], absentByDate).get("2026-07-05");
  const s201 = absentScored.get(buildGogoV3CandidateKey("マイジャグラーV", "201"));
  const s202 = absentScored.get(buildGogoV3CandidateKey("マイジャグラーV", "202"));
  assert.ok(s202 > s201, `台番不在停止により201の過去大凹みが遮断され202(${s202}) > 201(${s201})になること`);

  // 4. 明示 resetHistoryDates 指定時は指定日以前のベースライン＆履歴が切断されること
  const dateList = ["2026-09-01", "2026-09-02", "2026-09-18"];
  const byDate = new Map();
  for (const r of gapRows) {
    if (!dateList.includes(r.target_date)) continue;
    if (!byDate.has(r.target_date)) byDate.set(r.target_date, []);
    byDate.get(r.target_date).push(r);
  }
  const withReset = buildGogoV3ScoreByDate(
    dateList,
    [2],
    byDate,
    { resetHistoryDates: ["2026-09-18"] },
  ).get("2026-09-18");
  const postOnly = buildGogoV3ScoreByDate(
    ["2026-09-18"],
    [0],
    new Map([["2026-09-18", byDate.get("2026-09-18")]]),
  ).get("2026-09-18");
  assert.deepEqual(withReset, postOnly);
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 8, 20); // 2026-09-20

  for (let day = 0; day < 105; day += 1) {
    // 14日ごとに1日だけ店休日を挟む（暦日差2日 <= 14日なので履歴は継続）
    if (day > 0 && day % 14 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 103;
    const isTargetNext = day === 104;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 101, {
        diff: isTargetPrev ? -1940 : isTargetNext ? 2600 : -350,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 17,
        rb: isTargetPrev ? 19 : isTargetNext ? 23 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 102, {
        diff: isTargetPrev ? -1880 : isTargetNext ? 1400 : -345,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 19 : isTargetNext ? 19 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 103, {
        diff: isTargetNext ? -800 : 1200,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("L ToLOVEるダークネス", d, 301, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : -700,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("L ToLOVEるダークネス", d, 302, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : -300,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("L ToLOVEるダークネス", d, 303, {
          diff: isTargetNext ? -1600 : 2100,
          games: 5600,
          bb: 58,
          rb: 17,
        }),
      );
    }
  }

  const allRows = [...jugRows, ...atRows];
  const allDates = [...new Set(allRows.map((r) => r.target_date))].sort();
  const targetDate = allDates.at(-2);
  const lastDate = allDates.at(-1);

  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "GOGOアリーナ天神", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });

  // 1. 僅差の101が102を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(targetJug[0].slotNumber, "101");
  assert.equal(targetJug[1].slotNumber, "102");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(jugRows, jugRows, "GOGOアリーナ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const singleAtSnaps = buildHuntScoreSnapshots(atRows, atRows, "GOGOアリーナ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  for (const [mname, sSnaps] of [
    ["ネオアイムジャグラーEX", singleJugSnaps],
    ["L ToLOVEるダークネス", singleAtSnaps],
  ]) {
    for (const s of sSnaps) {
      const mixed = fullSnaps
        .find((fs) => fs.baseDate === s.baseDate)
        .rows.filter((r) => r.machineName === mname);
      assert.deepEqual(
        s.rows.map((r) => [r.slotNumber, r.huntScore]),
        mixed.map((r) => [r.slotNumber, r.huntScore]),
      );
    }
  }

  // 3. 単日90暦日切出し（grapeモード・機種別指標ON）との完全一致
  const cutoffMs =
    Date.UTC(
      Number(targetDate.slice(0, 4)),
      Number(targetDate.slice(5, 7)) - 1,
      Number(targetDate.slice(8, 10)),
    ) -
    89 * 86400000;
  const minCalDate = new Date(cutoffMs).toISOString().slice(0, 10);
  const sliced90Rows = allRows.filter(
    (r) => r.target_date >= minCalDate && r.target_date <= targetDate,
  );
  const single90Snap = buildHuntScoreSnapshots(
    sliced90Rows,
    sliced90Rows,
    "GOGOアリーナ天神",
    GOGO_V3_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(single90Snap.length, 1);
  assert.deepEqual(
    targetSnap.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore, r.rank]),
    single90Snap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore, r.rank]),
  );

  // 4. attachHuntScores との完全一致
  const cloned = allRows.map((r) => ({ ...r }));
  attachHuntScores(cloned, allRows, "GOGOアリーナ天神", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：0・5・ゾロ目）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "L ToLOVEるダークネス"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5],
    monthDays: [],
    zoro: "1",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "L ToLOVEるダークネス"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5],
    monthDays: [],
    zoro: "1",
    weekdays: [],
  });

  const ev1 = detailRank1.breakdowns.find((b) => b.key === "eventTotal").total;
  const nm1 = detailRank1.breakdowns.find((b) => b.key === "normal").total;
  const all1 = detailRank1.breakdowns.find((b) => b.key === "all").total;
  assert.ok(ev1.actualRowCount > 0);
  assert.ok(nm1.actualRowCount > 0);
  assert.equal(ev1.actualRowCount + nm1.actualRowCount, all1.actualRowCount);
  assert.equal(ev1.gamesTotal + nm1.gamesTotal, all1.gamesTotal);

  const all2 = detailRank2.breakdowns.find((b) => b.key === "all").total;
  assert.equal(all2.actualRowCount, all1.actualRowCount);
});
