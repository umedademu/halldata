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
  PLAZA_TENJIN_V2_GAP_RESET_DAYS,
  PLAZA_TENJIN_V2_HISTORY_WINDOW_DAYS,
  PLAZA_TENJIN_V2_LOGIC_KEY,
  PLAZA_TENJIN_V2_LOGIC_NAME,
  PLAZA_TENJIN_V2_WINDOW_DAYS,
  buildPlazaTenjinV2CandidateKey,
  buildPlazaTenjinV2ScoreByDate,
  calculatePlazaTenjinV2HuntScore,
  isPlazaTenjinV2RbMachine,
} from "../lib/store-common-logics/plaza-tenjin-v2.js";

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

test("プラザ天神の既定ロジック設定・表記揺れ・主力18機種対象認識・旧ロジック互換・旧崩壊機種別の自動適用解除を確認する", () => {
  for (const name of ["プラザ天神", "プラザ天神店", "PLAZA天神", "ＰＬＡＺＡ天神"]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), PLAZA_TENJIN_V2_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("プラザ天神");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "plaza-tenjin");
  assert.equal(storeConfig.defaultLogicKey, PLAZA_TENJIN_V2_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(PLAZA_TENJIN_V2_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(PLAZA_TENJIN_V2_LOGIC_KEY);
  assert.equal(detail.key, PLAZA_TENJIN_V2_LOGIC_KEY);
  assert.equal(detail.name, PLAZA_TENJIN_V2_LOGIC_NAME);
  assert.equal(detail.windowDays, PLAZA_TENJIN_V2_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, PLAZA_TENJIN_V2_HISTORY_WINDOW_DAYS);

  // 旧定義 plaza-tenjin はテスト互換のため維持されていること
  const legacyDetail = getHuntScoreLogicDetail("plaza-tenjin");
  assert.equal(legacyDetail.key, "plaza-tenjin");
  assert.equal(legacyDetail.name, "プラザ天神式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === PLAZA_TENJIN_V2_LOGIC_KEY && option.name === PLAZA_TENJIN_V2_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "plaza-tenjin"));

  // 主力4分野18機種すべてが静的対象機種として認識されること
  const main18 = [
    "ネオアイムジャグラーEX",
    "ゴーゴージャグラー３",
    "マイジャグラーV",
    "SアイムジャグラーＥＸ",
    "ミスタージャグラー",
    "ファンキージャグラー２ＫＴ",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロ リコリス・リコイル",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "スマスロ ミリオンゴッド",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "Lスマスロ北斗の拳",
    "スマスロモンキーターンV",
    "沖ドキ!ゴージャス 25Φ",
    "スマスロ 沖ドキ!DUO アンコール",
    "スマスロ タコスロ",
    "A-SLOT+異世界かるてっとBT",
  ];
  for (const machineName of main18) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "プラザ天神"),
      true,
      `${machineName} がプラザ天神の静的対象機種として認識されること`,
    );
  }

  // 未知新規崩壊が確認された旧機種別（plaza-tenjin-neo-aim）は自動既定適用されないこと
  const meSettings = buildStoreMachineEvaluationSettings("プラザ天神", main18, {});
  for (const setting of meSettings) {
    assert.equal(
      setting.logicKey,
      "",
      `${setting.machineName}: プラザ天神で旧機種別評価が自動適用されないこと`,
    );
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-24", 651, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-25", 651, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(sampleRows, sampleRows, "プラザ天神", "", "minrepo");
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "プラザ天神",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("RB/非RB分類（タコスロ・BT含む）・0G放置ガード・100点カンスト0%・固定台番優遇ゼロ・特定日直接加点ゼロを検証する", () => {
  assert.equal(isPlazaTenjinV2RbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isPlazaTenjinV2RbMachine("マイジャグラーV"), true);
  assert.equal(isPlazaTenjinV2RbMachine("スマスロ タコスロ"), true);
  assert.equal(isPlazaTenjinV2RbMachine("A-SLOT+異世界かるてっとBT"), true);
  assert.equal(isPlazaTenjinV2RbMachine("キングハナハナ-30"), true);
  assert.equal(isPlazaTenjinV2RbMachine("L東京喰種"), false);
  assert.equal(isPlazaTenjinV2RbMachine("Lスマスロ北斗の拳"), false);
  assert.equal(isPlazaTenjinV2RbMachine("沖ドキ!ゴージャス 25Φ"), false);
  assert.equal(isPlazaTenjinV2RbMachine("スマスロ 沖ドキ!DUO アンコール"), false);

  // 極端な大凹みでも99.0以下で100点カンストしないこと・0G放置台は平坦稼働台より下がること
  const d0 = "2026-12-20";
  const rowsMap = new Map([
    [
      d0,
      [
        // RB系：極端な大凹み＋良RB不発
        createRow("ネオアイムジャグラーEX", d0, 651, { diff: -9000, games: 9000, bb: 0, rb: 60 }),
        // RB系：極端な大勝ち＋低RB誤爆
        createRow("ネオアイムジャグラーEX", d0, 652, { diff: 9000, games: 9000, bb: 70, rb: 1 }),
        // RB系：0G放置台 vs 1000G差枚0台
        createRow("ネオアイムジャグラーEX", d0, 653, { diff: 0, games: 0, bb: 0, rb: 0 }),
        createRow("ネオアイムジャグラーEX", d0, 655, { diff: 0, games: 1000, bb: 3, rb: 3 }),
        // 非RB系：極端な大凹み・大勝ち・0G放置
        createRow("Lスマスロ北斗の拳", d0, 751, { diff: -15000, games: 9000, bb: 0, rb: 0 }),
        createRow("Lスマスロ北斗の拳", d0, 752, { diff: 15000, games: 9000, bb: 120, rb: 40 }),
        createRow("Lスマスロ北斗の拳", d0, 753, { diff: 0, games: 0, bb: 0, rb: 0 }),
        createRow("Lスマスロ北斗の拳", d0, 755, { diff: 0, games: 1000, bb: 5, rb: 2 }),
      ],
    ],
  ]);

  const scored = buildPlazaTenjinV2ScoreByDate([d0], [0], rowsMap).get(d0);
  const rbCold = scored.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "651"));
  const rbHot = scored.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "652"));
  const rbZeroG = scored.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "653"));
  const rbFlat = scored.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "655"));
  assert.ok(rbCold <= 99.0 && rbCold > 85.0, `RB極大凹みが(85, 99.0]に収まること: ${rbCold}`);
  assert.ok(rbHot >= 0.0 && rbHot < 30.0, `RB極大勝ちが低スコアに収まること: ${rbHot}`);
  assert.ok(rbZeroG < rbFlat, `RB系0G放置台(${rbZeroG})が平坦稼働台(${rbFlat})より低いこと`);

  const atCold = scored.get(buildPlazaTenjinV2CandidateKey("Lスマスロ北斗の拳", "751"));
  const atHot = scored.get(buildPlazaTenjinV2CandidateKey("Lスマスロ北斗の拳", "752"));
  const atZeroG = scored.get(buildPlazaTenjinV2CandidateKey("Lスマスロ北斗の拳", "753"));
  const atFlat = scored.get(buildPlazaTenjinV2CandidateKey("Lスマスロ北斗の拳", "755"));
  assert.ok(atCold <= 99.0 && atCold > 80.0, `非RB極大凹みが(80, 99.0]に収まること: ${atCold}`);
  assert.ok(atHot >= 0.0 && atHot < 35.0, `非RB極大勝ちが低スコアに収まること: ${atHot}`);
  assert.ok(atZeroG < atFlat, `非RB系0G放置台(${atZeroG})が平坦稼働台(${atFlat})より低いこと`);

  // 固定台番優遇ゼロ（異なる台番に同一履歴を与えると完全同点）
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("ネオアイムジャグラーEX", d0, 336, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
        createRow("ネオアイムジャグラーEX", d0, 875, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
      ],
    ],
  ]);
  const fixedOut = buildPlazaTenjinV2ScoreByDate([d0], [0], fixedMap).get(d0);
  const s336 = fixedOut.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "336"));
  const s875 = fixedOut.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "875"));
  assert.equal(s336, s875, "固定台番優遇ゼロで同一履歴なら完全同点であること");

  // 特定日直接加点ゼロ（翌日0/5/7/ゾロ目の前日 vs 純通常日の前日で同一履歴なら完全同点）
  const beforeEvDate = "2026-12-06"; // 翌日12/07＝7のつく日
  const beforeNmDate = "2026-12-03"; // 翌日12/04＝純通常日
  const evOut = buildPlazaTenjinV2ScoreByDate(
    [beforeEvDate],
    [0],
    new Map([
      [
        beforeEvDate,
        [createRow("ネオアイムジャグラーEX", beforeEvDate, 651, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeEvDate);
  const nmOut = buildPlazaTenjinV2ScoreByDate(
    [beforeNmDate],
    [0],
    new Map([
      [
        beforeNmDate,
        [createRow("ネオアイムジャグラーEX", beforeNmDate, 651, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeNmDate);
  assert.equal(
    evOut.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "651")),
    nmOut.get(buildPlazaTenjinV2CandidateKey("ネオアイムジャグラーEX", "651")),
    "特定日直接加点ゼロで同一履歴なら完全同点であること",
  );

  // calculatePlazaTenjinV2HuntScore が両context形式をサポートすること
  assert.equal(
    calculatePlazaTenjinV2HuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "336" },
      { plazaTenjinV2ScoreByCandidateKey: fixedOut },
    ),
    s336,
  );
  assert.equal(
    calculatePlazaTenjinV2HuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "336" },
      { baseDate: d0, plazaTenjinV2ScoreByDate: new Map([[d0, fixedOut]]) },
    ),
    s336,
  );
  assert.equal(
    calculatePlazaTenjinV2HuntScore({ machineName: "ネオアイムジャグラーEX", slotNumber: "336" }, {}),
    null,
  );
});

test("14暦日超の空白またぎ耐性（台履歴汚染ゼロ＋90暦日因果ベースライン維持）と明示リセット日を検証する", () => {
  // 2026-09-02 → 2026-09-19 の17暦日（15営業日）空白を挟んでも、
  // 空白前の同一台番の大凹み・大勝ち履歴に引きずられず前日1日完結の順序が保たれること
  const rows = [];
  for (const d of ["2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 651, { diff: -3000, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 652, { diff: 3200, games: 6200, bb: 32, rb: 18 }),
    );
  }
  // 空白明けの2026-09-19は立場が逆転（652が大きく凹み、651が大きく勝つ）
  rows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-19", 651, { diff: 2000, games: 5800, bb: 28, rb: 16 }),
    createRow("ネオアイムジャグラーEX", "2026-09-19", 652, { diff: -2100, games: 5400, bb: 10, rb: 21 }),
  );

  const snaps = buildHuntScoreSnapshots(rows, rows, "プラザ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = snaps.find((s) => s.baseDate === "2026-09-19");
  assert.ok(postGapSnap);
  // 空白前の4連大凹み(651)に汚染されず、当日大凹み＆良RB不発の652が1位になること
  assert.equal(postGapSnap.rows[0].slotNumber, "652");
  assert.equal(postGapSnap.rows[1].slotNumber, "651");
  assert.ok(postGapSnap.rows[0].huntScore > postGapSnap.rows[1].huntScore);

  // resetHistoryDates 指定時は指定日以前のベースライン集計が切断され単日のみと一致すること
  const dateList = ["2026-09-01", "2026-09-02", "2026-09-19"];
  const byDate = new Map();
  for (const r of rows) {
    if (!dateList.includes(r.target_date)) continue;
    if (!byDate.has(r.target_date)) byDate.set(r.target_date, []);
    byDate.get(r.target_date).push(r);
  }
  const withReset = buildPlazaTenjinV2ScoreByDate(
    dateList,
    [2],
    byDate,
    { resetHistoryDates: ["2026-09-19"] },
  ).get("2026-09-19");
  const postOnly = buildPlazaTenjinV2ScoreByDate(
    ["2026-09-19"],
    [0],
    new Map([["2026-09-19", byDate.get("2026-09-19")]]),
  ).get("2026-09-19");
  assert.deepEqual(withReset, postOnly);
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 8, 20); // 2026-09-20

  for (let day = 0; day < 105; day += 1) {
    // 14日ごとに店休日を挟む
    if (day > 0 && day % 14 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 103;
    const isTargetNext = day === 104;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 651, {
        diff: isTargetPrev ? -1920 : isTargetNext ? 2600 : day % 2 === 0 ? -900 : 800,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 18,
        rb: isTargetPrev ? 19 : isTargetNext ? 23 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 652, {
        diff: isTargetPrev ? -1860 : isTargetNext ? 1400 : day % 2 === 0 ? 700 : -600,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 19 : isTargetNext ? 19 : 15,
      }),
      createRow("ネオアイムジャグラーEX", d, 653, {
        diff: isTargetNext ? -800 : 1800,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("Lスマスロ北斗の拳", d, 751, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : day % 2 === 0 ? -1800 : 2200,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("Lスマスロ北斗の拳", d, 752, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : day % 2 === 0 ? 1500 : -1100,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("Lスマスロ北斗の拳", d, 753, {
          diff: isTargetNext ? -1600 : 3100,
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

  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "プラザ天神", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });

  // 1. 僅差の651(-1920)が652(-1860)を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(targetJug[0].slotNumber, "651");
  assert.equal(targetJug[1].slotNumber, "652");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(jugRows, jugRows, "プラザ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const singleAtSnaps = buildHuntScoreSnapshots(atRows, atRows, "プラザ天神", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  for (const [mname, sSnaps] of [
    ["ネオアイムジャグラーEX", singleJugSnaps],
    ["Lスマスロ北斗の拳", singleAtSnaps],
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
    "プラザ天神",
    PLAZA_TENJIN_V2_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "プラザ天神", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：0・5・7・ゾロ目）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "Lスマスロ北斗の拳"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5, 7],
    monthDays: [],
    zoro: "1",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "Lスマスロ北斗の拳"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5, 7],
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
