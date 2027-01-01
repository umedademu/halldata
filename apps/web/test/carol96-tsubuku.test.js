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
  CAROL96_TSUBUKU_GAP_RESET_DAYS,
  CAROL96_TSUBUKU_HISTORY_WINDOW_DAYS,
  CAROL96_TSUBUKU_LOGIC_KEY,
  CAROL96_TSUBUKU_LOGIC_NAME,
  CAROL96_TSUBUKU_WINDOW_DAYS,
  buildCarol96TsubukuCandidateKey,
  buildCarol96TsubukuScoreByDate,
  calculateCarol96TsubukuHuntScore,
  computeCarol96TsubukuSlotScore,
  isCarol96TsubukuRbMachine,
} from "../lib/store-common-logics/carol96-tsubuku.js";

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

test("キャロル96津福本店の既定ロジック設定・表記揺れ・主力17＋旧期10機種の対象認識・apark互換・旧ネオアイム専用の自動適用解除を確認する", () => {
  for (const name of [
    "キャロル96津福本店",
    "キャロル96津福",
    "キャロル９６津福本店",
    "キャロル９６津福",
    "CAROL96津福本店",
    "ＣＡＲＯＬ９６津福本店",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), CAROL96_TSUBUKU_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("キャロル96津福本店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "carol96-tsubuku");
  assert.equal(storeConfig.defaultLogicKey, CAROL96_TSUBUKU_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(CAROL96_TSUBUKU_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(CAROL96_TSUBUKU_LOGIC_KEY);
  assert.equal(detail.key, CAROL96_TSUBUKU_LOGIC_KEY);
  assert.equal(detail.name, CAROL96_TSUBUKU_LOGIC_NAME);
  assert.equal(detail.windowDays, CAROL96_TSUBUKU_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, CAROL96_TSUBUKU_HISTORY_WINDOW_DAYS);

  // 既存の汎用 apark 定義はテスト互換のため維持されていること
  const legacyApark = getHuntScoreLogicDetail("apark");
  assert.equal(legacyApark.key, "apark");
  assert.equal(legacyApark.name, "Aパーク春日式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === CAROL96_TSUBUKU_LOGIC_KEY && option.name === CAROL96_TSUBUKU_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark"));

  // 主力17機種＋旧期未解決10機種すべてが対象機種として認識されること
  const targetMachines = [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "ゴーゴージャグラー３",
    "ファンキージャグラー２ＫＴ",
    "ハッピージャグラーＶＩＩＩ",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロモンキーターンV",
    "スマスロ リコリス・リコイル",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "スロット ソードアート・オンラインⅡ",
    "スマスロ北斗の拳 転生の章2",
    "Lスマスロ北斗の拳",
    "沖ドキ!ゴージャス 25Φ",
    "スマスロ 沖ドキ!DUO アンコール",
    "スマスロ ハナビ",
    "A-SLOT+ ディスクアップ ULTRAREMIX",
    "スマスロBIRDIE WING-Golf Girls’ Story-",
    "スマスロ ビッグドリーム THE GOLDEN PUSHER",
    "スマスロ ストリートファイター6",
    "ニューパルサーＤＸ３",
    "L南国育ち SPECIAL",
    "Lタクトオーパス デスティニー",
    "パチスロ　戦姫絶唱シンフォギア　勇気の歌",
    "L不二子BT",
    "スマスロネオプラネット",
    "バーニングエクスプレス",
  ];
  for (const machineName of targetMachines) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "キャロル96津福本店"),
      true,
      `${machineName} がキャロル96津福本店の対象機種として認識されること`,
    );
  }

  // 廃止確定の旧個別専用 carol96-tsubuku-neo-aim は自動既定適用されないこと
  const meSettings = buildStoreMachineEvaluationSettings(
    "キャロル96津福本店",
    ["ネオアイムジャグラーEX", "マイジャグラーV", "L東京喰種"],
    {},
  );
  for (const setting of meSettings) {
    assert.equal(
      setting.logicKey,
      "",
      `${setting.machineName}: キャロル96津福本店で旧機種別評価が自動適用されないこと`,
    );
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-24", 417, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-25", 417, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
    createRow("マイジャグラーV", "2026-12-24", 351, { diff: -1400, games: 4800, bb: 11, rb: 16 }),
    createRow("マイジャグラーV", "2026-12-25", 351, { diff: 1500, games: 5400, bb: 24, rb: 20 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(
    sampleRows,
    sampleRows,
    "キャロル96津福本店",
    "",
    "minrepo",
  );
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "キャロル96津福本店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("遅延2〜8営業日返済・前日返済済み片側抑制・高稼働信頼度・RB系限定前日RB加味・100点カンスト0%・固定台番/特定日ゼロ加点を検証する", () => {
  // 1. RB系機種判定（ジャグラー・Aタイプ・BT機はtrue、AT・沖ドキはfalse）
  assert.equal(isCarol96TsubukuRbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isCarol96TsubukuRbMachine("マイジャグラーV"), true);
  assert.equal(isCarol96TsubukuRbMachine("スマスロ ハナビ"), true);
  assert.equal(isCarol96TsubukuRbMachine("A-SLOT+ ディスクアップ ULTRAREMIX"), true);
  assert.equal(isCarol96TsubukuRbMachine("L不二子BT"), true);
  assert.equal(isCarol96TsubukuRbMachine("L東京喰種"), false);
  assert.equal(isCarol96TsubukuRbMachine("スマスロ 甲鉄城のカバネリ 海門決戦"), false);
  assert.equal(isCarol96TsubukuRbMachine("沖ドキ!ゴージャス 25Φ"), false);
  assert.equal(isCarol96TsubukuRbMachine("スマスロ 沖ドキ!DUO アンコール"), false);

  // 2. 遅延2〜8営業日（hist[1..7]）の凹み＋高稼働が、放置台・前日返済済み台を大きく上回ること
  const statsRb = { vs: 1.0, isRb: true, pRb: 1 / 340 };
  const statsAt = { vs: 1.8, isRb: false, pRb: 1 / 500 };

  const makeHist = (items) => items.map((x) => ({ dateMs: 0, games: x.g, diff: x.d, rb: x.rb ?? 12 }));
  const delayedDipHighG = makeHist([
    { g: 5000, d: -200, rb: 22 }, // lag1: 不発＋好RB
    { g: 5000, d: -1200, rb: 14 }, // lag2
    { g: 5000, d: -1100, rb: 14 }, // lag3
    { g: 5000, d: -1000, rb: 14 }, // lag4
    { g: 5000, d: -900, rb: 14 }, // lag5
    { g: 5000, d: -800, rb: 14 }, // lag6
    { g: 5000, d: -700, rb: 14 }, // lag7
    { g: 5000, d: -600, rb: 14 }, // lag8
  ]);
  const delayedDipLowG = delayedDipHighG.map((x) => ({ ...x, games: 900, rb: 3 }));
  const repaidDay1 = [
    { dateMs: 0, games: 5000, diff: 2800, rb: 22 },
    ...delayedDipHighG.slice(1),
  ];
  const lowRbDay1 = [
    { ...delayedDipHighG[0], rb: 6 },
    ...delayedDipHighG.slice(1),
  ];

  const sHighG = computeCarol96TsubukuSlotScore(delayedDipHighG, statsRb);
  const sLowG = computeCarol96TsubukuSlotScore(delayedDipLowG, statsRb);
  const sRepaid = computeCarol96TsubukuSlotScore(repaidDay1, statsRb);
  const sLowRb = computeCarol96TsubukuSlotScore(lowRbDay1, statsRb);

  assert.ok(sHighG <= 99.0 && sHighG > 70.0, `高稼働遅延凹み台が(70, 99.0]に収まること: ${sHighG}`);
  assert.ok(sHighG > sLowG, `高稼働信頼度により高稼働(${sHighG}) > 低稼働(${sLowG})になること`);
  assert.ok(sHighG > sRepaid, `前日大幅プラス返済済み抑制により未返済(${sHighG}) > 返済済(${sRepaid})になること`);
  assert.ok(sHighG > sLowRb, `RB系前日RB好内容により好RB(${sHighG}) > 低RB(${sLowRb})になること`);

  // 非RB系（AT機）では前日RB回数がスコアに影響しないこと
  const atHighRb = computeCarol96TsubukuSlotScore(delayedDipHighG, statsAt);
  const atLowRb = computeCarol96TsubukuSlotScore(lowRbDay1, statsAt);
  assert.equal(atHighRb, atLowRb, "AT機では前日RB回数がスコアに影響しないこと");

  // 3. 因果90暦日RMSボラ正規化＋100点カンスト0%
  const dates = Array.from({ length: 16 }, (_, i) => addDays("2026-10-01", i));
  const rowsByDate = new Map();
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    rowsByDate.set(d, [
      createRow("マイジャグラーV", d, 301, { diff: -800, games: 5500, bb: 14, rb: 19 }),
      createRow("マイジャグラーV", d, 302, { diff: i % 2 === 0 ? -300 : 100, games: 5500, bb: 18, rb: 17 }),
      createRow("マイジャグラーV", d, 303, { diff: 900, games: 5500, bb: 26, rb: 21 }),
      createRow("L東京喰種", d, 501, { diff: -3800, games: 6000, bb: 14, rb: 5 }),
      createRow("L東京喰種", d, 502, { diff: 3800, games: 6000, bb: 52, rb: 16 }),
    ]);
  }
  const lastDate = dates.at(-1);
  const scored = buildCarol96TsubukuScoreByDate(dates, [dates.length - 1], rowsByDate).get(lastDate);
  const jugDeep = scored.get(buildCarol96TsubukuCandidateKey("マイジャグラーV", "301"));
  const jugMid = scored.get(buildCarol96TsubukuCandidateKey("マイジャグラーV", "302"));
  const jugHot = scored.get(buildCarol96TsubukuCandidateKey("マイジャグラーV", "303"));
  assert.ok(jugDeep <= 99.0 && jugDeep > jugMid && jugMid > jugHot);
  const atDeep = scored.get(buildCarol96TsubukuCandidateKey("L東京喰種", "501"));
  const atHot = scored.get(buildCarol96TsubukuCandidateKey("L東京喰種", "502"));
  assert.ok(atDeep <= 99.0 && atDeep > 65.0 && atHot < 35.0);

  // 4. 固定台番優遇ゼロ（異なる台番へ同一履歴で完全同点）
  const d0 = "2026-12-20";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("ネオアイムジャグラーEX", d0, 295, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
        createRow("ネオアイムジャグラーEX", d0, 608, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
      ],
    ],
  ]);
  const fixedOut = buildCarol96TsubukuScoreByDate([d0], [0], fixedMap).get(d0);
  const s295 = fixedOut.get(buildCarol96TsubukuCandidateKey("ネオアイムジャグラーEX", "295"));
  const s608 = fixedOut.get(buildCarol96TsubukuCandidateKey("ネオアイムジャグラーEX", "608"));
  assert.equal(s295, s608, "固定台番優遇ゼロで同一履歴なら完全同点であること");

  // 5. 特定日直接加点ゼロ（翌日6/9のつく日の前日 vs 通常日の前日で完全同点）
  const beforeEvDate = "2026-12-08"; // 翌日12/09＝9のつく日
  const beforeNmDate = "2026-12-02"; // 翌日12/03＝通常日
  const evOut = buildCarol96TsubukuScoreByDate(
    [beforeEvDate],
    [0],
    new Map([
      [
        beforeEvDate,
        [createRow("ネオアイムジャグラーEX", beforeEvDate, 417, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeEvDate);
  const nmOut = buildCarol96TsubukuScoreByDate(
    [beforeNmDate],
    [0],
    new Map([
      [
        beforeNmDate,
        [createRow("ネオアイムジャグラーEX", beforeNmDate, 417, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeNmDate);
  assert.equal(
    evOut.get(buildCarol96TsubukuCandidateKey("ネオアイムジャグラーEX", "417")),
    nmOut.get(buildCarol96TsubukuCandidateKey("ネオアイムジャグラーEX", "417")),
    "特定日直接加点ゼロで同一履歴なら完全同点であること",
  );

  // 6. calculateCarol96TsubukuHuntScore が両context形式をサポートすること
  assert.equal(
    calculateCarol96TsubukuHuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "295" },
      { carol96TsubukuScoreByCandidateKey: fixedOut },
    ),
    s295,
  );
  assert.equal(
    calculateCarol96TsubukuHuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "295" },
      { baseDate: d0, carol96TsubukuScoreByDate: new Map([[d0, fixedOut]]) },
    ),
    s295,
  );
  assert.equal(
    calculateCarol96TsubukuHuntScore({ machineName: "ネオアイムジャグラーEX", slotNumber: "295" }, {}),
    null,
  );
});

test("14暦日超空白リセット（26/09/02→09/17 15日差）・移設自動検知(Jaccard<0.5)・台番不在停止・明示リセット日を検証する", () => {
  // 1. 14暦日超空白リセット（2026-09-02 → 2026-09-17 = 15暦日差）
  const gapRows = [];
  for (const d of ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    gapRows.push(
      createRow("ネオアイムジャグラーEX", d, 417, { diff: -2500, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 418, { diff: 2500, games: 6000, bb: 30, rb: 18 }),
    );
  }
  gapRows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-17", 417, { diff: 2200, games: 5500, bb: 28, rb: 15 }),
    createRow("ネオアイムジャグラーEX", "2026-09-17", 418, { diff: -1800, games: 5500, bb: 10, rb: 22 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "キャロル96津福本店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-17");
  assert.ok(postGapSnap);
  assert.equal(postGapSnap.rows[0].slotNumber, "418");
  assert.equal(postGapSnap.rows[1].slotNumber, "417");

  // 2. 移設自動検知（Jaccard < 0.5：2026-06-12 カバネリ海門決戦完全移設想定）
  const relocRows = [];
  for (const d of ["2026-06-07", "2026-06-08", "2026-06-09", "2026-06-10"]) {
    relocRows.push(
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 561, { diff: -3500, games: 6000, bb: 12, rb: 5 }),
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 562, { diff: 1500, games: 5500, bb: 32, rb: 12 }),
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 563, { diff: 1200, games: 5500, bb: 30, rb: 11 }),
      createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 564, { diff: 1000, games: 5500, bb: 28, rb: 10 }),
    );
  }
  // 2日後に Jaccard = 1/7 < 0.5 で移設検知
  relocRows.push(
    createRow("スマスロ 甲鉄城のカバネリ 海門決戦", "2026-06-12", 561, { diff: 2400, games: 5500, bb: 35, rb: 13 }),
    createRow("スマスロ 甲鉄城のカバネリ 海門決戦", "2026-06-12", 548, { diff: -2000, games: 5500, bb: 16, rb: 6 }),
    createRow("スマスロ 甲鉄城のカバネリ 海門決戦", "2026-06-12", 549, { diff: 200, games: 5000, bb: 24, rb: 9 }),
    createRow("スマスロ 甲鉄城のカバネリ 海門決戦", "2026-06-12", 550, { diff: -200, games: 5000, bb: 22, rb: 8 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(
    relocRows,
    relocRows,
    "キャロル96津福本店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-06-12");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "548");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "561");

  // 3. 台番不在停止（中日に1日不在だった台番はその前の大凹みを遡らないこと）
  const absentDates = ["2026-07-01", "2026-07-02", "2026-07-03", "2026-07-04", "2026-07-05"];
  const absentByDate = new Map();
  for (const d of absentDates) {
    const dayRows = [
      createRow("マイジャグラーV", d, 351, { diff: d === "2026-07-05" ? -100 : -2200, games: 5500, bb: 12, rb: 15 }),
      createRow("マイジャグラーV", d, 352, { diff: -700, games: 5500, bb: 15, rb: 16 }),
      createRow("マイジャグラーV", d, 353, { diff: 500, games: 5500, bb: 22, rb: 18 }),
    ];
    absentByDate.set(
      d,
      d === "2026-07-04" ? dayRows.filter((r) => r.slot_number !== "351") : dayRows,
    );
  }
  const absentScored = buildCarol96TsubukuScoreByDate(absentDates, [4], absentByDate).get("2026-07-05");
  const s351 = absentScored.get(buildCarol96TsubukuCandidateKey("マイジャグラーV", "351"));
  const s352 = absentScored.get(buildCarol96TsubukuCandidateKey("マイジャグラーV", "352"));
  assert.ok(s352 > s351, `台番不在停止により351の過去大凹みが遮断され352(${s352}) > 351(${s351})になること`);

  // 4. 明示 resetHistoryDates 指定時は指定日以前のベースライン＆履歴が切断されること
  const dateList = ["2026-09-01", "2026-09-02", "2026-09-17"];
  const byDate = new Map();
  for (const r of gapRows) {
    if (!dateList.includes(r.target_date)) continue;
    if (!byDate.has(r.target_date)) byDate.set(r.target_date, []);
    byDate.get(r.target_date).push(r);
  }
  const withReset = buildCarol96TsubukuScoreByDate(
    dateList,
    [2],
    byDate,
    { resetHistoryDates: ["2026-09-17"] },
  ).get("2026-09-17");
  const postOnly = buildCarol96TsubukuScoreByDate(
    ["2026-09-17"],
    [0],
    new Map([["2026-09-17", byDate.get("2026-09-17")]]),
  ).get("2026-09-17");
  assert.deepEqual(withReset, postOnly);
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 8, 20); // 2026-09-20

  for (let day = 0; day < 105; day += 1) {
    if (day > 0 && day % 14 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 103;
    const isTargetNext = day === 104;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 417, {
        diff: isTargetPrev ? -1940 : isTargetNext ? 2600 : -450,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 17,
        rb: isTargetPrev ? 21 : isTargetNext ? 23 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 418, {
        diff: isTargetPrev ? -1880 : isTargetNext ? 1400 : -440,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 20 : isTargetNext ? 19 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 419, {
        diff: isTargetNext ? -800 : 1200,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("L東京喰種", d, 501, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : -700,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("L東京喰種", d, 502, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : -300,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("L東京喰種", d, 503, {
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

  const fullSnaps = buildHuntScoreSnapshots(
    allRows,
    allRows,
    "キャロル96津福本店",
    "",
    "minrepo",
    {
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );

  // 1. 僅差の417が418を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(targetJug[0].slotNumber, "417");
  assert.equal(targetJug[1].slotNumber, "418");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "キャロル96津福本店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "キャロル96津福本店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  for (const [mname, sSnaps] of [
    ["ネオアイムジャグラーEX", singleJugSnaps],
    ["L東京喰種", singleAtSnaps],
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
    "キャロル96津福本店",
    CAROL96_TSUBUKU_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "キャロル96津福本店", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：6・9のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [6, 9],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [6, 9],
    monthDays: [],
    zoro: "0",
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
