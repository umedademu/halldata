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
  MJ_ARENA_KURUME_GAP_RESET_DAYS,
  MJ_ARENA_KURUME_HISTORY_WINDOW_DAYS,
  MJ_ARENA_KURUME_LOGIC_KEY,
  MJ_ARENA_KURUME_LOGIC_NAME,
  MJ_ARENA_KURUME_WINDOW_DAYS,
  buildMjArenaKurumeCandidateKey,
  buildMjArenaKurumeScoreByDate,
  calculateMjArenaKurumeHuntScore,
  computeMjArenaKurumeSlotScore,
} from "../lib/store-common-logics/mj-arena-kurume.js";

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

test("MJアリーナ久留米店の既定ロジック設定・表記揺れ・主力17＋旧期8機種の対象認識・apark互換・旧機種別6方式の自動適用解除を確認する", () => {
  for (const name of [
    "MJアリーナ久留米店",
    "MJアリーナ久留米",
    "ＭＪアリーナ久留米店",
    "ＭＪアリーナ久留米",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), MJ_ARENA_KURUME_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("MJアリーナ久留米店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "mj-arena-kurume");
  assert.equal(storeConfig.defaultLogicKey, MJ_ARENA_KURUME_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(MJ_ARENA_KURUME_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(MJ_ARENA_KURUME_LOGIC_KEY);
  assert.equal(detail.key, MJ_ARENA_KURUME_LOGIC_KEY);
  assert.equal(detail.name, MJ_ARENA_KURUME_LOGIC_NAME);
  assert.equal(detail.windowDays, MJ_ARENA_KURUME_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, MJ_ARENA_KURUME_HISTORY_WINDOW_DAYS);

  // 既存の汎用 apark 定義はテスト互換のため維持されていること
  const legacyApark = getHuntScoreLogicDetail("apark");
  assert.equal(legacyApark.key, "apark");
  assert.equal(legacyApark.name, "Aパーク春日式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === MJ_ARENA_KURUME_LOGIC_KEY && option.name === MJ_ARENA_KURUME_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark"));

  // 主力17機種＋旧期未解決8機種＋旧Sアイムすべてが対象機種として認識されること
  const targetMachines = [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "ゴーゴージャグラー３",
    "ジャグラーガールズSS",
    "ファンキージャグラー２ＫＴ",
    "ウルトラミラクルジャグラー",
    "SアイムジャグラーＥＸ",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "L東京喰種",
    "スマスロモンキーターンV",
    "スマスロ北斗の拳 転生の章2",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "Lスマスロ北斗の拳",
    "スマスロ リコリス・リコイル",
    "Lパチスロ革命機ヴァルヴレイヴ",
    "沖ドキ！ＧＯＬＤ-30",
    "沖ドキ!ゴージャス 25Φ",
    "新ハナビ",
    "Lソードアート・オンライン",
    "スマスロヨルムンガンド",
    "L機動戦士ガンダムユニコーン 覚醒DRIVE",
    "パチスロ　ひぐらしのなく頃に祭２カケラ遊び編",
    "パチスロ戦国恋姫",
    "ニューパルサーＳＰＩＩＩ",
    "パチスロ炎炎ノ消防隊",
    "スマスロ ギルティクラウン2",
  ];
  for (const machineName of targetMachines) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "MJアリーナ久留米店"),
      true,
      `${machineName} がMJアリーナ久留米店の対象機種として認識されること`,
    );
  }

  // 廃止確定の旧機種別6方式（mj-kurume-neo-aim / aim / gogo / girls / funky / my）は自動既定適用されないこと
  const oldMeMachines = [
    "ネオアイムジャグラーEX",
    "SアイムジャグラーＥＸ",
    "ゴーゴージャグラー３",
    "ジャグラーガールズSS",
    "ファンキージャグラー２ＫＴ",
    "マイジャグラーV",
  ];
  const meSettings = buildStoreMachineEvaluationSettings("MJアリーナ久留米店", oldMeMachines, {});
  for (const setting of meSettings) {
    assert.equal(
      setting.logicKey,
      "",
      `${setting.machineName}: MJアリーナ久留米店で旧機種別評価が自動適用されないこと`,
    );
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-24", 301, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-25", 301, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
    createRow("ジャグラーガールズSS", "2026-12-24", 351, { diff: -1400, games: 4800, bb: 11, rb: 16 }),
    createRow("ジャグラーガールズSS", "2026-12-25", 351, { diff: 1500, games: 5400, bb: 24, rb: 20 }),
    createRow("ファンキージャグラー２ＫＴ", "2026-12-24", 361, { diff: -1600, games: 4900, bb: 11, rb: 14 }),
    createRow("ファンキージャグラー２ＫＴ", "2026-12-25", 361, { diff: 1400, games: 5200, bb: 23, rb: 17 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(sampleRows, sampleRows, "MJアリーナ久留米店", "", "minrepo");
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "MJアリーナ久留米店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("ちょうど28暦日窓境界・因果90暦日RMSボラ自動正規化・100点カンスト0%・固定台番優遇ゼロ・特定日直接加点ゼロを検証する", () => {
  // 1. 28暦日窓（baseDate - 27暦日 .. baseDate）と29暦日目の厳密境界確認
  const baseDate = "2026-11-30";
  const baseMs = Date.UTC(2026, 10, 30);
  const inside28 = [{ dateMs: baseMs - 27 * 86400000, games: 5000, diff: -2000 }];
  const outside29 = [{ dateMs: baseMs - 28 * 86400000, games: 5000, diff: -2000 }];
  const scoreInside28 = computeMjArenaKurumeSlotScore(inside28, baseDate, 1.0);
  const scoreOutside29 = computeMjArenaKurumeSlotScore(outside29, baseDate, 1.0);
  assert.ok(
    scoreInside28 > scoreOutside29,
    `28暦日以内の凹み(${scoreInside28})が29暦日前の凹み(${scoreOutside29})を上回ること`,
  );

  // 2. 因果90暦日RMSボラ自動正規化＋連敗・28日負け率・100点カンスト0%
  const dates = Array.from({ length: 28 }, (_, i) => addDays("2026-10-01", i));
  const rowsByDate = new Map();
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    rowsByDate.set(d, [
      // ジャグラー（低ボラ・28日大凹み連敗）
      createRow("ネオアイムジャグラーEX", d, 301, { diff: -700, games: 5500, bb: 14, rb: 14 }),
      // ジャグラー（軽め凹み）
      createRow("ネオアイムジャグラーEX", d, 302, { diff: i % 2 === 0 ? -300 : 100, games: 5500, bb: 18, rb: 17 }),
      // ジャグラー（28日大幅プラス）
      createRow("ネオアイムジャグラーEX", d, 303, { diff: 800, games: 5500, bb: 26, rb: 21 }),
      // 高ボラAT機（RMS大 → vs > 1.0 で自動正規化されること）
      createRow("Lパチスロ革命機ヴァルヴレイヴ2", d, 401, { diff: -3500, games: 6000, bb: 15, rb: 5 }),
      createRow("Lパチスロ革命機ヴァルヴレイヴ2", d, 402, { diff: 3500, games: 6000, bb: 52, rb: 16 }),
    ]);
  }

  const lastDate = dates.at(-1);
  const scored = buildMjArenaKurumeScoreByDate(dates, [dates.length - 1], rowsByDate).get(lastDate);
  const jugDeep = scored.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "301"));
  const jugMid = scored.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "302"));
  const jugHot = scored.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "303"));
  assert.ok(jugDeep <= 99.0 && jugDeep > 75.0, `ジャグ28日大凹みが(75, 99.0]に収まること: ${jugDeep}`);
  assert.ok(jugDeep > jugMid && jugMid > jugHot, `凹み順の単調性: ${jugDeep} > ${jugMid} > ${jugHot}`);
  assert.ok(jugHot >= 0.0 && jugHot < 25.0, `ジャグ大幅プラスが低スコアに収まること: ${jugHot}`);

  const atDeep = scored.get(buildMjArenaKurumeCandidateKey("Lパチスロ革命機ヴァルヴレイヴ2", "401"));
  const atHot = scored.get(buildMjArenaKurumeCandidateKey("Lパチスロ革命機ヴァルヴレイヴ2", "402"));
  assert.ok(atDeep <= 99.0 && atDeep > 75.0, `高ボラAT大凹みが(75, 99.0]に収まること: ${atDeep}`);
  assert.ok(atHot >= 0.0 && atHot < 25.0, `高ボラAT大幅プラスが低スコアに収まること: ${atHot}`);

  // 3. 固定台番優遇ゼロ（異なる台番へ同一履歴を与えると完全同点）
  const d0 = "2026-12-20";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("ネオアイムジャグラーEX", d0, 287, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
        createRow("ネオアイムジャグラーEX", d0, 478, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
      ],
    ],
  ]);
  const fixedOut = buildMjArenaKurumeScoreByDate([d0], [0], fixedMap).get(d0);
  const s287 = fixedOut.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "287"));
  const s478 = fixedOut.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "478"));
  assert.equal(s287, s478, "固定台番優遇ゼロで同一履歴なら完全同点であること");

  // 4. 特定日直接加点ゼロ（翌日0/5/8のつく日の前日 vs 通常日の前日で同一履歴なら完全同点）
  const beforeEvDate = "2026-12-09"; // 翌日12/10＝0のつく日
  const beforeNmDate = "2026-12-02"; // 翌日12/03＝通常日
  const evOut = buildMjArenaKurumeScoreByDate(
    [beforeEvDate],
    [0],
    new Map([
      [
        beforeEvDate,
        [createRow("ネオアイムジャグラーEX", beforeEvDate, 301, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeEvDate);
  const nmOut = buildMjArenaKurumeScoreByDate(
    [beforeNmDate],
    [0],
    new Map([
      [
        beforeNmDate,
        [createRow("ネオアイムジャグラーEX", beforeNmDate, 301, { diff: -1600, games: 4800, bb: 11, rb: 17 })],
      ],
    ]),
  ).get(beforeNmDate);
  assert.equal(
    evOut.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "301")),
    nmOut.get(buildMjArenaKurumeCandidateKey("ネオアイムジャグラーEX", "301")),
    "特定日直接加点ゼロで同一履歴なら完全同点であること",
  );

  // 5. calculateMjArenaKurumeHuntScore が両context形式をサポートすること
  assert.equal(
    calculateMjArenaKurumeHuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "287" },
      { mjArenaKurumeScoreByCandidateKey: fixedOut },
    ),
    s287,
  );
  assert.equal(
    calculateMjArenaKurumeHuntScore(
      { machineName: "ネオアイムジャグラーEX", slotNumber: "287" },
      { baseDate: d0, mjArenaKurumeScoreByDate: new Map([[d0, fixedOut]]) },
    ),
    s287,
  );
  assert.equal(
    calculateMjArenaKurumeHuntScore({ machineName: "ネオアイムジャグラーEX", slotNumber: "287" }, {}),
    null,
  );
});

test("14暦日超空白リセット・移設自動検知(Jaccard<0.5)・台番不在停止・明示リセット日を検証する", () => {
  // 1. 14暦日超空白リセット（2026-09-02 → 2026-09-18 = 16暦日差）
  const gapRows = [];
  for (const d of ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    gapRows.push(
      createRow("ネオアイムジャグラーEX", d, 301, { diff: -2500, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 302, { diff: 2500, games: 6000, bb: 30, rb: 18 }),
    );
  }
  gapRows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-18", 301, { diff: 1800, games: 5500, bb: 26, rb: 15 }),
    createRow("ネオアイムジャグラーEX", "2026-09-18", 302, { diff: -1800, games: 5500, bb: 10, rb: 21 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "MJアリーナ久留米店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-18");
  assert.ok(postGapSnap);
  assert.equal(postGapSnap.rows[0].slotNumber, "302");
  assert.equal(postGapSnap.rows[1].slotNumber, "301");

  // 2. 移設自動検知（Jaccard < 0.5：2026-03-07リニューアル想定 [301,302,303,304] → [301,402,403,404]）
  const relocRows = [];
  for (const d of ["2026-02-26", "2026-02-27", "2026-02-28", "2026-03-01"]) {
    relocRows.push(
      createRow("L東京喰種", d, 301, { diff: -3500, games: 6000, bb: 12, rb: 5 }),
      createRow("L東京喰種", d, 302, { diff: 1500, games: 5500, bb: 32, rb: 12 }),
      createRow("L東京喰種", d, 303, { diff: 1200, games: 5500, bb: 30, rb: 11 }),
      createRow("L東京喰種", d, 304, { diff: 1000, games: 5500, bb: 28, rb: 10 }),
    );
  }
  // 5日休業明けの 3/07（6暦日差 <= 14日）に Jaccard = 1/7 < 0.5 で移設検知
  relocRows.push(
    createRow("L東京喰種", "2026-03-07", 301, { diff: 1800, games: 5500, bb: 35, rb: 13 }),
    createRow("L東京喰種", "2026-03-07", 402, { diff: -1800, games: 5500, bb: 16, rb: 6 }),
    createRow("L東京喰種", "2026-03-07", 403, { diff: 200, games: 5000, bb: 24, rb: 9 }),
    createRow("L東京喰種", "2026-03-07", 404, { diff: -200, games: 5000, bb: 22, rb: 8 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(relocRows, relocRows, "MJアリーナ久留米店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-03-07");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "402");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "301");

  // 3. 台番不在停止（中日に1日だけ不在だった台番は、その前の大凹み履歴を遡らないこと）
  const absentDates = ["2026-07-01", "2026-07-02", "2026-07-03", "2026-07-04", "2026-07-05"];
  const absentByDate = new Map();
  for (const d of absentDates) {
    const dayRows = [
      createRow("マイジャグラーV", d, 311, { diff: d === "2026-07-05" ? -100 : -2000, games: 5500, bb: 12, rb: 15 }),
      createRow("マイジャグラーV", d, 312, { diff: -500, games: 5500, bb: 15, rb: 16 }),
      createRow("マイジャグラーV", d, 313, { diff: 500, games: 5500, bb: 22, rb: 18 }),
    ];
    absentByDate.set(
      d,
      d === "2026-07-04" ? dayRows.filter((r) => r.slot_number !== "311") : dayRows,
    );
  }
  const absentScored = buildMjArenaKurumeScoreByDate(absentDates, [4], absentByDate).get("2026-07-05");
  const s311 = absentScored.get(buildMjArenaKurumeCandidateKey("マイジャグラーV", "311"));
  const s312 = absentScored.get(buildMjArenaKurumeCandidateKey("マイジャグラーV", "312"));
  assert.ok(s312 > s311, `台番不在停止により311の過去大凹みが遮断され312(${s312}) > 311(${s311})になること`);

  // 4. 明示 resetHistoryDates 指定時は指定日以前のベースライン＆履歴が切断されること
  const dateList = ["2026-09-01", "2026-09-02", "2026-09-18"];
  const byDate = new Map();
  for (const r of gapRows) {
    if (!dateList.includes(r.target_date)) continue;
    if (!byDate.has(r.target_date)) byDate.set(r.target_date, []);
    byDate.get(r.target_date).push(r);
  }
  const withReset = buildMjArenaKurumeScoreByDate(
    dateList,
    [2],
    byDate,
    { resetHistoryDates: ["2026-09-18"] },
  ).get("2026-09-18");
  const postOnly = buildMjArenaKurumeScoreByDate(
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
    if (day > 0 && day % 14 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 103;
    const isTargetNext = day === 104;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 301, {
        diff: isTargetPrev ? -1940 : isTargetNext ? 2600 : -350,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 17,
        rb: isTargetPrev ? 19 : isTargetNext ? 23 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 302, {
        diff: isTargetPrev ? -1880 : isTargetNext ? 1400 : -345,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 19 : isTargetNext ? 19 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 303, {
        diff: isTargetNext ? -800 : 1200,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 421, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : -700,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 422, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : -300,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("スマスロ 甲鉄城のカバネリ 海門決戦", d, 423, {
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

  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "MJアリーナ久留米店", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });

  // 1. 僅差の301が302を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(targetJug[0].slotNumber, "301");
  assert.equal(targetJug[1].slotNumber, "302");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "MJアリーナ久留米店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "MJアリーナ久留米店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  for (const [mname, sSnaps] of [
    ["ネオアイムジャグラーEX", singleJugSnaps],
    ["スマスロ 甲鉄城のカバネリ 海門決戦", singleAtSnaps],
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
    "MJアリーナ久留米店",
    MJ_ARENA_KURUME_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "MJアリーナ久留米店", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：0・5・8のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "スマスロ 甲鉄城のカバネリ 海門決戦"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5, 8],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["ネオアイムジャグラーEX", "スマスロ 甲鉄城のカバネリ 海門決戦"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [0, 5, 8],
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
