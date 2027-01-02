import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";

import { HUNT_SCORE_CACHE_VERSION } from "../lib/backtest-precompute.js";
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
  WONDERLAND_1188_TACHIARAI_GAP_RESET_DAYS,
  WONDERLAND_1188_TACHIARAI_HISTORY_WINDOW_DAYS,
  WONDERLAND_1188_TACHIARAI_LOGIC_KEY,
  WONDERLAND_1188_TACHIARAI_LOGIC_NAME,
  WONDERLAND_1188_TACHIARAI_WINDOW_DAYS,
  buildWonderland1188TachiaraiCandidateKey,
  buildWonderland1188TachiaraiScoreByDate,
  calculateWonderland1188TachiaraiHuntScore,
  computeWonderland1188TachiaraiSlotScore,
} from "../lib/store-common-logics/wonderland-1188-tachiarai.js";

function createRow(
  machineName,
  targetDate,
  slotNumber,
  { diff, games, bb = 15, rb = 12 },
) {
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

test("ワンダーランド1188大刀洗店の既定ロジック設定・表記揺れ・主力18＋旧期未解決7機種の対象認識・apark互換・キャッシュ版数・旧個別評価解除を確認する", () => {
  for (const name of [
    "ワンダーランド1188大刀洗店",
    "ワンダーランド1188大刀洗",
    "ワンダーランド１１８８大刀洗店",
    "ワンダーランド１１８８大刀洗",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), WONDERLAND_1188_TACHIARAI_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("ワンダーランド1188大刀洗店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "wonderland-1188-tachiarai");
  assert.equal(storeConfig.defaultLogicKey, WONDERLAND_1188_TACHIARAI_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(WONDERLAND_1188_TACHIARAI_GAP_RESET_DAYS, 14);
  assert.ok(HUNT_SCORE_CACHE_VERSION >= 24);

  const detail = getHuntScoreLogicDetail(WONDERLAND_1188_TACHIARAI_LOGIC_KEY);
  assert.equal(detail.key, WONDERLAND_1188_TACHIARAI_LOGIC_KEY);
  assert.equal(detail.name, WONDERLAND_1188_TACHIARAI_LOGIC_NAME);
  assert.equal(detail.windowDays, WONDERLAND_1188_TACHIARAI_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, WONDERLAND_1188_TACHIARAI_HISTORY_WINDOW_DAYS);

  // 既存の汎用 apark 定義はテスト互換のため維持されていること
  const legacyApark = getHuntScoreLogicDetail("apark");
  assert.equal(legacyApark.key, "apark");
  assert.equal(legacyApark.name, "Aパーク春日式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === WONDERLAND_1188_TACHIARAI_LOGIC_KEY &&
        option.name === WONDERLAND_1188_TACHIARAI_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark"));

  // 主力18機種＋旧期未解決7機種すべてが対象機種として認識されること
  const targetMachines = [
    // 主力18機種
    "マイジャグラーV",
    "ネオアイムジャグラーEX",
    "ジャグラーガールズSS",
    "ファンキージャグラー２ＫＴ",
    "ゴーゴージャグラー３",
    "ハッピージャグラーＶＩＩＩ",
    "L東京喰種",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "スマスロ ミリオンゴッド",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "スロット ソードアート・オンラインⅡ",
    "スマスロモンキーターンV",
    "Lスマスロ北斗の拳",
    "沖ドキ!ゴージャス 30Φ",
    "ニューキングハナハナ",
    "スマスロ 沖ドキ!DUO アンコール",
    "スマスロ ハナビ",
    // 旧期未解決7機種
    "スマスロとある科学の超電磁砲2",
    "アニマルスロット ドッチ",
    "ローティス",
    "L ULTRAMAN 最終決戦",
    "L虚構推理",
    "L範馬刃牙",
    "マジカルハロウィン ボーナストリガー",
  ];
  for (const machineName of targetMachines) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "ワンダーランド1188大刀洗店"),
      true,
      `${machineName} がワンダーランド1188大刀洗店の対象機種として認識されること`,
    );
  }

  // 劣化確認済みの旧個別専用 wonderland-1188-tachiarai-neo-aim は自動既定適用されないこと
  const meSettings = buildStoreMachineEvaluationSettings(
    "ワンダーランド1188大刀洗店",
    ["ネオアイムジャグラーEX", "マイジャグラーV", "L東京喰種"],
    {},
  );
  for (const setting of meSettings) {
    assert.equal(setting.logicKey, "");
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-02", 1601, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-03", 1601, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(
    sampleRows,
    sampleRows,
    "ワンダーランド1188大刀洗店",
    "",
    "minrepo",
  );
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "ワンダーランド1188大刀洗店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("遅延2〜8営業日前の一方向未返済純度＋ベイズ出玉率＋1〜14営業日ベイズ出玉率・カンスト0%・固定台番/特定日ゼロ加点を検証する", () => {
  // 1. 履歴0件は中立50.0、極端な大凹みでも上限99.0（100点カンスト0.0%）
  assert.equal(computeWonderland1188TachiaraiSlotScore([], 1.0), 50.0);
  const extremeHist = Array.from({ length: 14 }, () => ({ diff: -9000, games: 7000 }));
  const extremeScore = computeWonderland1188TachiaraiSlotScore(extremeHist, 1.0);
  assert.ok(extremeScore <= 99.0 && extremeScore > 85.0, `極端凹みも<=99.0: ${extremeScore}`);

  // 2. 前日(L1)を除外した2〜8営業日前の一方向凹み台が、前日(L1)だけ大凹みの台や返済を挟んだ台を明確に上回ること
  // hist[0] = baseDate (L1), hist[1..7] = L2..L8
  const delayedPureDown = [
    { diff: 200, games: 5000 }, // L1: 微プラスでも2..8が純粋凹み
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
    { diff: -1200, games: 5000 },
  ];
  const lag1OnlyDown = [
    { diff: -8400, games: 5000 }, // L1だけ大凹み（L2..L8はフラット）
    { diff: 100, games: 5000 },
    { diff: -100, games: 5000 },
    { diff: 100, games: 5000 },
    { diff: -100, games: 5000 },
    { diff: 100, games: 5000 },
    { diff: -100, games: 5000 },
    { diff: 100, games: 5000 },
  ];
  const choppySameSum = [
    { diff: 200, games: 5000 },
    { diff: 4000, games: 5000 }, // 大勝ち返済を挟みつつ合計はややマイナス
    { diff: -4400, games: 5000 },
    { diff: 3500, games: 5000 },
    { diff: -4500, games: 5000 },
    { diff: 3000, games: 5000 },
    { diff: -4000, games: 5000 },
    { diff: -2000, games: 5000 },
  ];
  const sPure = computeWonderland1188TachiaraiSlotScore(delayedPureDown, 1.0);
  const sLag1 = computeWonderland1188TachiaraiSlotScore(lag1OnlyDown, 1.0);
  const sChop = computeWonderland1188TachiaraiSlotScore(choppySameSum, 1.0);
  assert.ok(
    sPure > sChop && sPure > sLag1,
    `遅延2..8純粋凹み(${sPure}) > 返済混在(${sChop}) / L1のみ凹み(${sLag1})`,
  );

  // 3. 固定台番優遇ゼロ（同一履歴なら台番が違っても完全同点）
  const d0 = "2026-11-20";
  const d1 = "2026-11-21";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("L東京喰種", d0, 1401, { diff: -2400, games: 5500 }),
        createRow("L東京喰種", d0, 1418, { diff: -2400, games: 5500 }),
      ],
    ],
    [
      d1,
      [
        createRow("L東京喰種", d1, 1401, { diff: -1100, games: 5200 }),
        createRow("L東京喰種", d1, 1418, { diff: -1100, games: 5200 }),
      ],
    ],
  ]);
  const fixedOut = buildWonderland1188TachiaraiScoreByDate([d0, d1], [1], fixedMap).get(d1);
  const s1401 = fixedOut.get(buildWonderland1188TachiaraiCandidateKey("L東京喰種", "1401"));
  const s1418 = fixedOut.get(buildWonderland1188TachiaraiCandidateKey("L東京喰種", "1418"));
  assert.equal(s1401, s1418);

  // 4. 特定日直接加点ゼロ（翌日1/8のつく日の前日 vs 通常日の前日で完全同点）
  const beforeEvDates = ["2026-11-06", "2026-11-07"]; // 翌日11/08＝8のつく日
  const beforeNmDates = ["2026-11-03", "2026-11-04"]; // 翌日11/05＝通常日
  const evOut = buildWonderland1188TachiaraiScoreByDate(
    beforeEvDates,
    [1],
    new Map([
      ["2026-11-06", [createRow("マイジャグラーV", "2026-11-06", 1724, { diff: -1800, games: 5200 })]],
      ["2026-11-07", [createRow("マイジャグラーV", "2026-11-07", 1724, { diff: -900, games: 4800 })]],
    ]),
  ).get("2026-11-07");
  const nmOut = buildWonderland1188TachiaraiScoreByDate(
    beforeNmDates,
    [1],
    new Map([
      ["2026-11-03", [createRow("マイジャグラーV", "2026-11-03", 1724, { diff: -1800, games: 5200 })]],
      ["2026-11-04", [createRow("マイジャグラーV", "2026-11-04", 1724, { diff: -900, games: 4800 })]],
    ]),
  ).get("2026-11-04");
  assert.equal(
    evOut.get(buildWonderland1188TachiaraiCandidateKey("マイジャグラーV", "1724")),
    nmOut.get(buildWonderland1188TachiaraiCandidateKey("マイジャグラーV", "1724")),
  );

  // 5. calculateWonderland1188TachiaraiHuntScore の両context形式サポート
  assert.equal(
    calculateWonderland1188TachiaraiHuntScore(
      { machineName: "L東京喰種", slotNumber: "1401" },
      { wonderland1188TachiaraiScoreByCandidateKey: fixedOut },
    ),
    s1401,
  );
  assert.equal(
    calculateWonderland1188TachiaraiHuntScore(
      { machineName: "L東京喰種", slotNumber: "1401" },
      { baseDate: d1, wonderland1188TachiaraiScoreByDate: new Map([[d1, fixedOut]]) },
    ),
    s1401,
  );
  assert.equal(
    calculateWonderland1188TachiaraiHuntScore({ machineName: "L東京喰種", slotNumber: "1401" }, {}),
    null,
  );
});

test("14暦日超空白リセット（26/09/02→09/20の18暦日空白）・真の移設自動検知(overlap<0.5) vs 居座り減台保護・明示リセット日を検証する", () => {
  // 1. 14暦日超空白リセット（2026-09-02 → 2026-09-20 = 18暦日差 > 14 で完全遮断）
  const gapRows = [];
  for (const d of ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    gapRows.push(
      createRow("ネオアイムジャグラーEX", d, 1601, { diff: -2500, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 1602, { diff: 2500, games: 6000, bb: 30, rb: 18 }),
    );
  }
  gapRows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-20", 1601, { diff: 2200, games: 5500, bb: 28, rb: 15 }),
    createRow("ネオアイムジャグラーEX", "2026-09-20", 1602, { diff: -1800, games: 5500, bb: 10, rb: 22 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "ワンダーランド1188大刀洗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-20");
  assert.ok(postGapSnap);
  assert.equal(postGapSnap.rows[0].slotNumber, "1602");
  assert.equal(postGapSnap.rows[1].slotNumber, "1601");

  // 2. 厳密大なり判定（ちょうど14暦日差は維持、15暦日差はリセット）
  const exact14Map = new Map([
    [
      "2026-10-01",
      [
        createRow("ネオアイムジャグラーEX", "2026-10-01", 1601, { diff: -4000, games: 6000 }),
        createRow("ネオアイムジャグラーEX", "2026-10-01", 1602, { diff: 3500, games: 6000 }),
      ],
    ],
    [
      "2026-10-15", // gap = 14 -> 維持
      [
        createRow("ネオアイムジャグラーEX", "2026-10-15", 1601, { diff: 300, games: 3000 }),
        createRow("ネオアイムジャグラーEX", "2026-10-15", 1602, { diff: -300, games: 3000 }),
      ],
    ],
  ]);
  const s14 = buildWonderland1188TachiaraiScoreByDate(["2026-10-01", "2026-10-15"], [1], exact14Map).get(
    "2026-10-15",
  );
  assert.ok(
    s14.get(buildWonderland1188TachiaraiCandidateKey("ネオアイムジャグラーEX", "1601")) >
      s14.get(buildWonderland1188TachiaraiCandidateKey("ネオアイムジャグラーEX", "1602")),
    "ちょうど14暦日差では過去履歴が維持されること",
  );

  const gap15Map = new Map([
    ["2026-10-01", exact14Map.get("2026-10-01")],
    ["2026-10-16", exact14Map.get("2026-10-15").map((r) => ({ ...r, target_date: "2026-10-16" }))],
  ]);
  const s15 = buildWonderland1188TachiaraiScoreByDate(["2026-10-01", "2026-10-16"], [1], gap15Map).get(
    "2026-10-16",
  );
  assert.ok(
    s15.get(buildWonderland1188TachiaraiCandidateKey("ネオアイムジャグラーEX", "1602")) >
      s15.get(buildWonderland1188TachiaraiCandidateKey("ネオアイムジャグラーEX", "1601")),
    "15暦日差では過去履歴が完全遮断されること",
  );

  // 3. 真の移設自動検知（overlap = |prev∩cur| / min(|prev|, |cur|) < 0.5）で履歴リセット
  const relocRows = [];
  for (const d of ["2026-12-04", "2026-12-05", "2026-12-06", "2026-12-07"]) {
    relocRows.push(
      createRow("スマスロ ミリオンゴッド", d, 1430, { diff: -4500, games: 6000 }),
      createRow("スマスロ ミリオンゴッド", d, 1431, { diff: 1500, games: 5500 }),
      createRow("スマスロ ミリオンゴッド", d, 1432, { diff: 1200, games: 5500 }),
      createRow("スマスロ ミリオンゴッド", d, 1433, { diff: 1000, games: 5500 }),
    );
  }
  // 翌日、4台中1台のみ一致（overlap = 1/4 = 0.25 < 0.5）→ 真の移設リセット
  relocRows.push(
    createRow("スマスロ ミリオンゴッド", "2026-12-08", 1430, { diff: 2800, games: 5500 }),
    createRow("スマスロ ミリオンゴッド", "2026-12-08", 2135, { diff: -2200, games: 5500 }),
    createRow("スマスロ ミリオンゴッド", "2026-12-08", 2136, { diff: 200, games: 5000 }),
    createRow("スマスロ ミリオンゴッド", "2026-12-08", 2137, { diff: -200, games: 5000 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(relocRows, relocRows, "ワンダーランド1188大刀洗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-12-08");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "2135");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "1430");

  // 4. 居座り減台保護（マイジャグラーV 45→12台相当：Jaccard=0.27<0.5だが残存台 overlap = 12/12 = 1.0 → 履歴保護！）
  const subsetDates = ["2026-12-01", "2026-12-02", "2026-12-03"];
  const subsetMap = new Map();
  const prevSlots = Array.from({ length: 45 }, (_, i) => 1700 + i);
  const curSlots = Array.from({ length: 12 }, (_, i) => 1724 + i);
  for (const d of ["2026-12-01", "2026-12-02"]) {
    subsetMap.set(
      d,
      prevSlots.map((slot) =>
        createRow("マイジャグラーV", d, slot, {
          diff: slot === 1724 ? -3000 : slot === 1725 ? 2500 : 0,
          games: 5500,
        }),
      ),
    );
  }
  subsetMap.set(
    "2026-12-03",
    curSlots.map((slot) =>
      createRow("マイジャグラーV", "2026-12-03", slot, {
        diff: slot === 1724 ? 200 : slot === 1725 ? -200 : 0,
        games: 4000,
      }),
    ),
  );
  const subsetOut = buildWonderland1188TachiaraiScoreByDate(subsetDates, [2], subsetMap).get("2026-12-03");
  const sub1724 = subsetOut.get(buildWonderland1188TachiaraiCandidateKey("マイジャグラーV", "1724"));
  const sub1725 = subsetOut.get(buildWonderland1188TachiaraiCandidateKey("マイジャグラーV", "1725"));
  assert.ok(
    sub1724 > sub1725,
    `居座り減台（overlap=1.0）は履歴を保護し1724(${sub1724}) > 1725(${sub1725})となること`,
  );

  // 5. 明示 resetHistoryDates
  const resetDates = ["2026-09-01", "2026-09-02", "2026-09-03"];
  const resetMap = new Map([
    ["2026-09-01", [createRow("マイジャグラーV", "2026-09-01", 1724, { diff: -3000, games: 5500 })]],
    ["2026-09-02", [createRow("マイジャグラーV", "2026-09-02", 1724, { diff: -2000, games: 5500 })]],
    ["2026-09-03", [createRow("マイジャグラーV", "2026-09-03", 1724, { diff: 800, games: 5000 })]],
  ]);
  const withExplicitReset = buildWonderland1188TachiaraiScoreByDate(
    resetDates,
    [2],
    resetMap,
    { resetHistoryDates: ["2026-09-03"] },
  ).get("2026-09-03");
  const singleOnly = buildWonderland1188TachiaraiScoreByDate(
    ["2026-09-03"],
    [0],
    new Map([["2026-09-03", resetMap.get("2026-09-03")]]),
  ).get("2026-09-03");
  assert.deepEqual(withExplicitReset, singleOnly);
});

test("単機種==全機種一括・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 7, 15); // 2026-08-15

  for (let day = 0; day < 110; day += 1) {
    // 月初定例店休を模擬（28日ごとに1日休み）
    if (day > 0 && day % 28 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 108;
    const isTargetNext = day === 109;

    jugRows.push(
      createRow("マイジャグラーV", d, 1724, {
        diff: isTargetPrev ? -1950 : isTargetNext ? 2600 : -460,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 17,
        rb: isTargetPrev ? 21 : isTargetNext ? 23 : 16,
      }),
      createRow("マイジャグラーV", d, 1725, {
        diff: isTargetPrev ? -1850 : isTargetNext ? 1400 : -450,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 20 : isTargetNext ? 19 : 16,
      }),
      createRow("マイジャグラーV", d, 1726, {
        diff: isTargetNext ? -800 : 1200,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("L東京喰種", d, 1401, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : -720,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("L東京喰種", d, 1402, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : -320,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("L東京喰種", d, 1403, {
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
    "ワンダーランド1188大刀洗店",
    "",
    "minrepo",
    {
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );

  // 1. 僅差の1724が1725を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(targetJug[0].slotNumber, "1724");
  assert.equal(targetJug[1].slotNumber, "1725");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "ワンダーランド1188大刀洗店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "ワンダーランド1188大刀洗店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  for (const [mname, sSnaps] of [
    ["マイジャグラーV", singleJugSnaps],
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
    "ワンダーランド1188大刀洗店",
    WONDERLAND_1188_TACHIARAI_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "ワンダーランド1188大刀洗店", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：1・8のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [1, 8],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [1, 8],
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

test("ローカルR2実データが存在する場合、全82機種認識と主力18機種公式集計の完全一致を照合する", (t) => {
  const localCacheDir =
    "C:/Users/USER/AppData/Local/Temp/suzaku_loop/store-0026a641ead1/r2_cache";
  const storeMetaPath = path.join(localCacheDir, "store-0026a641ead1.json");
  if (!fs.existsSync(storeMetaPath)) {
    t.skip("ローカルR2キャッシュ未配置のためスキップ");
    return;
  }

  const storeMeta = JSON.parse(fs.readFileSync(storeMetaPath, "utf8"));
  assert.equal(storeMeta.machines.length, 82);
  for (const m of storeMeta.machines) {
    assert.equal(
      isHuntScoreTargetMachine(m.machineName, "ワンダーランド1188大刀洗店"),
      true,
      `R2実データの ${m.machineName} が対象機種として認識されること`,
    );
  }

  // 主力代表機種（マイジャグラーV・L東京喰種）で公式集計エンジン実測値と完全一致照合
  const checkMachines = ["マイジャグラーV", "L東京喰種"];
  const rows = [];
  for (const m of storeMeta.machines) {
    if (!checkMachines.includes(m.machineName)) continue;
    const md = JSON.parse(fs.readFileSync(path.join(localCacheDir, m.dataFile), "utf8"));
    for (const r of md.records) {
      if (r.target_date < "2027-01-01") {
        rows.push(r);
      }
    }
  }
  const snaps = buildHuntScoreSnapshots(rows, rows, "ワンダーランド1188大刀洗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const det = buildHuntScoreBacktestDetail(snaps, {
    periodMode: "range",
    startDate: "2026-01-20",
    endDate: "2026-12-30",
    machineNames: checkMachines,
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [1, 8],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const evSummaries = det.breakdowns.find((b) => b.key === "eventTotal").summaries;
  const myV = evSummaries.find((s) => s.machineName === "マイジャグラーV");
  const ghoul = evSummaries.find((s) => s.machineName === "L東京喰種");
  assert.equal(myV.actualRowCount, 71);
  assert.equal(myV.gamesTotal, 535151);
  assert.equal(myV.differenceTotal, 68018);
  assert.equal(ghoul.actualRowCount, 72);
  assert.equal(ghoul.gamesTotal, 519637);
  assert.equal(ghoul.differenceTotal, 118901);
});
