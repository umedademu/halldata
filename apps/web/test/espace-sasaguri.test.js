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
  ESPACE_SASAGURI_GAP_RESET_DAYS,
  ESPACE_SASAGURI_HISTORY_WINDOW_DAYS,
  ESPACE_SASAGURI_LOGIC_KEY,
  ESPACE_SASAGURI_LOGIC_NAME,
  ESPACE_SASAGURI_WINDOW_DAYS,
  buildEspaceSasaguriCandidateKey,
  buildEspaceSasaguriScoreByDate,
  calculateEspaceSasaguriHuntScore,
  computeEspaceSasaguriSlotScore,
} from "../lib/store-common-logics/espace-sasaguri.js";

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

test("Eスペース篠栗店の既定ロジック設定・表記揺れ・主力18＋旧期未解決12機種の対象認識・apark互換・キャッシュ版数を確認する", () => {
  for (const name of [
    "Eスペース篠栗店",
    "Eスペース篠栗",
    "Ｅスペース篠栗店",
    "Ｅスペース篠栗",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), ESPACE_SASAGURI_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("Eスペース篠栗店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "espace-sasaguri");
  assert.equal(storeConfig.defaultLogicKey, ESPACE_SASAGURI_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(ESPACE_SASAGURI_GAP_RESET_DAYS, 14);
  assert.ok(HUNT_SCORE_CACHE_VERSION >= 25);

  const detail = getHuntScoreLogicDetail(ESPACE_SASAGURI_LOGIC_KEY);
  assert.equal(detail.key, ESPACE_SASAGURI_LOGIC_KEY);
  assert.equal(detail.name, ESPACE_SASAGURI_LOGIC_NAME);
  assert.equal(detail.windowDays, ESPACE_SASAGURI_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, ESPACE_SASAGURI_HISTORY_WINDOW_DAYS);

  // 既存の汎用 apark 定義はテスト互換のため維持されていること
  const legacyApark = getHuntScoreLogicDetail("apark");
  assert.equal(legacyApark.key, "apark");
  assert.equal(legacyApark.name, "Aパーク春日式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === ESPACE_SASAGURI_LOGIC_KEY &&
        option.name === ESPACE_SASAGURI_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark"));

  // 主力18機種＋旧期未解決12機種すべてが対象機種として認識されること
  const targetMachines = [
    // 主力18機種
    "マイジャグラーV",
    "ネオアイムジャグラーEX",
    "SアイムジャグラーＥＸ",
    "ゴーゴージャグラー３",
    "ファンキージャグラー２ＫＴ",
    "ハッピージャグラーＶＩＩＩ",
    "スマスロモンキーターンV",
    "L東京喰種",
    "L戦国乙女5 業火を穿つ宿焔の双刃",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "Lスマスロ北斗の拳",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "スマスロ ゴッドイーター リザレクション",
    "沖ドキ！ＧＯＬＤ-30",
    "スマスロ 沖ドキ!DUO アンコール",
    "ドラゴンハナハナ～閃光～",
    "スターハナハナ",
    "スマスロ ハナビ",
    // 旧期未解決12機種
    "ファミスタ回胴版！！",
    "パチスロハイパーラッシュ",
    "もっと！クレアの秘宝伝　女神の歌声と太陽の子供達",
    "桃太郎電鉄～パチスロも定番！～",
    "L聖闘士星矢 海皇覚醒 CUSTOM EDITION",
    "L主役は銭形４",
    "てぃだどんどん",
    "S台数あわせ",
    "スマート沖スロ 超華祭",
    "L緑ドンVIVA南米情熱編",
    "L ToLOVEるダークネスS 6",
    "L南国育ち",
  ];
  for (const machineName of targetMachines) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "Eスペース篠栗店"),
      true,
      `${machineName} がEスペース篠栗店の対象機種として認識されること`,
    );
  }

  // 機種別個別評価の自動既定適用は0件（店舗共通1本運用）であること
  const meSettings = buildStoreMachineEvaluationSettings(
    "Eスペース篠栗店",
    ["スマスロモンキーターンV", "L東京喰種", "マイジャグラーV"],
    {},
  );
  for (const setting of meSettings) {
    assert.equal(setting.logicKey, "");
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("スマスロモンキーターンV", "2026-12-04", 260, { diff: -2800, games: 4200, bb: 8, rb: 4 }),
    createRow("スマスロモンキーターンV", "2026-12-05", 260, { diff: -1900, games: 3900, bb: 10, rb: 3 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(
    sampleRows,
    sampleRows,
    "Eスペース篠栗店",
    "",
    "minrepo",
  );
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "Eスペース篠栗店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("1日・3日・7日ベイズ平滑化凹み率＋未勝利継続日数・ボラ正規化・カンスト0%・固定台番/特定日ゼロ加点を検証する", () => {
  // 1. 履歴0件は中立50.0、極端な大凹みでも上限99.0（100点カンスト0.0%）
  assert.equal(computeEspaceSasaguriSlotScore([], 1.0), 50.0);
  const extremeHist = Array.from({ length: 14 }, () => ({ diff: -9000, games: 6000 }));
  const extremeScore = computeEspaceSasaguriSlotScore(extremeHist, 1.0);
  assert.ok(extremeScore <= 99.0 && extremeScore > 88.0, `極端凹みも<=99.0: ${extremeScore}`);

  // 2. 直近1〜3日連続凹み＆未勝利継続台が、直近プラス済みの台や軽凹み台を大きく上回ること
  const deepShortDown = [
    { diff: -2200, games: 3500 },
    { diff: -1800, games: 3200 },
    { diff: -1600, games: 3000 },
    { diff: -900, games: 2800 },
    { diff: -700, games: 2600 },
    { diff: -500, games: 2400 },
    { diff: -400, games: 2200 },
  ];
  const recentWin = [
    { diff: 2400, games: 3500 },
    { diff: -1800, games: 3200 },
    { diff: -1600, games: 3000 },
    { diff: -900, games: 2800 },
    { diff: -700, games: 2600 },
    { diff: -500, games: 2400 },
    { diff: -400, games: 2200 },
  ];
  const mildDown = [
    { diff: -300, games: 3500 },
    { diff: -200, games: 3200 },
    { diff: -200, games: 3000 },
    { diff: 200, games: 2800 },
    { diff: -100, games: 2600 },
    { diff: 100, games: 2400 },
    { diff: -100, games: 2200 },
  ];
  const sDeep = computeEspaceSasaguriSlotScore(deepShortDown, 1.0);
  const sWin = computeEspaceSasaguriSlotScore(recentWin, 1.0);
  const sMild = computeEspaceSasaguriSlotScore(mildDown, 1.0);
  assert.ok(sDeep > sMild && sMild > sWin, `deep(${sDeep}) > mild(${sMild}) > recentWin(${sWin})`);

  // 3. ボラティリティ正規化（差枚2倍かつボラ2倍で完全同点）
  const doubledHist = deepShortDown.map((h) => ({ diff: h.diff * 2, games: h.games }));
  assert.equal(
    computeEspaceSasaguriSlotScore(deepShortDown, 1.0),
    computeEspaceSasaguriSlotScore(doubledHist, 2.0),
  );

  // 4. 固定台番優遇ゼロ（同一履歴なら台番が違っても完全同点）
  const d0 = "2026-11-04";
  const d1 = "2026-11-05";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("スマスロモンキーターンV", d0, 260, { diff: -2400, games: 3200 }),
        createRow("スマスロモンキーターンV", d0, 265, { diff: -2400, games: 3200 }),
      ],
    ],
    [
      d1,
      [
        createRow("スマスロモンキーターンV", d1, 260, { diff: -1500, games: 3100 }),
        createRow("スマスロモンキーターンV", d1, 265, { diff: -1500, games: 3100 }),
      ],
    ],
  ]);
  const fixedOut = buildEspaceSasaguriScoreByDate([d0, d1], [1], fixedMap).get(d1);
  const s260 = fixedOut.get(buildEspaceSasaguriCandidateKey("スマスロモンキーターンV", "260"));
  const s265 = fixedOut.get(buildEspaceSasaguriCandidateKey("スマスロモンキーターンV", "265"));
  assert.equal(s260, s265);

  // 5. 特定日直接加点ゼロ（翌日毎月6日の前日 vs 通常日の前日で完全同点）
  const evOut = buildEspaceSasaguriScoreByDate(
    ["2026-11-04", "2026-11-05"], // 翌日11/06＝毎月6日
    [1],
    new Map([
      ["2026-11-04", [createRow("L東京喰種", "2026-11-04", 280, { diff: -2200, games: 3600 })]],
      ["2026-11-05", [createRow("L東京喰種", "2026-11-05", 280, { diff: -1300, games: 3400 })]],
    ]),
  ).get("2026-11-05");
  const nmOut = buildEspaceSasaguriScoreByDate(
    ["2026-11-02", "2026-11-03"], // 翌日11/04＝通常日
    [1],
    new Map([
      ["2026-11-02", [createRow("L東京喰種", "2026-11-02", 280, { diff: -2200, games: 3600 })]],
      ["2026-11-03", [createRow("L東京喰種", "2026-11-03", 280, { diff: -1300, games: 3400 })]],
    ]),
  ).get("2026-11-03");
  assert.equal(
    evOut.get(buildEspaceSasaguriCandidateKey("L東京喰種", "280")),
    nmOut.get(buildEspaceSasaguriCandidateKey("L東京喰種", "280")),
  );

  // 6. calculateEspaceSasaguriHuntScore の両context形式サポート
  assert.equal(
    calculateEspaceSasaguriHuntScore(
      { machineName: "スマスロモンキーターンV", slotNumber: "260" },
      { espaceSasaguriScoreByCandidateKey: fixedOut },
    ),
    s260,
  );
  assert.equal(
    calculateEspaceSasaguriHuntScore(
      { machineName: "スマスロモンキーターンV", slotNumber: "260" },
      { baseDate: d1, espaceSasaguriScoreByDate: new Map([[d1, fixedOut]]) },
    ),
    s260,
  );
  assert.equal(
    calculateEspaceSasaguriHuntScore({ machineName: "スマスロモンキーターンV", slotNumber: "260" }, {}),
    null,
  );
});

test("14暦日超空白リセット（26/06/28→09/21の85暦日空白）・真の移設自動検知(overlap<0.5) vs 居座り減台保護・明示リセット日を検証する", () => {
  // 1. 85暦日空白リセット（2026-06-28 → 2026-09-21 = 85暦日差 > 14 で完全遮断）
  const gapRows = [];
  for (const d of ["2026-06-24", "2026-06-25", "2026-06-26", "2026-06-27", "2026-06-28"]) {
    gapRows.push(
      createRow("マイジャグラーV", d, 220, { diff: -2200, games: 4000, bb: 8, rb: 10 }),
      createRow("マイジャグラーV", d, 221, { diff: 2100, games: 4000, bb: 22, rb: 15 }),
    );
  }
  gapRows.push(
    createRow("マイジャグラーV", "2026-09-21", 220, { diff: 1800, games: 3500, bb: 18, rb: 12 }),
    createRow("マイジャグラーV", "2026-09-21", 221, { diff: -1600, games: 3500, bb: 7, rb: 10 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "Eスペース篠栗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-21");
  assert.ok(postGapSnap);
  assert.equal(postGapSnap.rows[0].slotNumber, "221");
  assert.equal(postGapSnap.rows[1].slotNumber, "220");

  // 2. 厳密大なり判定（ちょうど14暦日差は維持、15暦日差はリセット）
  const exact14Map = new Map([
    [
      "2026-10-01",
      [
        createRow("マイジャグラーV", "2026-10-01", 220, { diff: -4200, games: 5000 }),
        createRow("マイジャグラーV", "2026-10-01", 221, { diff: 3800, games: 5000 }),
      ],
    ],
    [
      "2026-10-15", // gap = 14 -> 維持
      [
        createRow("マイジャグラーV", "2026-10-15", 220, { diff: 150, games: 2500 }),
        createRow("マイジャグラーV", "2026-10-15", 221, { diff: -150, games: 2500 }),
      ],
    ],
  ]);
  const s14 = buildEspaceSasaguriScoreByDate(["2026-10-01", "2026-10-15"], [1], exact14Map).get(
    "2026-10-15",
  );
  assert.ok(
    s14.get(buildEspaceSasaguriCandidateKey("マイジャグラーV", "220")) >
      s14.get(buildEspaceSasaguriCandidateKey("マイジャグラーV", "221")),
    "ちょうど14暦日差では過去履歴が維持されること",
  );

  const gap15Map = new Map([
    ["2026-10-01", exact14Map.get("2026-10-01")],
    ["2026-10-16", exact14Map.get("2026-10-15").map((r) => ({ ...r, target_date: "2026-10-16" }))],
  ]);
  const s15 = buildEspaceSasaguriScoreByDate(["2026-10-01", "2026-10-16"], [1], gap15Map).get(
    "2026-10-16",
  );
  assert.ok(
    s15.get(buildEspaceSasaguriCandidateKey("マイジャグラーV", "221")) >
      s15.get(buildEspaceSasaguriCandidateKey("マイジャグラーV", "220")),
    "15暦日差では過去履歴が完全遮断されること",
  );

  // 3. 真の移設自動検知（overlap = |prev∩cur| / min(|prev|, |cur|) < 0.5）で履歴リセット
  const relocRows = [];
  for (const d of ["2026-12-19", "2026-12-20", "2026-12-21", "2026-12-22"]) {
    relocRows.push(
      createRow("L東京喰種", d, 270, { diff: -4200, games: 4800 }),
      createRow("L東京喰種", d, 271, { diff: 1600, games: 4500 }),
      createRow("L東京喰種", d, 272, { diff: 1400, games: 4500 }),
      createRow("L東京喰種", d, 273, { diff: 1200, games: 4500 }),
    );
  }
  // 翌日、4台中1台のみ一致（overlap = 1/4 = 0.25 < 0.5）→ 真の移設リセット
  relocRows.push(
    createRow("L東京喰種", "2026-12-23", 270, { diff: 2600, games: 4500 }),
    createRow("L東京喰種", "2026-12-23", 310, { diff: -2400, games: 4500 }),
    createRow("L東京喰種", "2026-12-23", 311, { diff: 200, games: 4000 }),
    createRow("L東京喰種", "2026-12-23", 312, { diff: -200, games: 4000 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(relocRows, relocRows, "Eスペース篠栗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-12-23");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "310");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "270");

  // 4. 居座り減台保護（23→6台相当：残存台 overlap = 6/6 = 1.0 → 履歴保護！）
  const subsetDates = ["2026-11-01", "2026-11-02", "2026-11-03"];
  const subsetMap = new Map();
  const prevSlots = Array.from({ length: 23 }, (_, i) => 220 + i);
  const curSlots = Array.from({ length: 6 }, (_, i) => 225 + i);
  for (const d of ["2026-11-01", "2026-11-02"]) {
    subsetMap.set(
      d,
      prevSlots.map((slot) =>
        createRow("SアイムジャグラーＥＸ", d, slot, {
          diff: slot === 225 ? -3200 : slot === 226 ? 2600 : 0,
          games: 4200,
        }),
      ),
    );
  }
  subsetMap.set(
    "2026-11-03",
    curSlots.map((slot) =>
      createRow("SアイムジャグラーＥＸ", "2026-11-03", slot, {
        diff: slot === 225 ? 150 : slot === 226 ? -150 : 0,
        games: 3000,
      }),
    ),
  );
  const subsetOut = buildEspaceSasaguriScoreByDate(subsetDates, [2], subsetMap).get("2026-11-03");
  const sub225 = subsetOut.get(buildEspaceSasaguriCandidateKey("SアイムジャグラーＥＸ", "225"));
  const sub226 = subsetOut.get(buildEspaceSasaguriCandidateKey("SアイムジャグラーＥＸ", "226"));
  assert.ok(
    sub225 > sub226,
    `居座り減台（overlap=1.0）は履歴を保護し225(${sub225}) > 226(${sub226})となること`,
  );

  // 5. 明示 resetHistoryDates
  const resetDates = ["2026-10-01", "2026-10-02", "2026-10-03"];
  const resetMap = new Map([
    ["2026-10-01", [createRow("マイジャグラーV", "2026-10-01", 220, { diff: -2800, games: 4000 })]],
    ["2026-10-02", [createRow("マイジャグラーV", "2026-10-02", 220, { diff: -1800, games: 4000 })]],
    ["2026-10-03", [createRow("マイジャグラーV", "2026-10-03", 220, { diff: 600, games: 3500 })]],
  ]);
  const withExplicitReset = buildEspaceSasaguriScoreByDate(
    resetDates,
    [2],
    resetMap,
    { resetHistoryDates: ["2026-10-03"] },
  ).get("2026-10-03");
  const singleOnly = buildEspaceSasaguriScoreByDate(
    ["2026-10-03"],
    [0],
    new Map([["2026-10-03", resetMap.get("2026-10-03")]]),
  ).get("2026-10-03");
  assert.deepEqual(withExplicitReset, singleOnly);
});

test("単機種==全機種一括・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 8, 21); // 2026-09-21

  for (let day = 0; day < 102; day += 1) {
    // 定例店休を模擬（30日ごとに1日休み）
    if (day > 0 && day % 30 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 100;
    const isTargetNext = day === 101;

    jugRows.push(
      createRow("マイジャグラーV", d, 220, {
        diff: isTargetPrev ? -1850 : isTargetNext ? 2100 : -460,
        games: 3400,
        bb: isTargetPrev ? 8 : isTargetNext ? 20 : 11,
        rb: isTargetPrev ? 11 : isTargetNext ? 15 : 10,
      }),
      createRow("マイジャグラーV", d, 221, {
        diff: isTargetPrev ? -1750 : isTargetNext ? 1200 : -450,
        games: 3400,
        bb: isTargetPrev ? 8 : isTargetNext ? 16 : 11,
        rb: isTargetPrev ? 10 : isTargetNext ? 12 : 10,
      }),
      createRow("マイジャグラーV", d, 222, {
        diff: isTargetNext ? -700 : 1100,
        games: 3800,
        bb: 18,
        rb: 11,
      }),
    );

    if (day >= 4) {
      atRows.push(
        createRow("スマスロモンキーターンV", d, 260, {
          diff: isTargetPrev ? -3200 : isTargetNext ? 4600 : -680,
          games: 3200,
          bb: 12,
          rb: 5,
        }),
        createRow("スマスロモンキーターンV", d, 261, {
          diff: isTargetPrev ? -1400 : isTargetNext ? 1500 : -320,
          games: 3100,
          bb: 16,
          rb: 6,
        }),
        createRow("スマスロモンキーターンV", d, 262, {
          diff: isTargetNext ? -1500 : 1900,
          games: 3500,
          bb: 24,
          rb: 8,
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
    "Eスペース篠栗店",
    "",
    "minrepo",
    {
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );

  // 1. 僅差の220が221を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(targetJug[0].slotNumber, "220");
  assert.equal(targetJug[1].slotNumber, "221");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 99));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "Eスペース篠栗店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "Eスペース篠栗店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  for (const [mname, sSnaps] of [
    ["マイジャグラーV", singleJugSnaps],
    ["スマスロモンキーターンV", singleAtSnaps],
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
    "Eスペース篠栗店",
    ESPACE_SASAGURI_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "Eスペース篠栗店", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（6のつく日・毎月6日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["マイジャグラーV", "スマスロモンキーターンV"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [6],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: allDates[0],
    endDate: lastDate,
    machineNames: ["マイジャグラーV", "スマスロモンキーターンV"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [6],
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

test("ローカルR2実データが存在する場合、全96機種認識と主力代表機種の公式集計完全一致を照合する", (t) => {
  const localCacheDir =
    "C:/Users/USER/AppData/Local/Temp/suzaku_loop/store-75ed16b7ffe9/r2_cache";
  const storeMetaPath = path.join(localCacheDir, "store.json");
  if (!fs.existsSync(storeMetaPath)) {
    t.skip("ローカルR2キャッシュ未配置のためスキップ");
    return;
  }

  const storeMeta = JSON.parse(fs.readFileSync(storeMetaPath, "utf8"));
  assert.equal(storeMeta.machines.length, 96);
  for (const m of storeMeta.machines) {
    assert.equal(
      isHuntScoreTargetMachine(m.machineName, "Eスペース篠栗店"),
      true,
      `R2実データの ${m.machineName} が対象機種として認識されること`,
    );
  }

  // 主力代表機種（スマスロモンキーターンV・L東京喰種・マイジャグラーV）で公式集計エンジン実測値と完全一致照合
  const checkMachines = ["スマスロモンキーターンV", "L東京喰種", "マイジャグラーV"];
  const rows = [];
  for (const m of storeMeta.machines) {
    if (!checkMachines.includes(m.machineName)) continue;
    const fname = m.dataFile.replace(/\//g, "__");
    const md = JSON.parse(fs.readFileSync(path.join(localCacheDir, fname), "utf8"));
    for (const r of md.records) {
      if (r.target_date < "2027-01-01") {
        rows.push(r);
      }
    }
  }
  const snaps = buildHuntScoreSnapshots(rows, rows, "Eスペース篠栗店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  }).filter((s) => s.baseDate !== "2026-06-28");

  // 6のつく日（全46日）1位
  const detEv6 = buildHuntScoreBacktestDetail(snaps, {
    periodMode: "range",
    startDate: "2025-06-30",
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
    dayTails: [6],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const ev6Summaries = detEv6.breakdowns.find((b) => b.key === "eventTotal").summaries;
  const monkeyEv6 = ev6Summaries.find((s) => s.machineName === "スマスロモンキーターンV");
  const myVEv6 = ev6Summaries.find((s) => s.machineName === "マイジャグラーV");
  assert.equal(monkeyEv6.actualRowCount, 45);
  assert.equal(Number(monkeyEv6.payoutRate.toFixed(2)), 107.18);
  assert.equal(myVEv6.actualRowCount, 46);
  assert.equal(Number(myVEv6.payoutRate.toFixed(2)), 101.01);

  // 毎月6日（全15日）1位
  const detDay6 = buildHuntScoreBacktestDetail(snaps, {
    periodMode: "range",
    startDate: "2025-06-30",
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
    dayTails: [],
    monthDays: [6],
    zoro: "0",
    weekdays: [],
  });
  const day6Summaries = detDay6.breakdowns.find((b) => b.key === "eventTotal").summaries;
  const monkeyDay6 = day6Summaries.find((s) => s.machineName === "スマスロモンキーターンV");
  const ghoulDay6 = day6Summaries.find((s) => s.machineName === "L東京喰種");
  const myVDay6 = day6Summaries.find((s) => s.machineName === "マイジャグラーV");
  assert.equal(monkeyDay6.actualRowCount, 15);
  assert.equal(Number(monkeyDay6.payoutRate.toFixed(2)), 114.18);
  assert.equal(ghoulDay6.actualRowCount, 15);
  assert.equal(Number(ghoulDay6.payoutRate.toFixed(2)), 111.86);
  assert.equal(myVDay6.actualRowCount, 15);
  assert.equal(Number(myVDay6.payoutRate.toFixed(2)), 103.51);
});
