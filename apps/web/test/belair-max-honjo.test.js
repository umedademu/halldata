import test from "node:test";
import assert from "node:assert/strict";

import { buildHuntScoreBacktestDetail } from "../lib/hunt-backtest.js";
import { HUNT_SCORE_CACHE_VERSION } from "../lib/backtest-precompute.js";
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
  BELAIR_MAX_HONJO_GAP_RESET_DAYS,
  BELAIR_MAX_HONJO_HISTORY_WINDOW_DAYS,
  BELAIR_MAX_HONJO_LOGIC_KEY,
  BELAIR_MAX_HONJO_LOGIC_NAME,
  BELAIR_MAX_HONJO_WINDOW_DAYS,
  buildBelairMaxHonjoCandidateKey,
  buildBelairMaxHonjoScoreByDate,
  calculateBelairMaxHonjoHuntScore,
  classifyBelairMaxHonjoDayRegime,
  isBelairMaxHonjoRbMachine,
} from "../lib/store-common-logics/belair-max-honjo.js";

function createRow(
  machineName,
  targetDate,
  slotNumber,
  { diff, games, bb = 15, rb = 12, bonusDiff = undefined },
) {
  const row = {
    machine_name: machineName,
    target_date: targetDate,
    slot_number: String(slotNumber),
    difference_value: diff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
  };
  if (bonusDiff !== undefined) {
    row.bonus_difference_value = bonusDiff;
  }
  return row;
}

function addDays(baseDateStr, offsetDays) {
  const date = new Date(`${baseDateStr}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + offsetDays);
  return date.toISOString().slice(0, 10);
}

test("ベルエアMAX本城店の既定ロジック設定・表記揺れ・主力17＋旧期未解決17機種の対象認識・apark互換・キャッシュ版数・個別評価0件を確認する", () => {
  for (const name of [
    "ベルエアMAX本城店",
    "ベルエアMAX本城",
    "ベルエアＭＡＸ本城店",
    "ベルエアＭＡＸ本城",
    "ベルエアマックス本城店",
    "ベルエアマックス本城",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), BELAIR_MAX_HONJO_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("ベルエアMAX本城店");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "belair-max-honjo");
  assert.equal(storeConfig.defaultLogicKey, BELAIR_MAX_HONJO_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 10);
  assert.equal(BELAIR_MAX_HONJO_GAP_RESET_DAYS, 10);
  assert.ok(HUNT_SCORE_CACHE_VERSION >= 23);

  const detail = getHuntScoreLogicDetail(BELAIR_MAX_HONJO_LOGIC_KEY);
  assert.equal(detail.key, BELAIR_MAX_HONJO_LOGIC_KEY);
  assert.equal(detail.name, BELAIR_MAX_HONJO_LOGIC_NAME);
  assert.equal(detail.windowDays, BELAIR_MAX_HONJO_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, BELAIR_MAX_HONJO_HISTORY_WINDOW_DAYS);

  // 既存の汎用 apark 定義はテスト互換のため維持されていること
  const legacyApark = getHuntScoreLogicDetail("apark");
  assert.equal(legacyApark.key, "apark");
  assert.equal(legacyApark.name, "Aパーク春日式");

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === BELAIR_MAX_HONJO_LOGIC_KEY &&
        option.name === BELAIR_MAX_HONJO_LOGIC_NAME,
    ),
  );
  assert.ok(options.some((option) => option.key === "apark"));

  // 主力17機種＋旧期未解決17機種すべてが対象機種として認識されること
  const targetMachines = [
    // 主力17機種
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "ゴーゴージャグラー３",
    "ジャグラーガールズSS",
    "ハッピージャグラーＶＩＩＩ",
    "ファンキージャグラー２ＫＴ",
    "L東京喰種",
    "スマスロ ミリオンゴッド",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロ リコリス・リコイル",
    "スマスロ獣王",
    "スマスロモンキーターンV",
    "スマスロ北斗の拳 転生の章2",
    "スロット ソードアート・オンラインⅡ",
    "沖ドキ!ゴージャス 25Φ",
    "スマスロ 沖ドキ!DUO アンコール",
    "スマスロ タコスロ",
    // 旧期未解決17機種
    "Ｌとある禁書目録２Ｆ",
    "アニマルスロット ドッチ",
    "Ｓ禁煙バラエティ",
    "L範馬刃牙",
    "ＬＳリオエース２",
    "バラエティ",
    "ＬサンダーＶＨＡ",
    "LSブラックジャック",
    "LDUリミックスXR",
    "L絶対衝激IV",
    "スマスロ バベル",
    "L真・一騎当千",
    "ＬＢ／クレアの秘宝伝",
    "L絶対衝激～PLATONIC HEART～",
    "押忍！番長4",
    "L ULTRAMAN",
    "Lうしおととら 白面決戦",
  ];
  for (const machineName of targetMachines) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "ベルエアMAX本城店"),
      true,
      `${machineName} がベルエアMAX本城店の対象機種として認識されること`,
    );
  }

  // 個別機種評価や他店誤割当が存在しないこと
  const meSettings = buildStoreMachineEvaluationSettings(
    "ベルエアMAX本城店",
    ["ネオアイムジャグラーEX", "マイジャグラーV", "L東京喰種"],
    {},
  );
  for (const setting of meSettings) {
    assert.equal(setting.logicKey, "");
    assert.equal(setting.defaultLogicKey, "");
  }

  const sampleRows = [
    createRow("ネオアイムジャグラーEX", "2026-12-02", 481, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
    createRow("ネオアイムジャグラーEX", "2026-12-03", 481, { diff: 1600, games: 6100, bb: 26, rb: 23 }),
  ];
  const sampleSnaps = buildHuntScoreSnapshots(
    sampleRows,
    sampleRows,
    "ベルエアMAX本城店",
    "",
    "minrepo",
  );
  const decorated = decorateSnapshotsWithMachineEvaluation(sampleSnaps, meSettings, {
    storeName: "ベルエアMAX本城店",
    dateSpecificRanking: true,
  });
  for (const snap of decorated) {
    for (const row of snap.rows) {
      assert.equal(row.machineEvaluation ?? null, null);
      assert.equal(row.machineEvaluationDaySpecific ?? null, null);
    }
  }
});

test("RB系判定・3区分データ状態判定・7営業日ベイズ平滑化出玉率ワースト返済・100点カンスト0%・固定台番/特定日ゼロ加点を検証する", () => {
  // 1. RB系機種判定
  assert.equal(isBelairMaxHonjoRbMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isBelairMaxHonjoRbMachine("マイジャグラーV"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ゴーゴージャグラー３"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ジャグラーガールズSS"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ハッピージャグラーＶＩＩＩ"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ファンキージャグラー２ＫＴ"), true);
  assert.equal(isBelairMaxHonjoRbMachine("スマスロ タコスロ"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ＬサンダーＶＨＡ"), true);
  assert.equal(isBelairMaxHonjoRbMachine("ＬＢ／クレアの秘宝伝"), true);
  assert.equal(isBelairMaxHonjoRbMachine("L東京喰種"), false);
  assert.equal(isBelairMaxHonjoRbMachine("スマスロモンキーターンV"), false);
  assert.equal(isBelairMaxHonjoRbMachine("スマスロ北斗の拳 転生の章2"), false);
  assert.equal(isBelairMaxHonjoRbMachine("沖ドキ!ゴージャス 25Φ"), false);
  assert.equal(isBelairMaxHonjoRbMachine("スマスロ 沖ドキ!DUO アンコール"), false);

  // 2. データ状態判定（REAL / SIGN / ZERO）
  assert.equal(
    classifyBelairMaxHonjoDayRegime([
      createRow("マイジャグラーV", "2026-12-06", 536, { diff: -1200, games: 5500 }),
      createRow("マイジャグラーV", "2026-12-06", 537, { diff: 900, games: 5100 }),
    ]),
    "REAL",
  );
  assert.equal(
    classifyBelairMaxHonjoDayRegime([
      createRow("マイジャグラーV", "2026-12-15", 536, { diff: -1, games: 5500 }),
      createRow("マイジャグラーV", "2026-12-15", 537, { diff: 1, games: 5100 }),
      createRow("マイジャグラーV", "2026-12-15", 538, { diff: 0, games: 3100 }),
    ]),
    "SIGN",
  );
  assert.equal(
    classifyBelairMaxHonjoDayRegime([
      createRow("マイジャグラーV", "2026-12-28", 536, { diff: 0, games: 6500 }),
      createRow("マイジャグラーV", "2026-12-28", 537, { diff: 0, games: 7100 }),
    ]),
    "ZERO",
  );
  assert.equal(
    classifyBelairMaxHonjoDayRegime([
      createRow("マイジャグラーV", "2026-12-28", 536, { diff: 0, games: 0 }),
    ]),
    "REAL",
  );

  // 3. 7営業日ローリング出玉率（ちょうど8営業日目の大凹みは無視されること）＆100点カンスト0%
  const dates = Array.from({ length: 10 }, (_, i) => addDays("2026-11-01", i));
  const rowsByDate = new Map();
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    // 481: 8営業日前(i=2)に-10000の大凹みがあるが直近7営業日(i=3..9)は+100/日
    // 482: 直近7営業日(i=3..9)は-900/日（合計-6300）
    // 483: 直近7営業日(i=3..9)は+1200/日
    rowsByDate.set(d, [
      createRow("ネオアイムジャグラーEX", d, 481, {
        diff: i === 2 ? -10000 : 100,
        games: 5000,
        bb: 18,
        rb: 15,
      }),
      createRow("ネオアイムジャグラーEX", d, 482, {
        diff: i >= 3 ? -900 : 500,
        games: 5000,
        bb: 13,
        rb: 11,
      }),
      createRow("ネオアイムジャグラーEX", d, 483, {
        diff: 1200,
        games: 5000,
        bb: 26,
        rb: 20,
      }),
    ]);
  }
  const lastDate = dates.at(-1);
  const scored = buildBelairMaxHonjoScoreByDate(dates, [dates.length - 1], rowsByDate).get(lastDate);
  const s481 = scored.get(buildBelairMaxHonjoCandidateKey("ネオアイムジャグラーEX", "481"));
  const s482 = scored.get(buildBelairMaxHonjoCandidateKey("ネオアイムジャグラーEX", "482"));
  const s483 = scored.get(buildBelairMaxHonjoCandidateKey("ネオアイムジャグラーEX", "483"));

  assert.ok(s482 <= 99.9 && s482 > 75.0, `直近7営業日大凹み台が高得点かつ<=99.9: ${s482}`);
  assert.ok(s481 < 50.0, `8営業日前の大凹みは7営業日窓外のため除外されること: ${s481}`);
  assert.ok(s482 > s481 && s481 > s483, `順位整合: 482(${s482}) > 481(${s481}) > 483(${s483})`);

  // 4. 固定台番優遇ゼロ（同一履歴なら台番が違っても完全同点）
  const d0 = "2026-11-20";
  const fixedMap = new Map([
    [
      d0,
      [
        createRow("マイジャグラーV", d0, 536, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
        createRow("マイジャグラーV", d0, 545, { diff: -1800, games: 5200, bb: 10, rb: 19 }),
      ],
    ],
  ]);
  const fixedOut = buildBelairMaxHonjoScoreByDate([d0], [0], fixedMap).get(d0);
  const s536 = fixedOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "536"));
  const s545 = fixedOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "545"));
  assert.equal(s536, s545);

  // 5. 特定日直接加点ゼロ（翌日3/9のつく日の前日 vs 通常日の前日で完全同点）
  const beforeEv = "2026-11-08"; // 翌日11/09＝9のつく日
  const beforeNm = "2026-11-04"; // 翌日11/05＝通常日
  const evOut = buildBelairMaxHonjoScoreByDate(
    [beforeEv],
    [0],
    new Map([[beforeEv, [createRow("マイジャグラーV", beforeEv, 536, { diff: -1600, games: 4800 })]]]),
  ).get(beforeEv);
  const nmOut = buildBelairMaxHonjoScoreByDate(
    [beforeNm],
    [0],
    new Map([[beforeNm, [createRow("マイジャグラーV", beforeNm, 536, { diff: -1600, games: 4800 })]]]),
  ).get(beforeNm);
  assert.equal(
    evOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "536")),
    nmOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "536")),
  );

  // 6. calculateBelairMaxHonjoHuntScore の両context形式サポート
  assert.equal(
    calculateBelairMaxHonjoHuntScore(
      { machineName: "マイジャグラーV", slotNumber: "536" },
      { belairMaxHonjoScoreByCandidateKey: fixedOut },
    ),
    s536,
  );
  assert.equal(
    calculateBelairMaxHonjoHuntScore(
      { machineName: "マイジャグラーV", slotNumber: "536" },
      { baseDate: d0, belairMaxHonjoScoreByDate: new Map([[d0, fixedOut]]) },
    ),
    s536,
  );
  assert.equal(
    calculateBelairMaxHonjoHuntScore({ machineName: "マイジャグラーV", slotNumber: "536" }, {}),
    null,
  );
});

test("10暦日超空白リセット（26/09/02→09/16の14暦日空白）・真の移設検知(overlap<0.5)と居座り減台保護・台番不在停止・明示リセット日を検証する", () => {
  // 1. 10暦日超空白リセット（2026-09-02 → 2026-09-16 = ちょうど14暦日差 > 10 で完全遮断）
  const gapRows = [];
  for (const d of ["2026-08-29", "2026-08-30", "2026-08-31", "2026-09-01", "2026-09-02"]) {
    gapRows.push(
      createRow("ネオアイムジャグラーEX", d, 481, { diff: -2500, games: 6000, bb: 8, rb: 16 }),
      createRow("ネオアイムジャグラーEX", d, 482, { diff: 2500, games: 6000, bb: 30, rb: 18 }),
    );
  }
  gapRows.push(
    createRow("ネオアイムジャグラーEX", "2026-09-16", 481, { diff: 2200, games: 5500, bb: 28, rb: 15 }),
    createRow("ネオアイムジャグラーEX", "2026-09-16", 482, { diff: -1800, games: 5500, bb: 10, rb: 22 }),
  );
  const gapSnaps = buildHuntScoreSnapshots(gapRows, gapRows, "ベルエアMAX本城店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const postGapSnap = gapSnaps.find((s) => s.baseDate === "2026-09-16");
  assert.ok(postGapSnap);
  assert.equal(postGapSnap.rows[0].slotNumber, "482");
  assert.equal(postGapSnap.rows[1].slotNumber, "481");

  // 2. 厳密大なり判定（ちょうど10暦日差は維持、11暦日差はリセット）
  const exact10Map = new Map([
    [
      "2026-10-01",
      [
        createRow("ネオアイムジャグラーEX", "2026-10-01", 481, { diff: -4000, games: 6000 }),
        createRow("ネオアイムジャグラーEX", "2026-10-01", 482, { diff: 3000, games: 6000 }),
      ],
    ],
    [
      "2026-10-11", // gap = 10 -> 維持
      [
        createRow("ネオアイムジャグラーEX", "2026-10-11", 481, { diff: 200, games: 3000 }),
        createRow("ネオアイムジャグラーEX", "2026-10-11", 482, { diff: -200, games: 3000 }),
      ],
    ],
  ]);
  const s10 = buildBelairMaxHonjoScoreByDate(["2026-10-01", "2026-10-11"], [1], exact10Map).get("2026-10-11");
  assert.ok(
    s10.get(buildBelairMaxHonjoCandidateKey("ネオアイムジャグラーEX", "481")) >
      s10.get(buildBelairMaxHonjoCandidateKey("ネオアイムジャグラーEX", "482")),
    "ちょうど10暦日差では過去履歴が維持されること",
  );

  // 3. 真の移設検知（overlap = |prev∩cur| / min(|prev|, |cur|) < 0.5）で履歴リセット
  const relocRows = [];
  for (const d of ["2026-10-05", "2026-10-06", "2026-10-07", "2026-10-08"]) {
    relocRows.push(
      createRow("スマスロ北斗の拳 転生の章2", d, 701, { diff: -4000, games: 6000 }),
      createRow("スマスロ北斗の拳 転生の章2", d, 702, { diff: 1500, games: 5500 }),
      createRow("スマスロ北斗の拳 転生の章2", d, 703, { diff: 1200, games: 5500 }),
      createRow("スマスロ北斗の拳 転生の章2", d, 704, { diff: 1000, games: 5500 }),
    );
  }
  // 翌日、4台中1台のみ一致（overlap = 1/4 = 0.25 < 0.5）→ 真の移設リセット
  relocRows.push(
    createRow("スマスロ北斗の拳 転生の章2", "2026-10-09", 701, { diff: 2400, games: 5500 }),
    createRow("スマスロ北斗の拳 転生の章2", "2026-10-09", 811, { diff: -2000, games: 5500 }),
    createRow("スマスロ北斗の拳 転生の章2", "2026-10-09", 812, { diff: 200, games: 5000 }),
    createRow("スマスロ北斗の拳 転生の章2", "2026-10-09", 813, { diff: -200, games: 5000 }),
  );
  const relocSnaps = buildHuntScoreSnapshots(relocRows, relocRows, "ベルエアMAX本城店", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const relocSnap = relocSnaps.find((s) => s.baseDate === "2026-10-09");
  assert.ok(relocSnap);
  assert.equal(relocSnap.rows[0].slotNumber, "811");
  assert.equal(relocSnap.rows.at(-1).slotNumber, "701");

  // 4. 居座り減台保護（マイジャグラーV 25→12台相当：Jaccard=0.48だが残存台 overlap = 12/12 = 1.0 → 履歴保持！）
  const subsetDates = ["2026-12-01", "2026-12-02", "2026-12-03"];
  const subsetMap = new Map();
  const prevSlots = Array.from({ length: 25 }, (_, i) => 531 + i); // 531..555
  const curSlots = Array.from({ length: 12 }, (_, i) => 536 + i); // 536..547 (完全部分集合)
  for (const d of ["2026-12-01", "2026-12-02"]) {
    subsetMap.set(
      d,
      prevSlots.map((slot) =>
        createRow("マイジャグラーV", d, slot, {
          diff: slot === 536 ? -3000 : slot === 537 ? 2500 : 0,
          games: 5500,
        }),
      ),
    );
  }
  subsetMap.set(
    "2026-12-03",
    curSlots.map((slot) =>
      createRow("マイジャグラーV", "2026-12-03", slot, {
        diff: slot === 536 ? 200 : slot === 537 ? -200 : 0,
        games: 4000,
      }),
    ),
  );
  const subsetOut = buildBelairMaxHonjoScoreByDate(subsetDates, [2], subsetMap).get("2026-12-03");
  const sub536 = subsetOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "536"));
  const sub537 = subsetOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "537"));
  assert.ok(
    sub536 > sub537,
    `居座り減台（overlap=1.0）は履歴を保護し536(${sub536}) > 537(${sub537})となること`,
  );

  // 5. 台番不在停止＆明示 resetHistoryDates
  const absentDates = ["2026-07-01", "2026-07-02", "2026-07-03", "2026-07-04", "2026-07-05"];
  const absentByDate = new Map();
  for (const d of absentDates) {
    const dayRows = [
      createRow("マイジャグラーV", d, 536, { diff: d === "2026-07-05" ? -100 : -2200, games: 5500 }),
      createRow("マイジャグラーV", d, 537, { diff: -700, games: 5500 }),
      createRow("マイジャグラーV", d, 538, { diff: 500, games: 5500 }),
    ];
    absentByDate.set(
      d,
      d === "2026-07-04" ? dayRows.filter((r) => r.slot_number !== "536") : dayRows,
    );
  }
  const absentOut = buildBelairMaxHonjoScoreByDate(absentDates, [4], absentByDate).get("2026-07-05");
  assert.ok(
    absentOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "537")) >
      absentOut.get(buildBelairMaxHonjoCandidateKey("マイジャグラーV", "536")),
  );

  const resetDates = ["2026-09-01", "2026-09-02", "2026-09-03"];
  const resetMap = new Map([
    ["2026-09-01", [createRow("マイジャグラーV", "2026-09-01", 536, { diff: -3000, games: 5500 })]],
    ["2026-09-02", [createRow("マイジャグラーV", "2026-09-02", 536, { diff: -2000, games: 5500 })]],
    ["2026-09-03", [createRow("マイジャグラーV", "2026-09-03", 536, { diff: 800, games: 5000 })]],
  ]);
  const withExplicitReset = buildBelairMaxHonjoScoreByDate(
    resetDates,
    [2],
    resetMap,
    { resetHistoryDates: ["2026-09-03"] },
  ).get("2026-09-03");
  const singleOnly = buildBelairMaxHonjoScoreByDate(
    ["2026-09-03"],
    [0],
    new Map([["2026-09-03", resetMap.get("2026-09-03")]]),
  ).get("2026-09-03");
  assert.deepEqual(withExplicitReset, singleOnly);
});

test("勝敗符号期（+1/0/-1）および差枚全0期のハイブリッドフォールバック（ジャグラー・タコスロ・AT機）を検証する", () => {
  // 1. ジャグラー（SIGN / ZERO期とも bonus_difference_value を使い同点ゼロで識別）
  const jugRows = [
    createRow("マイジャグラーV", "2026-12-06", 536, { diff: -1200, games: 5500, bb: 14, rb: 12, bonusDiff: -1100 }),
    createRow("マイジャグラーV", "2026-12-06", 537, { diff: 1400, games: 5500, bb: 26, rb: 19, bonusDiff: 1300 }),
    // SIGN day (difference_value is +1 / -1)
    createRow("マイジャグラーV", "2026-12-08", 536, { diff: -1, games: 5200, bb: 12, rb: 10, bonusDiff: -1500 }),
    createRow("マイジャグラーV", "2026-12-08", 537, { diff: 1, games: 5200, bb: 25, rb: 18, bonusDiff: 1600 }),
    // ZERO day (difference_value is 0)
    createRow("マイジャグラーV", "2026-12-28", 536, { diff: 0, games: 6000, bb: 15, rb: 12, bonusDiff: -1400 }),
    createRow("マイジャグラーV", "2026-12-28", 537, { diff: 0, games: 6000, bb: 28, rb: 22, bonusDiff: 1700 }),
  ];
  // 2. スマスロ タコスロ（RB系だが machine_difference_rules にボーナス差枚ルールなし → BB/RB機種残差フォールバック）
  const tacoRows = [
    createRow("スマスロ タコスロ", "2026-12-28", 801, { diff: 0, games: 4000, bb: 8, rb: 6 }),
    createRow("スマスロ タコスロ", "2026-12-28", 802, { diff: 0, games: 4000, bb: 24, rb: 18 }),
  ];
  // 3. L東京喰種（非RB系：SIGN日は符号×稼働近似、ZERO日は希釈ゼロで直近有効履歴継承、全ZERO時のみ低稼働フォールバック）
  const atRows = [
    createRow("L東京喰種", "2026-12-25", 711, { diff: -1, games: 5000, bb: 10, rb: 4 }),
    createRow("L東京喰種", "2026-12-25", 712, { diff: 1, games: 5000, bb: 40, rb: 14 }),
    createRow("L東京喰種", "2026-12-26", 711, { diff: -1, games: 4500, bb: 11, rb: 4 }),
    createRow("L東京喰種", "2026-12-26", 712, { diff: 1, games: 4500, bb: 38, rb: 12 }),
    // ZERO day -> 711/712 inherit 12/25-12/26 SIGN history without dilution!
    createRow("L東京喰種", "2026-12-27", 711, { diff: 0, games: 4000, bb: 20, rb: 8 }),
    createRow("L東京喰種", "2026-12-27", 712, { diff: 0, games: 4000, bb: 20, rb: 8 }),
  ];

  const allCombined = [...jugRows, ...tacoRows, ...atRows];
  const snaps = buildHuntScoreSnapshots(
    allCombined,
    allCombined,
    "ベルエアMAX本城店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );

  const snapSign = snaps.find((s) => s.baseDate === "2026-12-08");
  assert.ok(snapSign);
  const jugSign = snapSign.rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(jugSign[0].slotNumber, "536");
  assert.ok(jugSign[0].huntScore > jugSign[1].huntScore);

  const snapZero = snaps.find((s) => s.baseDate === "2026-12-28");
  assert.ok(snapZero);
  const jugZero = snapZero.rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(jugZero[0].slotNumber, "536");
  assert.ok(jugZero[0].huntScore > jugZero[1].huntScore);

  // タコスロ ZERO日: selectDifferenceValue の 0 誤フォールバックを踏まず、ボーナス不足の 801 が 802 を上回ること！
  const tacoZero = snapZero.rows.filter((r) => r.machineName === "スマスロ タコスロ");
  assert.equal(tacoZero.length, 2);
  assert.equal(tacoZero[0].slotNumber, "801");
  assert.ok(
    tacoZero[0].huntScore > tacoZero[1].huntScore,
    `タコスロZERO日でボーナス不足801(${tacoZero[0].huntScore}) > 好調802(${tacoZero[1].huntScore})となること`,
  );

  // L東京喰種 ZERO日: 12/26のSIGN履歴を希釈ゼロで継承し、711 > 712 かつ 12/26と完全同点であること
  const snapAtSign = snaps.find((s) => s.baseDate === "2026-12-26");
  const snapAtZero = snaps.find((s) => s.baseDate === "2026-12-27");
  const atSign = snapAtSign.rows.filter((r) => r.machineName === "L東京喰種");
  const atZero = snapAtZero.rows.filter((r) => r.machineName === "L東京喰種");
  assert.equal(atZero[0].slotNumber, "711");
  assert.equal(atZero[0].huntScore, atSign[0].huntScore);
  assert.equal(atZero[1].huntScore, atSign[1].huntScore);

  // 全履歴がZEROのAT機でも低稼働フォールバックで同点ロックしないこと
  const pureZeroAt = [
    createRow("スマスロ獣王", "2026-12-28", 751, { diff: 0, games: 1200 }),
    createRow("スマスロ獣王", "2026-12-28", 752, { diff: 0, games: 5200 }),
  ];
  const pureZeroSnaps = buildHuntScoreSnapshots(
    pureZeroAt,
    pureZeroAt,
    "ベルエアMAX本城店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  assert.equal(pureZeroSnaps[0].rows[0].slotNumber, "751");
  assert.ok(pureZeroSnaps[0].rows[0].huntScore > pureZeroSnaps[0].rows[1].huntScore);
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const jugRows = [];
  const atRows = [];
  const baseMs = Date.UTC(2026, 7, 15); // 2026-08-15

  for (let day = 0; day < 110; day += 1) {
    // 隔週木曜の定例店休を模擬（1日休み）
    if (day > 0 && day % 14 === 0) {
      continue;
    }
    const d = new Date(baseMs + day * 86400000).toISOString().slice(0, 10);
    const isTargetPrev = day === 108;
    const isTargetNext = day === 109;

    jugRows.push(
      createRow("ネオアイムジャグラーEX", d, 481, {
        diff: isTargetPrev ? -1940 : isTargetNext ? 2600 : -450,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 27 : 17,
        rb: isTargetPrev ? 21 : isTargetNext ? 23 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 482, {
        diff: isTargetPrev ? -1860 : isTargetNext ? 1400 : -445,
        games: 5400,
        bb: isTargetPrev ? 11 : isTargetNext ? 22 : 17,
        rb: isTargetPrev ? 20 : isTargetNext ? 19 : 16,
      }),
      createRow("ネオアイムジャグラーEX", d, 483, {
        diff: isTargetNext ? -800 : 1200,
        games: 5800,
        bb: 26,
        rb: 13,
      }),
    );

    if (day >= 5) {
      atRows.push(
        createRow("L東京喰種", d, 711, {
          diff: isTargetPrev ? -3400 : isTargetNext ? 4800 : -700,
          games: 5200,
          bb: isTargetPrev ? 14 : 42,
          rb: isTargetPrev ? 4 : 13,
        }),
        createRow("L東京喰種", d, 712, {
          diff: isTargetPrev ? -1500 : isTargetNext ? 1900 : -300,
          games: 5100,
          bb: isTargetPrev ? 26 : 38,
          rb: isTargetPrev ? 9 : 12,
        }),
        createRow("L東京喰種", d, 713, {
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
    "ベルエアMAX本城店",
    "",
    "minrepo",
    {
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );

  // 1. 僅差の481が482を小数順位付けで上回り、100点カンストしないこと
  const targetSnap = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.ok(targetSnap);
  const targetJug = targetSnap.rows.filter((r) => r.machineName === "ネオアイムジャグラーEX");
  assert.equal(targetJug[0].slotNumber, "481");
  assert.equal(targetJug[1].slotNumber, "482");
  assert.ok(targetSnap.rows.every((r) => r.huntScore <= 100));

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const singleJugSnaps = buildHuntScoreSnapshots(
    jugRows,
    jugRows,
    "ベルエアMAX本城店",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );
  const singleAtSnaps = buildHuntScoreSnapshots(
    atRows,
    atRows,
    "ベルエアMAX本城店",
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
    "ベルエアMAX本城店",
    BELAIR_MAX_HONJO_LOGIC_KEY,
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
  attachHuntScores(cloned, allRows, "ベルエアMAX本城店", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（実態特定日：3・9のつく日）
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
    dayTails: [3, 9],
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
    dayTails: [3, 9],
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
