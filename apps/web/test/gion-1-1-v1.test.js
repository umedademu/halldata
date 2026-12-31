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
  GION_1_1_V1_GAP_RESET_DAYS,
  GION_1_1_V1_HISTORY_WINDOW_DAYS,
  GION_1_1_V1_LOGIC_KEY,
  GION_1_1_V1_LOGIC_NAME,
  GION_1_1_V1_WINDOW_DAYS,
  buildGion11V1CandidateKey,
  buildGion11V1ScoreByDate,
  calculateGion11V1HuntScore,
  isGion11V1RbMachine,
} from "../lib/store-common-logics/gion-1-1-v1.js";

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

test("GION 1・1の既定ロジック設定・表記揺れ・現役主力32機種＆中堅18機種の静的対象認識が正しく構成されている", () => {
  for (const name of [
    "GION 1・1",
    "GION1・1",
    "GION 1.1",
    "GION1.1",
    "ＧＩＯＮ １・１",
    "ＧＩＯＮ１・１",
    "祇園1・1",
  ]) {
    assert.equal(getDefaultHuntScoreLogicKey(name), GION_1_1_V1_LOGIC_KEY);
  }

  const storeConfig = findHuntScoreStoreConfig("GION 1・1");
  assert.ok(storeConfig);
  assert.equal(storeConfig.key, "gion-1-1");
  assert.equal(storeConfig.defaultLogicKey, GION_1_1_V1_LOGIC_KEY);
  assert.equal(storeConfig.resetHistoryGapDays, 14);
  assert.equal(GION_1_1_V1_GAP_RESET_DAYS, 14);

  const detail = getHuntScoreLogicDetail(GION_1_1_V1_LOGIC_KEY);
  assert.equal(detail.key, GION_1_1_V1_LOGIC_KEY);
  assert.equal(detail.name, GION_1_1_V1_LOGIC_NAME);
  assert.equal(detail.windowDays, GION_1_1_V1_WINDOW_DAYS);
  assert.equal(detail.historyWindowDays, GION_1_1_V1_HISTORY_WINDOW_DAYS);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some(
      (option) =>
        option.key === GION_1_1_V1_LOGIC_KEY && option.name === GION_1_1_V1_LOGIC_NAME,
    ),
  );

  // 現役主力32機種＋補完対象の中堅18機種すべてが静的対象機種として認識されること
  const active50 = [
    "マイジャグラーV",
    "ゴーゴージャグラー３",
    "SアイムジャグラーＥＸ",
    "ファンキージャグラー２ＫＴ",
    "ジャグラーガールズSS",
    "Lスマスロ北斗の拳",
    "スマスロモンキーターンV",
    "L東京喰種",
    "スマスロ 東京リベンジャーズ",
    "スマスロ新鬼武者3",
    "Lパチスロからくりサーカス",
    "Lパチスロ かぐや様は告らせたい",
    "いざ！番長",
    "吉宗",
    "スマスロ モンスターハンターライズ",
    "スマスロ マギアレコード 魔法少女まどか☆マギカ外伝",
    "スマスロ ゴッドイーター リザレクション",
    "スマスロ スーパーブラックジャック",
    "L主役は銭形5",
    "沖ドキ！BLACK",
    "沖ドキ！ＧＯＬＤ-30",
    "チバリヨ2",
    "アレックス ブライト",
    "LBパチスロ ヱヴァンゲリヲン～約束の扉～",
    "新ハナビ",
    "A-SLOT+ ディスクアップ ULTRAREMIX",
    "クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver.",
    "SHAKE BONUS TRIGGER",
    "バーサスリヴァイズ",
    "クランキークレスト",
    "翔べ！ハーレムエース",
    "スマスロ ドルアーガの塔",
    "L少女☆歌劇 レヴュースタァライト -The SLOT-",
    "Lダーリン・イン・ザ・フランキス",
    "パチスロ 転生したら剣でした",
    "L荒野のコトブキ飛行隊",
    "L戦国乙女４　戦乱に閃く炯眼の軍師",
    "L咲-Saki-頂上決戦",
    "Lラブ嬢3～Wご指名はいかがですか?～",
    "Lアズールレーン THE ANIMATION",
    "L ToLOVEるダークネス TRANCE ver.8.7",
    "スマスロ痛いのは嫌なので防御力に極振りしたいと思います。",
    "スマスロ 七つの魔剣が支配する",
    "スマスロ バイオハザード5",
    "この素晴らしい世界に祝福を！",
    "Lゴジラ対エヴァンゲリオン",
    "Lにゃんこ大戦争 超神速",
    "Lパチスロ革命機ヴァルヴレイヴ",
    "パチスロ　甲鉄城のカバネリ",
    "Lパチスロ炎炎ノ消防隊",
  ];
  for (const machineName of active50) {
    assert.equal(
      isHuntScoreTargetMachine(machineName, "GION 1・1"),
      true,
      `${machineName} がGION 1・1の静的対象機種として認識されること`,
    );
  }
});

test("RB/非RB分類・前日0Gガード・導入3日以内上限48点・翌日暦日末尾一致+36点・100点カンスト0%を検証する", () => {
  assert.equal(isGion11V1RbMachine("マイジャグラーV"), true);
  assert.equal(isGion11V1RbMachine("LBパチスロ ヱヴァンゲリヲン～約束の扉～"), true);
  assert.equal(isGion11V1RbMachine("スマスロ ドルアーガの塔"), true);
  assert.equal(isGion11V1RbMachine("SHAKE BONUS TRIGGER"), true);
  assert.equal(isGion11V1RbMachine("L東京喰種"), false);
  assert.equal(isGion11V1RbMachine("沖ドキ！BLACK"), false);
  assert.equal(isGion11V1RbMachine("L主役は銭形5"), false);

  // 1. 前日0G放置ガード（同じlowG7飽和域で稼働あり100G vs 0G放置を比較し正確に-7.0点差となること）
  // 2025-10-12（翌日10/13＝末尾3）に末尾0の2台を比較（1520番台を高稼働にして機種平均G数を約4000Gに保つ）
  const zeroGRowsByDate = new Map([
    [
      "2025-10-11",
      [
        createRow("マイジャグラーV", "2025-10-11", 1500, { diff: -800, games: 1000 }),
        createRow("マイジャグラーV", "2025-10-11", 1510, { diff: -800, games: 1000 }),
        createRow("マイジャグラーV", "2025-10-11", 1520, { diff: 200, games: 9000 }),
      ],
    ],
    [
      "2025-10-12",
      [
        createRow("マイジャグラーV", "2025-10-12", 1500, { diff: 0, games: 100 }),
        createRow("マイジャグラーV", "2025-10-12", 1510, { diff: 0, games: 0 }),
        createRow("マイジャグラーV", "2025-10-12", 1520, { diff: 200, games: 9000 }),
      ],
    ],
  ]);
  const zeroGScores = buildGion11V1ScoreByDate(
    ["2025-10-11", "2025-10-12"],
    [1],
    zeroGRowsByDate,
  ).get("2025-10-12");
  const activeScore = zeroGScores.get(buildGion11V1CandidateKey("マイジャグラーV", "1500"));
  const idleScore = zeroGScores.get(buildGion11V1CandidateKey("マイジャグラーV", "1510"));
  assert.ok(
    Math.abs(activeScore - idleScore - 7.0) < 1e-9,
    `前日0G台(${idleScore})が稼働あり台(${activeScore})より正確に7.0点低いこと`,
  );

  // 2. 導入3日以内（h < 4）は動的コア上限48.0点、4日以上（h >= 4）は上限64.0点
  // 翌日暦日末尾が一致しない台番(末尾0、baseDate=2025-10-14 -> 翌日10/15=末尾5)で極端大凹みを確認
  const capDates = ["2025-10-10", "2025-10-11", "2025-10-12", "2025-10-13", "2025-10-14"];
  const capRowsByDate = new Map();
  for (const d of capDates) {
    const list = [
      // 1500番台は5日間連続大凹み（h=5 >= 4）
      createRow("マイジャグラーV", d, 1500, { diff: -4500, games: 800 }),
      // 1505番台は5日間連続大凹み＋翌日10/15末尾5一致（+36点）
      createRow("マイジャグラーV", d, 1505, { diff: -4500, games: 800 }),
    ];
    if (d >= "2025-10-12") {
      // 1510番台は3日間連続大凹み（h=3 < 4）
      list.push(createRow("マイジャグラーV", d, 1510, { diff: -4500, games: 800 }));
      // 1515番台は3日間連続大凹み＋翌日10/15末尾5一致（上限48 + 36 = 84）
      list.push(createRow("マイジャグラーV", d, 1515, { diff: -4500, games: 800 }));
    }
    capRowsByDate.set(d, list);
  }
  const capDayMap = buildGion11V1ScoreByDate(capDates, [4], capRowsByDate).get("2025-10-14");
  const h5NoTail = capDayMap.get(buildGion11V1CandidateKey("マイジャグラーV", "1500"));
  const h5Tail = capDayMap.get(buildGion11V1CandidateKey("マイジャグラーV", "1505"));
  const h3NoTail = capDayMap.get(buildGion11V1CandidateKey("マイジャグラーV", "1510"));
  const h3Tail = capDayMap.get(buildGion11V1CandidateKey("マイジャグラーV", "1515"));

  assert.ok(h3NoTail <= 48.0, `導入3日以内の動的コアは48.0以下であること: ${h3NoTail}`);
  assert.ok(h3Tail <= 84.0, `導入3日以内+末尾一致は84.0以下であること: ${h3Tail}`);
  assert.ok(h5NoTail > 48.0 && h5NoTail < 64.0, `4日以上の大凹み動的コアが(48, 64)帯でスムーズ飽和すること: ${h5NoTail}`);
  assert.ok(Math.abs(h5Tail - h5NoTail - 36.0) < 1e-9, "翌日暦日末尾一致ボーナスが正確に+36.0点であること");
  assert.ok(h5Tail < 100.0, `極端な5連敗大凹み＋末尾一致でも100.0点カンストしないこと: ${h5Tail}`);

  // 3. calculateGion11V1HuntScore の直接参照チェック
  assert.equal(
    calculateGion11V1HuntScore(
      { machineName: "マイジャグラーV", slotNumber: "1505" },
      { gion11V1ScoreByCandidateKey: capDayMap },
    ),
    h5Tail,
  );
  assert.equal(calculateGion11V1HuntScore({ machineName: "マイジャグラーV", slotNumber: "1505" }, {}), null);
});

test("14暦日超の長期空白リセット・翌日暦日参照（店休跨ぎでも未来非参照）・全10末尾対称性を検証する", () => {
  // 2025-10-28まで稼働 → 2027-01-01に更新再開（長期空白）した場合に過去データで一切汚染されないこと
  const oldDates = ["2025-10-25", "2025-10-26", "2025-10-27", "2025-10-28"];
  const resumeDates = ["2027-01-01", "2027-01-02"];
  const allRows = [];

  for (const d of oldDates) {
    allRows.push(
      createRow("L東京喰種", d, 2001, { diff: -5000, games: 1200 }),
      createRow("L東京喰種", d, 2003, { diff: 4000, games: 6000 }),
    );
  }
  for (const d of resumeDates) {
    allRows.push(
      createRow("L東京喰種", d, 2001, { diff: 200, games: 3500 }),
      createRow("L東京喰種", d, 2003, { diff: -900, games: 3500 }),
    );
  }

  const resumeOnlyRows = allRows.filter((r) => r.target_date >= "2027-01-01");
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "GION 1・1", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const resumeSnaps = buildHuntScoreSnapshots(
    resumeOnlyRows,
    resumeOnlyRows,
    "GION 1・1",
    "",
    "minrepo",
    { includeMachineEvaluationMetrics: false },
  );

  for (const rs of resumeSnaps) {
    const fs = fullSnaps.find((s) => s.baseDate === rs.baseDate);
    assert.ok(fs);
    assert.deepEqual(
      fs.rows.map((r) => [r.slotNumber, r.huntScore]),
      rs.rows.map((r) => [r.slotNumber, r.huntScore]),
      `${rs.baseDate}: 14日超空白前の過去履歴で汚染されていないこと`,
    );
  }

  // 境界検証：14暦日ちょうどは継続、15暦日はリセット
  const boundary14 = new Map([
    ["2025-09-01", [createRow("マイジャグラーV", "2025-09-01", 1500, { diff: -3000, games: 2000 })]],
    ["2025-09-15", [createRow("マイジャグラーV", "2025-09-15", 1500, { diff: -500, games: 4000 })]],
  ]);
  const boundary15 = new Map([
    ["2025-09-01", [createRow("マイジャグラーV", "2025-09-01", 1500, { diff: -3000, games: 2000 })]],
    ["2025-09-16", [createRow("マイジャグラーV", "2025-09-16", 1500, { diff: -500, games: 4000 })]],
  ]);
  const singleOnly = new Map([
    ["2025-09-16", [createRow("マイジャグラーV", "2025-09-16", 1500, { diff: -500, games: 4000 })]],
  ]);
  const s14 = buildGion11V1ScoreByDate(["2025-09-01", "2025-09-15"], [1], boundary14)
    .get("2025-09-15")
    .get(buildGion11V1CandidateKey("マイジャグラーV", "1500"));
  const s15 = buildGion11V1ScoreByDate(["2025-09-01", "2025-09-16"], [1], boundary15)
    .get("2025-09-16")
    .get(buildGion11V1CandidateKey("マイジャグラーV", "1500"));
  const s1 = buildGion11V1ScoreByDate(["2025-09-16"], [0], singleOnly)
    .get("2025-09-16")
    .get(buildGion11V1CandidateKey("マイジャグラーV", "1500"));
  assert.equal(s15, s1, "15暦日ギャップは完全リセットされて単日初日と一致すること");
  assert.ok(s14 > s15, "14暦日ちょうどは継続され前履歴の大凹みが反映されること");

  // 店休跨ぎ（2025-10-19 → 2025-10-21）でも未来の店休を覗かず baseDate+1（10/20＝末尾0）へ加点されること
  const closedJumpRows = [
    createRow("マイジャグラーV", "2025-10-19", 1500, { diff: -400, games: 4000 }),
    createRow("マイジャグラーV", "2025-10-19", 1501, { diff: -400, games: 4000 }),
    createRow("マイジャグラーV", "2025-10-21", 1500, { diff: 500, games: 4500 }),
    createRow("マイジャグラーV", "2025-10-21", 1501, { diff: 1500, games: 7000 }),
  ];
  const jumpSnaps = buildHuntScoreSnapshots(closedJumpRows, closedJumpRows, "GION 1・1", "", "minrepo", {
    includeMachineEvaluationMetrics: false,
  });
  const oct19 = jumpSnaps.find((s) => s.baseDate === "2025-10-19");
  assert.equal(oct19.rows[0].slotNumber, "1500", "baseDate=10/19は未来の10/20店休を覗かず翌日10/20(末尾0)が1位になること");
});

test("単機種==複数機種・単日90暦日切出し・小数順位付け・attachHuntScores・公式集計照合が完全一致する", () => {
  const dates = [
    "2025-10-16",
    "2025-10-17",
    "2025-10-18",
    "2025-10-19",
    "2025-10-20",
    "2025-10-21",
    "2025-10-22",
  ];
  const jugRows = [];
  const atRows = [];

  for (const d of dates) {
    // 10/20（翌日10/21＝1のつく日・末尾1）で1501/1511が末尾1で僅差対決（小数順位付け確認）
    jugRows.push(
      createRow("マイジャグラーV", d, 1501, {
        diff: d === "2025-10-20" ? -900 : d === "2025-10-21" ? 2600 : -400,
        games: 5200,
        bb: 22,
        rb: 20,
      }),
      createRow("マイジャグラーV", d, 1511, {
        diff: d === "2025-10-20" ? -860 : d === "2025-10-21" ? 1400 : -400,
        games: 5200,
        bb: 18,
        rb: 17,
      }),
      createRow("マイジャグラーV", d, 1502, {
        diff: d === "2025-10-21" ? -600 : -500,
        games: 5000,
        bb: 14,
        rb: 12,
      }),
    );

    atRows.push(
      createRow("L東京喰種", d, 2001, {
        diff: d === "2025-10-21" ? 3800 : -1500,
        games: 5800,
        bb: 12,
        rb: 8,
      }),
      createRow("L東京喰種", d, 2011, {
        diff: d === "2025-10-21" ? 1900 : -900,
        games: 5400,
        bb: 9,
        rb: 6,
      }),
      createRow("L東京喰種", d, 2002, {
        diff: d === "2025-10-21" ? -1200 : -600,
        games: 5000,
        bb: 5,
        rb: 4,
      }),
    );
  }

  const allRows = [...jugRows, ...atRows];
  const fullSnaps = buildHuntScoreSnapshots(allRows, allRows, "GION 1・1", "", "minrepo", {
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });

  // 1. 2025-10-20（翌日10/21＝末尾1）: 1501(-900) と 1511(-860) が丸め後同点でも小数順位で 1501 > 1511 になること
  const oct20Jug = fullSnaps
    .find((s) => s.baseDate === "2025-10-20")
    .rows.filter((r) => r.machineName === "マイジャグラーV");
  assert.equal(oct20Jug[0].slotNumber, "1501");
  assert.equal(oct20Jug[1].slotNumber, "1511");
  assert.ok(oct20Jug[0].huntScore < 100);

  // 2. 単機種単独実行 == 複数機種混在実行の完全一致
  const atSingleSnaps = buildHuntScoreSnapshots(atRows, atRows, "GION 1・1", "", "minrepo", {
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
  const targetDate = "2025-10-20";
  const single90Rows = allRows.filter((r) => r.target_date <= targetDate);
  const single90Snap = buildHuntScoreSnapshots(
    single90Rows,
    single90Rows,
    "GION 1・1",
    GION_1_1_V1_LOGIC_KEY,
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );
  assert.equal(single90Snap.length, 1);
  const fullOct20 = fullSnaps.find((s) => s.baseDate === targetDate);
  assert.deepEqual(
    fullOct20.rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
    single90Snap[0].rows.map((r) => [r.machineName, r.slotNumber, r.huntScore]),
  );

  // 4. attachHuntScores との完全一致
  const cloned = allRows.map((r) => ({ ...r }));
  attachHuntScores(cloned, allRows, "GION 1・1", "", "minrepo");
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

  // 5. 公式集計エンジン（buildHuntScoreBacktestDetail）の1位・2位照合（特定日：1のつく日）
  const detailRank1 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: "2025-10-16",
    endDate: "2025-10-21",
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 1,
    machineRankMax: 1,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [1],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });
  const detailRank2 = buildHuntScoreBacktestDetail(fullSnaps, {
    periodMode: "range",
    startDate: "2025-10-16",
    endDate: "2025-10-21",
    machineNames: ["マイジャグラーV", "L東京喰種"],
    machineTouched: true,
    combineAimJuggler: "0",
    combineHanabi: "0",
    rankScope: "machine",
    machineRankMin: 2,
    machineRankMax: 2,
    differenceMode: "minrepo",
    scoreDifferenceMode: "minrepo",
    dayTails: [1],
    monthDays: [],
    zoro: "0",
    weekdays: [],
  });

  const ev1 = detailRank1.breakdowns.find((b) => b.key === "eventTotal").total;
  const nm1 = detailRank1.breakdowns.find((b) => b.key === "normal").total;
  const all1 = detailRank1.breakdowns.find((b) => b.key === "all").total;
  assert.equal(ev1.actualRowCount, 2);
  assert.equal(ev1.differenceTotal, 2600 + 3800);
  assert.equal(ev1.actualRowCount + nm1.actualRowCount, all1.actualRowCount);
  assert.equal(ev1.gamesTotal + nm1.gamesTotal, all1.gamesTotal);

  const ev2 = detailRank2.breakdowns.find((b) => b.key === "eventTotal").total;
  assert.equal(ev2.actualRowCount, 2);
  assert.equal(ev2.differenceTotal, 1400 + 1900);
});
