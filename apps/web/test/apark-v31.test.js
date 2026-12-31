import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { buildStoreMachineEvaluationSettings } from "../lib/machine-evaluation.js";
import { classifyAparkKasugaV31Mode } from "../lib/store-common-logics/apark-v31.js";

function createRow(machineName, targetDate, slotNumber, { diff, games, bb = 0, rb = 0 }) {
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

function addUtcDays(isoDate, days) {
  const ms = Date.parse(`${isoDate}T00:00:00.000Z`) + days * 86400000;
  return new Date(ms).toISOString().slice(0, 10);
}

test("Aパーク春日店の既定共通ロジックが Aパーク春日式v3.1 に昇格し既存ロジックも維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("Aパーク春日店"), "apark-v31");

  const detail = getHuntScoreLogicDetail("apark-v31", "Aパーク春日店");
  assert.equal(detail.key, "apark-v31");
  assert.equal(detail.name, "Aパーク春日式v3.1");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 30);

  const options = listHuntScoreLogicOptions();
  for (const key of ["apark", "apark-kai", "apark-v3", "apark-v31"]) {
    assert.ok(options.some((opt) => opt.key === key), `missing option: ${key}`);
  }
});

test("Aパーク春日式v3.1の3モード自動分岐がジャグラー・ハナハナ・スマスロAT/沖ドキを誤分類なく判別する", () => {
  assert.equal(classifyAparkKasugaV31Mode("ネオアイムジャグラーEX"), "juggler");
  assert.equal(classifyAparkKasugaV31Mode("マイジャグラーVI"), "juggler");
  assert.equal(classifyAparkKasugaV31Mode("ニューキングハナハナ"), "hanahana");
  assert.equal(classifyAparkKasugaV31Mode("ドラゴンハナハナ～閃光～"), "hanahana");
  assert.equal(classifyAparkKasugaV31Mode("沖ドキ！ＧＯＬＤ-30"), "smart-at");
  assert.equal(classifyAparkKasugaV31Mode("沖ドキ！ＢＬＡＣＫ"), "smart-at");
  assert.equal(classifyAparkKasugaV31Mode("L東京喰種"), "smart-at");
  assert.equal(classifyAparkKasugaV31Mode("スマスロ ハナビ"), "smart-at");
});

test("Aパーク春日店のmachine-evaluation既定割当で他店5機種誤適用バグが解消されファンキー2とモンキーVのみ維持される", () => {
  const machines = [
    "ネオアイムジャグラーEX",
    "マイジャグラーV",
    "ゴーゴージャグラー３",
    "ファンキージャグラー２ＫＴ",
    "SアイムジャグラーＥＸ",
    "ジャグラーガールズSS",
    "ミスタージャグラー",
    "スマスロモンキーターンV",
    "スマスロ北斗の拳 転生の章2",
    "L東京喰種",
    "スマスロ ミリオンゴッド",
    "Lスマスロ北斗の拳",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "ニューキングハナハナ",
    "沖ドキ！ＧＯＬＤ-30",
    "沖ドキ!ゴージャス 30Φ",
    "スマスロ ハナビ",
  ];
  const settings = buildStoreMachineEvaluationSettings("Aパーク春日店", machines);
  const active = settings.filter((s) => s.logicKey).map((s) => `${s.machineKey}:${s.logicKey}`).sort();
  assert.deepEqual(active, ["funky:apark-funky", "monkey:apark-monkey"]);
});

test("Aパーク春日式v3.1はジャグラーでv3.0と完全一致し、AT二段傾き・ハナハナ比率圧縮・14日空白リセット・単日切出し一致を満たす", () => {
  const dates = Array.from({ length: 45 }, (_, i) => addUtcDays("2026-08-01", i));
  const rows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast = i === dates.length - 1;
    // ジャグラー（v3.0と完全一致確認）
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 821, {
        diff: i >= 38 ? -800 : -100,
        games: isLast ? 4000 : 3000,
        bb: 7,
        rb: isLast ? 16 : 8,
      }),
    );
    rows.push(
      createRow("ネオアイムジャグラーEX", d, 822, {
        diff: isLast ? 1500 : 200,
        games: 4500,
        bb: 18,
        rb: 17,
      }),
    );
    // AT機：深凹み10000枚台 vs 中凹み5000枚台 vs 16日空白リセット台
    rows.push(
      createRow("L東京喰種", d, 901, {
        diff: i >= 38 ? -1600 : -200,
        games: 5000,
      }),
    );
    rows.push(
      createRow("L東京喰種", d, 902, {
        diff: i >= 38 ? -750 : -100,
        games: 4500,
      }),
    );
    if (i < 24 || i >= 41) {
      rows.push(createRow("L東京喰種", d, 903, { diff: -1500, games: 4000 }));
    }
    // ハナハナ：比率圧縮で100点飽和せず高スコア差が付く
    rows.push(
      createRow("ニューキングハナハナ", d, 1151, {
        diff: i >= 38 ? -800 : -100,
        games: 4000,
        bb: 8,
        rb: 12,
      }),
    );
    rows.push(
      createRow("ニューキングハナハナ", d, 1152, {
        diff: 1200,
        games: 4500,
        bb: 20,
        rb: 12,
      }),
    );
  }

  const targetDate = dates.at(-1);
  const fullV31 = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v31", "minrepo");
  const fullV3 = buildHuntScoreSnapshots(rows, rows, "Aパーク春日店", "apark-v3", "minrepo");
  const snapV31 = fullV31.find((s) => s.baseDate === targetDate);
  const snapV3 = fullV3.find((s) => s.baseDate === targetDate);

  // ジャグラーはv3.0と完全一致
  for (const slot of ["821", "822"]) {
    const r31 = snapV31.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === slot);
    const r3 = snapV3.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === slot);
    assert.equal(r31.huntScore, r3.huntScore);
  }

  // AT二段傾き：-11200枚(901) > -5250枚(902) > 16日空白リセット後4日(903)
  const at901 = snapV31.rows.find((r) => r.machineName === "L東京喰種" && r.slotNumber === "901");
  const at902 = snapV31.rows.find((r) => r.machineName === "L東京喰種" && r.slotNumber === "902");
  const at903 = snapV31.rows.find((r) => r.machineName === "L東京喰種" && r.slotNumber === "903");
  assert.ok(at901.huntScore > at902.huntScore, `expected 901(${at901.huntScore}) > 902(${at902.huntScore})`);
  assert.ok(at902.huntScore > at903.huntScore, `expected 902(${at902.huntScore}) > 903(${at903.huntScore})`);

  // ハナハナ：沈み台 >> 勝ち台 かつ 100点未満（比率圧縮）
  const h1151 = snapV31.rows.find((r) => r.machineName === "ニューキングハナハナ" && r.slotNumber === "1151");
  const h1152 = snapV31.rows.find((r) => r.machineName === "ニューキングハナハナ" && r.slotNumber === "1152");
  assert.ok(h1151.huntScore > 75 && h1151.huntScore <= 98);
  assert.equal(h1152.huntScore, 0);

  // 単機種・単日30日切出し・推定モード切替で完全一致
  const cutoff = addUtcDays(targetDate, -29);
  for (const mn of ["ネオアイムジャグラーEX", "L東京喰種", "ニューキングハナハナ"]) {
    const sliced = rows.filter((r) => r.machine_name === mn && r.target_date >= cutoff && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(sliced, sliced, "Aパーク春日店", "apark-v31", "minrepo", {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    });
    const mixed = snapV31.rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixed.length);
    for (const row of mixed) {
      const sRow = singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber);
      assert.equal(sRow.huntScore, row.huntScore);
    }
  }
});
