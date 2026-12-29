import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  HUNT_SCORE_CACHE_VERSION,
  normalizeRawRecordsForPrecompute,
} from "../lib/backtest-precompute.js";
import {
  getHinodeOnojoFMachineCategory,
  isHinodeOnojoFPlaceholderMachineDay,
} from "../lib/store-common-logics/hinode-onojo-f.js";

function createRow(
  machineName,
  targetDate,
  slotNumber,
  { diff, bonusDiff = null, games, bb, rb, rawDiff = undefined, dataSource = null },
) {
  const row = {
    machine_name: machineName,
    target_date: targetDate,
    slot_number: String(slotNumber),
    difference_value: diff,
    bonus_difference_value: bonusDiff,
    games_count: games,
    bb_count: bb,
    rb_count: rb,
    data_source: dataSource,
  };
  if (rawDiff !== undefined) {
    row.raw_difference_value = rawDiff;
  }
  return row;
}

function addDays(baseDate, offset) {
  const ms = Date.parse(`${baseDate}T00:00:00Z`) + offset * 86400000;
  return new Date(ms).toISOString().slice(0, 10);
}

test("HINODE大野城店の既定共通ロジックが HINODE大野城式F に昇格し既存ロジックも維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("HINODE大野城店"), "hinode-onojo-f");
  assert.equal(getDefaultHuntScoreLogicKey("HINODE大野城"), "hinode-onojo-f");

  const detail = getHuntScoreLogicDetail("hinode-onojo-f", "HINODE大野城店");
  assert.equal(detail.key, "hinode-onojo-f");
  assert.equal(detail.name, "HINODE大野城式F");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of [
    "hinode-onojo",
    "hinode-onojo-a",
    "hinode-onojo-b",
    "hinode-onojo-c",
    "hinode-onojo-d",
    "hinode-onojo-e",
    "hinode-onojo-f",
  ]) {
    assert.ok(options.some((option) => option.key === key), `missing option: ${key}`);
  }
  assert.ok(
    options.some((option) => option.key === "hinode-onojo-f" && option.name === "HINODE大野城式F"),
  );
  assert.ok(HUNT_SCORE_CACHE_VERSION >= 11);
});

test("HINODE大野城式Fの機種区分判定がヤバチバ・花笠・タコスロを含め4区分に正しく分類する", () => {
  assert.equal(getHinodeOnojoFMachineCategory("ネオアイムジャグラーEX"), "juggler");
  assert.equal(getHinodeOnojoFMachineCategory("マイジャグラーV"), "juggler");
  assert.equal(getHinodeOnojoFMachineCategory("ウルトラミラクルジャグラー"), "juggler");
  assert.equal(getHinodeOnojoFMachineCategory("沖ドキ！ＢＬＡＣＫ"), "okidoki");
  assert.equal(getHinodeOnojoFMachineCategory("沖ドキ!ゴージャス 25Φ"), "okidoki");
  assert.equal(getHinodeOnojoFMachineCategory("ヤバチバ"), "okidoki");
  assert.equal(getHinodeOnojoFMachineCategory("花笠"), "okidoki");
  assert.equal(getHinodeOnojoFMachineCategory("スマスロ タコスロ"), "atype");
  assert.equal(getHinodeOnojoFMachineCategory("ニューパルサーＤＸ３"), "atype");
  assert.equal(getHinodeOnojoFMachineCategory("パチスロ　ケロット４"), "atype");
  assert.equal(
    getHinodeOnojoFMachineCategory("クレアの秘宝伝～はじまりの扉と太陽の石～ボーナストリガーver."),
    "atype",
  );
  assert.equal(getHinodeOnojoFMachineCategory("L東京喰種"), "at");
  assert.equal(getHinodeOnojoFMachineCategory("スマスロ北斗の拳 転生の章2"), "at");
});

test("プレースホルダー日判定は実差枚混在・空き台のみの日を誤検知せず符号のみ日と0埋込日を検知する", () => {
  assert.equal(
    isHinodeOnojoFPlaceholderMachineDay([
      { games: 5200, rawDiff: -1 },
      { games: 4100, rawDiff: 1 },
      { games: 0, rawDiff: 0 },
    ]),
    true,
  );
  assert.equal(
    isHinodeOnojoFPlaceholderMachineDay([
      { games: 4800, rawDiff: 0 },
      { games: 3900, rawDiff: 0 },
    ]),
    true,
  );
  assert.equal(
    isHinodeOnojoFPlaceholderMachineDay([
      { games: 0, rawDiff: 0 },
      { games: 0, rawDiff: 0 },
    ]),
    false,
  );
  assert.equal(
    isHinodeOnojoFPlaceholderMachineDay([
      { games: 5200, rawDiff: -1 },
      { games: 4100, rawDiff: -1200 },
    ]),
    false,
  );
});

test("機種×日付粒度のジャグラー符号フォールバックが実差枚日を維持しつつ符号日のみ元符号を温存して理論差枚へ切替える", () => {
  const rows = [
    // 実差枚日
    createRow("ネオアイムジャグラーEX", "2026-10-07", 1751, {
      diff: -1500,
      bonusDiff: -1100,
      games: 5000,
      bb: 12,
      rb: 15,
    }),
    createRow("ネオアイムジャグラーEX", "2026-10-07", 1752, {
      diff: 1200,
      bonusDiff: 900,
      games: 6000,
      bb: 26,
      rb: 22,
    }),
    // 符号のみ日（±1）
    createRow("ネオアイムジャグラーEX", "2026-10-08", 1751, {
      diff: -1,
      bonusDiff: -950,
      games: 5500,
      bb: 14,
      rb: 16,
    }),
    createRow("ネオアイムジャグラーEX", "2026-10-08", 1752, {
      diff: 1,
      bonusDiff: 820,
      games: 5800,
      bb: 24,
      rb: 21,
    }),
    // 非ジャグラー（対象外のまま維持）
    createRow("L東京喰種", "2026-10-08", 1201, {
      diff: -1,
      games: 4500,
      bb: 18,
      rb: 0,
    }),
    createRow("L東京喰種", "2026-10-08", 1202, {
      diff: 1,
      games: 5200,
      bb: 26,
      rb: 0,
    }),
  ];

  const processed = normalizeRawRecordsForPrecompute(rows, "store-test");
  const realRow = processed.find(
    (r) => r.machine_name === "ネオアイムジャグラーEX" && r.target_date === "2026-10-07" && r.slot_number === "1751",
  );
  assert.equal(realRow.difference_value, -1500);

  const signLossRow = processed.find(
    (r) => r.machine_name === "ネオアイムジャグラーEX" && r.target_date === "2026-10-08" && r.slot_number === "1751",
  );
  assert.equal(signLossRow.difference_value, null);
  assert.equal(signLossRow.raw_difference_value, -1);

  const signWinRow = processed.find(
    (r) => r.machine_name === "ネオアイムジャグラーEX" && r.target_date === "2026-10-08" && r.slot_number === "1752",
  );
  assert.equal(signWinRow.difference_value, null);
  assert.equal(signWinRow.raw_difference_value, 1);

  const atRow = processed.find(
    (r) => r.machine_name === "L東京喰種" && r.target_date === "2026-10-08" && r.slot_number === "1201",
  );
  assert.equal(atRow.difference_value, -1);
});

test("HINODE大野城式Fは符号のみ日でも実データ同様に高スコアを復元し、フォールバック有無・推定モードに依存しない", () => {
  const dates = Array.from({ length: 8 }, (_, idx) => addDays("2026-10-05", idx));
  const rows = [];

  // 前半3日は実差枚、後半5日は符号のみ日（±1）に切替
  for (let i = 0; i < dates.length; i += 1) {
    const isSignDay = i >= 3;
    // 1751: 連続沈み＋BB大幅欠損
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 1751, {
        diff: isSignDay ? -1 : -1200,
        bonusDiff: -1150,
        games: 5400,
        bb: 13,
        rb: 17,
      }),
    );
    // 1752: 連続勝ち＋BB好調
    rows.push(
      createRow("ネオアイムジャグラーEX", dates[i], 1752, {
        diff: isSignDay ? 1 : 1400,
        bonusDiff: 1350,
        games: 5600,
        bb: 27,
        rb: 20,
      }),
    );
  }

  const processedRows = normalizeRawRecordsForPrecompute(rows, "store-test");
  const targetDate = dates[dates.length - 1];

  const snapRawBonus = buildHuntScoreSnapshots(rows, rows, "HINODE大野城店", "hinode-onojo-f", "minrepo", {
    targetDate,
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapFallbackBonus = buildHuntScoreSnapshots(
    processedRows,
    processedRows,
    "HINODE大野城店",
    "hinode-onojo-f",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "bonus",
      includeMachineEvaluationMetrics: false,
    },
  );
  const snapFallbackGrape = buildHuntScoreSnapshots(
    processedRows,
    processedRows,
    "HINODE大野城店",
    "hinode-onojo-f",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  const mapOf = (snaps) => new Map(snaps[0].rows.map((r) => [r.slotNumber, r.huntScore]));
  const rawMap = mapOf(snapRawBonus);
  const fbBonusMap = mapOf(snapFallbackBonus);
  const fbGrapeMap = mapOf(snapFallbackGrape);

  assert.equal(rawMap.get("1751"), fbBonusMap.get("1751"));
  assert.equal(rawMap.get("1752"), fbBonusMap.get("1752"));
  assert.equal(fbBonusMap.get("1751"), fbGrapeMap.get("1751"));
  assert.equal(fbBonusMap.get("1752"), fbGrapeMap.get("1752"));
  assert.ok(rawMap.get("1751") >= 70, `expected deep slump score >= 70, got ${rawMap.get("1751")}`);
  assert.ok(rawMap.get("1752") <= 15, `expected win streak score <= 15, got ${rawMap.get("1752")}`);
});

test("HINODE大野城式Fは全4区分混在・単日90暦日切出し・全期間・純符号90日超でも完全一致する", () => {
  const startDate = "2026-07-01";
  const totalDays = 115; // 90暦日超＋途中に実差枚→符号のみ切替
  const dates = Array.from({ length: totalDays }, (_, idx) => addDays(startDate, idx));

  const machines = [
    { name: "ネオアイムジャグラーEX", slots: ["101", "102", "103"] },
    { name: "沖ドキ！ＢＬＡＣＫ", slots: ["201", "202", "203"] },
    { name: "L東京喰種", slots: ["301", "302", "303"] },
    { name: "ニューパルサーＤＸ３", slots: ["401", "402", "403"] },
  ];

  const allRows = [];
  for (let dIdx = 0; dIdx < dates.length; dIdx += 1) {
    const date = dates[dIdx];
    const isSignDay = dIdx >= 80; // Day 80以降は符号のみ
    for (let mIdx = 0; mIdx < machines.length; mIdx += 1) {
      const m = machines[mIdx];
      for (let sIdx = 0; sIdx < m.slots.length; sIdx += 1) {
        const seed = (dIdx + 1) * 31 + (mIdx + 1) * 17 + (sIdx + 1) * 13;
        const rawReal = ((seed * 37) % 5000) - 2600;
        const games = 2500 + ((seed * 73) % 4500);
        const bb = Math.max(1, Math.round(games / (230 + ((seed * 19) % 120))));
        const rb = mIdx === 2 ? 0 : Math.max(1, Math.round(games / (280 + ((seed * 23) % 160))));
        const diff = isSignDay ? (rawReal < 0 ? -1 : rawReal > 0 ? 1 : 0) : rawReal;
        allRows.push(
          createRow(m.name, date, m.slots[sIdx], {
            diff,
            games,
            bb,
            rb,
          }),
        );
      }
    }
  }

  const normalized = normalizeRawRecordsForPrecompute(allRows, "store-test");
  const mixedFull = buildHuntScoreSnapshots(normalized, normalized, "HINODE大野城店", "hinode-onojo-f", "minrepo");
  const mixedByDate = new Map(mixedFull.map((s) => [s.baseDate, s]));

  const checkDates = [dates[75], dates[84], dates[110], dates[totalDays - 1]];
  for (const m of machines) {
    const singleRows = normalized.filter((r) => r.machine_name === m.name);
    const singleFull = buildHuntScoreSnapshots(singleRows, singleRows, "HINODE大野城店", "hinode-onojo-f", "minrepo");
    const singleByDate = new Map(singleFull.map((s) => [s.baseDate, s]));

    for (const td of checkDates) {
      const cutoffDate = addDays(td, -89);
      const slicedRows = singleRows.filter((r) => r.target_date >= cutoffDate && r.target_date <= td);
      const singleDay = buildHuntScoreSnapshots(slicedRows, slicedRows, "HINODE大野城店", "hinode-onojo-f", "minrepo", {
        targetDate: td,
      });

      const fullRows = singleByDate.get(td)?.rows ?? [];
      const dayRows = singleDay[0]?.rows ?? [];
      const canonicalName = fullRows[0]?.machineName ?? m.name;
      const mixedRows = (mixedByDate.get(td)?.rows ?? []).filter((r) => r.machineName === canonicalName);

      assert.equal(dayRows.length, fullRows.length);
      assert.equal(mixedRows.length, fullRows.length);
      for (const row of fullRows) {
        const dRow = dayRows.find((r) => r.slotNumber === row.slotNumber);
        const mRow = mixedRows.find((r) => r.slotNumber === row.slotNumber);
        assert.equal(dRow?.huntScore, row.huntScore, `singleDay mismatch ${m.name} ${td} #${row.slotNumber}`);
        assert.equal(mRow?.huntScore, row.huntScore, `mixed mismatch ${m.name} ${td} #${row.slotNumber}`);
      }
    }
  }

  // 純符号のみ日（90日超で実差枚0件）でも沖ドキ・AT・Aタイプが正しく差をつけて採点される
  const pureSignRows = [];
  for (let dIdx = 0; dIdx < 10; dIdx += 1) {
    const date = addDays("2027-01-01", dIdx);
    // 301: 毎日高稼働で連続負け
    pureSignRows.push(createRow("L東京喰種", date, 301, { diff: -1, games: 6000, bb: 15, rb: 0 }));
    // 302: 毎日勝ち
    pureSignRows.push(createRow("L東京喰種", date, 302, { diff: 1, games: 5500, bb: 25, rb: 0 }));
    // 201: 沖ドキ 高稼働・連敗・当たり不足
    pureSignRows.push(createRow("沖ドキ！ＢＬＡＣＫ", date, 201, { diff: -1, games: 4200, bb: 8, rb: 4 }));
    // 202: 沖ドキ 低稼働・連勝・当たり過多
    pureSignRows.push(createRow("沖ドキ！ＢＬＡＣＫ", date, 202, { diff: 1, games: 1500, bb: 22, rb: 10 }));
  }
  const pureTarget = addDays("2027-01-01", 9);
  const pureSnap = buildHuntScoreSnapshots(pureSignRows, pureSignRows, "HINODE大野城店", "hinode-onojo-f", "minrepo", {
    targetDate: pureTarget,
  });
  const normM = (v) => String(v ?? "").normalize("NFKC").replace(/[\s\u3000]+/gu, "");
  const scoreOf = (mn, slot) =>
    pureSnap[0].rows.find((r) => normM(r.machineName) === normM(mn) && r.slotNumber === String(slot))?.huntScore;
  assert.ok(scoreOf("L東京喰種", 301) >= 85, `AT pure-sign slump expected >=85, got ${scoreOf("L東京喰種", 301)}`);
  assert.ok(scoreOf("L東京喰種", 302) <= 10, `AT pure-sign win expected <=10, got ${scoreOf("L東京喰種", 302)}`);
  assert.ok(scoreOf("沖ドキ！ＢＬＡＣＫ", 201) >= 80, `Okidoki pure-sign slump expected >=80, got ${scoreOf("沖ドキ！ＢＬＡＣＫ", 201)}`);
  assert.ok(scoreOf("沖ドキ！ＢＬＡＣＫ", 202) <= 10, `Okidoki pure-sign win expected <=10, got ${scoreOf("沖ドキ！ＢＬＡＣＫ", 202)}`);
});
