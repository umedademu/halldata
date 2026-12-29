import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { getWonderlandMinamigaokaDMachineMode } from "../lib/store-common-logics/wonderland-minamigaoka-d.js";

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

test("ワンダーランド南ヶ丘店の既定共通ロジックが ワンダーランド南ヶ丘式D に昇格し既存A・B・Cも維持されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南ヶ丘店"), "wonderland-minamigaoka-d");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南ヶ丘"), "wonderland-minamigaoka-d");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド南が丘店"), "wonderland-minamigaoka-d");

  const detail = getHuntScoreLogicDetail("wonderland-minamigaoka-d", "ワンダーランド南ヶ丘店");
  assert.equal(detail.key, "wonderland-minamigaoka-d");
  assert.equal(detail.name, "ワンダーランド南ヶ丘式D");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of [
    "wonderland-minamigaoka-a",
    "wonderland-minamigaoka-b",
    "wonderland-minamigaoka-c",
    "wonderland-minamigaoka-d",
  ]) {
    assert.ok(options.some((option) => option.key === key), `missing option: ${key}`);
  }
  assert.ok(
    options.some(
      (option) =>
        option.key === "wonderland-minamigaoka-d" && option.name === "ワンダーランド南ヶ丘式D",
    ),
  );
});

test("ワンダーランド南ヶ丘式Dの3モード自動分岐がジャグラー・非ジャグAタイプ・AT/沖ドキを正しく分類する", () => {
  assert.equal(getWonderlandMinamigaokaDMachineMode("ネオアイムジャグラーEX"), "juggler");
  assert.equal(getWonderlandMinamigaokaDMachineMode("マイジャグラーV"), "juggler");
  assert.equal(getWonderlandMinamigaokaDMachineMode("ゴーゴージャグラー３"), "juggler");
  assert.equal(getWonderlandMinamigaokaDMachineMode("ニューキングハナハナ"), "atype");
  assert.equal(getWonderlandMinamigaokaDMachineMode("スマスロ ハナビ"), "atype");
  assert.equal(getWonderlandMinamigaokaDMachineMode("スマスロ 甲鉄城のカバネリ 海門決戦"), "at");
  assert.equal(getWonderlandMinamigaokaDMachineMode("L東京喰種"), "at");
  assert.equal(getWonderlandMinamigaokaDMachineMode("沖ドキ！ＧＯＬＤ-30"), "at");
});

test("ワンダーランド南ヶ丘式Dのジャグラーモードは距離1スライド+2・0G除外・履歴5日未満上限55・推定モード非依存を満たす", () => {
  const startDate = "2026-05-01";
  const rows = [];
  for (let day = 0; day < 25; day += 1) {
    const d = addUtcDays(startDate, day);
    const isLast = day === 24;
    const isZeroDay = day === 18;

    // 1301: 中程度沈み台・前日高内容台1302の隣（距離1スライド+2対象）
    const slumpRow = isZeroDay
      ? { diff: 0, games: 0, bb: 0, rb: 0 }
      : day >= 21
        ? { diff: -300, games: 2800, bb: 9, rb: 8 }
        : { diff: 100, games: 2800, bb: 10, rb: 9 };
    rows.push(createRow("マイジャグラーV", d, 1301, slumpRow));
    // 1302: 前日のみ高内容（1301への距離1スライド源）
    rows.push(
      createRow(
        "マイジャグラーV",
        d,
        1302,
        isLast
          ? { diff: 2800, games: 6000, bb: 30, rb: 28 }
          : { diff: -100, games: 3000, bb: 10, rb: 9 },
      ),
    );
    // 1305: 1301と全く同じ履歴だが隣に高内容なし（距離1スライドなし）
    rows.push(createRow("マイジャグラーV", d, 1305, slumpRow));
    // 1309: 履歴4日のみ（上限55点キャップ対象）
    if (day >= 21) {
      rows.push(createRow("マイジャグラーV", d, 1309, { diff: -500, games: 2800, bb: 6, rb: 6 }));
    }
  }

  const targetDate = addUtcDays(startDate, 24);
  const snapBonus = buildHuntScoreSnapshots(rows, rows, "ワンダーランド南ヶ丘店", "", "minrepo", {
    targetDate,
    settingEstimateMode: "bonus",
    includeMachineEvaluationMetrics: false,
  });
  const snapGrape = buildHuntScoreSnapshots(
    rows,
    rows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-d",
    "minrepo",
    {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    },
  );

  const bySlot = new Map(snapBonus[0].rows.map((r) => [r.slotNumber, r]));
  const bySlotGrape = new Map(snapGrape[0].rows.map((r) => [r.slotNumber, r]));

  // 1301と1305は距離1スライド(+2)分だけ差がつく
  assert.equal(
    bySlot.get("1301").huntScore - bySlot.get("1305").huntScore,
    2,
    `expected +2 slide diff, got ${bySlot.get("1301").huntScore} vs ${bySlot.get("1305").huntScore}`,
  );
  assert.equal(snapBonus[0].rows[0].slotNumber, "1301");
  assert.ok(bySlot.get("1309").huntScore <= 55, `short history cap expected <=55, got ${bySlot.get("1309").huntScore}`);

  for (const [slot, row] of bySlot.entries()) {
    assert.equal(row.huntScore, bySlotGrape.get(slot)?.huntScore);
  }
});

test("ワンダーランド南ヶ丘式DのATモード・atypeモード・14日超空白リセット・単日90暦日切出し完全一致を検証する", () => {
  const startDate = "2026-06-01";
  const totalDays = 105;
  const dates = Array.from({ length: totalDays }, (_, i) => addUtcDays(startDate, i));
  const allRows = [];

  for (let dIdx = 0; dIdx < dates.length; dIdx += 1) {
    const d = dates[dIdx];
    const isLast = dIdx === totalDays - 1;
    // AT機（L東京喰種：gap reset対象）：301は沈み＋前日低G上げ、302は前日高内容高稼働落とし、303は16日空き後に3日稼働のみ（キャップ55）
    allRows.push(
      createRow("L東京喰種", d, 301, {
        diff: isLast ? -800 : dIdx >= totalDays - 8 ? -900 : -200,
        games: isLast ? 1500 : 4000,
      }),
    );
    allRows.push(
      createRow("L東京喰種", d, 302, {
        diff: isLast ? 3200 : 400,
        games: isLast ? 7000 : 4200,
      }),
    );
    if (dIdx < totalDays - 20 || dIdx >= totalDays - 3) {
      allRows.push(createRow("L東京喰種", d, 303, { diff: -1200, games: 2200 }));
    }

    // 非ジャグAタイプ（ニューキングハナハナ）：式C atypeモードと完全一致するか確認
    allRows.push(
      createRow("ニューキングハナハナ", d, 401, {
        diff: -350,
        games: 3200,
        bb: 9,
        rb: 5,
      }),
    );
    allRows.push(
      createRow("ニューキングハナハナ", d, 402, {
        diff: 800,
        games: 3500,
        bb: 16,
        rb: 10,
      }),
    );
  }

  const targetDate = dates[totalDays - 1];
  const fullD = buildHuntScoreSnapshots(allRows, allRows, "ワンダーランド南ヶ丘店", "wonderland-minamigaoka-d", "minrepo");
  const fullByDate = new Map(fullD.map((s) => [s.baseDate, s]));

  // 単日90暦日切出し＋単機種で完全一致確認
  const cutoffDate = addUtcDays(targetDate, -89);
  for (const mn of ["L東京喰種", "ニューキングハナハナ"]) {
    const singleRows = allRows.filter((r) => r.machine_name === mn);
    const slicedRows = singleRows.filter((r) => r.target_date >= cutoffDate && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(
      slicedRows,
      slicedRows,
      "ワンダーランド南ヶ丘店",
      "wonderland-minamigaoka-d",
      "minrepo",
      { targetDate },
    );
    const mixedRows = fullByDate.get(targetDate).rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixedRows.length);
    for (const row of mixedRows) {
      const sRow = singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber);
      assert.equal(sRow.huntScore, row.huntScore, `singleDay mismatch ${mn} #${row.slotNumber}`);
    }
  }

  // AT 301(沈み低G) >> 302(前日高内容高G) かつ 303(16日空き後3日) <= 55
  const atRows = fullByDate.get(targetDate).rows.filter((r) => r.machineName === "L東京喰種");
  const atBySlot = new Map(atRows.map((r) => [r.slotNumber, r]));
  assert.ok(atBySlot.get("301").huntScore >= 75, `AT slump expected >=75, got ${atBySlot.get("301").huntScore}`);
  assert.ok(atBySlot.get("302").huntScore <= 25, `AT high-content drop expected <=25, got ${atBySlot.get("302").huntScore}`);
  assert.ok(atBySlot.get("303").huntScore <= 55, `AT post-gap cap expected <=55, got ${atBySlot.get("303").huntScore}`);

  // ニューキングハナハナは式C atypeモードと点数が完全一致
  const hanaRows = allRows.filter((r) => r.machine_name === "ニューキングハナハナ");
  const snapC = buildHuntScoreSnapshots(
    hanaRows,
    hanaRows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-c",
    "minrepo",
    { targetDate },
  );
  const snapD = buildHuntScoreSnapshots(
    hanaRows,
    hanaRows,
    "ワンダーランド南ヶ丘店",
    "wonderland-minamigaoka-d",
    "minrepo",
    { targetDate },
  );
  for (const rowC of snapC[0].rows) {
    const rowD = snapD[0].rows.find((r) => r.slotNumber === rowC.slotNumber);
    assert.equal(rowD.huntScore, rowC.huntScore, `atype inheritance mismatch #${rowC.slotNumber}`);
  }
});
