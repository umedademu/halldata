import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  isHuntScoreTargetMachine,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import { classifyWonderlandHyakunebashiCategory } from "../lib/store-common-logics/wonderland-hyakunebashi.js";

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

test("ワンダーランド百年橋店の専用設定・既定ロジック・静的対象補完が正しく設定されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド百年橋店"), "wonderland-hyakunebashi");
  assert.equal(getDefaultHuntScoreLogicKey("ワンダーランド百年橋"), "wonderland-hyakunebashi");

  const detail = getHuntScoreLogicDetail("wonderland-hyakunebashi", "ワンダーランド百年橋店");
  assert.equal(detail.key, "wonderland-hyakunebashi");
  assert.equal(detail.name, "ワンダーランド百年橋式");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  assert.ok(
    options.some((opt) => opt.key === "wonderland-hyakunebashi" && opt.name === "ワンダーランド百年橋式"),
  );
  assert.equal(isHuntScoreTargetMachine("L戦国乙女5 業火を穿つ宿焔の双刃", "ワンダーランド百年橋店"), true);
});

test("ワンダーランド百年橋式の機種分類が4カテゴリを正確に判別する", () => {
  assert.equal(classifyWonderlandHyakunebashiCategory("マイジャグラーV"), "juggler");
  assert.equal(classifyWonderlandHyakunebashiCategory("ドラゴンハナハナ～閃光～"), "hanahana");
  assert.equal(classifyWonderlandHyakunebashiCategory("沖ドキ！ＢＬＡＣＫ"), "okidoki");
  assert.equal(classifyWonderlandHyakunebashiCategory("新ハナビ"), "atype");
  assert.equal(classifyWonderlandHyakunebashiCategory("L戦国乙女5 業火を穿つ宿焔の双刃"), "at");
});

test("ワンダーランド百年橋式は翌日暦日末尾一致+24・非ジャグ隣接高内容回避-5・14日空白リセット・単日90暦日切出し完全一致を満たす", () => {
  const dates = Array.from({ length: 105 }, (_, i) => addUtcDays("2026-06-01", i));
  const targetDate = dates.at(-1); // 2026-09-13 -> 翌日 2026-09-14 -> 末尾4!
  const rows = [];

  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast = i === dates.length - 1;
    // ジャグラー：1004(翌日末尾4一致 +24) vs 1005(同履歴・末尾不一致)
    rows.push(createRow("ネオアイムジャグラーEX", d, 1004, { diff: -500, games: 3000, bb: 9, rb: 8 }));
    rows.push(createRow("ネオアイムジャグラーEX", d, 1005, { diff: -500, games: 3000, bb: 9, rb: 8 }));
    // AT機：1102(隣1103が前日高内容で-5) vs 1106(隣に高内容なし・末尾不一致)
    rows.push(createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 1102, { diff: -500, games: 3200 }));
    rows.push(
      createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 1103, {
        diff: isLast ? 2600 : -200,
        games: isLast ? 5500 : 3200,
      }),
    );
    rows.push(createRow("L戦国乙女5 業火を穿つ宿焔の双刃", d, 1106, { diff: -500, games: 3200 }));
  }

  const full = buildHuntScoreSnapshots(rows, rows, "ワンダーランド百年橋店", "", "minrepo");
  const snap = full.find((s) => s.baseDate === targetDate);

  const j1004 = snap.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === "1004");
  const j1005 = snap.rows.find((r) => r.machineName === "ネオアイムジャグラーEX" && r.slotNumber === "1005");
  assert.equal(j1004.huntScore - j1005.huntScore, 24);

  const a1102 = snap.rows.find((r) => r.machineName === "L戦国乙女5 業火を穿つ宿焔の双刃" && r.slotNumber === "1102");
  const a1106 = snap.rows.find((r) => r.machineName === "L戦国乙女5 業火を穿つ宿焔の双刃" && r.slotNumber === "1106");
  assert.equal(a1106.huntScore - a1102.huntScore, 5);

  // 14暦日超ギャップ自動リセット確認
  const gapDates = [
    ...Array.from({ length: 10 }, (_, i) => addUtcDays("2026-06-01", i)),
    ...Array.from({ length: 3 }, (_, i) => addUtcDays("2026-09-18", i)),
  ];
  const gapRows = [];
  for (const d of gapDates) {
    gapRows.push(createRow("ネオアイムジャグラーEX", d, 1001, { diff: -1000, games: 3500, bb: 8, rb: 7 }));
  }
  const postOnly = gapRows.filter((r) => r.target_date >= "2026-09-18");
  const sWithPre = buildHuntScoreSnapshots(gapRows, gapRows, "ワンダーランド百年橋店", "wonderland-hyakunebashi", "minrepo", {
    targetDate: "2026-09-20",
  });
  const sPost = buildHuntScoreSnapshots(postOnly, postOnly, "ワンダーランド百年橋店", "wonderland-hyakunebashi", "minrepo", {
    targetDate: "2026-09-20",
  });
  assert.equal(sWithPre[0].rows[0].huntScore, sPost[0].rows[0].huntScore);
  // h=3(<5)で履歴上限48点（翌日9/21末尾1一致で+24 -> 最大72点）
  assert.ok(sWithPre[0].rows[0].huntScore <= 72);

  // 単機種・単日90暦日切出し完全一致
  const cutoff = addUtcDays(targetDate, -89);
  for (const mn of ["ネオアイムジャグラーEX", "L戦国乙女5 業火を穿つ宿焔の双刃"]) {
    const sliced = rows.filter((r) => r.machine_name === mn && r.target_date >= cutoff && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(sliced, sliced, "ワンダーランド百年橋店", "wonderland-hyakunebashi", "minrepo", {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: true,
    });
    const mixed = snap.rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixed.length);
    for (const row of mixed) {
      assert.equal(singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber)?.huntScore, row.huntScore);
    }
  }
});
