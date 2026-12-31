import test from "node:test";
import assert from "node:assert/strict";

import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
  getHuntScoreLogicDetail,
  listHuntScoreLogicOptions,
} from "../lib/hunt-score.js";
import {
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
} from "../lib/machine-evaluation.js";
import { isBeamHikariV2JugglerMachine } from "../lib/store-common-logics/beam-hikari-v2.js";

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

test("ビームヒカリの既定共通ロジックが ビームヒカリ式2.0 に昇格し、既存ロジック維持・AT12ハイブリッド構成が反映されている", () => {
  assert.equal(getDefaultHuntScoreLogicKey("ビームヒカリ"), "beam-hikari-store-common-v2");
  assert.equal(getDefaultHuntScoreLogicKey("ビームヒカリ店"), "beam-hikari-store-common-v2");

  const detail = getHuntScoreLogicDetail("beam-hikari-store-common-v2", "ビームヒカリ");
  assert.equal(detail.key, "beam-hikari-store-common-v2");
  assert.equal(detail.name, "ビームヒカリ式2.0");
  assert.equal(detail.windowDays, 7);
  assert.equal(detail.historyWindowDays, 90);

  const options = listHuntScoreLogicOptions();
  for (const key of [
    "beam-hikari-store-common-v1",
    "beam-hikari-store-common-v1s",
    "beam-hikari-store-common-v2",
  ]) {
    assert.ok(options.some((opt) => opt.key === key), `missing option: ${key}`);
  }

  assert.equal(isBeamHikariV2JugglerMachine("ネオアイムジャグラーEX"), true);
  assert.equal(isBeamHikariV2JugglerMachine("スマスロ ゴッドイーター リザレクション"), false);
  assert.equal(isBeamHikariV2JugglerMachine("Lパチスロ炎炎ノ消防隊2"), false);

  const settings = buildStoreMachineEvaluationSettings("ビームヒカリ", [
    "ネオアイムジャグラーEX",
    "スマスロ 甲鉄城のカバネリ 海門決戦",
    "スマスロモンキーターンV",
    "スマスロ ミリオンゴッド",
    "L東京喰種",
    "スマスロ北斗の拳 転生の章2",
    "Lパチスロ革命機ヴァルヴレイヴ2",
    "Lスマスロ北斗の拳",
    "沖ドキ！BLACK",
    "スマスロ ハナビ",
  ]);
  const byKey = new Map(settings.map((s) => [s.machineKey, s.logicKey]));
  assert.equal(byKey.get("neo-aim"), "beam-hikari-neo-aim-v2");
  assert.equal(byKey.get("kabaneri-kaimon"), "beam-hikari-kabaneri-kaimon");
  assert.equal(byKey.get("monkey"), "beam-hikari-monkey");
  assert.equal(byKey.get("million-god"), "beam-hikari-million-god");
  assert.equal(byKey.get("tokyo-ghoul"), "beam-hikari-tokyo-ghoul");
  assert.equal(byKey.get("hokuto-tensei"), "beam-hikari-hokuto-tensei");
  // VVV2・L北斗・沖ドキBLACK・スマスロハナビは既定個別割当から外れ共通v2側へ統合
  assert.equal(byKey.get("valvrave2"), "");
  assert.equal(byKey.get("hokuto-base"), "");
  assert.equal(byKey.get("okidoki-black"), "");
  assert.equal(byKey.get("smart-hanabi"), "");
});

test("ビームヒカリ式2.0は未登録AT機もBH_AT_v2Aで採点し、14日空白リセット・単日90暦日切出し完全一致を満たす", () => {
  const dates = Array.from({ length: 100 }, (_, i) => addUtcDays("2026-05-01", i));
  const rows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    const isLast = i === dates.length - 1;
    // 未登録AT（ゴッドイーター）：501は3連敗・中凹み・相対低稼働、502は2連勝・前日高内容高稼働
    rows.push(
      createRow("スマスロ ゴッドイーター リザレクション", d, 501, {
        diff: i >= 97 ? -800 : -200,
        games: i >= 98 ? 1600 : 3000,
      }),
    );
    rows.push(
      createRow("スマスロ ゴッドイーター リザレクション", d, 502, {
        diff: i >= 98 ? 3200 : 300,
        games: isLast ? 6500 : 4000,
      }),
    );
    // ジャグラー（ファンキー2）
    rows.push(
      createRow("ファンキージャグラー２ＫＴ", d, 701, {
        diff: -600,
        games: 2400,
        bb: 5,
        rb: 4,
      }),
    );
    rows.push(
      createRow("ファンキージャグラー２ＫＴ", d, 702, {
        diff: 1800,
        games: 5500,
        bb: 25,
        rb: 22,
      }),
    );
  }

  const targetDate = dates.at(-1);
  const full = buildHuntScoreSnapshots(rows, rows, "ビームヒカリ", "", "minrepo");
  const snap = full.find((s) => s.baseDate === targetDate);
  const ge501 = snap.rows.find((r) => r.machineName === "スマスロ ゴッドイーター リザレクション" && r.slotNumber === "501");
  const ge502 = snap.rows.find((r) => r.machineName === "スマスロ ゴッドイーター リザレクション" && r.slotNumber === "502");
  assert.ok(ge501.huntScore >= 70, `expected AT slump >=70, got ${ge501.huntScore}`);
  assert.ok(ge502.huntScore <= 15, `expected AT hot <=15, got ${ge502.huntScore}`);

  const fj701 = snap.rows.find((r) => r.machineName === "ファンキージャグラー２ＫＴ" && r.slotNumber === "701");
  const fj702 = snap.rows.find((r) => r.machineName === "ファンキージャグラー２ＫＴ" && r.slotNumber === "702");
  assert.ok(fj701.huntScore > fj702.huntScore);

  // 単機種・単日90暦日切出し完全一致
  const cutoff = addUtcDays(targetDate, -89);
  for (const mn of ["スマスロ ゴッドイーター リザレクション", "ファンキージャグラー２ＫＴ"]) {
    const sliced = rows.filter((r) => r.machine_name === mn && r.target_date >= cutoff && r.target_date <= targetDate);
    const singleDay = buildHuntScoreSnapshots(sliced, sliced, "ビームヒカリ", "beam-hikari-store-common-v2", "minrepo", {
      targetDate,
      settingEstimateMode: "grape",
      includeMachineEvaluationMetrics: false,
    });
    const mixed = snap.rows.filter((r) => r.machineName === mn);
    assert.equal(singleDay[0].rows.length, mixed.length);
    for (const row of mixed) {
      assert.equal(singleDay[0].rows.find((r) => r.slotNumber === row.slotNumber)?.huntScore, row.huntScore);
    }
  }
});

test("ビームヒカリのATウォームアップ0点期間がBH_AT_v2Aへ自動フォールバックし最若番台ロックバグを解消する", () => {
  // 5日分しかないミリオンゴッド（本来21日未満で全0点→最若番台1178固定になるケース）
  const dates = Array.from({ length: 6 }, (_, i) => addUtcDays("2026-08-01", i));
  const rows = [];
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i];
    // 1178(最若番): 連続大勝ち＋過稼働（本来最下位になるべき）
    rows.push(createRow("スマスロ ミリオンゴッド", d, 1178, { diff: 3200, games: 6000 }));
    // 1185(後ろ番): 3連敗・中凹み・低稼働（本来1位になるべき）
    rows.push(createRow("スマスロ ミリオンゴッド", d, 1185, { diff: -900, games: 2000 }));
  }

  const snaps = buildHuntScoreSnapshots(rows, rows, "ビームヒカリ", "", "minrepo", {
    includeMachineEvaluationMetrics: true,
  });
  const settings = buildStoreMachineEvaluationSettings("ビームヒカリ", ["スマスロ ミリオンゴッド"]);
  const decorated = decorateSnapshotsWithMachineEvaluation(snaps, settings, {
    storeName: "ビームヒカリ",
  });
  const snap = decorated.find((s) => s.baseDate === "2026-08-05");
  const r1178 = snap.rows.find((r) => r.slotNumber === "1178");
  const r1185 = snap.rows.find((r) => r.slotNumber === "1185");

  assert.equal(r1185.machineEvaluation.features.beamHikariAtWarmupFallback, true);
  assert.equal(r1185.machineEvaluation.rank, 1);
  assert.ok(r1185.machineEvaluation.score > r1178.machineEvaluation.score);
});
