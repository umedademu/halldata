import test from "node:test";
import assert from "node:assert/strict";

import {
  isPrecomputedBacktestPayloadValid,
  listDefaultPrecomputeLogicKeysForStore,
  resolveFixedStoreHuntScoreLogic,
  unpackPrecomputedBacktestPayload,
} from "../lib/backtest-precompute.js";
import {
  canFilterCrossStoreRowsOnClient,
  parseCrossStoreOptionsFromFormData,
} from "../lib/cross-store-backtest-client.js";
import { buildHuntScoreBacktestDetail } from "../lib/hunt-backtest.js";
import {
  canReaggregateBacktestOnClient,
  parseBacktestOptionsFromFormData,
} from "../lib/hunt-backtest-client.js";
import {
  formatHuntBacktestBookmarkSummary,
  normalizeHuntBacktestBookmark,
} from "../lib/hunt-bookmark.js";
import {
  buildHuntScoreSnapshots,
  getDefaultHuntScoreLogicKey,
} from "../lib/hunt-score.js";
import {
  MIGRATED_STORE_DEFAULT_LOGIC_KEYS,
  decodeHuntScoreLogicCookieValue,
  encodeHuntScoreLogicCookieValue,
  resolveFixedHuntScoreLogicKey,
  shouldResetSavedHuntScoreLogic,
  stripHuntScoreLogicEntries,
} from "../lib/hunt-score-logic-selection.js";
import {
  buildMachineEvaluationCookieOverrides,
  buildStoreMachineEvaluationSettings,
} from "../lib/machine-evaluation.js";
import {
  decodeFormStatePayload,
  encodeFormStateEntries,
} from "../lib/result-display-state.js";
import { computePrecomputedFilesForStore } from "../scripts/precompute-backtest-snapshots.mjs";

function buildSlotRow({
  date,
  slotNumber,
  machineName,
  differenceValue = -500,
  gamesCount = 4500,
  bbCount = 14,
  rbCount = 12,
}) {
  return {
    target_date: date,
    slot_number: String(slotNumber),
    machine_name: machineName,
    difference_value: differenceValue,
    games_count: gamesCount,
    bb_count: bbCount,
    rb_count: rbCount,
  };
}

test("全店舗で古いCookieやv2保存Cookieが残っていても常に各店舗の現行ベスト既定ロジックが強制適用される", () => {
  const testStores = [
    ["A-PARK屋形原", "apark-yakatabaru-d"],
    ["プラザ博多", "plaza-hakata-v3"],
    ["GOGOアリーナ天神", "gogo-v3"],
    ["MJアリーナ干隈店", "mj-arena-hoshiguma"],
    ["MJアリーナ井尻店", "mj-arena-ijiri-d"],
    ["MJアリーナ板付店", "mj-arena-itazuke"],
    ["MJアリーナ空港店", "mj-arena-airport-c"],
    ["MJアリーナ久留米店", "mj-arena-kurume"],
    ["キャロル96津福本店", "carol96-tsubuku"],
    ["ベルエアMAX本城店", "belair-max-honjo"],
    ["プラザ3", "plaza3-v2"],
    ["Aパーク春日店", "apark-v31"],
    ["スロットまるみつ大橋店", "slot-marumitsu-ohashi-c"],
    ["プラザ天神", "plaza-tenjin-v2"],
    ["プラザ本店", "plaza-honten"],
    ["プラザ本店II", "plaza-honten-ii"],
    ["HINODE大野城店", "hinode-onojo-f"],
    ["HINODE志免店", "hinode-shime"],
    ["玉屋409雑餉隈", "tamaya-zasshonokuma-v3"],
    ["玉屋555大橋店", "tamaya-ohashi-v2"],
    ["SLOT玉屋222中尾", "tamaya-222-nakao"],
    ["ワンダーランド南ヶ丘店", "wonderland-minamigaoka-d"],
    ["ワンダーランド百年橋店", "wonderland-hyakunebashi"],
    ["ワンダーランド須恵店", "wonderland-sue-c"],
    ["ワンダーランド小郡三沢店", "wonderland-ogori-misawa"],
    ["ワンダーランド1188福岡東店", "wonderland-1188-fukuokahigashi-v1"],
    ["ワンダーランド1188大刀洗店", "wonderland-1188-tachiarai"],
    ["MJアリーナ志免店", "mj-arena-shime"],
    ["ビームヒカリ", "beam-hikari-store-common-v2"],
    ["メガビーム朝倉999", "mega-beam-asakura-a"],
    ["荒江プラザ", "arae-plaza"],
    ["那珂川キング本店", "apark"],
    ["キング2", "apark"],
    ["那珂川ゴールデンラッキー", "nakagawa-golden-lucky"],
    ["スーパーハリウッド1120", "super-hollywood-1120"],
    ["エムザス小笹店", "mzas-ozasa"],
    ["Eスペース600空港店", "espace-600-kuko"],
    ["Eスペース篠栗店", "espace-sasaguri"],
    ["123博多店", "123-hakata-v2"],
    ["GION 1・1", "gion-1-1-v1"],
    ["BOOM天神本店", "boom-tenjin-v2"],
    ["未登録テスト店舗", "apark"],
  ];

  assert.equal(MIGRATED_STORE_DEFAULT_LOGIC_KEYS.size, 39);

  for (const [storeName, expectedDefaultKey] of testStores) {
    const actualDefaultKey = getDefaultHuntScoreLogicKey(storeName);
    assert.equal(actualDefaultKey, expectedDefaultKey, `${storeName} の既定ロジック`);

    // 旧v1形式のCookie
    assert.equal(
      decodeHuntScoreLogicCookieValue(encodeURIComponent("loss-days-5"), actualDefaultKey),
      expectedDefaultKey,
      `${storeName} の旧v1 Cookieは無視して既定ベスト1本へ統一する`,
    );
    // v2形式のCookie（既定一致・不一致どちらでも手動選択は効かせない）
    const v2SameDefault = encodeHuntScoreLogicCookieValue("apark", actualDefaultKey);
    const v2OldDefault = encodeHuntScoreLogicCookieValue("123-hakata-a", "old-default");
    assert.equal(
      decodeHuntScoreLogicCookieValue(v2SameDefault, actualDefaultKey),
      expectedDefaultKey,
    );
    assert.equal(
      decodeHuntScoreLogicCookieValue(v2OldDefault, actualDefaultKey),
      expectedDefaultKey,
    );
    assert.equal(resolveFixedHuntScoreLogicKey(actualDefaultKey), expectedDefaultKey);
    assert.equal(shouldResetSavedHuntScoreLogic(actualDefaultKey, actualDefaultKey), true);
  }
});

test("フォーム保存状態や古いURL条件からロジック指定と複数結合モードのみを除去し他条件は保持する", () => {
  const raw = encodeFormStateEntries(
    [
      ["periodMode", "recent"],
      ["recentDays", "90"],
      ["huntScoreLogicKey", "wonderland-minamigaoka-b"],
      ["logicConditionMode", "and"],
      ["logicKey", "apark"],
      ["machine", "ネオアイムジャグラーEX"],
    ],
    { defaultLogicKey: "wonderland-minamigaoka-b" },
  );
  const parsed = decodeFormStatePayload(raw);
  assert.deepEqual(stripHuntScoreLogicEntries(parsed.entries), [
    ["periodMode", "recent"],
    ["recentDays", "90"],
    ["machine", "ネオアイムジャグラーEX"],
  ]);

  // 古いブックマークに複数ロジックやAND条件が残っていても壊れず1本固定前提へ正規化される
  const normalizedBookmark = normalizeHuntBacktestBookmark(
    {
      storeId: "store-test",
      machineNames: ["マイジャグラーV"],
      huntScoreLogicKeys: ["apark", "loss-days-5"],
      logicConditionMode: "and",
      recentDays: 60,
      machineRankMin: 1,
      machineRankMax: 1,
    },
    "store-test",
  );
  assert.deepEqual(normalizedBookmark.huntScoreLogicKeys, []);
  assert.equal(normalizedBookmark.logicConditionMode, "sum");
  assert.equal(normalizedBookmark.recentDays, 60);
  const summary = formatHuntBacktestBookmarkSummary(normalizedBookmark);
  assert.equal(summary.includes("ロジック2件"), false);
});

test("機種別評価はロジックを既定ベスト1本へ固定しつつ、同ロジック内の採用条件切替だけは維持する", () => {
  const defaultRows = buildStoreMachineEvaluationSettings(
    "ワンダーランド南ヶ丘店",
    ["マイジャグラーV", "ゴーゴージャグラー３"],
    {},
  );
  const myJugglerDefault = defaultRows.find((row) => row.machineName === "マイジャグラーV");
  assert.ok(myJugglerDefault?.logicKey);
  assert.ok(myJugglerDefault?.logicName);
  assert.equal(myJugglerDefault.logicOptions.length, 1);
  assert.equal(myJugglerDefault.logicOptions[0].key, myJugglerDefault.defaultLogicKey);

  // 同ロジック内の別採用条件はCookieで切り替え可能
  const altCondition = myJugglerDefault.conditionOptions.find(
    (option) => option.key && option.key !== myJugglerDefault.defaultConditionKey,
  );
  assert.ok(altCondition, "切り替え用の別採用条件が存在すること");

  const withValidConditionOverride = buildStoreMachineEvaluationSettings(
    "ワンダーランド南ヶ丘店",
    ["マイジャグラーV"],
    {
      version: 1,
      machines: {
        [myJugglerDefault.machineKey]: ["other-store-invalid-logic", altCondition.key],
      },
    },
  )[0];
  assert.equal(withValidConditionOverride.logicKey, myJugglerDefault.defaultLogicKey);
  assert.equal(withValidConditionOverride.conditionKey, altCondition.key);

  // 他ロジック由来の無効な採用条件がCookieに残っていた場合は既定採用条件へ安全に戻る
  const withStaleConditionOverride = buildStoreMachineEvaluationSettings(
    "ワンダーランド南ヶ丘店",
    ["マイジャグラーV"],
    {
      version: 1,
      machines: {
        [myJugglerDefault.machineKey]: ["other-store-invalid-logic", "nonexistent-condition-key"],
      },
    },
  )[0];
  assert.equal(withStaleConditionOverride.logicKey, myJugglerDefault.defaultLogicKey);
  assert.equal(withStaleConditionOverride.conditionKey, myJugglerDefault.defaultConditionKey);

  // 機種別ロジックを持たない店舗では、他店ロジックのCookie上書きが無効化される
  const unsetStoreRow = buildStoreMachineEvaluationSettings(
    "機種別未設定テスト店舗",
    ["マイジャグラーV"],
    {
      version: 1,
      machines: {
        [myJugglerDefault.machineKey]: [myJugglerDefault.defaultLogicKey, myJugglerDefault.defaultConditionKey],
      },
    },
  )[0];
  assert.equal(unsetStoreRow.logicKey, "");
  assert.equal(unsetStoreRow.conditionKey, "");

  // Cookie書き出しも既定ロジックに固定された採用条件差分だけを保存する
  const overrides = buildMachineEvaluationCookieOverrides([
    { ...myJugglerDefault, logicKey: "tampered-logic", conditionKey: altCondition.key },
    { ...unsetStoreRow, logicKey: "tampered-logic", conditionKey: altCondition.key },
  ]);
  assert.deepEqual(overrides.machines, {
    [myJugglerDefault.machineKey]: [myJugglerDefault.defaultLogicKey, altCondition.key],
  });
});

test("店舗横断バックテストは各店舗それぞれのベスト既定ロジックで計算・事前計算再利用・クライアント絞込が整合する", () => {
  const stores = [
    { id: "store-apark-kasuga", storeName: "Aパーク春日店", expectedLogicKey: "apark-v31" },
    {
      id: "store-wl-minamigaoka",
      storeName: "ワンダーランド南ヶ丘店",
      expectedLogicKey: "wonderland-minamigaoka-d",
    },
    { id: "store-generic", storeName: "一般テスト店", expectedLogicKey: "apark" },
  ];

  const dates = Array.from({ length: 14 }, (_, index) => {
    const day = String(index + 1).padStart(2, "0");
    return `2026-06-${day}`;
  });
  const rows = [];
  for (let dayIndex = 0; dayIndex < dates.length; dayIndex += 1) {
    const date = dates[dayIndex];
    rows.push(
      buildSlotRow({
        date,
        slotNumber: 101,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 2 === 0 ? -900 : 1200,
        gamesCount: 5400,
        bbCount: dayIndex % 2 === 0 ? 14 : 24,
        rbCount: dayIndex % 2 === 0 ? 12 : 22,
      }),
      buildSlotRow({
        date,
        slotNumber: 102,
        machineName: "マイジャグラーV",
        differenceValue: dayIndex % 3 === 0 ? -1400 : 700,
        gamesCount: 4900,
        bbCount: 16,
        rbCount: 15,
      }),
    );
  }

  for (const store of stores) {
    const resolvedLogic = resolveFixedStoreHuntScoreLogic(store.storeName);
    assert.equal(resolvedLogic.key, store.expectedLogicKey);
    assert.deepEqual(listDefaultPrecomputeLogicKeysForStore(store.storeName), [
      store.expectedLogicKey,
    ]);

    const staticStore = {
      store: { id: store.id, storeName: store.storeName },
      summary: {
        latestDate: "2026-06-14",
        recordCount: rows.length,
        machineCount: 1,
        closedDateCount: 0,
      },
      machines: [
        {
          machineName: "マイジャグラーV",
          earliestDate: "2026-06-01",
          latestDate: "2026-06-14",
          slotCount: 2,
        },
      ],
    };

    const precomputedFiles = computePrecomputedFilesForStore({
      staticStore,
      records: rows,
      scoreDifferenceModes: ["bonus"],
      settingEstimateModes: ["bonus"],
      days: 90,
    });
    assert.equal(precomputedFiles.length, 1);
    assert.equal(precomputedFiles[0].payload.logicKey, store.expectedLogicKey);
    assert.equal(
      isPrecomputedBacktestPayloadValid(precomputedFiles[0].payload, {
        staticStore,
        logicKey: store.expectedLogicKey,
        scoreDifferenceMode: "bonus",
        settingEstimateMode: "bonus",
        targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-14" },
        requireAllTargetMachines: true,
        requireDefaultMachineEvaluation: false,
      }),
      true,
    );

    const liveSnapshots = buildHuntScoreSnapshots(
      rows,
      rows,
      store.storeName,
      store.expectedLogicKey,
      "bonus",
      { targetDateRange: { startDate: "2026-06-05", endDate: "2026-06-14" } },
    );
    const precomputedSnapshots = unpackPrecomputedBacktestPayload(
      JSON.parse(JSON.stringify(precomputedFiles[0].payload)),
    ).filter((s) => s.baseDate >= "2026-06-05" && s.baseDate <= "2026-06-14");
    const backtestOpts = {
      periodMode: "range",
      startDate: "2026-06-05",
      endDate: "2026-06-14",
      machineNames: ["マイジャグラーV"],
      machineTouched: true,
      huntScoreLogicKeys: [store.expectedLogicKey],
      includeBreakdowns: false,
    };
    assert.deepEqual(
      buildHuntScoreBacktestDetail(precomputedSnapshots, backtestOpts).total,
      buildHuntScoreBacktestDetail(liveSnapshots, backtestOpts).total,
    );
  }

  // ロジック選択欄を廃止したフォーム送信でも、店舗別・店舗横断ともクライアント即時再集計が有効
  const storeFormOptions = parseBacktestOptionsFromFormData([
    ["periodMode", "range"],
    ["startDate", "2026-06-06"],
    ["endDate", "2026-06-13"],
    ["machineTouched", "1"],
    ["machine", "マイジャグラーV"],
    ["scoreDifferenceMode", "bonus"],
    ["differenceMode", "bonus"],
    ["settingEstimateMode", "bonus"],
  ]);
  assert.equal(
    canReaggregateBacktestOnClient(storeFormOptions, {
      hasCompactSnapshots: true,
      loadedStartDate: "2026-06-05",
      loadedEndDate: "2026-06-14",
      storeLatestDate: "2026-06-14",
      loadedMachineNames: ["マイジャグラーV"],
      allMachineOptions: [
        { name: "マイジャグラーV", earliestDate: "2026-06-01", latestDate: "2026-06-14", slotCount: 2 },
      ],
      huntScoreLogicKeys: ["apark-v31"],
      scoreDifferenceMode: "bonus",
      settingEstimateMode: "bonus",
      beamHikariNeoSpatialSelectionEnabled: false,
    }),
    true,
  );

  const crossFormOptions = parseCrossStoreOptionsFromFormData([
    ["periodMode", "recent"],
    ["recentDays", "30"],
    ["machineTouched", "1"],
    ["machine", "マイジャグラーV"],
    ["scoreDifferenceMode", "bonus"],
    ["differenceMode", "bonus"],
    ["settingEstimateMode", "bonus"],
    ["settingDistribution", "hide"],
    ["machineRankMin", "1"],
    ["machineRankMax", "3"],
    ["machineRankRequired", "1"],
    ["selectedRankRequired", "1"],
    ["scoreMin", "70"],
    ["scoreRequired", "1"],
    ["rankingMetric", "differenceTotal"],
    ["limit", "50"],
  ]);
  assert.equal(
    canFilterCrossStoreRowsOnClient(crossFormOptions, {
      hasClientRows: true,
      useStoreDefaultLogic: true,
      huntScoreLogicKeys: [],
      periodMode: "recent",
      recentDays: 30,
      startDate: null,
      endDate: null,
      availableMachineNames: ["マイジャグラーV"],
      selectedMachineNames: ["マイジャグラーV"],
      combineAimJuggler: false,
      combineHanabi: false,
      scoreDifferenceMode: "bonus",
      differenceMode: "bonus",
      settingEstimateMode: "bonus",
      settingDistribution: "hide",
      eventFilters: { dayTails: [], zoro: false, weekdays: [], monthDays: [] },
      scoreMaxLimit: 100,
      machineRankMin: 1,
      machineRankMax: 3,
      selectedRankMin: null,
      selectedRankMax: null,
      scoreMin: 70,
      scoreMax: null,
      machineUpperGapMin: null,
      machineUpperGapMax: null,
      machineNextGapMin: null,
      machineNextGapMax: null,
      selectedUpperGapMin: null,
      selectedUpperGapMax: null,
      selectedNextGapMin: null,
      selectedNextGapMax: null,
      machineRankRequired: true,
      selectedRankRequired: true,
      scoreRequired: true,
      machineUpperGapRequired: false,
      machineNextGapRequired: false,
      selectedUpperGapRequired: false,
      selectedNextGapRequired: false,
      loadedMinSlotCount: null,
      loadedMaxSlotCount: null,
      loadedPrefectures: [],
      loadedAreaKeys: [],
    }),
    true,
  );
});
