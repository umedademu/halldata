import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  classifyJugglerRbTone as classifyJugglerRbToneFromHelpers,
  extractPrimaryRbMetric as extractPrimaryRbMetricFromHelpers,
  hasExtractablePrimaryPayout as hasExtractablePrimaryPayoutFromHelpers,
  hasMechanicalPayoutMetric as hasMechanicalPayoutMetricFromHelpers,
  isJugglerReportLabel as isJugglerReportLabelFromHelpers,
  isMinrepoStoreUrl as isMinrepoStoreUrlFromHelpers,
  isStoreReportJugglerHot as isStoreReportJugglerHotFromHelpers,
  isStoreReportMinrepoAvailable as isStoreReportMinrepoAvailableFromHelpers,
  parseRbDenominator as parseRbDenominatorFromHelpers,
  resolveMachineReportGrade as resolveMachineReportGradeFromHelpers,
  resolveStoreMinrepoAvailability as resolveStoreMinrepoAvailabilityFromHelpers,
  resolveStoreReportDisplayEmoji as resolveStoreReportDisplayEmojiFromHelpers,
  resolveStoreReportOverallRank as resolveStoreReportOverallRankFromHelpers,
  resolveStoreReportRivalLevel as resolveStoreReportRivalLevelFromHelpers,
  STORE_REPORT_JUGGLER_HOT_BADGE as STORE_REPORT_JUGGLER_HOT_BADGE_FROM_HELPERS,
  STORE_REPORT_MINREPO_AVAILABLE_BADGE as STORE_REPORT_MINREPO_AVAILABLE_BADGE_FROM_HELPERS,
  STORE_REPORT_OVERALL_RANK_BY_KEY as STORE_REPORT_OVERALL_RANK_BY_KEY_FROM_HELPERS,
  STORE_REPORT_OVERALL_RANK_OPTIONS as STORE_REPORT_OVERALL_RANK_OPTIONS_FROM_HELPERS,
  STORE_REPORT_RIVAL_LEVEL_BY_KEY as STORE_REPORT_RIVAL_LEVEL_BY_KEY_FROM_HELPERS,
  STORE_REPORT_RIVAL_LEVEL_OPTIONS as STORE_REPORT_RIVAL_LEVEL_OPTIONS_FROM_HELPERS,
  stripDiffAndWinRateFromTableText as stripDiffAndWinRateFromTableTextFromHelpers,
} from "../lib/store-reports/format-helpers.js";
import {
  classifyJugglerRbTone,
  extractPrimaryRbMetric,
  getStoreInvestigationReport,
  getStoreInvestigationReportBadges,
  getStoreInvestigationReportRank,
  hasExtractablePrimaryPayout,
  hasMechanicalPayoutMetric,
  hasStoreInvestigationReport,
  isJugglerReportLabel,
  isMinrepoStoreUrl,
  isStoreReportJugglerHot,
  isStoreReportMinrepoAvailable,
  listStoreInvestigationReports,
  parseRbDenominator,
  resolveMachineReportGrade,
  resolveStoreMinrepoAvailability,
  resolveStoreReportDisplayEmoji,
  resolveStoreReportOverallRank,
  resolveStoreReportRivalLevel,
  STORE_REPORT_JUGGLER_HOT_BADGE,
  STORE_REPORT_MINREPO_AVAILABLE_BADGE,
  STORE_REPORT_OVERALL_RANK_BY_KEY,
  STORE_REPORT_OVERALL_RANK_OPTIONS,
  STORE_REPORT_RIVAL_LEVEL_BY_KEY,
  STORE_REPORT_RIVAL_LEVEL_OPTIONS,
  stripDiffAndWinRateFromTableText,
} from "../lib/store-reports/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WEB_ROOT = path.resolve(__dirname, "..");

const EXPECTED_STORES = [
  { storeId: "store-065aa3087019", storeName: "ワンダーランド南ヶ丘店" },
  { storeId: "store-fea2c4af16db", storeName: "HINODE大野城店" },
  { storeId: "store-91954c875a6a", storeName: "スーパーDステーション39筑紫野店" },
  { storeId: "store-dcf4251c5115", storeName: "ビームヒカリ" },
  { storeId: "store-d5fb2d273a83", storeName: "スーパーハリウッド1120" },
  { storeId: "store-880c56e5f43d", storeName: "玉屋409雑餉隈" },
  { storeId: "store-e0f6c17d91d1", storeName: "Aパーク春日店" },
  { storeId: "store-7c786b894240", storeName: "MJアリーナ井尻店" },
  { storeId: "store-ffbf859589b1", storeName: "キング2" },
  { storeId: "store-fea79707ee29", storeName: "MJアリーナ板付店" },
  { storeId: "store-88004ce89cd0", storeName: "那珂川キング本店" },
  { storeId: "store-4823f416c1a9", storeName: "那珂川ゴールデンラッキー" },
  { storeId: "store-04bf3fcc7ac4", storeName: "ワンダーランド須恵店" },
  { storeId: "store-6755cabccb31", storeName: "プラザ本店" },
  { storeId: "store-fb750ebf992a", storeName: "プラザ本店II" },
  { storeId: "store-2b7418153cd1", storeName: "玉屋555大橋店" },
  { storeId: "store-319288762256", storeName: "スロットまるみつ大橋店" },
  { storeId: "store-b699c7aad4e0", storeName: "ワンダーランド小郡三沢店" },
  { storeId: "store-5e2b4d9d9b6b", storeName: "MJアリーナ志免店" },
  { storeId: "store-bc6630fd9416", storeName: "A-PARK屋形原" },
  { storeId: "store-92468d93ec57", storeName: "SLOT玉屋222中尾" },
  { storeId: "store-d7d4f813ea38", storeName: "メガビーム朝倉999" },
  { storeId: "store-8e32538c8a50", storeName: "プラザ3" },
  { storeId: "store-7ad3fe23ee77", storeName: "HINODE志免店" },
  { storeId: "store-865896c003d2", storeName: "ワンダーランド百年橋店" },
  { storeId: "store-e079c6ec074a", storeName: "Eスペース600空港店" },
  { storeId: "store-989ff7880e17", storeName: "MJアリーナ空港店" },
  { storeId: "store-98040575ede7", storeName: "プラザ博多" },
  { storeId: "store-9f58635068ff", storeName: "ワンダーランド1188福岡東店" },
  { storeId: "store-0e08d2ca9864", storeName: "123博多店" },
  { storeId: "store-0786001981b3", storeName: "GION 1・1" },
  { storeId: "store-6fb7fbd87026", storeName: "BOOM天神本店" },
  { storeId: "store-d5192830597c", storeName: "プラザ天神" },
  { storeId: "store-da9b72cc95e8", storeName: "GOGOアリーナ天神" },
  { storeId: "store-c2d69a036259", storeName: "MJアリーナ久留米店" },
  { storeId: "store-1c88c3f8594d", storeName: "キャロル96津福本店" },
  { storeId: "store-04bd5fb6c633", storeName: "ベルエアMAX本城店" },
  { storeId: "store-0026a641ead1", storeName: "ワンダーランド1188大刀洗店" },
  { storeId: "store-75ed16b7ffe9", storeName: "Eスペース篠栗店" },
];

const NUMERIC_PAYOUT_PATTERN = /^-?\d+(?:\.\d+)?%$/;

function assertUniqueKeys(values, contextLabel) {
  const seen = new Set();
  for (const value of values) {
    assert.equal(seen.has(value), false, `重複キーを検出: ${contextLabel} -> ${value}`);
    seen.add(value);
  }
}

function collectReportDaySections(report) {
  const sections = [["eventDaySection", report.eventDaySection, false]];
  if (Array.isArray(report.specialDaySections)) {
    for (let i = 0; i < report.specialDaySections.length; i += 1) {
      const special = report.specialDaySections[i];
      sections.push([`specialDaySections[${special?.key || i}]`, special, false]);
    }
  }
  sections.push(["normalDaySection", report.normalDaySection, true]);
  return sections;
}

test("調査完了済みの全39店舗の調査レポートが重複なく登録され、ID・店舗名のどちらでも取得できる", () => {
  const reports = listStoreInvestigationReports();
  assert.equal(reports.length, 39);

  const ids = reports.map((report) => report.storeId);
  const names = reports.map((report) => report.storeName);
  assertUniqueKeys(ids, "storeId");
  assertUniqueKeys(names, "storeName");

  for (const expected of EXPECTED_STORES) {
    const byIdObject = getStoreInvestigationReport({ id: expected.storeId });
    const byNameObject = getStoreInvestigationReport({ storeName: expected.storeName });
    const byIdString = getStoreInvestigationReport(expected.storeId);
    const byNameString = getStoreInvestigationReport(expected.storeName);

    assert.ok(byIdObject, `${expected.storeName} (${expected.storeId}) が取得できること`);
    assert.equal(byIdObject.storeId, expected.storeId);
    assert.equal(byIdObject.storeName, expected.storeName);
    assert.equal(byIdObject, byNameObject);
    assert.equal(byIdObject, byIdString);
    assert.equal(byIdObject, byNameString);
    assert.equal(hasStoreInvestigationReport({ id: expected.storeId }), true);
  }

  assert.equal(getStoreInvestigationReport({ id: "store-unregistered", storeName: "未登録テスト店" }), null);
  assert.equal(hasStoreInvestigationReport({ id: "store-unregistered", storeName: "未登録テスト店" }), false);
  assert.equal(getStoreInvestigationReport(""), null);
  assert.equal(getStoreInvestigationReport(null), null);
});

test("各店舗のステータス区分（専用方式反映済み31・反映済み更新停止4・更新待ち2・見送り推奨2）が正しく反映されている", () => {
  const reports = listStoreInvestigationReports();
  const countByBadge = new Map();
  for (const report of reports) {
    countByBadge.set(report.statusBadge, (countByBadge.get(report.statusBadge) ?? 0) + 1);
  }

  assert.equal(countByBadge.get("専用方式反映済み"), 31);
  assert.equal(countByBadge.get("反映済み・更新停止中"), 4);
  assert.equal(countByBadge.get("条件付き有望・更新待ち"), 2);
  assert.equal(countByBadge.get("見送り推奨"), 2);

  assert.equal(getStoreInvestigationReport("store-865896c003d2")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-065aa3087019")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-fea2c4af16db")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-98040575ede7")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-9f58635068ff")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-0e08d2ca9864")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-6fb7fbd87026")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-d5192830597c")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-da9b72cc95e8")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-c2d69a036259")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-1c88c3f8594d")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-04bd5fb6c633")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-0026a641ead1")?.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReport("store-75ed16b7ffe9")?.statusBadge, "専用方式反映済み");

  assert.equal(getStoreInvestigationReport("store-319288762256")?.statusBadge, "反映済み・更新停止中");
  assert.equal(getStoreInvestigationReport("store-d7d4f813ea38")?.statusBadge, "反映済み・更新停止中");
  assert.equal(getStoreInvestigationReport("store-e079c6ec074a")?.statusBadge, "反映済み・更新停止中");
  assert.equal(getStoreInvestigationReport("store-0786001981b3")?.statusBadge, "反映済み・更新停止中");

  assert.equal(getStoreInvestigationReport("store-91954c875a6a")?.statusBadge, "条件付き有望・更新待ち");
  assert.equal(getStoreInvestigationReport("store-d5fb2d273a83")?.statusBadge, "条件付き有望・更新待ち");

  assert.equal(getStoreInvestigationReport("store-ffbf859589b1")?.statusBadge, "見送り推奨");
  assert.equal(getStoreInvestigationReport("store-88004ce89cd0")?.statusBadge, "見送り推奨");
  assert.equal(getStoreInvestigationReport("store-ffbf859589b1")?.verdictTone, "caution");
  assert.equal(getStoreInvestigationReport("store-88004ce89cd0")?.verdictTone, "caution");
});

test("全39店舗レポートの表見出し・本文から旧切替前提・未反映表現・内部ロジック名が排除されている", () => {
  const forbiddenPatterns = [
    /現行専用式|現行式[A-Z0-9]|次期新方式|次期式|検証候補式|既定ロジック|既定の汎用|店舗既定|現行既定|反映予定|本実装候補/,
    /比較・併用|切り替え可能/,
    /\b(?:apark|apark-v\d+|wonderland-[a-z0-9-]+|hinode-[a-z-]+|beam-hikari[a-z0-9-]*|tamaya-[a-z0-9-]+|mj-[a-z0-9-]+|plaza[a-z0-9-]*|slot-[a-z0-9-]+|super-hollywood[a-z0-9-]*|nakagawa-[a-z0-9-]+|king2-[a-z0-9-]+|espace-[a-z0-9-]+|mega-beam[a-z0-9-]*|123-hakata(?:-[a-z0-9]+)?|gion-1-1(?:-[a-z0-9]+)?|boom-tenjin(?:-[a-z0-9]+)?|gogo-v\d+|gogo-tenjin(?:-[a-z0-9]+)?|carol96-tsubuku(?:-[a-z0-9]+)?|belair-max-honjo(?:-[a-z0-9]+)?|CHIKU_JUG_v\d+|SH1120式|O-Interior|S-Rebound|WebME|BH_JUG|BH_AT)\b/,
    /Aパーク春日式|南ヶ丘式|HINODE大野城式|玉屋雑餉隈式|MJアリーナ井尻式|MJアリーナ板付式|MJアリーナ志免式|MJアリーナ空港式|MJアリーナ久留米式|キャロル96津福式|ベルエアMAX本城式|ワンダーランド須恵式|ワンダーランド百年橋式|ワンダーランド小郡三沢式|ワンダーランド1188福岡東式|ワンダーランド1188大刀洗式|プラザ本店式|プラザ本店II式|プラザ3式|プラザ博多式|プラザ天神式|玉屋555大橋店式|スロットまるみつ大橋式|Aパーク屋形原式|SLOT玉屋222中尾式|メガビーム朝倉式|HINODE志免式|Eスペース600空港式|Eスペース篠栗式|那珂川キング本店式|那珂川ゴールデンラッキー式|ビームヒカリ式|スーパーハリウッド1120式|123博多式|GION\s*1・1式|BOOM天神式|GOGO式/,
  ];

  for (const report of listStoreInvestigationReports()) {
    const serialized = JSON.stringify({
      statusBadge: report.statusBadge,
      verdictBadge: report.verdictBadge,
      logicStatusNotice: report.logicStatusNotice,
      quickCards: report.quickCards,
      eventDaySection: report.eventDaySection,
      specialDaySections: report.specialDaySections,
      normalDaySection: report.normalDaySection,
      verificationSection: report.verificationSection,
    });
    for (const pattern of forbiddenPatterns) {
      assert.doesNotMatch(
        serialized,
        pattern,
        `${report.storeName}(${report.storeId}) に旧表現・未反映表現・内部ロジック名が残っています: ${pattern}`,
      );
    }
  }
});

test("全33店舗レポートの必須構成・サンプル件数・RB確率・少数参考・一意キーが網羅されている", () => {
  const reports = listStoreInvestigationReports();

  for (const report of reports) {
    const label = `${report.storeName}(${report.storeId})`;
    assert.ok(report.statusBadge, `${label}: statusBadge`);
    assert.ok(report.verdictBadge, `${label}: verdictBadge`);
    assert.ok(report.verdictTone, `${label}: verdictTone`);
    assert.ok(report.analyzedDate, `${label}: analyzedDate`);
    assert.ok(report.periodSummary, `${label}: periodSummary`);
    assert.ok(report.locationSummary, `${label}: locationSummary`);
    assert.ok(report.logicStatusNotice, `${label}: logicStatusNotice`);
    assert.ok(
      report.eventDayTabLabel || report.eventDaySection?.tabLabel,
      `${label}: 特定日タブ見出し`,
    );

    assert.equal(report.quickCards.length, 4, `${label}: 要点カードは4枚`);
    assertUniqueKeys(
      report.quickCards.map((card) => card.id),
      `${label} quickCards.id`,
    );
    assert.ok(
      report.quickCards.some((card) => card.id === "morning-lineup"),
      `${label}: 朝の抽選・並びカードが存在すること`,
    );
    for (const card of report.quickCards) {
      assert.ok(card.eyebrow && card.headline && card.highlight, `${label}: card ${card.id}`);
      assert.ok(Array.isArray(card.bullets) && card.bullets.length > 0, `${label}: bullets`);
      assertUniqueKeys(card.bullets, `${label} card.${card.id}.bullets`);
    }

    if (Array.isArray(report.specialDaySections)) {
      assertUniqueKeys(
        report.specialDaySections.map((section) => section?.key),
        `${label}.specialDaySections.key`,
      );
      assertUniqueKeys(
        report.specialDaySections.map((section) => section?.tabLabel),
        `${label}.specialDaySections.tabLabel`,
      );
      for (const special of report.specialDaySections) {
        assert.ok(String(special?.key ?? "").trim(), `${label}.specialDaySections: key が必須`);
        assert.ok(
          String(special?.tabLabel ?? "").trim(),
          `${label}.specialDaySections.${special?.key}: tabLabel が必須`,
        );
      }
    }

    for (const [sectionKey, section] of collectReportDaySections(report)) {
      assert.ok(section?.title, `${label}.${sectionKey}.title`);
      assert.ok(section?.subtitle, `${label}.${sectionKey}.subtitle`);
      assert.ok(
        Array.isArray(section.categoryRows) && section.categoryRows.length > 0,
        `${label}.${sectionKey}.categoryRows`,
      );
      assertUniqueKeys(
        section.categoryRows.map((row) => row.category),
        `${label}.${sectionKey}.categoryRows`,
      );
      if (Array.isArray(section.highlightChips)) {
        assertUniqueKeys(section.highlightChips, `${label}.${sectionKey}.highlightChips`);
      }

      for (const row of section.categoryRows) {
        if (isJugglerReportLabel(row.category)) {
          assert.equal(
            /非ジャグ|合計|スマスロ|沖スロ|ハナハナ|その他/.test(row.category),
            false,
            `${label}.${sectionKey}: 非ジャグラー行がジャグラー判定に混入 -> ${row.category}`,
          );
        }
        if (NUMERIC_PAYOUT_PATTERN.test(String(row.basePayout ?? "").trim())) {
          assert.ok(String(row.baseSamples ?? "").trim(), `${label}.${sectionKey}.${row.category}.baseSamples`);
        }
        if (NUMERIC_PAYOUT_PATTERN.test(String(row.nextPayout ?? "").trim())) {
          assert.ok(String(row.nextSamples ?? "").trim(), `${label}.${sectionKey}.${row.category}.nextSamples`);
        }
      }

      assert.ok(
        Array.isArray(section.machineGroups) && section.machineGroups.length > 0,
        `${label}.${sectionKey}.machineGroups`,
      );
      assertUniqueKeys(
        section.machineGroups.map((group) => group.groupTitle),
        `${label}.${sectionKey}.machineGroups`,
      );

      for (const group of section.machineGroups) {
        const isJugglerGroup = isJugglerReportLabel(group.groupTitle);
        if (isJugglerGroup) {
          assert.equal(
            /非ジャグ|スマスロ|沖スロ|ハナハナ|その他/.test(group.groupTitle),
            false,
            `${label}.${sectionKey}: 非ジャグラーグループがジャグラー判定に混入 -> ${group.groupTitle}`,
          );
        }
        assert.ok(Array.isArray(group.machines) && group.machines.length > 0, `${label}.${sectionKey}.${group.groupTitle}`);
        assertUniqueKeys(
          group.machines.map((machine) => machine.name),
          `${label}.${sectionKey}.${group.groupTitle}.machines`,
        );

        for (const machine of group.machines) {
          for (const [payoutKey, samplesKey] of [
            ["basePayout", "baseSamples"],
            ["nextPayout", "nextSamples"],
            ["recentPayout", "recentSamples"],
          ]) {
            if (NUMERIC_PAYOUT_PATTERN.test(String(machine[payoutKey] ?? "").trim())) {
              assert.ok(
                String(machine[samplesKey] ?? "").trim(),
                `${label}.${sectionKey}.${machine.name}.${samplesKey} が空`,
              );
            }
          }

          if (isJugglerGroup && NUMERIC_PAYOUT_PATTERN.test(String(machine.basePayout ?? "").trim())) {
            const extracted = extractPrimaryRbMetric(machine.baseDetail);
            assert.ok(
              extracted.rbText,
              `${label}.${sectionKey}.${machine.name}.baseDetail にRB確率が必要: ${machine.baseDetail}`,
            );
          }

          if (machine.daySplit && /少数参考|単日参考/.test(machine.daySplit)) {
            assert.equal(
              machine.hasSmallSampleWarning,
              true,
              `${label}.${sectionKey}.${machine.name}: daySplitに少数/単日参考があるのにhasSmallSampleWarningが未設定`,
            );
          }
        }
      }
    }

    const verification = report.verificationSection;
    assert.ok(verification, `${label}: verificationSection`);
    assert.ok(
      Array.isArray(verification.eventDayAuditRows) && verification.eventDayAuditRows.length > 0,
      `${label}: eventDayAuditRows`,
    );
    assertUniqueKeys(
      verification.eventDayAuditRows.map((row) => row.label),
      `${label}.eventDayAuditRows`,
    );
    assert.equal(verification.storeTraits?.length, 4, `${label}: 4つの店舗特性が揃っていること`);
    assertUniqueKeys(
      verification.storeTraits.map((trait) => trait.title),
      `${label}.storeTraits`,
    );
    assert.ok(
      Array.isArray(verification.cautions) && verification.cautions.length > 0,
      `${label}: cautions`,
    );
    assertUniqueKeys(verification.cautions, `${label}.cautions`);

    const habitNotes = verification.habitNotes ?? verification.tailRotationNotes ?? [];
    assert.ok(Array.isArray(habitNotes) && habitNotes.length > 0, `${label}: habitNotes`);
    assertUniqueKeys(habitNotes, `${label}.habitNotes`);
  }
});

test("ワンダーランド百年橋店レポートは特定日・通常日とも主力18機種・RB確率・少数参考を網羅している", () => {
  const report = getStoreInvestigationReport("store-865896c003d2");
  assert.ok(report);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
      }
    }
  }

  const shinHanabiEvent = report.eventDaySection.machineGroups
    .flatMap((group) => group.machines)
    .find((machine) => machine.name === "新ハナビ");
  assert.ok(shinHanabiEvent);
  assert.match(shinHanabiEvent.daySplit, /少数参考/);
  assert.equal(shinHanabiEvent.hasSmallSampleWarning, true);
});

test("クライアントコンポーネントは format-helpers のみ参照し、全店舗データをバンドルへ同梱しない", () => {
  const componentSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-investigation-report.js"),
    "utf8",
  );
  assert.match(componentSource, /from\s+["']\.\.\/lib\/store-reports\/format-helpers["']/);
  assert.doesNotMatch(componentSource, /from\s+["']\.\.\/lib\/store-reports(?:\/index(?:\.js)?)?["']/);

  const directorySource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-directory.js"),
    "utf8",
  );
  assert.match(directorySource, /from\s+["']\.\.\/lib\/store-reports\/format-helpers["']/);
  assert.doesNotMatch(directorySource, /from\s+["']\.\.\/lib\/store-reports(?:\/index(?:\.js)?)?["']/);

  // format-helpers.js と index.js の再エクスポートが同一関数であること
  assert.equal(isJugglerReportLabel, isJugglerReportLabelFromHelpers);
  assert.equal(extractPrimaryRbMetric, extractPrimaryRbMetricFromHelpers);
  assert.equal(hasExtractablePrimaryPayout, hasExtractablePrimaryPayoutFromHelpers);
  assert.equal(parseRbDenominator, parseRbDenominatorFromHelpers);
  assert.equal(classifyJugglerRbTone, classifyJugglerRbToneFromHelpers);
  assert.equal(hasMechanicalPayoutMetric, hasMechanicalPayoutMetricFromHelpers);
  assert.equal(resolveMachineReportGrade, resolveMachineReportGradeFromHelpers);
  assert.equal(resolveStoreReportOverallRank, resolveStoreReportOverallRankFromHelpers);
  assert.equal(STORE_REPORT_OVERALL_RANK_OPTIONS, STORE_REPORT_OVERALL_RANK_OPTIONS_FROM_HELPERS);
  assert.equal(STORE_REPORT_OVERALL_RANK_BY_KEY, STORE_REPORT_OVERALL_RANK_BY_KEY_FROM_HELPERS);
  assert.equal(STORE_REPORT_JUGGLER_HOT_BADGE, STORE_REPORT_JUGGLER_HOT_BADGE_FROM_HELPERS);
  assert.equal(isStoreReportJugglerHot, isStoreReportJugglerHotFromHelpers);
  assert.equal(resolveStoreReportDisplayEmoji, resolveStoreReportDisplayEmojiFromHelpers);
  assert.equal(resolveStoreReportRivalLevel, resolveStoreReportRivalLevelFromHelpers);
  assert.equal(STORE_REPORT_RIVAL_LEVEL_OPTIONS, STORE_REPORT_RIVAL_LEVEL_OPTIONS_FROM_HELPERS);
  assert.equal(STORE_REPORT_RIVAL_LEVEL_BY_KEY, STORE_REPORT_RIVAL_LEVEL_BY_KEY_FROM_HELPERS);
  assert.equal(
    STORE_REPORT_MINREPO_AVAILABLE_BADGE,
    STORE_REPORT_MINREPO_AVAILABLE_BADGE_FROM_HELPERS,
  );
  assert.equal(isStoreReportMinrepoAvailable, isStoreReportMinrepoAvailableFromHelpers);
  assert.equal(isMinrepoStoreUrl, isMinrepoStoreUrlFromHelpers);
  assert.equal(resolveStoreMinrepoAvailability, resolveStoreMinrepoAvailabilityFromHelpers);
  assert.equal(stripDiffAndWinRateFromTableText, stripDiffAndWinRateFromTableTextFromHelpers);
});

test("ジャグラーシリーズのみRB確率強調の対象になり、抽出と色分け判定が正しく動く", () => {
  assert.equal(isJugglerReportLabel("① ジャグラー主力6機種"), true);
  assert.equal(isJugglerReportLabel("① ジャグラー主力6機種（現行78台・RB確率明記）"), true);
  assert.equal(isJugglerReportLabel("② 主力スマスロ・AT 7機種"), false);
  assert.equal(isJugglerReportLabel("③ 沖スロ・ハナハナ 3機種"), false);
  assert.equal(isJugglerReportLabel("④ その他Aタイプ 2機種"), false);

  const simple = extractPrimaryRbMetric("+858.6枚・勝率60.0%・RB 1/291.5");
  assert.equal(simple.rbText, "RB 1/291.5");
  assert.equal(simple.remainingDetail, "+858.6枚・勝率60.0%");

  const withParen = extractPrimaryRbMetric(
    "+184.2枚・勝率44.5%・RB 1/329.3（1の日 101.48%［26日・1,983台・RB 1/323.7］）",
  );
  assert.equal(withParen.rbText, "RB 1/329.3");
  assert.equal(
    withParen.remainingDetail,
    "+184.2枚・勝率44.5%（1の日 101.48%［26日・1,983台・RB 1/323.7］）",
  );

  assert.equal(parseRbDenominator("RB 1/291.5"), 291.5);
  assert.equal(classifyJugglerRbTone("RB 1/291.5"), "strong");
  assert.equal(classifyJugglerRbTone("RB 1/323.6"), "positive");
  assert.equal(classifyJugglerRbTone("RB 1/348.9"), "neutral");
  assert.equal(classifyJugglerRbTone("RB 1/374.0"), "negative");
});

test("プラザ博多レポートは特定日4層・純粋通常日とも主力18機種・RB確率・少数参考を網羅している", () => {
  const report = getStoreInvestigationReport("store-98040575ede7");
  assert.ok(report);
  assert.equal(report.storeName, "プラザ博多");
  assert.equal(report.statusBadge, "専用方式反映済み");

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
      }
    }
  }

  const tacosloEvent = report.eventDaySection.machineGroups
    .flatMap((group) => group.machines)
    .find((machine) => machine.name === "スマスロ タコスロ");
  assert.ok(tacosloEvent);
  assert.match(tacosloEvent.daySplit, /少数参考/);
  assert.equal(tacosloEvent.hasSmallSampleWarning, true);
});

test("ワンダーランド1188福岡東店レポートは特定日・通常日とも主力18機種・RB確率・少数参考・2位成績を網羅している", () => {
  const report = getStoreInvestigationReport("store-9f58635068ff");
  assert.ok(report);
  assert.equal(report.storeName, "ワンダーランド1188福岡東店");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const lycorisEvent = report.eventDaySection.machineGroups
    .flatMap((group) => group.machines)
    .find((machine) => machine.name === "スマスロ リコリス・リコイル");
  assert.ok(lycorisEvent);
  assert.match(lycorisEvent.daySplit, /少数参考/);
  assert.equal(lycorisEvent.hasSmallSampleWarning, true);
});

test("123博多店レポートは実態特定日（3のつく日）・通常日とも主力18機種・RB確率・少数参考・2位成績を網羅している", () => {
  const report = getStoreInvestigationReport("store-0e08d2ca9864");
  assert.ok(report);
  assert.equal(report.storeName, "123博多店");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /登録特定日.*実態とズレていたため.*3のつく日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const juohEvent = eventMachines.find((machine) => machine.name === "スマスロ獣王");
  assert.ok(juohEvent);
  assert.match(juohEvent.nextSamples, /少数参考/);
  assert.equal(juohEvent.hasSmallSampleWarning, true);
  assert.equal(juohEvent.nextRank2.smallSample, true);

  const okiBlackEvent = eventMachines.find((machine) => machine.name === "沖ドキ！ＢＬＡＣＫ");
  assert.ok(okiBlackEvent);
  assert.match(okiBlackEvent.nextSamples, /少数参考/);
  assert.equal(okiBlackEvent.hasSmallSampleWarning, true);
  assert.equal(okiBlackEvent.nextRank2.smallSample, true);

  const myVEvent = eventMachines.find((machine) => machine.name === "マイジャグラーV");
  assert.equal(myVEvent?.recentRank2?.smallSample, true);
});

test("GION 1・1レポートは更新停止保守枠・特定日（1のつく日）・通常日とも主力32機種・RB確率・少数参考・2位成績を網羅している", () => {
  const report = getStoreInvestigationReport("store-0786001981b3");
  assert.ok(report);
  assert.equal(report.storeName, "GION 1・1");
  assert.equal(report.statusBadge, "反映済み・更新停止中");
  assert.match(report.logicStatusNotice, /2025年10月29日.*更新が停止中/);
  assert.match(report.logicStatusNotice, /14暦日超の空白リセット/);
  assert.match(report.logicStatusNotice, /SアイムジャグラーEX.*6台/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 32);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        if (NUMERIC_PAYOUT_PATTERN.test(machine.nextPayout)) {
          assert.match(machine.nextDetail, /RB 1\//);
          assert.match(machine.recentDetail, /RB 1\//);
          assert.match(machine.nextRank2.detail, /RB 1\//);
          assert.match(machine.recentRank2.detail, /RB 1\//);
        }
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const tokyoRev = eventMachines.find((machine) => machine.name === "スマスロ 東京リベンジャーズ");
  assert.ok(tokyoRev);
  assert.match(tokyoRev.nextSamples, /少数参考/);
  assert.equal(tokyoRev.hasSmallSampleWarning, true);
  assert.equal(tokyoRev.nextRank2.smallSample, true);

  const shakeEvent = eventMachines.find((machine) => machine.name === "SHAKE BONUS TRIGGER");
  assert.ok(shakeEvent);
  assert.match(shakeEvent.baseSamples, /単日参考/);
  assert.equal(shakeEvent.hasSmallSampleWarning, true);
  assert.equal(shakeEvent.nextRank2.smallSample, true);
});

test("BOOM天神本店レポートは実態特定日（3・8のつく日）・通常日とも主力18機種・RB確率・2位成績・役割分担を網羅している", () => {
  const report = getStoreInvestigationReport("store-6fb7fbd87026");
  assert.ok(report);
  assert.equal(report.storeName, "BOOM天神本店");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /登録されている特定日.*実態とズレていたため.*3のつく日・8のつく日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const myV = eventMachines.find((machine) => machine.name === "マイジャグラーV");
  assert.equal(myV?.nextPayout, "105.65%");
  assert.equal(myV?.nextRank2?.payout, "105.24%");
  assert.equal(myV?.recentPayout, "109.61%");
  assert.equal(myV?.recentRank2?.payout, "108.30%");

  const tokyoGhoul = eventMachines.find((machine) => machine.name === "L東京喰種");
  assert.equal(tokyoGhoul?.nextPayout, "103.84%");
  assert.match(tokyoGhoul?.daySplit ?? "", /8の日1位 108\.50%/);
});

test("プラザ天神レポートは実態特定日（0・5・7・ゾロ目）・通常日とも主力18機種・RB確率・2位成績・役割分担・少数参考を網羅している", () => {
  const report = getStoreInvestigationReport("store-d5192830597c");
  assert.ok(report);
  assert.equal(report.storeName, "プラザ天神");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /登録されている特定日.*実態とズレていたため.*0のつく日・5のつく日・7のつく日・月と日がゾロ目の日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const hokuto = eventMachines.find((machine) => machine.name === "Lスマスロ北斗の拳");
  assert.equal(hokuto?.nextPayout, "105.59%");
  assert.equal(hokuto?.nextRank2?.payout, "104.33%");
  assert.equal(hokuto?.recentPayout, "105.62%");
  assert.equal(hokuto?.recentRank2?.payout, "103.28%");

  const tokyoGhoul = eventMachines.find((machine) => machine.name === "L東京喰種");
  assert.equal(tokyoGhoul?.nextPayout, "103.97%");
  assert.match(tokyoGhoul?.daySplit ?? "", /純0・7の日1位 105\.37%/);

  const isekaiBt = eventMachines.find((machine) => machine.name === "A-SLOT+異世界かるてっとBT");
  assert.ok(isekaiBt);
  assert.match(isekaiBt.recentSamples, /少数参考/);
  assert.equal(isekaiBt.hasSmallSampleWarning, true);
  assert.equal(isekaiBt.recentRank2.smallSample, true);
});

test("GOGOアリーナ天神レポートは実態特定日（0・5・ゾロ目）・通常日とも主力16機種・RB確率・2位成績・役割分担・少数参考・最優先総評ランクを網羅している", () => {
  const report = getStoreInvestigationReport("store-da9b72cc95e8");
  assert.ok(report);
  assert.equal(report.storeName, "GOGOアリーナ天神");
  assert.equal(report.overallRank, "top");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /7のつく日.*実態とズレていたため.*0のつく日・5のつく日・月と日がゾロ目の日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 16);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const monkey = eventMachines.find((machine) => machine.name === "スマスロモンキーターンV");
  assert.equal(monkey?.nextPayout, "109.87%");
  assert.equal(monkey?.nextRank2?.payout, "109.32%");
  assert.equal(monkey?.recentPayout, "104.99%");
  assert.equal(monkey?.recentRank2?.payout, "109.52%");

  const tolove = eventMachines.find((machine) => machine.name === "L ToLOVEるダークネス");
  assert.equal(tolove?.nextPayout, "106.38%");
  assert.equal(tolove?.recentPayout, "106.91%");

  const kabaneri = eventMachines.find((machine) => machine.name === "スマスロ 甲鉄城のカバネリ 海門決戦");
  assert.ok(kabaneri);
  assert.match(kabaneri.daySplit, /少数参考/);
  assert.equal(kabaneri.hasSmallSampleWarning, true);
});

test("MJアリーナ久留米店レポートは実態特定日（0・5・8のつく日）・通常日とも主力17機種・RB確率・2位成績・役割分担・少数参考・優良総評ランクを網羅している", () => {
  const report = getStoreInvestigationReport("store-c2d69a036259");
  assert.ok(report);
  assert.equal(report.storeName, "MJアリーナ久留米店");
  assert.equal(report.overallRank, "strong");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /0のつく日.*実態とズレていたため.*0のつく日・5のつく日・8のつく日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 17);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const kabaneri = eventMachines.find((machine) => machine.name === "スマスロ 甲鉄城のカバネリ 海門決戦");
  assert.equal(kabaneri?.nextPayout, "106.28%");
  assert.equal(kabaneri?.nextRank2?.payout, "103.38%");
  assert.equal(kabaneri?.recentPayout, "106.90%");
  assert.equal(kabaneri?.recentRank2?.payout, "109.26%");

  const neoAim = eventMachines.find((machine) => machine.name === "ネオアイムジャグラーEX");
  assert.equal(neoAim?.nextPayout, "104.23%");
  assert.equal(neoAim?.nextRank2?.payout, "103.02%");
  assert.equal(neoAim?.recentPayout, "103.45%");

  const ultra = eventMachines.find((machine) => machine.name === "ウルトラミラクルジャグラー");
  assert.ok(ultra);
  assert.match(ultra.daySplit, /少数参考/);
  assert.equal(ultra.hasSmallSampleWarning, true);
});

test("キャロル96津福本店レポートは特定日（6・9のつく日）・9の日AT特強／6の日高リフト特化タブ・通常日とも主力17機種・RB確率・2位成績・優良総評ランクを網羅している", () => {
  const report = getStoreInvestigationReport("store-1c88c3f8594d");
  assert.ok(report);
  assert.equal(report.storeName, "キャロル96津福本店");
  assert.equal(report.overallRank, "strong");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.match(report.logicStatusNotice, /6のつく日・9のつく日.*実態と完全一致/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 17);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const tokyoGhoul = eventMachines.find((machine) => machine.name === "L東京喰種");
  assert.equal(tokyoGhoul?.nextPayout, "109.14%");
  assert.equal(tokyoGhoul?.recentPayout, "109.30%");

  const sao2 = eventMachines.find((machine) => machine.name === "スロット ソードアート・オンラインⅡ");
  assert.equal(sao2?.nextPayout, "111.49%");
  assert.equal(sao2?.recentPayout, "113.37%");

  const myV = eventMachines.find((machine) => machine.name === "マイジャグラーV");
  assert.equal(myV?.nextPayout, "103.19%");
  assert.equal(myV?.nextRank2?.payout, "103.00%");
  assert.equal(myV?.recentPayout, "104.18%");

  const neoAim = eventMachines.find((machine) => machine.name === "ネオアイムジャグラーEX");
  assert.equal(neoAim?.nextPayout, "102.91%");
  assert.equal(neoAim?.nextRank2?.payout, "101.95%");
  assert.equal(neoAim?.recentPayout, "103.26%");

  assert.ok(Array.isArray(report.specialDaySections));
  assert.equal(report.specialDaySections.length, 2);
  assert.deepEqual(
    report.specialDaySections.map((section) => [section.key, section.tabLabel]),
    [
      ["day-9-at", "9のつく日（AT特強・高ベース）"],
      ["day-6-lift", "6のつく日（メリハリ高リフト）"],
    ],
  );
  assert.equal(report.specialDaySections[0].categoryRows[0].basePayout, "102.17%");
  assert.equal(report.specialDaySections[0].categoryRows[0].nextPayout, "104.80%");
  assert.equal(report.specialDaySections[0].machineGroups[0].machines.length, 8);
  assert.equal(report.specialDaySections[1].categoryRows.length, 5);
  assert.equal(
    report.specialDaySections[1].machineGroups.flatMap((g) => g.machines).length,
    17,
  );
  const day6Total = report.specialDaySections[1].categoryRows.find((r) => r.isTotal);
  assert.equal(day6Total?.nextPayout, "103.91%");
  assert.equal(day6Total?.nextRank2?.payout, "102.01%");
});

test("ベルエアMAX本城店レポートは特定日（3・9のつく日一本・特化日タブなし）・通常日とも主力17機種・RB確率・2位成績・少数参考・実差枚なし注記・最優先総評ランクを網羅している", () => {
  const report = getStoreInvestigationReport("store-04bd5fb6c633");
  assert.ok(report);
  assert.equal(report.storeName, "ベルエアMAX本城店");
  assert.equal(report.overallRank, "top");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.equal(report.specialDaySections, undefined);
  assert.match(report.logicStatusNotice, /3のつく日・9のつく日.*実態と完全一致/);
  assert.match(report.logicStatusNotice, /実差枚なし/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);
  assert.match(report.eventDaySection.baseColumnLabel, /25\/06\/15〜26\/12\/06/);
  assert.match(report.eventDaySection.machineRecentColumnLabel, /26\/09\/17〜26\/12\/06/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 17);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const happy = eventMachines.find((machine) => machine.name === "ハッピージャグラーＶＩＩＩ");
  assert.equal(happy?.nextPayout, "107.45%");
  assert.equal(happy?.recentPayout, "108.24%");

  const myV = eventMachines.find((machine) => machine.name === "マイジャグラーV");
  assert.equal(myV?.nextPayout, "105.90%");
  assert.equal(myV?.nextRank2?.payout, "106.99%");
  assert.equal(myV?.recentPayout, "106.81%");
  assert.equal(myV?.recentRank2?.payout, "108.52%");

  const neoAim = eventMachines.find((machine) => machine.name === "ネオアイムジャグラーEX");
  assert.equal(neoAim?.nextPayout, "105.57%");
  assert.equal(neoAim?.nextRank2?.payout, "105.45%");
  assert.equal(neoAim?.recentPayout, "105.68%");

  const monkey = eventMachines.find((machine) => machine.name === "スマスロモンキーターンV");
  assert.equal(monkey?.nextPayout, "105.47%");
  assert.equal(monkey?.recentPayout, "108.05%");

  for (const smallSplitName of ["スマスロ獣王", "スマスロ リコリス・リコイル", "スマスロ タコスロ"]) {
    const target = eventMachines.find((machine) => machine.name === smallSplitName);
    assert.ok(target);
    assert.match(target.daySplit, /少数参考/);
    assert.equal(target.hasSmallSampleWarning, true);
  }
});

test("ワンダーランド1188大刀洗店レポートは実態特定日（1・8のつく日一本・特化日タブなし）・通常日とも主力18機種・RB確率・2位成績・最優先総評ランク・差枚勝率ゼロを網羅している", () => {
  const report = getStoreInvestigationReport("store-0026a641ead1");
  assert.ok(report);
  assert.equal(report.storeName, "ワンダーランド1188大刀洗店");
  assert.equal(report.overallRank, "top");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.equal(report.specialDaySections, undefined);
  assert.match(report.logicStatusNotice, /31日が抜けて実態とズレていたため.*1のつく日・8のつく日/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);
  assert.match(report.eventDaySection.baseColumnLabel, /26\/01\/21〜26\/12\/31/);
  assert.match(report.eventDaySection.machineRecentColumnLabel, /26\/09\/21〜26\/12\/31/);
  assert.match(report.normalDaySection.baseColumnLabel, /26\/01\/22〜26\/12\/30/);
  assert.match(report.normalDaySection.machineRecentColumnLabel, /26\/09\/22〜26\/12\/30/);

  const serialized = JSON.stringify(report);
  assert.doesNotMatch(serialized, /差枚/);
  assert.doesNotMatch(serialized, /勝率/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const myV = eventMachines.find((machine) => machine.name === "マイジャグラーV");
  assert.equal(myV?.nextPayout, "104.24%");
  assert.equal(myV?.nextRank2?.payout, "102.75%");
  assert.equal(myV?.recentPayout, "102.56%");

  const ghoul = eventMachines.find((machine) => machine.name === "L東京喰種");
  assert.equal(ghoul?.nextPayout, "107.63%");
  assert.equal(ghoul?.nextRank2?.payout, "107.43%");
  assert.equal(ghoul?.recentPayout, "110.48%");

  const oki30 = eventMachines.find((machine) => machine.name === "沖ドキ!ゴージャス 30Φ");
  assert.equal(oki30?.nextPayout, "104.30%");
  assert.equal(oki30?.recentPayout, "106.56%");

  const normalMachines = report.normalDaySection.machineGroups.flatMap((group) => group.machines);
  const oki30Norm = normalMachines.find((machine) => machine.name === "沖ドキ!ゴージャス 30Φ");
  assert.equal(oki30Norm?.nextPayout, "104.98%");
  assert.equal(oki30Norm?.nextRank2?.payout, "102.28%");

  const morningCard = report.quickCards.find((card) => card.id === "morning-lineup");
  assert.match(morningCard.headline, /09:10参加券配布.*09:40抽選開始/);
  assert.match(morningCard.highlight, /100〜300人前後/);
  assert.match(morningCard.highlight, /888人打切/);
});

test("Eスペース篠栗店レポートは特定日（6のつく日）・毎月6日（AT特化）タブ・通常日とも主力18機種・RB確率・2位成績・ぼちぼち総評ランク・差枚勝率ゼロを網羅している", () => {
  const report = getStoreInvestigationReport("store-75ed16b7ffe9");
  assert.ok(report);
  assert.equal(report.storeName, "Eスペース篠栗店");
  assert.equal(report.overallRank, "moderate");
  assert.equal(report.jugglerHot, false);
  assert.equal(report.rivalLevel, "low");
  assert.equal(report.statusBadge, "専用方式反映済み");
  assert.equal(getStoreInvestigationReportBadges("store-75ed16b7ffe9").displayEmoji, "🍀🐢");
  assert.match(report.logicStatusNotice, /6のつく日.*実態と一致/);
  assert.doesNotMatch(report.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(report.normalDaySection.machineRecentColumnLabel, /全日/);
  assert.match(report.eventDaySection.baseColumnLabel, /25\/07\/06〜26\/12\/26/);
  assert.match(report.eventDaySection.machineRecentColumnLabel, /26\/09\/26〜26\/12\/26/);
  assert.match(report.normalDaySection.baseColumnLabel, /25\/07\/01〜26\/12\/31/);
  assert.match(report.normalDaySection.machineRecentColumnLabel, /26\/09\/22〜26\/12\/31/);

  const serialized = JSON.stringify(report);
  assert.doesNotMatch(serialized, /差枚/);
  assert.doesNotMatch(serialized, /勝率/);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    for (const row of section.categoryRows) {
      assert.ok(row.nextRank2?.payout, `${row.category}: nextRank2`);
      assert.ok(row.recentRank2?.payout, `${row.category}: recentRank2`);
    }

    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
        assert.match(machine.nextRank2.detail, /RB 1\//);
        assert.match(machine.recentRank2.detail, /RB 1\//);
      }
    }
    for (const machine of allMachines) {
      assert.ok(machine.nextRank2?.payout, `${machine.name}: nextRank2`);
      assert.ok(machine.recentRank2?.payout, `${machine.name}: recentRank2`);
    }
  }

  // 案Aパターン1：毎月6日（AT特化）独立タブ
  assert.ok(Array.isArray(report.specialDaySections));
  assert.equal(report.specialDaySections.length, 1);
  const day6At = report.specialDaySections[0];
  assert.equal(day6At.key, "day-6-at");
  assert.equal(day6At.tabLabel, "毎月6日（AT特化）");
  assert.match(day6At.baseColumnLabel, /25\/07\/06〜26\/12\/06/);
  assert.match(day6At.machineRecentColumnLabel, /26\/10\/06〜26\/12\/06/);
  assert.equal(day6At.categoryRows.length, 1);
  assert.equal(day6At.categoryRows[0].basePayout, "102.83%");
  assert.equal(day6At.categoryRows[0].nextPayout, "111.07%");
  assert.equal(day6At.categoryRows[0].nextRank2.payout, "100.08%");
  assert.equal(day6At.categoryRows[0].recentRank2.smallSample, true);
  assert.equal(day6At.machineGroups.length, 1);
  assert.equal(day6At.machineGroups[0].machines.length, 7);
  for (const m of day6At.machineGroups[0].machines) {
    assert.ok(m.nextRank2?.payout, `毎月6日 ${m.name}: nextRank2`);
    assert.ok(m.recentRank2?.payout, `毎月6日 ${m.name}: recentRank2`);
    assert.equal(m.recentRank2.smallSample, true, `毎月6日直近3日 ${m.name}: smallSample`);
  }

  const monkeyDay6 = day6At.machineGroups[0].machines.find((m) => m.name === "スマスロモンキーターンV");
  assert.equal(monkeyDay6?.nextPayout, "114.18%");
  const ghoulDay6 = day6At.machineGroups[0].machines.find((m) => m.name === "L東京喰種");
  assert.equal(ghoulDay6?.nextPayout, "111.86%");
  const otomeDay6 = day6At.machineGroups[0].machines.find(
    (m) => m.name === "L戦国乙女5 業火を穿つ宿焔の双刃",
  );
  assert.equal(otomeDay6?.hasSmallSampleWarning, true);
  assert.equal(otomeDay6?.nextRank2?.smallSample, true);

  const eventMachines = report.eventDaySection.machineGroups.flatMap((group) => group.machines);
  const monkeyEvent = eventMachines.find((m) => m.name === "スマスロモンキーターンV");
  assert.equal(monkeyEvent?.nextPayout, "107.18%");
  const myVEvent = eventMachines.find((m) => m.name === "マイジャグラーV");
  assert.equal(myVEvent?.basePayout, "101.46%");
  assert.equal(myVEvent?.nextPayout, "101.01%");
  assert.equal(myVEvent?.nextRank2?.payout, "101.64%");
  const kabaneriEvent = eventMachines.find((m) => m.name === "スマスロ 甲鉄城のカバネリ 海門決戦");
  assert.equal(kabaneriEvent?.recentRank2?.smallSample, true);

  const normalMachines = report.normalDaySection.machineGroups.flatMap((group) => group.machines);
  const duoNormal = normalMachines.find((m) => m.name === "スマスロ 沖ドキ!DUO アンコール");
  assert.equal(duoNormal?.nextPayout, "110.32%");

  const morningCard = report.quickCards.find((card) => card.id === "morning-lineup");
  assert.match(morningCard.headline, /09:45抽選開始.*会員カード不要/);
});

test("全33店舗レポートの表見出しに具体的な日付期間が入り、セル内の重複する期間括弧が除去されている", () => {
  const DATE_RANGE_PATTERN = /\d{2}\/\d{2}\/\d{2}〜\d{2}\/\d{2}\/\d{2}/;
  const VAGUE_HEADER_PATTERN = /(全期間|直近新規|直近後半|新規期|既存期|期間別)/;
  const REDUNDANT_SAMPLE_PATTERN =
    /（(?:直近新規期・全日|直近新規期・特定日|直近新規期・通常|直近新規期・0の日|直近新規期全日|直近新規期全期間|直近新規期特定日|直近新規期通常|直近新規全日|直近後半全日|新規全日|新規特定日|新規通常日|未知全日|未知通常|全日1位|月末)）|直近新規|新規期|全期間/;

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    for (const [sectionKey, section] of collectReportDaySections(report)) {
      const headerFields = [
        "baseColumnLabel",
        "nextColumnLabel",
        "recentColumnLabel",
        "machineBaseColumnLabel",
        "machineNextColumnLabel",
        "machineRecentColumnLabel",
        "categoryBlockTitle",
        "machineBlockTitle",
      ];
      for (const field of headerFields) {
        const value = section[field];
        if (!value) continue;
        assert.doesNotMatch(
          value,
          VAGUE_HEADER_PATTERN,
          `${label}.${sectionKey}.${field} に曖昧な期間表現が残っています: ${value}`,
        );
      }

      assert.match(
        section.baseColumnLabel,
        DATE_RANGE_PATTERN,
        `${label}.${sectionKey}.baseColumnLabel に具体的な日付範囲(YY/MM/DD〜YY/MM/DD)が必要: ${section.baseColumnLabel}`,
      );
      if (section.machineBaseColumnLabel) {
        assert.match(
          section.machineBaseColumnLabel,
          DATE_RANGE_PATTERN,
          `${label}.${sectionKey}.machineBaseColumnLabel に具体的な日付範囲が必要: ${section.machineBaseColumnLabel}`,
        );
      }

      for (const row of section.categoryRows) {
        assert.doesNotMatch(
          String(row.recentDetail ?? ""),
          /(直近新規|新規期|全期間)/,
          `${label}.${sectionKey}.${row.category}.recentDetail に曖昧な期間表現が残っています: ${row.recentDetail}`,
        );
      }

      for (const group of section.machineGroups) {
        for (const machine of group.machines) {
          assert.doesNotMatch(
            String(machine.recentSamples ?? ""),
            REDUNDANT_SAMPLE_PATTERN,
            `${label}.${sectionKey}.${machine.name}.recentSamples に重複・曖昧な期間表記が残っています: ${machine.recentSamples}`,
          );
          assert.doesNotMatch(
            String(machine.recentDetail ?? ""),
            /(直近新規|新規期|全期間)/,
            `${label}.${sectionKey}.${machine.name}.recentDetail に曖昧な期間表現が残っています: ${machine.recentDetail}`,
          );
        }
      }
    }

    const auditColumns = report.verificationSection?.auditColumns ?? {};
    for (const [colKey, colLabel] of Object.entries(auditColumns)) {
      assert.doesNotMatch(
        String(colLabel ?? ""),
        VAGUE_HEADER_PATTERN,
        `${label}.verificationSection.auditColumns.${colKey} に曖昧な期間表現が残っています: ${colLabel}`,
      );
    }
  }
});

test("全33店舗レポートの表は店舗共通ロジック結果のみに統一され、旧ロジック比較・機種別評価注記が含まれない", () => {
  const TABLE_FORBIDDEN_LOGIC_PATTERN =
    /旧機種別|機種別|従来の専用|従来の汎用|従来(?:の)?ロジック|従来(?:方式|案|比)|対従来|旧方式|旧ロジック|旧専用|対旧|汎用方式|汎用ロジック|専用案|初回空間版|揺さぶり|過学習|統合済み|一本化済み|解除済み|整理済み|維持済み|併用|店舗共通評価|店舗専用ロジック|専用ロジック基準|完全継承/;

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    for (const [sectionKey, section] of collectReportDaySections(report)) {
      for (const row of section.categoryRows) {
        for (const field of ["category", "baseSamples", "baseDetail", "nextSamples", "nextDetail", "recentDetail"]) {
          assert.doesNotMatch(
            String(row[field] ?? ""),
            TABLE_FORBIDDEN_LOGIC_PATTERN,
            `${label}.${sectionKey}.categoryRows.${row.category}.${field} に旧ロジック比較・機種別表記が残っています: ${row[field]}`,
          );
        }
      }
      for (const group of section.machineGroups) {
        assert.doesNotMatch(
          String(group.groupTitle ?? ""),
          TABLE_FORBIDDEN_LOGIC_PATTERN,
          `${label}.${sectionKey}.groupTitle に旧ロジック比較・機種別表記が残っています: ${group.groupTitle}`,
        );
        for (const machine of group.machines) {
          for (const field of [
            "note",
            "stance",
            "baseSamples",
            "baseDetail",
            "nextSamples",
            "nextDetail",
            "daySplit",
            "recentSamples",
            "recentDetail",
          ]) {
            assert.doesNotMatch(
              String(machine[field] ?? ""),
              TABLE_FORBIDDEN_LOGIC_PATTERN,
              `${label}.${sectionKey}.${machine.name}.${field} に旧ロジック比較・機種別表記が残っています: ${machine[field]}`,
            );
          }
        }
      }
    }
  }
});

test("表セル表示用の整形関数で差枚と勝率がきれいに除去され、全36店舗の調査レポートから勝率表記が完全に排除されている", () => {
  assert.equal(
    stripDiffAndWinRateFromTableText("+454.6枚・勝率47.0%", { unwrapOuterParens: true }),
    "",
  );
  assert.equal(
    stripDiffAndWinRateFromTableText(
      "+731.4枚・勝率54.2%（同期間ベース 103.19%［240台］）",
      { unwrapOuterParens: true },
    ),
    "同期間ベース 103.19%［240台］",
  );
  assert.equal(
    stripDiffAndWinRateFromTableText(
      "+609.8枚・勝率61.1%・RB 1/331.8（同期間ベース 103.12%［36台］）",
      { unwrapOuterParens: true },
    ),
    "RB 1/331.8（同期間ベース 103.12%［36台］）",
  );
  assert.equal(
    stripDiffAndWinRateFromTableText("勝率36.5%・RB 1/262.0", {
      unwrapOuterParens: true,
    }),
    "RB 1/262.0",
  );
  assert.equal(
    stripDiffAndWinRateFromTableText(
      "25H2 100.81% → 26H1 100.54% → Q4符号期 勝率40.5%（5日 ※少数参考）",
    ),
    "25H2 100.81% → 26H1 100.54% → Q4符号期 （5日 ※少数参考）",
  );

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    const serialized = JSON.stringify({
      statusBadge: report.statusBadge,
      verdictBadge: report.verdictBadge,
      periodSummary: report.periodSummary,
      logicStatusNotice: report.logicStatusNotice,
      quickCards: report.quickCards,
      eventDaySection: report.eventDaySection,
      specialDaySections: report.specialDaySections,
      normalDaySection: report.normalDaySection,
      verificationSection: report.verificationSection,
    });
    assert.doesNotMatch(
      serialized,
      /勝率/,
      `${label} の調査レポートに不要な勝率表記が残っています`,
    );

    for (const [sectionKey, section] of collectReportDaySections(report)) {
      for (const group of section.machineGroups) {
        const emphasizeRb = isJugglerReportLabel(group.groupTitle);
        for (const machine of group.machines) {
          for (const [payoutKey, detailKey] of [
            ["basePayout", "baseDetail"],
            ["nextPayout", "nextDetail"],
            ["recentPayout", "recentDetail"],
          ]) {
            const detail = machine[detailKey] ?? "";
            const extracted = emphasizeRb
              ? extractPrimaryRbMetric(detail, { payout: machine[payoutKey] })
              : { rbText: "", remainingDetail: detail };
            const cleaned = stripDiffAndWinRateFromTableText(extracted.remainingDetail, {
              unwrapOuterParens: true,
            });
            assert.doesNotMatch(
              cleaned,
              /[+＋\-−±]?\d[\d,]*(?:\.\d+)?枚/,
              `${label}.${sectionKey}.${machine.name}.${detailKey} に差枚が残っています: ${cleaned}`,
            );
            assert.doesNotMatch(
              cleaned,
              /勝率/,
              `${label}.${sectionKey}.${machine.name}.${detailKey} に勝率が残っています: ${cleaned}`,
            );
            assert.doesNotMatch(
              cleaned,
              /^[・、／]|・・|（\s*）/,
              `${label}.${sectionKey}.${machine.name}.${detailKey} に不自然な記号が残っています: ${cleaned}`,
            );
          }
        }
      }
    }
  }
});

test("全33店舗の個別機種テーブルの全行に一貫した評価バッジが算出され、直近失速・少数参考・見送り店舗も正しく判定される", () => {
  const VALID_TONES = new Set(["strong", "good", "neutral", "caution"]);
  const componentSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-investigation-report.js"),
    "utf8",
  );
  assert.match(componentSource, /resolveMachineReportGrade/);
  assert.equal((componentSource.match(/<th>評価<\/th>/g) ?? []).length, 2);

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    for (const [sectionKey, section, isNormalDay] of collectReportDaySections(report)) {
      for (const group of section.machineGroups) {
        for (const machine of group.machines) {
          const evaluated = resolveMachineReportGrade(machine, {
            groupTitle: group.groupTitle,
            isNormalDay,
            statusBadge: report.statusBadge,
          });
          assert.ok(evaluated.grade, `${label}.${sectionKey}.${machine.name}: 評価が空`);
          assert.equal(
            VALID_TONES.has(evaluated.tone),
            true,
            `${label}.${sectionKey}.${machine.name}: 不正なtone -> ${evaluated.tone}`,
          );
        }
      }
    }
  }

  // ワンダーランド南ヶ丘店の代表ケース検証
  const minamigaoka = getStoreInvestigationReport("store-065aa3087019");
  const findEventMachine = (name) => {
    for (const group of minamigaoka.eventDaySection.machineGroups) {
      const hit = group.machines.find((m) => m.name === name);
      if (hit) return { machine: hit, groupTitle: group.groupTitle };
    }
    return null;
  };

  const myJug = findEventMachine("マイジャグラーV");
  assert.equal(
    resolveMachineReportGrade(myJug.machine, {
      groupTitle: myJug.groupTitle,
      isNormalDay: false,
      statusBadge: minamigaoka.statusBadge,
    }).grade,
    "S（最優先）",
  );

  const godEater = findEventMachine("スマスロ ゴッドイーター リザレクション");
  assert.equal(
    resolveMachineReportGrade(godEater.machine, {
      groupTitle: godEater.groupTitle,
      isNormalDay: false,
      statusBadge: minamigaoka.statusBadge,
    }).grade,
    "C（直近失速・慎重）",
  );

  const okiGold = findEventMachine("沖ドキ！GOLD-30");
  assert.equal(
    resolveMachineReportGrade(okiGold.machine, {
      groupTitle: okiGold.groupTitle,
      isNormalDay: false,
      statusBadge: minamigaoka.statusBadge,
    }).grade,
    "A（主力）",
  );

  // 見送り店舗は S/A にならないこと
  const king2 = getStoreInvestigationReport("store-ffbf859589b1");
  for (const group of king2.eventDaySection.machineGroups) {
    for (const machine of group.machines) {
      const evaluated = resolveMachineReportGrade(machine, {
        groupTitle: group.groupTitle,
        isNormalDay: false,
        statusBadge: king2.statusBadge,
      });
      assert.doesNotMatch(evaluated.grade, /^[SA]（/);
    }
  }
});

test("全33店舗の個別機種テーブルは例外なく1機種1行になっており、複数機種の一括り・合算行が存在しない", () => {
  const BUNDLED_MACHINE_NAME_PATTERN =
    /[／\/]|合算|他[^\s]*機種|\d+機種|複数|まとめ|一括|その他/;
  const BUNDLED_MACHINE_UNITS_PATTERN = /^計\d+台|主力\d+機種/;

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    for (const [sectionKey, section] of collectReportDaySections(report)) {
      for (const group of section.machineGroups) {
        for (const machine of group.machines) {
          assert.doesNotMatch(
            String(machine.name ?? ""),
            BUNDLED_MACHINE_NAME_PATTERN,
            `${label}.${sectionKey}: 個別機種行に複数機種のまとめ表記が混入 -> ${machine.name}`,
          );
          assert.doesNotMatch(
            String(machine.units ?? ""),
            BUNDLED_MACHINE_UNITS_PATTERN,
            `${label}.${sectionKey}.${machine.name}: 台数表記が複数機種の合計表記になっている -> ${machine.units}`,
          );
        }
      }
    }
  }

  // 分割した代表店舗の個別行が揃っていること
  const minamigaokaEventNames = new Set(
    getStoreInvestigationReport("store-065aa3087019").eventDaySection.machineGroups.flatMap((g) =>
      g.machines.map((m) => m.name),
    ),
  );
  assert.equal(minamigaokaEventNames.has("ジャグラーガールズSS"), true);
  assert.equal(minamigaokaEventNames.has("ハッピージャグラーＶＩＩＩ"), true);
  assert.equal(minamigaokaEventNames.has("ミスタージャグラー"), true);

  const hinodeNormalNames = new Set(
    getStoreInvestigationReport("store-fea2c4af16db").normalDaySection.machineGroups.flatMap((g) =>
      g.machines.map((m) => m.name),
    ),
  );
  assert.equal(hinodeNormalNames.has("押忍!番長番付"), true);
  assert.equal(hinodeNormalNames.has("スマスロ バジリスク～甲賀忍法帖～Ⅳ"), true);
});

test("上部メニューの5つ目に「調査レポート」が追加され、一覧ページ(/reports)から各店舗レポートへ直接移動できる構成になっている", () => {
  const topNavSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "top-navigation.js"),
    "utf8",
  );
  const labels = [...topNavSource.matchAll(/label:\s*"([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(labels, [
    "店舗選択",
    "店舗横断バックテスト",
    "店舗横断狙い度",
    "更新情報",
    "調査レポート",
    "定期取得",
  ]);
  assert.match(topNavSource, /href:\s*"\/reports"/);
  assert.match(topNavSource, /href:\s*"\/scheduled-fetch"/);

  const reportsPageSource = fs.readFileSync(
    path.join(WEB_ROOT, "app", "reports", "page.js"),
    "utf8",
  );
  assert.match(reportsPageSource, /listStoreInvestigationReports/);
  assert.match(reportsPageSource, /StoreReportsDirectory/);

  const directorySource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-reports-directory.js"),
    "utf8",
  );
  assert.match(directorySource, /href=\{`\/stores\/\$\{item\.storeId\}\/report`\}/);
  assert.doesNotMatch(directorySource, /from\s+["']\.\.\/lib\/store-reports/);
});

test("狙い台1位の列がある全33店舗の調査レポートに2位の台のバックテスト結果が正しく結合され、件数・RB確率・少数参考・整形ルールを満たしている", () => {
  const SKIPPED_NO_RANK_COLUMN_STORES = new Set([
    "store-ffbf859589b1", // キング2（見送り推奨・狙い台列なし）
    "store-88004ce89cd0", // 那珂川キング本店（見送り推奨・狙い台列なし）
  ]);

  const componentSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-investigation-report.js"),
    "utf8",
  );
  assert.match(componentSource, /formatPairedRankColumnLabel/);
  assert.match(componentSource, /nextRank2/);
  assert.match(componentSource, /recentRank2/);
  assert.doesNotMatch(componentSource, /rank2-supplement/);

  let coveredStoreCount = 0;
  let totalCategoryNextRank2 = 0;
  let totalMachineNextRank2 = 0;
  let totalMachineRecentRank2 = 0;

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    if (SKIPPED_NO_RANK_COLUMN_STORES.has(report.storeId)) {
      for (const sectionKey of ["eventDaySection", "normalDaySection"]) {
        for (const row of report[sectionKey].categoryRows) {
          assert.equal(row.nextRank2, undefined, `${label}.${sectionKey}: 見送り店舗には2位列を付けないこと`);
        }
      }
      continue;
    }

    let storeHasCategoryRank2 = false;
    let storeHasMachineRank2 = false;

    for (const [sectionKey, section] of collectReportDaySections(report)) {
      for (const row of section.categoryRows) {
        const emphasizeRb = isJugglerReportLabel(row.category);
        const isTotalLike = Boolean(row.isTotal) || /合計|全体|全分野/.test(row.category);
        for (const rankKey of ["nextRank2", "recentRank2"]) {
          const metric = row[rankKey];
          if (!metric) continue;
          if (rankKey === "nextRank2") {
            storeHasCategoryRank2 = true;
            totalCategoryNextRank2++;
          }
          assert.ok(String(metric.payout ?? "").trim(), `${label}.${sectionKey}.${row.category}.${rankKey}.payout`);
          assert.ok(String(metric.samples ?? "").trim(), `${label}.${sectionKey}.${row.category}.${rankKey}.samples`);

          const countMatch = String(metric.samples).match(/([\d,]+)件/);
          if (countMatch) {
            const count = Number(countMatch[1].replace(/,/g, ""));
            if (count < 10) {
              assert.match(
                metric.samples,
                /少数参考|単日参考/,
                `${label}.${sectionKey}.${row.category}.${rankKey}: 10件未満に少数/単日参考が必要 -> ${metric.samples}`,
              );
              assert.equal(metric.smallSample, true);
            }
          }

          if (isTotalLike) {
            assert.doesNotMatch(
              String(metric.detail ?? ""),
              /RB\s*1\//,
              `${label}.${sectionKey}.${row.category}.${rankKey}: 複数分野合算行にRB確率が混入 -> ${metric.detail}`,
            );
          }

          const extracted = emphasizeRb
            ? extractPrimaryRbMetric(metric.detail)
            : { rbText: "", remainingDetail: metric.detail };
          if (emphasizeRb && NUMERIC_PAYOUT_PATTERN.test(String(metric.payout))) {
            assert.ok(extracted.rbText, `${label}.${sectionKey}.${row.category}.${rankKey} にRB確率が必要`);
          }
          const cleaned = stripDiffAndWinRateFromTableText(extracted.remainingDetail, {
            unwrapOuterParens: true,
          });
          assert.doesNotMatch(cleaned, /[+＋\-−±]?\d[\d,]*(?:\.\d+)?枚/);
          assert.doesNotMatch(cleaned, /勝率/);
          assert.doesNotMatch(cleaned, /^[・、／]|・・|（\s*）/);
        }
      }

      for (const group of section.machineGroups) {
        const emphasizeRb = isJugglerReportLabel(group.groupTitle);
        for (const machine of group.machines) {
          for (const rankKey of ["nextRank2", "recentRank2"]) {
            const metric = machine[rankKey];
            if (!metric) continue;
            if (rankKey === "nextRank2") {
              storeHasMachineRank2 = true;
              totalMachineNextRank2++;
            } else {
              totalMachineRecentRank2++;
            }
            assert.ok(String(metric.payout ?? "").trim(), `${label}.${sectionKey}.${machine.name}.${rankKey}.payout`);
            assert.ok(String(metric.samples ?? "").trim(), `${label}.${sectionKey}.${machine.name}.${rankKey}.samples`);

            const countMatch = String(metric.samples).match(/([\d,]+)件/);
            if (countMatch) {
              const count = Number(countMatch[1].replace(/,/g, ""));
              if (count < 10) {
                assert.match(
                  metric.samples,
                  /少数参考|単日参考/,
                  `${label}.${sectionKey}.${machine.name}.${rankKey}: 10件未満に少数/単日参考が必要 -> ${metric.samples}`,
                );
                assert.equal(metric.smallSample, true);
              }
            }

            const extracted = emphasizeRb
              ? extractPrimaryRbMetric(metric.detail)
              : { rbText: "", remainingDetail: metric.detail };
            if (emphasizeRb && NUMERIC_PAYOUT_PATTERN.test(String(metric.payout))) {
              assert.ok(
                extracted.rbText,
                `${label}.${sectionKey}.${machine.name}.${rankKey} にRB確率が必要`,
              );
            }
            const cleaned = stripDiffAndWinRateFromTableText(extracted.remainingDetail, {
              unwrapOuterParens: true,
            });
            assert.doesNotMatch(cleaned, /[+＋\-−±]?\d[\d,]*(?:\.\d+)?枚/);
            assert.doesNotMatch(cleaned, /勝率/);
            assert.doesNotMatch(cleaned, /^[・、／]|・・|（\s*）/);
          }
        }
      }
    }

    assert.equal(storeHasCategoryRank2, true, `${label}: 分野まとめ表に2位成績が付いていること`);
    assert.equal(storeHasMachineRank2, true, `${label}: 個別機種表に2位成績が付いていること`);
    coveredStoreCount++;
  }

  assert.equal(coveredStoreCount, 37);
  assert.ok(totalCategoryNextRank2 >= 240);
  assert.ok(totalMachineNextRank2 >= 1000);
  assert.ok(totalMachineRecentRank2 >= 900);
});

test("RB確率の誤抽出防止と全33店舗のジャグラー・沖スロ・その他Aタイプにおけるセル自身のRB確率網羅を検証する", () => {
  // 1. 該当なし・非数値セルでは detail 内のベースRBや参考RBを絶対に抽出しない
  assert.equal(hasExtractablePrimaryPayout("103.59%"), true);
  assert.equal(hasExtractablePrimaryPayout("勝率45.0%"), false);
  assert.equal(hasExtractablePrimaryPayout("推定100.12%"), true);
  assert.equal(hasExtractablePrimaryPayout("—"), false);
  assert.equal(hasExtractablePrimaryPayout("撤去済"), false);
  assert.equal(hasExtractablePrimaryPayout("実差枚なし"), false);
  assert.equal(hasExtractablePrimaryPayout("判定保留"), false);

  assert.equal(
    extractPrimaryRbMetric("同期間ベース 100.86%・RB 1/377.9", { payout: "—" }).rbText,
    "",
  );
  assert.equal(
    extractPrimaryRbMetric("25/04/21〜26/12/26 狙い台1位 102.19%（188件・RB 1/306.0）", {
      payout: "撤去済",
    }).rbText,
    "",
  );

  // 2. 同期間ベース・全日・合算参考・括弧内のみのRBはセル自身のRBとして誤抽出しない
  assert.equal(
    extractPrimaryRbMetric("同期間ベース 102.94%・RB 1/359.6", { payout: "105.39%" }).rbText,
    "",
  );
  assert.equal(
    extractPrimaryRbMetric("全日 102.27%（525件・RB 1/316.6）", { payout: "101.97%" }).rbText,
    "",
  );
  assert.equal(
    extractPrimaryRbMetric("8機種合算参考・RB 1/358.6（個別RB未集計）", { payout: "99.68%" })
      .rbText,
    "",
  );
  assert.equal(
    extractPrimaryRbMetric("2の日ベース（RB 1/342.0）", { payout: "101.38%" }).rbText,
    "",
  );

  // 3. セル自身のRBが先頭に明記されていれば正確に抽出し、括弧内のベースRBは補足側へ残す
  const ownAndBase = extractPrimaryRbMetric(
    "RB 1/359.3（同期間ベース 102.94%・RB 1/359.6）",
    { payout: "105.39%" },
  );
  assert.equal(ownAndBase.rbText, "RB 1/359.3");
  assert.equal(ownAndBase.remainingDetail, "（同期間ベース 102.94%・RB 1/359.6）");

  // 4. ワンダーランド南ヶ丘店の重点修正箇所を検証
  const minamigaoka = getStoreInvestigationReport("store-065aa3087019");
  assert.ok(minamigaoka);

  const eventOkiCat = minamigaoka.eventDaySection.categoryRows.find((r) =>
    r.category.includes("沖スロ・ハナハナ"),
  );
  assert.equal(
    extractPrimaryRbMetric(eventOkiCat.nextDetail, { payout: eventOkiCat.nextPayout }).rbText,
    "RB 1/430.7",
  );
  assert.equal(eventOkiCat.nextRank2.samples, "94日・128件");
  assert.equal(eventOkiCat.nextRank2.detail, "RB 1/443.5");

  const findMachine = (section, name) =>
    section.machineGroups.flatMap((g) => g.machines).find((m) => m.name === name);

  const ultraEvent = findMachine(minamigaoka.eventDaySection, "ウルトラミラクルジャグラー");
  assert.equal(ultraEvent.nextSamples, "47日・47件");
  assert.equal(
    extractPrimaryRbMetric(ultraEvent.nextDetail, { payout: ultraEvent.nextPayout }).rbText,
    "RB 1/369.1",
  );
  assert.equal(
    extractPrimaryRbMetric(ultraEvent.recentDetail, { payout: ultraEvent.recentPayout }).rbText,
    "RB 1/359.3",
  );

  const funkyEvent = findMachine(minamigaoka.eventDaySection, "ファンキージャグラー２ＫＴ");
  assert.equal(funkyEvent.nextPayout, "100.49%");
  assert.equal(
    extractPrimaryRbMetric(funkyEvent.nextDetail, { payout: funkyEvent.nextPayout }).rbText,
    "RB 1/383.4",
  );
  assert.equal(funkyEvent.recentPayout, "99.86%");
  assert.equal(
    extractPrimaryRbMetric(funkyEvent.recentDetail, { payout: funkyEvent.recentPayout }).rbText,
    "RB 1/416.9",
  );
  assert.equal(funkyEvent.recentRank2.payout, "100.07%");
  assert.equal(funkyEvent.recentRank2.detail, "RB 1/388.0");

  const girlsEvent = findMachine(minamigaoka.eventDaySection, "ジャグラーガールズSS");
  assert.equal(
    extractPrimaryRbMetric(girlsEvent.recentDetail, { payout: girlsEvent.recentPayout }).rbText,
    "RB 1/317.2",
  );

  const okiGoldEvent = findMachine(minamigaoka.eventDaySection, "沖ドキ！GOLD-30");
  assert.equal(okiGoldEvent.recentRank2.payout, "101.71%");
  assert.equal(okiGoldEvent.recentRank2.samples, "12日・12件（4の日）");
  assert.equal(okiGoldEvent.recentRank2.detail, "RB 1/528.4");

  const myVNormal = findMachine(minamigaoka.normalDaySection, "マイジャグラーV");
  assert.equal(
    extractPrimaryRbMetric(myVNormal.nextDetail, { payout: myVNormal.nextPayout }).rbText,
    "RB 1/322.4",
  );
  assert.equal(
    extractPrimaryRbMetric(myVNormal.recentDetail, { payout: myVNormal.recentPayout }).rbText,
    "RB 1/334.2",
  );

  const normalJugglers = minamigaoka.normalDaySection.machineGroups[0].machines;
  assert.equal(normalJugglers.length, 8);
  for (const jug of normalJugglers) {
    assert.doesNotMatch(jug.baseDetail, /未集計/);
    assert.equal(hasExtractablePrimaryPayout(jug.nextPayout), true, `${jug.name} 通常日1位`);
    assert.equal(hasExtractablePrimaryPayout(jug.recentPayout), true, `${jug.name} 通常日直近1位`);
    assert.ok(jug.nextRank2?.payout, `${jug.name} 通常日2位`);
    assert.ok(jug.recentRank2?.payout, `${jug.name} 通常日直近2位`);
  }

  // 5. 全33店舗のジャグラー・沖スロ・その他Aタイプ全行でセル自身のRB確率網羅＆非数値セル誤抽出ゼロを検証
  const isRbApplicableLabel = (text) => {
    const s = String(text ?? "");
    return /ジャグラー|沖スロ|ハナハナ|沖ドキ|その他A(?!T)|ノーマル|Aタイプ|BT機/.test(s);
  };

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    for (const [sectionKey, section] of collectReportDaySections(report)) {
      for (const row of section.categoryRows) {
        if (row.isTotal || /合計|全体|全分野/.test(row.category)) continue;
        if (!isRbApplicableLabel(row.category)) continue;
        for (const [cellKey, payout, detail] of [
          ["base", row.basePayout, row.baseDetail],
          ["next", row.nextPayout, row.nextDetail],
          ["nextRank2", row.nextRank2?.payout, row.nextRank2?.detail],
          ["recentRank2", row.recentRank2?.payout, row.recentRank2?.detail],
        ]) {
          if (payout === undefined) continue;
          const extracted = extractPrimaryRbMetric(detail, { payout });
          if (hasExtractablePrimaryPayout(payout)) {
            assert.ok(
              extracted.rbText,
              `${label}.${sectionKey}.categoryRows.${row.category}.${cellKey} にセル自身のRB確率が必要 (payout=${payout}, detail=${detail})`,
            );
          } else {
            assert.equal(
              extracted.rbText,
              "",
              `${label}.${sectionKey}.categoryRows.${row.category}.${cellKey} の非数値セルにRB確率が誤抽出されている (payout=${payout}, detail=${detail})`,
            );
          }
        }
      }

      for (const group of section.machineGroups) {
        if (!isRbApplicableLabel(group.groupTitle)) continue;
        for (const machine of group.machines) {
          for (const [cellKey, payout, detail] of [
            ["base", machine.basePayout, machine.baseDetail],
            ["next", machine.nextPayout, machine.nextDetail],
            ["recent", machine.recentPayout, machine.recentDetail],
            ["nextRank2", machine.nextRank2?.payout, machine.nextRank2?.detail],
            ["recentRank2", machine.recentRank2?.payout, machine.recentRank2?.detail],
          ]) {
            if (payout === undefined) continue;
            const extracted = extractPrimaryRbMetric(detail, { payout });
            if (hasExtractablePrimaryPayout(payout)) {
              assert.ok(
                extracted.rbText,
                `${label}.${sectionKey}.${machine.name}.${cellKey} にセル自身のRB確率が必要 (payout=${payout}, detail=${detail})`,
              );
            } else {
              assert.equal(
                extracted.rbText,
                "",
                `${label}.${sectionKey}.${machine.name}.${cellKey} の非数値セルにRB確率が誤抽出されている (payout=${payout}, detail=${detail})`,
              );
            }
          }
        }
      }
    }
  }
});

test("全33店舗レポートの「朝の抽選・並び人数目安」等に未調査・追って追記が残っていない", () => {
  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    const morningCard = report.quickCards.find((card) => card.id === "morning-lineup");
    assert.ok(morningCard, `${label}: morning-lineup カードが存在すること`);

    const serializedAll = JSON.stringify({
      quickCards: report.quickCards,
      eventDaySection: report.eventDaySection,
      specialDaySections: report.specialDaySections,
      normalDaySection: report.normalDaySection,
      verificationSection: report.verificationSection,
    });
    assert.doesNotMatch(
      serializedAll,
      /未調査|追って追記/,
      `${label} に未調査・追って追記の表記が残っています`,
    );
  }

  const minamigaoka = getStoreInvestigationReport("store-065aa3087019");
  const morningCard = minamigaoka.quickCards.find((card) => card.id === "morning-lineup");
  assert.match(morningCard.headline, /モバイル抽選/);
  assert.match(morningCard.highlight, /約40〜70人前後/);
  assert.match(morningCard.highlight, /約60〜160人前後/);
  assert.match(morningCard.highlight, /最大約700人前後/);
});

test("全39店舗レポートに5種の総評ランク絵文字（🌈🔥🍀💀⏳）・ジャグラー熱い🤡・ライバル多さ3段階（🐢🐇🦁）・みんレポ取得可Ⓜ️が正しく設定され、各画面で表示される", () => {
  assert.deepEqual(
    STORE_REPORT_OVERALL_RANK_OPTIONS.map((option) => [option.key, option.emoji]),
    [
      ["top", "🌈"],
      ["strong", "🔥"],
      ["moderate", "🍀"],
      ["avoid", "💀"],
      ["paused", "⏳"],
    ],
  );
  assert.equal(STORE_REPORT_JUGGLER_HOT_BADGE.emoji, "🤡");
  assert.deepEqual(
    STORE_REPORT_RIVAL_LEVEL_OPTIONS.map((option) => [option.key, option.emoji]),
    [
      ["low", "🐢"],
      ["medium", "🐇"],
      ["high", "🦁"],
    ],
  );
  assert.equal(STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji, "Ⓜ️");

  const countByRank = new Map();
  const countByRival = new Map();
  let jugglerHotCount = 0;
  let topJugglerHotCount = 0;
  let strongJugglerHotCount = 0;
  let minrepoAvailableCount = 0;

  for (const report of listStoreInvestigationReports()) {
    const label = `${report.storeName}(${report.storeId})`;
    assert.ok(
      report.overallRank && STORE_REPORT_OVERALL_RANK_BY_KEY[report.overallRank],
      `${label}: 明示的な overallRank が設定されていること`,
    );
    assert.equal(
      typeof report.jugglerHot,
      "boolean",
      `${label}: 明示的な jugglerHot (true/false) が設定されていること`,
    );
    assert.ok(
      report.rivalLevel && STORE_REPORT_RIVAL_LEVEL_BY_KEY[report.rivalLevel],
      `${label}: 明示的な rivalLevel (low/medium/high) が設定されていること`,
    );
    assert.equal(
      typeof report.minrepoAvailable,
      "boolean",
      `${label}: 明示的な minrepoAvailable (true/false) が設定されていること`,
    );

    const resolved = resolveStoreReportOverallRank(report);
    const rival = resolveStoreReportRivalLevel(report);
    const minrepo = isStoreReportMinrepoAvailable(report);
    const viaLookup = getStoreInvestigationReportRank({ id: report.storeId });
    const badges = getStoreInvestigationReportBadges({ id: report.storeId });
    assert.equal(resolved, viaLookup, `${label}: ID参照で同じ総評ランクが返ること`);
    assert.equal(resolved.key, report.overallRank);
    assert.equal(rival.key, report.rivalLevel);
    assert.equal(minrepo, report.minrepoAvailable);

    if (report.statusBadge === "見送り推奨") {
      assert.equal(resolved.key, "avoid", `${label}: 見送り推奨は💀であること`);
      assert.equal(report.jugglerHot, false, `${label}: 見送り推奨に🤡は付けないこと`);
      assert.equal(report.minrepoAvailable, false, `${label}: 更新停止中の見送り店にⓂ️は付けないこと`);
    } else if (/更新停止|更新待ち/.test(report.statusBadge)) {
      assert.equal(resolved.key, "paused", `${label}: 更新停止・更新待ちは⏳であること`);
      assert.equal(report.jugglerHot, false, `${label}: 更新停止・更新待ちに🤡は付けないこと`);
      assert.equal(report.minrepoAvailable, false, `${label}: 更新停止・更新待ちにⓂ️は付けないこと`);
    } else {
      assert.ok(
        ["top", "strong", "moderate"].includes(resolved.key),
        `${label}: 現役店舗は🌈🔥🍀のいずれかであること`,
      );
    }

    const isHot = isStoreReportJugglerHot(report);
    assert.equal(isHot, report.jugglerHot, `${label}: isStoreReportJugglerHot の判定が一致すること`);
    const displayEmoji = resolveStoreReportDisplayEmoji(report);
    assert.equal(
      displayEmoji,
      `${resolved.emoji}${isHot ? "🤡" : ""}${rival.emoji}`,
      `${label}: 表示絵文字が総評→🤡→🐢🐇🦁の順であること`,
    );
    assert.equal(badges.displayEmoji, displayEmoji);
    assert.equal(badges.jugglerHot, isHot);
    assert.equal(badges.rivalLevelKey, rival.key);
    assert.equal(badges.rivalLevelEmoji, rival.emoji);
    assert.equal(badges.minrepoAvailable, minrepo);
    assert.equal(badges.minrepoEmoji, minrepo ? "Ⓜ️" : "");

    if (isHot) {
      jugglerHotCount += 1;
      if (resolved.key === "top") {
        topJugglerHotCount += 1;
      } else if (resolved.key === "strong") {
        strongJugglerHotCount += 1;
      }
    }
    if (minrepo) {
      minrepoAvailableCount += 1;
    }

    countByRank.set(resolved.key, (countByRank.get(resolved.key) ?? 0) + 1);
    countByRival.set(rival.key, (countByRival.get(rival.key) ?? 0) + 1);
  }

  assert.equal(countByRank.get("top"), 12);
  assert.equal(countByRank.get("strong"), 13);
  assert.equal(countByRank.get("moderate"), 6);
  assert.equal(countByRank.get("avoid"), 2);
  assert.equal(countByRank.get("paused"), 6);
  assert.equal(jugglerHotCount, 18);
  assert.equal(topJugglerHotCount, 10);
  assert.equal(strongJugglerHotCount, 8);
  assert.equal(countByRival.get("low"), 13);
  assert.equal(countByRival.get("medium"), 14);
  assert.equal(countByRival.get("high"), 12);
  assert.equal(minrepoAvailableCount, 30);
  assert.equal(getStoreInvestigationReportRank({ id: "store-unregistered" }), null);
  assert.equal(getStoreInvestigationReportBadges({ id: "store-unregistered" }), null);

  // 代表店舗の絵文字組み合わせ確認（🌈🤡🐢・🌈🤡🦁・🔥🤡🐇・🌈🦁・🔥🐢・🍀🐢 + Ⓜ️有無）
  assert.equal(getStoreInvestigationReportBadges("store-04bd5fb6c633").displayEmoji, "🌈🤡🐢");
  assert.equal(getStoreInvestigationReportBadges("store-04bd5fb6c633").minrepoAvailable, true);
  assert.equal(getStoreInvestigationReportBadges("store-98040575ede7").displayEmoji, "🌈🤡🦁");
  assert.equal(getStoreInvestigationReportBadges("store-98040575ede7").minrepoAvailable, true);
  assert.equal(getStoreInvestigationReportBadges("store-dcf4251c5115").displayEmoji, "🔥🤡🐇");
  assert.equal(getStoreInvestigationReportBadges("store-dcf4251c5115").minrepoAvailable, false);
  assert.equal(getStoreInvestigationReportBadges("store-0026a641ead1").displayEmoji, "🌈🦁");
  assert.equal(getStoreInvestigationReportBadges("store-0026a641ead1").minrepoAvailable, true);
  assert.equal(getStoreInvestigationReportBadges("store-065aa3087019").displayEmoji, "🔥🐢");
  assert.equal(getStoreInvestigationReportBadges("store-065aa3087019").minrepoAvailable, true);
  assert.equal(getStoreInvestigationReportBadges("store-75ed16b7ffe9").displayEmoji, "🍀🐢");
  assert.equal(getStoreInvestigationReportBadges("store-75ed16b7ffe9").minrepoAvailable, true);
  // 未調査店舗のフォールバック判定（直近14日以内のみんレポURLのみtrue、古い未更新や停止済みレポートはfalse）
  assert.equal(
    resolveStoreMinrepoAvailability(
      { storeUrl: "https://min-repo.com/tag/sample/", latestDate: "2027-01-01" },
      null,
      "2027-01-01",
    ),
    true,
  );
  assert.equal(
    resolveStoreMinrepoAvailability(
      { storeUrl: "https://min-repo.com/tag/sample/", latestDate: "2026-06-20" },
      null,
      "2027-01-01",
    ),
    false,
  );
  assert.equal(
    resolveStoreMinrepoAvailability(
      { storeUrl: "https://www.slorepo.com/hall/2397/", latestDate: "2027-01-01" },
      null,
      "2027-01-01",
    ),
    false,
  );
  assert.equal(
    resolveStoreMinrepoAvailability(
      { storeUrl: "https://min-repo.com/tag/beam-by-hikari/", latestDate: "2027-01-01" },
      { minrepoAvailable: false },
      "2027-01-01",
    ),
    false,
  );
  // 見送り・更新停止は jugglerHot が立っていても🤡を出さない防御確認
  assert.equal(isStoreReportJugglerHot({ overallRank: "avoid", jugglerHot: true }), false);
  assert.equal(isStoreReportJugglerHot({ overallRank: "paused", jugglerHot: true }), false);
  assert.equal(
    resolveStoreReportDisplayEmoji({ overallRank: "paused", jugglerHot: true, rivalLevel: "high" }),
    "⏳🦁",
  );

  const storeDirectorySource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-directory.js"),
    "utf8",
  );
  assert.doesNotMatch(storeDirectorySource, /📊/);
  assert.match(storeDirectorySource, /reportRankEmoji/);
  assert.match(storeDirectorySource, /STORE_REPORT_OVERALL_RANK_OPTIONS/);
  assert.match(storeDirectorySource, /STORE_REPORT_JUGGLER_HOT_BADGE/);
  assert.match(storeDirectorySource, /STORE_REPORT_RIVAL_LEVEL_OPTIONS/);
  assert.match(storeDirectorySource, /STORE_REPORT_MINREPO_AVAILABLE_BADGE/);
  assert.match(storeDirectorySource, /storeMinrepoEmoji/);

  const homePageSource = fs.readFileSync(path.join(WEB_ROOT, "app", "page.js"), "utf8");
  assert.match(homePageSource, /getStoreInvestigationReportBadges/);
  assert.match(homePageSource, /resolveStoreMinrepoAvailability/);
  assert.match(homePageSource, /reportRankEmoji/);
  assert.match(homePageSource, /reportJugglerHot/);
  assert.match(homePageSource, /reportRivalLevelEmoji/);
  assert.match(homePageSource, /minrepoAvailable/);

  const reportsPageSource = fs.readFileSync(
    path.join(WEB_ROOT, "app", "reports", "page.js"),
    "utf8",
  );
  assert.match(reportsPageSource, /STORE_REPORT_JUGGLER_HOT_BADGE/);
  assert.match(reportsPageSource, /STORE_REPORT_RIVAL_LEVEL_OPTIONS/);
  assert.match(reportsPageSource, /STORE_REPORT_MINREPO_AVAILABLE_BADGE/);
  assert.match(reportsPageSource, /resolveStoreReportDisplayEmoji/);
  assert.match(reportsPageSource, /resolveStoreReportRivalLevel/);
  assert.match(reportsPageSource, /isStoreReportMinrepoAvailable/);

  const reportsDirectorySource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-reports-directory.js"),
    "utf8",
  );
  assert.match(reportsDirectorySource, /jugglerHotBadge/);
  assert.match(reportsDirectorySource, /minrepoBadge/);
  assert.match(reportsDirectorySource, /rivalCounts/);
  assert.match(reportsDirectorySource, /displayEmoji/);
  assert.match(reportsDirectorySource, /jugglerHotOnly/);
  assert.match(reportsDirectorySource, /minrepoOnly/);
  assert.match(reportsDirectorySource, /selectedRival/);
  assert.doesNotMatch(reportsDirectorySource, /from\s+["']\.\.\/lib\/store-reports/);

  const reportDetailPageSource = fs.readFileSync(
    path.join(WEB_ROOT, "app", "stores", "[storeId]", "report", "page.js"),
    "utf8",
  );
  assert.match(reportDetailPageSource, /isStoreReportJugglerHot/);
  assert.match(reportDetailPageSource, /resolveStoreReportRivalLevel/);
  assert.match(reportDetailPageSource, /isStoreReportMinrepoAvailable/);
  assert.match(reportDetailPageSource, /STORE_REPORT_JUGGLER_HOT_BADGE/);
  assert.match(reportDetailPageSource, /STORE_REPORT_MINREPO_AVAILABLE_BADGE/);
});

test("メガビーム朝倉999の直近3か月欄は実差枚最終3か月（26/04/21〜26/07/20）の1位・2位機械割へ統一され、勝率表示が残っていない", () => {
  const megaBeam = getStoreInvestigationReport("store-d7d4f813ea38");
  assert.ok(megaBeam);

  for (const sectionKey of ["eventDaySection", "normalDaySection"]) {
    const section = megaBeam[sectionKey];
    assert.match(section.recentColumnLabel, /26\/04\/21〜26\/07\/20/);
    assert.match(section.machineRecentColumnLabel, /26\/04\/21〜26\/07\/20/);
    assert.doesNotMatch(section.recentColumnLabel, /符号期/);
    assert.doesNotMatch(section.machineRecentColumnLabel, /符号期/);

    for (const row of section.categoryRows) {
      assert.doesNotMatch(row.recentDetail, /勝率/);
      assert.match(row.recentDetail, /\d+\.\d+%/);
      assert.ok(row.recentRank2?.payout, `${sectionKey}.${row.category}: recentRank2`);
      assert.match(row.recentRank2.payout, /^\d+\.\d+%$/);
      assert.doesNotMatch(`${row.recentRank2.payout} ${row.recentRank2.detail}`, /勝率|実差枚なし/);
    }

    for (const group of section.machineGroups) {
      for (const machine of group.machines) {
        assert.match(
          machine.recentPayout,
          /^\d+\.\d+%$/,
          `${sectionKey}.${machine.name}: recentPayout が機械割であること`,
        );
        assert.doesNotMatch(machine.recentDetail, /勝率/);
        assert.ok(
          machine.recentRank2?.payout,
          `${sectionKey}.${machine.name}: recentRank2 が存在すること`,
        );
        assert.match(
          machine.recentRank2.payout,
          /^\d+\.\d+%$/,
          `${sectionKey}.${machine.name}: recentRank2.payout が機械割であること`,
        );
        assert.doesNotMatch(
          `${machine.recentRank2.payout} ${machine.recentRank2.detail}`,
          /勝率|実差枚なし/,
        );
      }
    }
  }

  for (const auditRow of megaBeam.verificationSection.eventDayAuditRows) {
    for (const value of [auditRow.overall, auditRow.main, auditRow.periodSplit, auditRow.jugglerRb]) {
      assert.doesNotMatch(String(value ?? ""), /勝率/);
    }
  }
});

test("玉屋555大橋店の特定日・通常日タブから全日混入と日種別未集計が解消され、番長番付・バジリスクIVが実態日数どおり分離されている", () => {
  const tamaya = getStoreInvestigationReport("store-2b7418153cd1");
  assert.ok(tamaya);

  assert.doesNotMatch(tamaya.eventDaySection.machineRecentColumnLabel, /全日/);
  assert.doesNotMatch(tamaya.normalDaySection.machineRecentColumnLabel, /全日/);
  assert.match(tamaya.eventDaySection.machineRecentColumnLabel, /特定日/);
  assert.match(tamaya.normalDaySection.machineRecentColumnLabel, /通常日/);

  const findMachine = (section, name) =>
    section.machineGroups.flatMap((g) => g.machines).find((m) => m.name === name);

  const banchoEvent = findMachine(tamaya.eventDaySection, "押忍!番長番付");
  assert.equal(banchoEvent.nextPayout, "95.01%");
  assert.equal(banchoEvent.nextSamples, "2日・2件 ※少数参考");
  assert.equal(banchoEvent.recentPayout, "95.01%");
  assert.equal(banchoEvent.recentSamples, "2日・2件 ※少数参考");
  assert.equal(banchoEvent.nextRank2.payout, "112.76%");
  assert.equal(banchoEvent.nextRank2.samples, "2日・2件 ※少数参考");
  assert.equal(banchoEvent.recentRank2.samples, "2日・2件 ※少数参考");

  const banchoNormal = findMachine(tamaya.normalDaySection, "押忍!番長番付");
  assert.equal(banchoNormal.nextPayout, "96.90%");
  assert.equal(banchoNormal.nextSamples, "16日・16件");
  assert.equal(banchoNormal.nextRank2.payout, "98.80%");
  assert.equal(banchoNormal.nextRank2.samples, "16日・16件");

  const basiEvent = findMachine(tamaya.eventDaySection, "スマスロ バジリスク～甲賀忍法帖～Ⅳ");
  assert.equal(basiEvent.nextPayout, "—");
  assert.equal(basiEvent.recentPayout, "—");
  assert.equal(basiEvent.nextRank2, undefined);
  assert.equal(basiEvent.recentRank2, undefined);

  const basiNormal = findMachine(tamaya.normalDaySection, "スマスロ バジリスク～甲賀忍法帖～Ⅳ");
  assert.equal(basiNormal.nextPayout, "90.24%");
  assert.equal(basiNormal.nextSamples, "3日・3件 ※少数参考");
  assert.equal(basiNormal.nextRank2.payout, "104.85%");
  assert.equal(basiNormal.nextRank2.samples, "3日・3件 ※少数参考");

  for (const sectionKey of ["eventDaySection", "normalDaySection"]) {
    const serialized = JSON.stringify(tamaya[sectionKey]);
    assert.doesNotMatch(serialized, /日種別未集計|日種別未分離/);
  }
});

test("特定日の特性別専用タブ（案A・specialDaySections）がUI・結合処理・GOGOアリーナ天神の5の日ジャグ特化／0の日AT特化で正しく構成されている", () => {
  const componentSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "store-investigation-report.js"),
    "utf8",
  );
  assert.match(componentSource, /specialDaySections/);
  assert.match(componentSource, /activeSpecialSection/);

  const gogo = getStoreInvestigationReport("store-da9b72cc95e8");
  assert.ok(gogo);
  assert.ok(Array.isArray(gogo.specialDaySections));
  assert.equal(gogo.specialDaySections.length, 2);

  assert.deepEqual(
    gogo.specialDaySections.map((section) => [section.key, section.tabLabel]),
    [
      ["day-5-juggler", "5のつく日（ジャグ特化）"],
      ["day-0-at", "0のつく日（AT特化）"],
    ],
  );

  const day5Jug = gogo.specialDaySections[0];
  assert.equal(day5Jug.categoryRows.length, 1);
  assert.equal(day5Jug.categoryRows[0].nextPayout, "105.72%");
  assert.equal(day5Jug.categoryRows[0].nextRank2.payout, "104.09%");
  assert.equal(day5Jug.machineGroups.length, 1);
  assert.equal(day5Jug.machineGroups[0].machines.length, 6);
  const myV5 = day5Jug.machineGroups[0].machines.find((m) => m.name === "マイジャグラーV");
  assert.equal(myV5.nextPayout, "107.39%");
  assert.equal(myV5.recentSamples, "8日・8件 ※少数参考");
  assert.equal(myV5.recentRank2.smallSample, true);

  const day0At = gogo.specialDaySections[1];
  assert.equal(day0At.categoryRows.length, 1);
  assert.equal(day0At.categoryRows[0].basePayout, "101.81%");
  assert.equal(day0At.categoryRows[0].nextPayout, "106.76%");
  assert.equal(day0At.categoryRows[0].nextRank2.payout, "104.69%");
  assert.equal(day0At.machineGroups.length, 1);
  assert.equal(day0At.machineGroups[0].machines.length, 8);
  const kabaneri0 = day0At.machineGroups[0].machines.find(
    (m) => m.name === "スマスロ 甲鉄城のカバネリ 海門決戦",
  );
  assert.equal(kabaneri0.basePayout, "103.30%");
  assert.equal(kabaneri0.recentPayout, "107.80%");
  assert.equal(kabaneri0.recentRank2.payout, "109.24%");

  const kurume = getStoreInvestigationReport("store-c2d69a036259");
  assert.ok(kurume);
  assert.ok(Array.isArray(kurume.specialDaySections));
  assert.equal(kurume.specialDaySections.length, 7);
  const day8 = kurume.specialDaySections[0];
  assert.equal(day8.key, "day-8");
  assert.equal(day8.tabLabel, "8のつく日（直近推移・機種厳選）");
  assert.equal(day8.categoryRows.length, 5);
  assert.equal(day8.machineGroups.flatMap((g) => g.machines).length, 17);
  const day8Total = day8.categoryRows.find((r) => r.isTotal);
  assert.equal(day8Total.basePayout, "101.20%");
  assert.equal(day8Total.nextPayout, "103.56%");
  assert.equal(day8Total.nextRank2.payout, "102.89%");
  const day8OkiGorgeous = day8.machineGroups
    .flatMap((g) => g.machines)
    .find((m) => m.name === "沖ドキ!ゴージャス 25Φ");
  assert.equal(day8OkiGorgeous.basePayout, "103.43%");
  assert.equal(day8OkiGorgeous.recentPayout, "105.81%");
  const day8Ultra = day8.machineGroups
    .flatMap((g) => g.machines)
    .find((m) => m.name === "ウルトラミラクルジャグラー");
  assert.equal(day8Ultra.nextSamples, "6日・6件 ※少数参考");
  assert.equal(day8Ultra.nextRank2.smallSample, true);
});

test("MJアリーナ井尻店レポートに公式X煽り4系統（サミー・山佐・ジャグラー・三共）の新規専用タブが白黒判定・1位2位実測値・RB確率・少数参考・差枚勝率ゼロで実装されている", () => {
  const ijiri = getStoreInvestigationReport("store-7c786b894240");
  assert.ok(ijiri);
  assert.equal(ijiri.storeName, "MJアリーナ井尻店");
  assert.ok(Array.isArray(ijiri.specialDaySections));
  assert.equal(ijiri.specialDaySections.length, 4);

  assert.deepEqual(
    ijiri.specialDaySections.map((section) => [section.key, section.tabLabel]),
    [
      ["x-pop-sammy", "X煽り：サミー系（本物）"],
      ["x-pop-yamasa", "X煽り：山佐系（超本物）"],
      ["x-pop-juggler", "X煽り：ジャグ系（通常ガセ）"],
      ["x-pop-sankyo", "X煽り：三共系（回収ガセ）"],
    ],
  );

  // 4タブすべてで差枚・勝率・内部ロジック名が完全に排除されていること
  const xPopSerialized = JSON.stringify(ijiri.specialDaySections);
  assert.doesNotMatch(xPopSerialized, /差枚|勝率|[+＋\-−±]?\d[\d,]*(?:\.\d+)?枚/);
  assert.doesNotMatch(xPopSerialized, /井尻式|mj-arena-ijiri/);

  // ① サミー系（本物）
  const sammy = ijiri.specialDaySections[0];
  assert.match(sammy.baseColumnLabel, /26\/03\/27〜26\/12\/17/);
  assert.match(sammy.machineRecentColumnLabel, /26\/07\/17〜26\/12\/17/);
  assert.equal(sammy.categoryRows.length, 4);
  assert.equal(sammy.categoryRows[0].basePayout, "103.04%");
  assert.equal(sammy.categoryRows[0].nextPayout, "104.72%");
  assert.equal(sammy.categoryRows[0].nextRank2.payout, "105.09%");
  assert.equal(sammy.categoryRows[0].recentRank2.payout, "106.62%");
  const sammyMachines = sammy.machineGroups.flatMap((g) => g.machines);
  assert.equal(sammyMachines.length, 11);
  const discUp = sammyMachines.find((m) => m.name === "A-SLOT+ ディスクアップ ULTRAREMIX");
  assert.equal(discUp?.basePayout, "94.99%");
  assert.match(discUp?.baseDetail ?? "", /RB 1\/530\.0/);
  assert.match(discUp?.recentRank2?.detail ?? "", /RB 1\/557\.2/);
  const initialD = sammyMachines.find((m) => m.name === "スマスロ頭文字D 2nd");
  assert.equal(initialD?.recentPayout, "—");
  assert.equal(initialD?.nextRank2?.smallSample, true);

  // ② 山佐系（超本物）
  const yamasa = ijiri.specialDaySections[1];
  assert.match(yamasa.baseColumnLabel, /25\/08\/24〜26\/05\/08/);
  assert.match(yamasa.machineRecentColumnLabel, /25\/08\/24〜26\/12\/27/);
  assert.equal(yamasa.categoryRows.length, 3);
  const yamasaTotal = yamasa.categoryRows.find((r) => r.isTotal);
  assert.equal(yamasaTotal?.basePayout, "106.44%");
  assert.equal(yamasaTotal?.nextPayout, "105.64%");
  assert.equal(yamasaTotal?.nextRank2?.payout, "109.03%");
  const yamasaMachines = yamasa.machineGroups.flatMap((g) => g.machines);
  assert.equal(yamasaMachines.length, 8);
  const monkey = yamasaMachines.find((m) => m.name === "スマスロモンキーターンV");
  assert.equal(monkey?.basePayout, "108.86%");
  assert.equal(monkey?.nextPayout, "113.03%");
  assert.equal(monkey?.nextRank2?.smallSample, true);
  assert.equal(monkey?.recentPayout, "103.86%");
  const newPal3 = yamasaMachines.find((m) => m.name === "ニューパルサーＳＰＩＩＩ");
  assert.match(newPal3?.baseDetail ?? "", /RB 1\/287\.0/);
  assert.match(newPal3?.nextRank2?.detail ?? "", /RB 1\/280\.8/);

  // ③ ジャグラー系（通常ガセ）
  const juggler = ijiri.specialDaySections[2];
  assert.match(juggler.baseColumnLabel, /26\/01\/04〜26\/12\/23/);
  assert.match(juggler.machineRecentColumnLabel, /26\/09\/03〜26\/12\/23/);
  assert.equal(juggler.categoryRows.length, 4);
  assert.equal(juggler.categoryRows[0].basePayout, "100.04%");
  assert.equal(juggler.categoryRows[0].nextPayout, "101.62%");
  assert.equal(juggler.categoryRows[0].nextRank2.payout, "99.72%");
  assert.equal(juggler.categoryRows[1].basePayout, "98.69%");
  const jugMachines = juggler.machineGroups.flatMap((g) => g.machines);
  assert.equal(jugMachines.length, 7);
  for (const m of jugMachines) {
    assert.match(m.baseDetail, /RB 1\//);
    assert.match(m.nextDetail, /RB 1\//);
    assert.match(m.recentDetail, /RB 1\//);
    assert.match(m.nextRank2.detail, /RB 1\//);
    assert.match(m.recentRank2.detail, /RB 1\//);
  }
  const gogo3 = jugMachines.find((m) => m.name === "ゴーゴージャグラー３");
  assert.equal(gogo3?.recentPayout, "104.21%");
  const girls = jugMachines.find((m) => m.name === "ジャグラーガールズSS");
  assert.equal(girls?.recentPayout, "103.97%");

  // ④ 三共系（回収ガセ）
  const sankyo = ijiri.specialDaySections[3];
  assert.match(sankyo.baseColumnLabel, /26\/01\/03〜26\/12\/23/);
  assert.match(sankyo.machineRecentColumnLabel, /26\/01\/03〜26\/12\/27/);
  assert.equal(sankyo.categoryRows.length, 5);
  const sankyoTotal = sankyo.categoryRows.find((r) => r.isTotal);
  assert.equal(sankyoTotal?.basePayout, "100.12%");
  assert.equal(sankyoTotal?.nextPayout, "105.53%");
  assert.equal(sankyoTotal?.nextRank2?.payout, "97.95%");
  const sankyoMachines = sankyo.machineGroups.flatMap((g) => g.machines);
  assert.equal(sankyoMachines.length, 10);
  const vvv2 = sankyoMachines.find((m) => m.name === "Lパチスロ革命機ヴァルヴレイヴ2");
  assert.equal(vvv2?.nextPayout, "121.04%");
  assert.equal(vvv2?.nextRank2?.payout, "92.08%");
  assert.equal(vvv2?.recentPayout, "106.87%");
  const evaBt = sankyoMachines.find((m) => m.name === "LBパチスロ ヱヴァンゲリヲン～約束の扉～");
  assert.match(evaBt?.baseDetail ?? "", /RB 1\/544\.4/);
  assert.equal(evaBt?.nextRank2?.smallSample, true);
});

test("MJアリーナ久留米店レポートに公式X煽り6系統（でちゃう・リバイバルD＆独自ポップ・サミー・沖ドキ・ジャグラー・三共）の新規専用タブが白黒判定・1位2位実測値・RB確率・少数参考・差枚勝率ゼロで実装されている", () => {
  const kurume = getStoreInvestigationReport("store-c2d69a036259");
  assert.ok(kurume);
  assert.equal(kurume.storeName, "MJアリーナ久留米店");
  assert.ok(Array.isArray(kurume.specialDaySections));
  assert.equal(kurume.specialDaySections.length, 7);

  assert.deepEqual(
    kurume.specialDaySections.map((section) => [section.key, section.tabLabel]),
    [
      ["day-8", "8のつく日（直近推移・機種厳選）"],
      ["x-pop-dechau", "X煽り：でちゃう取材（超本物）"],
      ["x-pop-revival-pop", "X煽り：リバイバルD＆独自ポップ"],
      ["x-pop-sammy", "X煽り：サミー系（前半本物・直近注意）"],
      ["x-pop-okidoki", "X煽り：沖ドキ系（回収ガセ）"],
      ["x-pop-juggler", "X煽り：ジャグ系（通常ガセ）"],
      ["x-pop-sankyo", "X煽り：三共系（回収ガセ）"],
    ],
  );

  // 新設6タブすべてで差枚・勝率・内部ロジック名が完全に排除されていること
  const xPopSections = kurume.specialDaySections.slice(1);
  const xPopSerialized = JSON.stringify(xPopSections);
  assert.doesNotMatch(xPopSerialized, /差枚|勝率|[+＋\-−±]?\d[\d,]*(?:\.\d+)?枚/);
  assert.doesNotMatch(xPopSerialized, /久留米式|mj-arena-kurume/);

  // ① でちゃう取材（超本物）
  const dechau = kurume.specialDaySections[1];
  assert.match(dechau.baseColumnLabel, /25\/08\/18〜26\/12\/30/);
  assert.match(dechau.machineRecentColumnLabel, /26\/03\/16〜26\/11\/16/);
  assert.equal(dechau.categoryRows.length, 6);
  const dechauTotal = dechau.categoryRows.find((r) => r.isTotal);
  assert.equal(dechauTotal?.basePayout, "101.91%");
  assert.equal(dechauTotal?.nextPayout, "106.38%");
  assert.equal(dechauTotal?.nextRank2?.payout, "104.04%");
  assert.equal(dechauTotal?.recentRank2?.payout, "102.16%");
  const dechauMachines = dechau.machineGroups.flatMap((g) => g.machines);
  assert.equal(dechauMachines.length, 17);
  const kabaneriDechau = dechauMachines.find((m) => m.name === "スマスロ 甲鉄城のカバネリ 海門決戦");
  assert.equal(kabaneriDechau?.basePayout, "105.12%");
  assert.equal(kabaneriDechau?.nextPayout, "115.65%");
  assert.equal(kabaneriDechau?.recentPayout, "120.85%");
  assert.equal(kabaneriDechau?.recentRank2?.smallSample, true);

  // ② リバイバルD＆独自ポップ
  const revivalPop = kurume.specialDaySections[2];
  assert.match(revivalPop.baseColumnLabel, /26\/03\/16〜26\/12\/29/);
  assert.match(revivalPop.machineBaseColumnLabel, /26\/05\/12〜26\/12\/22/);
  assert.equal(revivalPop.categoryRows.length, 6);
  assert.equal(revivalPop.categoryRows[0].nextPayout, "107.48%");
  assert.equal(revivalPop.categoryRows[1].basePayout, "100.88%");
  assert.equal(revivalPop.categoryRows[1].nextPayout, "103.66%");
  assert.equal(revivalPop.categoryRows[3].basePayout, "99.31%");
  assert.equal(revivalPop.categoryRows[4].basePayout, "99.34%");
  const revivalMachines = revivalPop.machineGroups.flatMap((g) => g.machines);
  assert.equal(revivalMachines.length, 17);
  const monkeyRevival = revivalMachines.find((m) => m.name === "スマスロモンキーターンV");
  assert.equal(monkeyRevival?.basePayout, "104.94%");
  assert.equal(monkeyRevival?.nextPayout, "109.90%");
  assert.equal(monkeyRevival?.recentPayout, "113.64%");

  // ③ サミー系（前半本物・直近注意）
  const sammy = kurume.specialDaySections[3];
  assert.match(sammy.baseColumnLabel, /26\/04\/17〜26\/12\/27/);
  assert.match(sammy.machineRecentColumnLabel, /26\/10\/07〜26\/12\/27/);
  assert.equal(sammy.categoryRows.length, 4);
  const sammyTotal = sammy.categoryRows.find((r) => r.isTotal);
  assert.equal(sammyTotal?.basePayout, "101.43%");
  assert.equal(sammyTotal?.nextPayout, "106.12%");
  assert.equal(sammyTotal?.nextRank2?.payout, "97.04%");
  const sammyMachines = sammy.machineGroups.flatMap((g) => g.machines);
  assert.equal(sammyMachines.length, 8);
  const kabaneriSammy = sammyMachines.find((m) => m.name === "スマスロ 甲鉄城のカバネリ 海門決戦");
  assert.equal(kabaneriSammy?.basePayout, "103.55%");
  assert.equal(kabaneriSammy?.recentPayout, "117.39%");
  assert.equal(kabaneriSammy?.recentRank2?.smallSample, true);
  const bakeSammy = sammyMachines.find((m) => m.name === "スマスロ化物語");
  assert.equal(bakeSammy?.recentPayout, "—");
  assert.equal(bakeSammy?.nextRank2?.smallSample, true);

  // ④ 沖ドキ系（回収ガセ）
  const okidoki = kurume.specialDaySections[4];
  assert.match(okidoki.baseColumnLabel, /26\/03\/22〜26\/12\/03/);
  assert.match(okidoki.machineRecentColumnLabel, /26\/09\/27〜26\/12\/03/);
  assert.equal(okidoki.categoryRows.length, 4);
  assert.equal(okidoki.categoryRows[0].basePayout, "97.53%");
  assert.equal(okidoki.categoryRows[0].nextPayout, "99.44%");
  assert.equal(okidoki.categoryRows[0].nextRank2.payout, "93.06%");
  const okiMachines = okidoki.machineGroups.flatMap((g) => g.machines);
  assert.equal(okiMachines.length, 2);
  for (const m of okiMachines) {
    assert.match(m.baseDetail, /^RB 1\//);
    assert.match(m.nextDetail, /^RB 1\//);
    assert.match(m.recentDetail, /^RB 1\//);
    assert.equal(m.nextRank2.smallSample, true);
    assert.equal(m.recentRank2.smallSample, true);
  }

  // ⑤ ジャグラー系（通常ガセ）
  const juggler = kurume.specialDaySections[5];
  assert.match(juggler.baseColumnLabel, /26\/03\/13〜26\/12\/27/);
  assert.match(juggler.machineRecentColumnLabel, /26\/09\/27〜26\/12\/27/);
  assert.equal(juggler.categoryRows.length, 4);
  assert.equal(juggler.categoryRows[0].basePayout, "100.12%");
  assert.equal(juggler.categoryRows[0].nextPayout, "101.37%");
  const jugMachines = juggler.machineGroups.flatMap((g) => g.machines);
  assert.equal(jugMachines.length, 7);
  const ultraJug = jugMachines.find((m) => m.name === "ウルトラミラクルジャグラー");
  assert.equal(ultraJug?.basePayout, "102.61%");
  assert.equal(ultraJug?.nextPayout, "108.27%");
  assert.equal(ultraJug?.nextRank2?.smallSample, true);
  const oldAimJug = jugMachines.find((m) => m.name === "SアイムジャグラーＥＸ");
  assert.equal(oldAimJug?.recentPayout, "—");

  // ⑥ 三共系（回収ガセ）
  const sankyo = kurume.specialDaySections[6];
  assert.match(sankyo.baseColumnLabel, /26\/02\/16〜26\/12\/17/);
  assert.match(sankyo.machineRecentColumnLabel, /26\/02\/16〜26\/12\/30/);
  assert.equal(sankyo.categoryRows.length, 4);
  const sankyoTotal = sankyo.categoryRows.find((r) => r.isTotal);
  assert.equal(sankyoTotal?.basePayout, "98.77%");
  assert.equal(sankyoTotal?.nextPayout, "96.47%");
  assert.equal(sankyoTotal?.nextRank2?.payout, "99.03%");
  const sankyoMachines = sankyo.machineGroups.flatMap((g) => g.machines);
  assert.equal(sankyoMachines.length, 6);
  const vvv2 = sankyoMachines.find((m) => m.name === "Lパチスロ革命機ヴァルヴレイヴ2");
  assert.equal(vvv2?.nextPayout, "94.59%");
  assert.equal(vvv2?.nextRank2?.smallSample, true);
  assert.equal(vvv2?.recentPayout, "105.42%");
});
