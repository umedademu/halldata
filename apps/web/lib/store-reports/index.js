import { HAKATA_123_REPORT } from "./123-hakata.js";
import { APARK_KASUGA_REPORT } from "./apark-kasuga.js";
import { APARK_YAKATABARU_REPORT } from "./apark-yakatabaru.js";
import { BEAM_HIKARI_REPORT } from "./beam-hikari.js";
import { BELAIR_MAX_HONJO_REPORT } from "./belair-max-honjo.js";
import { BOOM_TENJIN_REPORT } from "./boom-tenjin.js";
import { CAROL96_TSUBUKU_REPORT } from "./carol96-tsubuku.js";
import { ESPACE_KUKO_REPORT } from "./espace-kuko.js";
import { ESPACE_SASAGURI_REPORT } from "./espace-sasaguri.js";
import { GION_1_1_REPORT } from "./gion-1-1.js";
import { GOGO_ARENA_TENJIN_REPORT } from "./gogo-arena-tenjin.js";
import { HINODE_ONOJO_REPORT } from "./hinode-onojo.js";
import { HINODE_SHIME_REPORT } from "./hinode-shime.js";
import { KING2_REPORT } from "./king2.js";
import { MEGA_BEAM_ASAKURA_REPORT } from "./mega-beam-asakura.js";
import { MJ_ARENA_IJIRI_REPORT } from "./mj-arena-ijiri.js";
import { MJ_ARENA_ITAZUKE_REPORT } from "./mj-arena-itazuke.js";
import { MJ_ARENA_KUKO_REPORT } from "./mj-arena-kuko.js";
import { MJ_ARENA_KURUME_REPORT } from "./mj-arena-kurume.js";
import { MJ_ARENA_SHIME_REPORT } from "./mj-arena-shime.js";
import { NAKAGAWA_GOLDEN_LUCKY_REPORT } from "./nakagawa-golden-lucky.js";
import { NAKAGAWA_KING_REPORT } from "./nakagawa-king.js";
import { PLAZA_HAKATA_REPORT } from "./plaza-hakata.js";
import { PLAZA_HONTEN_2_REPORT } from "./plaza-honten-2.js";
import { PLAZA_HONTEN_REPORT } from "./plaza-honten.js";
import { PLAZA_TENJIN_REPORT } from "./plaza-tenjin.js";
import { PLAZA3_REPORT } from "./plaza3.js";
import { SLOT_MARUMITSU_OHASHI_REPORT } from "./slot-marumitsu-ohashi.js";
import { SLOT_TAMAYA_NAKAO_REPORT } from "./slot-tamaya-nakao.js";
import { SUPER_DSTATION_CHIKUSHINO_REPORT } from "./super-dstation-chikushino.js";
import { SUPER_HOLLYWOOD_1120_REPORT } from "./super-hollywood-1120.js";
import { TAMAYA_OHASHI_REPORT } from "./tamaya-ohashi.js";
import { TAMAYA_ZASSHONOKUMA_REPORT } from "./tamaya-zasshonokuma.js";
import { STORE_REPORT_RANK2_SUPPLEMENT } from "./rank2-supplement.js";
import { WONDERLAND_1188_FUKUOKAHIGASHI_REPORT } from "./wonderland-1188-fukuokahigashi.js";
import { WONDERLAND_1188_TACHIARAI_REPORT } from "./wonderland-1188-tachiarai.js";
import { WONDERLAND_HYAKUNEBASHI_REPORT } from "./wonderland-hyakunebashi.js";
import { WONDERLAND_MINAMIGAOKA_REPORT } from "./wonderland-minamigaoka.js";
import { WONDERLAND_OGORI_MISAWA_REPORT } from "./wonderland-ogori-misawa.js";
import { WONDERLAND_SUE_REPORT } from "./wonderland-sue.js";

import {
  isStoreReportJugglerHot,
  isStoreReportMinrepoAvailable,
  resolveStoreReportDisplayEmoji,
  resolveStoreReportOverallRank,
  resolveStoreReportRivalLevel,
  STORE_REPORT_JUGGLER_HOT_BADGE,
  STORE_REPORT_MINREPO_AVAILABLE_BADGE,
} from "./format-helpers.js";

export {
  classifyJugglerRbTone,
  extractPrimaryRbMetric,
  hasExtractablePrimaryPayout,
  hasMechanicalPayoutMetric,
  isJugglerReportLabel,
  isMinrepoStoreUrl,
  isStoreReportJugglerHot,
  isStoreReportMinrepoAvailable,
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
} from "./format-helpers.js";

function normalizeStoreText(value) {
  return String(value ?? "").trim().replace(/\s+/g, "").toLocaleLowerCase("ja");
}

function attachRank2ToSection(section, sectionSupplement) {
  if (!section || !sectionSupplement) {
    return section;
  }

  const categorySupplement = sectionSupplement.categoryRows ?? {};
  const machineSupplement = sectionSupplement.machines ?? {};

  const categoryRows = Array.isArray(section.categoryRows)
    ? section.categoryRows.map((row) => {
        const extra = categorySupplement[row.category];
        if (!extra) {
          return row;
        }
        return {
          ...row,
          ...(extra.nextRank2 && !row.nextRank2 ? { nextRank2: extra.nextRank2 } : {}),
          ...(extra.recentRank2 && !row.recentRank2 ? { recentRank2: extra.recentRank2 } : {}),
        };
      })
    : section.categoryRows;

  const machineGroups = Array.isArray(section.machineGroups)
    ? section.machineGroups.map((group) => ({
        ...group,
        machines: Array.isArray(group.machines)
          ? group.machines.map((machine) => {
              const extra = machineSupplement[machine.name];
              if (!extra) {
                return machine;
              }
              return {
                ...machine,
                ...(extra.nextRank2 && !machine.nextRank2 ? { nextRank2: extra.nextRank2 } : {}),
                ...(extra.recentRank2 && !machine.recentRank2
                  ? { recentRank2: extra.recentRank2 }
                  : {}),
              };
            })
          : group.machines,
      }))
    : section.machineGroups;

  return {
    ...section,
    categoryRows,
    machineGroups,
  };
}

function withRank2Supplement(report) {
  const supplement = STORE_REPORT_RANK2_SUPPLEMENT[report?.storeId];
  if (!supplement) {
    return report;
  }

  const specialDaySections = Array.isArray(report.specialDaySections)
    ? report.specialDaySections.map((section, index) => {
        const key = section?.key || `special-${index + 1}`;
        const specialSupplement = supplement.specialDaySections?.[key];
        return specialSupplement ? attachRank2ToSection(section, specialSupplement) : section;
      })
    : report.specialDaySections;

  return {
    ...report,
    eventDaySection: attachRank2ToSection(report.eventDaySection, supplement.eventDaySection),
    ...(Array.isArray(specialDaySections) ? { specialDaySections } : {}),
    normalDaySection: attachRank2ToSection(report.normalDaySection, supplement.normalDaySection),
  };
}

const RAW_STORE_INVESTIGATION_REPORTS = [
  WONDERLAND_MINAMIGAOKA_REPORT,
  HINODE_ONOJO_REPORT,
  SUPER_DSTATION_CHIKUSHINO_REPORT,
  BEAM_HIKARI_REPORT,
  SUPER_HOLLYWOOD_1120_REPORT,
  TAMAYA_ZASSHONOKUMA_REPORT,
  APARK_KASUGA_REPORT,
  MJ_ARENA_IJIRI_REPORT,
  KING2_REPORT,
  MJ_ARENA_ITAZUKE_REPORT,
  NAKAGAWA_KING_REPORT,
  NAKAGAWA_GOLDEN_LUCKY_REPORT,
  WONDERLAND_SUE_REPORT,
  PLAZA_HONTEN_REPORT,
  PLAZA_HONTEN_2_REPORT,
  TAMAYA_OHASHI_REPORT,
  SLOT_MARUMITSU_OHASHI_REPORT,
  WONDERLAND_OGORI_MISAWA_REPORT,
  MJ_ARENA_SHIME_REPORT,
  APARK_YAKATABARU_REPORT,
  SLOT_TAMAYA_NAKAO_REPORT,
  MEGA_BEAM_ASAKURA_REPORT,
  PLAZA3_REPORT,
  HINODE_SHIME_REPORT,
  WONDERLAND_HYAKUNEBASHI_REPORT,
  ESPACE_KUKO_REPORT,
  MJ_ARENA_KUKO_REPORT,
  PLAZA_HAKATA_REPORT,
  WONDERLAND_1188_FUKUOKAHIGASHI_REPORT,
  HAKATA_123_REPORT,
  GION_1_1_REPORT,
  BOOM_TENJIN_REPORT,
  PLAZA_TENJIN_REPORT,
  GOGO_ARENA_TENJIN_REPORT,
  MJ_ARENA_KURUME_REPORT,
  CAROL96_TSUBUKU_REPORT,
  BELAIR_MAX_HONJO_REPORT,
  WONDERLAND_1188_TACHIARAI_REPORT,
  ESPACE_SASAGURI_REPORT,
];

const STORE_INVESTIGATION_REPORTS = RAW_STORE_INVESTIGATION_REPORTS.map(withRank2Supplement);

const REPORT_BY_STORE_ID = new Map(
  STORE_INVESTIGATION_REPORTS.map((report) => [String(report.storeId ?? "").trim(), report]),
);

const REPORT_BY_STORE_NAME = new Map(
  STORE_INVESTIGATION_REPORTS.map((report) => [normalizeStoreText(report.storeName), report]),
);

export function getStoreInvestigationReport(storeOrIdentity) {
  if (!storeOrIdentity) {
    return null;
  }

  if (typeof storeOrIdentity === "string") {
    const trimmed = storeOrIdentity.trim();
    if (!trimmed) {
      return null;
    }
    return REPORT_BY_STORE_ID.get(trimmed) ?? REPORT_BY_STORE_NAME.get(normalizeStoreText(trimmed)) ?? null;
  }

  const storeId = String(storeOrIdentity.id ?? storeOrIdentity.storeId ?? "").trim();
  if (storeId && REPORT_BY_STORE_ID.has(storeId)) {
    return REPORT_BY_STORE_ID.get(storeId);
  }

  const normalizedName = normalizeStoreText(storeOrIdentity.storeName ?? storeOrIdentity.name ?? "");
  if (normalizedName && REPORT_BY_STORE_NAME.has(normalizedName)) {
    return REPORT_BY_STORE_NAME.get(normalizedName);
  }

  return null;
}

export function hasStoreInvestigationReport(storeOrIdentity) {
  return Boolean(getStoreInvestigationReport(storeOrIdentity));
}

export function getStoreInvestigationReportRank(storeOrIdentity) {
  const report = getStoreInvestigationReport(storeOrIdentity);
  return report ? resolveStoreReportOverallRank(report) : null;
}

export function getStoreInvestigationReportBadges(storeOrIdentity) {
  const report = getStoreInvestigationReport(storeOrIdentity);
  if (!report) {
    return null;
  }
  const rank = resolveStoreReportOverallRank(report);
  if (!rank) {
    return null;
  }
  const jugglerHot = isStoreReportJugglerHot(report);
  const rivalLevel = resolveStoreReportRivalLevel(report);
  const minrepoAvailable = isStoreReportMinrepoAvailable(report);
  return {
    ...rank,
    jugglerHot,
    jugglerHotEmoji: jugglerHot ? STORE_REPORT_JUGGLER_HOT_BADGE.emoji : "",
    jugglerHotLabel: jugglerHot ? STORE_REPORT_JUGGLER_HOT_BADGE.label : "",
    jugglerHotDescription: jugglerHot ? STORE_REPORT_JUGGLER_HOT_BADGE.description : "",
    rivalLevelKey: rivalLevel?.key ?? "",
    rivalLevelEmoji: rivalLevel?.emoji ?? "",
    rivalLevelLabel: rivalLevel?.label ?? "",
    rivalLevelDescription: rivalLevel?.description ?? "",
    rivalLevelTone: rivalLevel?.tone ?? "neutral",
    minrepoAvailable,
    minrepoEmoji: minrepoAvailable ? STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji : "",
    minrepoLabel: minrepoAvailable ? STORE_REPORT_MINREPO_AVAILABLE_BADGE.label : "",
    minrepoDescription: minrepoAvailable ? STORE_REPORT_MINREPO_AVAILABLE_BADGE.description : "",
    displayEmoji: resolveStoreReportDisplayEmoji(report),
  };
}

export function listStoreInvestigationReports() {
  return [...STORE_INVESTIGATION_REPORTS];
}
