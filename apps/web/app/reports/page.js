import Link from "next/link";

import { StoreReportsDirectory } from "../../components/store-reports-directory";
import {
  isStoreReportJugglerHot,
  isStoreReportMinrepoAvailable,
  listStoreInvestigationReports,
  resolveStoreReportDisplayEmoji,
  resolveStoreReportOverallRank,
  resolveStoreReportRivalLevel,
  STORE_REPORT_JUGGLER_HOT_BADGE,
  STORE_REPORT_MINREPO_AVAILABLE_BADGE,
  STORE_REPORT_OVERALL_RANK_OPTIONS,
  STORE_REPORT_RIVAL_LEVEL_OPTIONS,
} from "../../lib/store-reports";

export const metadata = {
  title: "調査レポート",
};

const STATUS_DISPLAY_ORDER = [
  "専用方式反映済み",
  "反映済み・更新停止中",
  "条件付き有望・更新待ち",
  "見送り推奨",
];

function extractDistanceLabel(locationSummary) {
  const match = String(locationSummary ?? "").match(/直線\s*([0-9]+(?:\.[0-9]+)?)\s*km/i);
  return match ? `${match[1]}km` : "";
}

function extractAreaLabel(locationSummary) {
  const text = String(locationSummary ?? "").trim();
  if (!text) {
    return "";
  }
  const beforeParen = text.split(/[（(]/)[0].trim();
  const cityMatch = beforeParen.match(
    /(?:福岡県|佐賀県|大分県|熊本県|長崎県|宮崎県|鹿児島県|東京都)?([^都道府県]+?(?:市[^市区町村]+区|市|郡[^町村]+[町村]|区))/,
  );
  if (cityMatch) {
    return cityMatch[1];
  }
  return beforeParen;
}

export default function ReportsIndexPage() {
  const reports = listStoreInvestigationReports();

  const items = reports.map((report) => {
    const overallRank = resolveStoreReportOverallRank(report);
    const jugglerHot = isStoreReportJugglerHot(report);
    const rivalLevel = resolveStoreReportRivalLevel(report);
    const minrepoAvailable = isStoreReportMinrepoAvailable(report);
    return {
      storeId: report.storeId,
      storeName: report.storeName,
      overallRankKey: overallRank?.key ?? "",
      overallRankEmoji: overallRank?.emoji ?? "",
      displayEmoji: resolveStoreReportDisplayEmoji(report),
      jugglerHot,
      minrepoAvailable,
      rivalLevelKey: rivalLevel?.key ?? "",
      rivalLevelEmoji: rivalLevel?.emoji ?? "",
      rivalLevelLabel: rivalLevel?.label ?? "",
      rivalLevelDescription: rivalLevel?.description ?? "",
      rivalLevelTone: rivalLevel?.tone ?? "neutral",
      overallRankLabel: overallRank?.label ?? "",
      overallRankShortLabel: overallRank?.shortLabel ?? "",
      overallRankDescription: overallRank?.description ?? "",
      overallRankTone: overallRank?.tone ?? "neutral",
      statusBadge: report.statusBadge,
      statusTone: report.statusTone ?? "",
      verdictBadge: report.verdictBadge ?? "",
      verdictTone: report.verdictTone ?? "neutral",
      eventDayLabel: report.eventDayTabLabel || report.eventDaySection?.tabLabel || "特定日",
      analyzedDate: report.analyzedDate ?? "",
      distanceLabel: extractDistanceLabel(report.locationSummary),
      areaLabel: extractAreaLabel(report.locationSummary),
    };
  });

  const countMap = new Map();
  const rankCountMap = new Map();
  const rivalCountMap = new Map();
  let jugglerHotCount = 0;
  let minrepoAvailableCount = 0;
  for (const item of items) {
    countMap.set(item.statusBadge, (countMap.get(item.statusBadge) ?? 0) + 1);
    if (item.overallRankKey) {
      rankCountMap.set(item.overallRankKey, (rankCountMap.get(item.overallRankKey) ?? 0) + 1);
    }
    if (item.rivalLevelKey) {
      rivalCountMap.set(item.rivalLevelKey, (rivalCountMap.get(item.rivalLevelKey) ?? 0) + 1);
    }
    if (item.jugglerHot) {
      jugglerHotCount += 1;
    }
    if (item.minrepoAvailable) {
      minrepoAvailableCount += 1;
    }
  }

  const orderedStatuses = [
    ...STATUS_DISPLAY_ORDER.filter((status) => countMap.has(status)),
    ...[...countMap.keys()].filter((status) => !STATUS_DISPLAY_ORDER.includes(status)),
  ];
  const statusCounts = orderedStatuses.map((statusBadge) => ({
    statusBadge,
    count: countMap.get(statusBadge) ?? 0,
  }));
  const rankCounts = STORE_REPORT_OVERALL_RANK_OPTIONS.map((option) => ({
    ...option,
    count: rankCountMap.get(option.key) ?? 0,
  }));
  const rivalCounts = STORE_REPORT_RIVAL_LEVEL_OPTIONS.map((option) => ({
    ...option,
    count: rivalCountMap.get(option.key) ?? 0,
  }));

  return (
    <main className="pageStack">
      <section className="heroPanel">
        <div className="heroCopy">
          <h1 className="pageTitle pageTitleCompact">調査レポート</h1>
          <p className="leadText">
            調査レポートが公開されている全{items.length}
            店舗の一覧です。店舗を選ぶと、各店舗の調査レポートページへ直接移動できます。
          </p>
          <div className="heroLinks simpleHeroLinks">
            <Link href="/" className="externalLink">
              店舗選択へ戻る
            </Link>
          </div>
        </div>
      </section>

      <StoreReportsDirectory
        items={items}
        statusCounts={statusCounts}
        rankCounts={rankCounts}
        rivalCounts={rivalCounts}
        jugglerHotBadge={{
          ...STORE_REPORT_JUGGLER_HOT_BADGE,
          count: jugglerHotCount,
        }}
        minrepoBadge={{
          ...STORE_REPORT_MINREPO_AVAILABLE_BADGE,
          count: minrepoAvailableCount,
        }}
      />
    </main>
  );
}
