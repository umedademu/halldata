import { ScheduledFetchManager } from "../../components/scheduled-fetch-manager";
import {
  getCloudScheduledFetchConfig,
  getCloudScheduledFetchStatus,
  getStoreList,
} from "../../lib/data";
import { isStoreEligibleForScheduledFetch } from "../../lib/scheduled-fetch";
import {
  getStoreInvestigationReportBadges,
  isMinrepoStoreUrl,
  resolveStoreMinrepoAvailability,
} from "../../lib/store-reports";

export const dynamic = "force-dynamic";
export const metadata = {
  title: "定期取得",
};

const OVERALL_RANK_SORT_ORDER = {
  top: 0,
  strong: 1,
  moderate: 2,
  avoid: 3,
  paused: 4,
};

function resolveIneligibleReason(store, reportBadges) {
  if (!isMinrepoStoreUrl(store?.storeUrl)) {
    return "みんレポ以外の取得元店舗";
  }
  if (reportBadges && reportBadges.minrepoAvailable === false) {
    return "みんレポの更新停止・対象外";
  }
  if (!String(store?.latestDate ?? "").trim()) {
    return "取得データなし";
  }
  return "直近更新なし（更新停止中）";
}

function compareEligibleStores(left, right) {
  if (left.hasInvestigationReport !== right.hasInvestigationReport) {
    return left.hasInvestigationReport ? -1 : 1;
  }
  const leftRank = OVERALL_RANK_SORT_ORDER[left.reportRankKey] ?? 99;
  const rightRank = OVERALL_RANK_SORT_ORDER[right.reportRankKey] ?? 99;
  if (leftRank !== rightRank) {
    return leftRank - rightRank;
  }
  if (left.prefectureName !== right.prefectureName) {
    if (left.prefectureName === "福岡県") {
      return -1;
    }
    if (right.prefectureName === "福岡県") {
      return 1;
    }
    return left.prefectureName.localeCompare(right.prefectureName, "ja");
  }
  return left.storeName.localeCompare(right.storeName, "ja");
}

export default async function ScheduledFetchPage() {
  try {
    const [stores, initialConfig, initialStatus] = await Promise.all([
      getStoreList(),
      getCloudScheduledFetchConfig(),
      getCloudScheduledFetchStatus(),
    ]);

    const referenceLatestDate = stores.reduce((latest, store) => {
      const candidate = String(store?.latestDate ?? "").trim();
      return candidate > latest ? candidate : latest;
    }, "");

    const eligibleStores = [];
    const ineligibleStores = [];

    for (const store of stores) {
      if (store.isPendingRegistration) {
        continue;
      }
      const reportBadges = getStoreInvestigationReportBadges(store);
      const minrepoAvailable = resolveStoreMinrepoAvailability(
        store,
        reportBadges,
        referenceLatestDate,
      );
      const isEligible = isStoreEligibleForScheduledFetch(store, { minrepoAvailable });

      const baseItem = {
        id: store.id,
        storeName: store.storeName,
        prefectureName: store.prefectureName,
        areaName: store.areaName,
        latestDate: store.latestDate,
        hasInvestigationReport: Boolean(reportBadges),
        reportRankKey: reportBadges?.key ?? "",
        reportRankEmoji: reportBadges?.displayEmoji ?? "",
        reportRankLabel: reportBadges?.label ?? "",
        reportJugglerHot: Boolean(reportBadges?.jugglerHot),
        reportRivalLevelEmoji: reportBadges?.rivalLevelEmoji ?? "",
        reportRivalLevelLabel: reportBadges?.rivalLevelLabel ?? "",
        minrepoAvailable: isEligible,
      };

      if (isEligible) {
        eligibleStores.push(baseItem);
      } else {
        ineligibleStores.push({
          ...baseItem,
          ineligibleReason: resolveIneligibleReason(store, reportBadges),
        });
      }
    }

    eligibleStores.sort(compareEligibleStores);
    ineligibleStores.sort((left, right) =>
      left.storeName.localeCompare(right.storeName, "ja"),
    );

    return (
      <main className="pageStack scheduledFetchPage">
        <ScheduledFetchManager
          initialConfig={initialConfig}
          initialStatus={initialStatus}
          eligibleStores={eligibleStores}
          ineligibleStores={ineligibleStores}
        />
      </main>
    );
  } catch (error) {
    return (
      <main className="pageStack">
        <section className="statusPanel">
          <h2>定期取得画面を読み込めませんでした</h2>
          <p>{error instanceof Error ? error.message : "設定を確認してください。"}</p>
        </section>
      </main>
    );
  }
}
