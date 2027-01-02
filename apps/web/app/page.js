import { StoreDirectory } from "../components/store-directory";
import { getStoreList } from "../lib/data";
import {
  getStoreInvestigationReportBadges,
  resolveStoreMinrepoAvailability,
} from "../lib/store-reports";

export const dynamic = "force-dynamic";
export const metadata = {
  title: "店舗一覧",
};

function buildRegistrationNotice(searchParams) {
  const status = searchParams.storeRegistration;
  if (status === "created") {
    return { kind: "success", text: "店舗URLを登録待ちに追加しました。" };
  }
  if (status === "exists") {
    return { kind: "info", text: "この店舗URLはすでに登録されています。" };
  }
  if (status === "error") {
    return {
      kind: "error",
      text: searchParams.message || "店舗URLを登録できませんでした。",
    };
  }
  return null;
}

export default async function StoresPage({ searchParams }) {
  try {
    const resolvedSearchParams = searchParams ? await searchParams : {};
    const registrationNotice = buildRegistrationNotice(resolvedSearchParams);
    const stores = await getStoreList();
    const referenceLatestDate = stores.reduce((latest, store) => {
      const candidate = String(store?.latestDate ?? "").trim();
      return candidate > latest ? candidate : latest;
    }, "");
    const completeStores = stores
      .filter((store) => !store.isPendingRegistration)
      .map((store) => {
        const reportBadges = getStoreInvestigationReportBadges(store);
        const minrepoAvailable = resolveStoreMinrepoAvailability(
          store,
          reportBadges,
          referenceLatestDate,
        );
        return {
          ...store,
          hasInvestigationReport: Boolean(reportBadges),
          reportRankKey: reportBadges?.key ?? "",
          reportRankEmoji: reportBadges?.displayEmoji ?? "",
          reportRankLabel: reportBadges?.label ?? "",
          reportRankDescription: reportBadges?.description ?? "",
          reportJugglerHot: Boolean(reportBadges?.jugglerHot),
          reportRivalLevelEmoji: reportBadges?.rivalLevelEmoji ?? "",
          reportRivalLevelLabel: reportBadges?.rivalLevelLabel ?? "",
          minrepoAvailable,
        };
      });
    const pendingStores = stores.filter((store) => store.isPendingRegistration);

    return (
      <main className="pageStack homePage">
        <StoreDirectory completeStores={completeStores} pendingStores={pendingStores} />

        <section className="tablePanel storeReservePanel">
          <div className="tablePanelHeader">
            <div>
              <p className="sectionLabel">登録予約</p>
              <h2 className="tablePanelTitle">店舗URLの追加</h2>
            </div>
          </div>
          <p className="storeReserveHelp">
            店舗の追加や編集はGUIアプリで行います。WebアプリはGUIアプリが生成したJSONだけを表示します。
          </p>
          {registrationNotice ? (
            <p className={`storeReserveNotice storeReserveNotice-${registrationNotice.kind}`}>
              {registrationNotice.text}
            </p>
          ) : null}
        </section>
      </main>
    );
  } catch (error) {
    return (
      <main className="pageStack">
        <section className="statusPanel">
          <h2>店舗一覧を読み込めませんでした</h2>
          <p>{error instanceof Error ? error.message : "設定を確認してください。"}</p>
        </section>
      </main>
    );
  }
}
