import Link from "next/link";
import { notFound } from "next/navigation";

import { Breadcrumbs } from "../../../../components/breadcrumbs";
import { StoreFavoriteButton } from "../../../../components/store-favorite-button";
import { StoreInvestigationReport } from "../../../../components/store-investigation-report";
import { getStoreIdentity } from "../../../../lib/data";
import { isHuntScoreTargetStore } from "../../../../lib/hunt-score";
import {
  getStoreInvestigationReport,
  isStoreReportJugglerHot,
  isStoreReportMinrepoAvailable,
  resolveStoreReportOverallRank,
  resolveStoreReportRivalLevel,
  STORE_REPORT_JUGGLER_HOT_BADGE,
  STORE_REPORT_MINREPO_AVAILABLE_BADGE,
} from "../../../../lib/store-reports";

export const dynamic = "force-dynamic";

function getVerdictPillClass(tone) {
  if (tone === "strong") {
    return "storeReportPillStrong";
  }
  if (tone === "good") {
    return "storeReportPillGood";
  }
  if (tone === "caution") {
    return "storeReportPillCaution";
  }
  return "storeReportPillNeutral";
}

export async function generateMetadata({ params }) {
  const { storeId } = await params;

  try {
    const store = await getStoreIdentity(storeId);
    return {
      title: store ? `${store.storeName}の調査レポート` : "調査レポート",
    };
  } catch {
    return {
      title: "調査レポート",
    };
  }
}

export default async function StoreReportPage({ params }) {
  const { storeId } = await params;
  let store;

  try {
    store = await getStoreIdentity(storeId);
  } catch (error) {
    return (
      <main className="pageStack">
        <Breadcrumbs items={[{ label: "店舗一覧", href: "/" }, { label: "調査レポート" }]} />
        <section className="statusPanel">
          <h2>調査レポートを読み込めませんでした</h2>
          <p>{error instanceof Error ? error.message : "設定を確認してください。"}</p>
        </section>
      </main>
    );
  }

  if (!store) {
    notFound();
  }

  const report = getStoreInvestigationReport(store);
  const overallRank = resolveStoreReportOverallRank(report);
  const jugglerHot = isStoreReportJugglerHot(report);
  const rivalLevel = resolveStoreReportRivalLevel(report);
  const minrepoAvailable = isStoreReportMinrepoAvailable(report);
  const hasHuntScoreAnalysis = isHuntScoreTargetStore(store.storeName);

  return (
    <main className="pageStack">
      <Breadcrumbs
        items={[
          { label: "店舗一覧", href: "/" },
          { label: store.storeName, href: `/stores/${store.id}` },
          { label: "調査レポート" },
        ]}
      />

      <section className="heroPanel">
        <div className="heroCopy">
          <div className="storeReportLabelRow">
            <h1 className="pageTitle pageTitleCompact">調査レポート</h1>
            {overallRank ? (
              <span
                className={`storeReportPill ${getVerdictPillClass(overallRank.tone)}`}
                title={overallRank.description}
              >
                {overallRank.emoji} {overallRank.label}
              </span>
            ) : null}
            {jugglerHot ? (
              <span
                className="storeReportPill storeReportPillStrong"
                title={STORE_REPORT_JUGGLER_HOT_BADGE.description}
              >
                {STORE_REPORT_JUGGLER_HOT_BADGE.emoji} {STORE_REPORT_JUGGLER_HOT_BADGE.label}
              </span>
            ) : null}
            {rivalLevel ? (
              <span
                className={`storeReportPill ${getVerdictPillClass(rivalLevel.tone)}`}
                title={rivalLevel.description}
              >
                {rivalLevel.emoji} {rivalLevel.label}
              </span>
            ) : null}
            {minrepoAvailable ? (
              <span
                className="storeReportPill storeReportPillGood"
                title={STORE_REPORT_MINREPO_AVAILABLE_BADGE.description}
              >
                {STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji}{" "}
                {STORE_REPORT_MINREPO_AVAILABLE_BADGE.label}
              </span>
            ) : null}
            {report?.statusBadge ? (
              <span
                className={`storeReportPill ${report.statusTone ? getVerdictPillClass(report.statusTone) : "storeReportPillTest"}`}
              >
                {report.statusBadge}
              </span>
            ) : null}
            {report?.verdictBadge ? (
              <span className={`storeReportPill ${getVerdictPillClass(report.verdictTone)}`}>
                {report.verdictBadge}
              </span>
            ) : null}
          </div>
          <div className="storeContextLine">
            <StoreFavoriteButton
              store={{ id: store.id, storeName: store.storeName }}
              compact
            />
            <Link href={`/stores/${store.id}`} className="storeContextLink">
              {store.storeName}
            </Link>
          </div>
          {report ? (
            <div className="storeReportHeroMeta">
              <p className="storeReportMetaLine">
                <span>調査日：{report.analyzedDate}時点</span>
                <span>評価対象：{report.periodSummary}</span>
              </p>
              {report.locationSummary ? (
                <p className="storeReportLocationLine">{report.locationSummary}</p>
              ) : null}
            </div>
          ) : null}
          <div className="heroLinks simpleHeroLinks">
            <Link href="/reports" className="externalLink">
              調査レポート一覧へ
            </Link>
            <Link href={`/stores/${store.id}`} className="externalLink">
              店舗ページへ戻る
            </Link>
            {hasHuntScoreAnalysis ? (
              <>
                <Link href={`/stores/${store.id}/hunt-analysis`} className="externalLink">
                  狙い度ランキングを見る
                </Link>
                <Link href={`/stores/${store.id}/hunt-backtest`} className="externalLink">
                  バックテストを見る
                </Link>
              </>
            ) : null}
            {store.storeUrl ? (
              <a href={store.storeUrl} target="_blank" rel="noreferrer" className="externalLink">
                店舗ページを開く
              </a>
            ) : null}
          </div>
        </div>
      </section>

      {report ? (
        <StoreInvestigationReport report={report} />
      ) : (
        <section className="statusPanel">
          <h2>この店舗の調査レポートはまだ登録されていません</h2>
          <p>
            調査レポートは準備ができた店舗から順次追加予定です。
            {" "}
            <Link href={`/stores/${store.id}`}>店舗ページへ戻る</Link>
          </p>
        </section>
      )}
    </main>
  );
}
