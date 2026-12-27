import Link from "next/link";
import { cookies } from "next/headers";
import { notFound } from "next/navigation";

import { Breadcrumbs } from "../../../../../components/breadcrumbs";
import { HuntScoreLogicSelector } from "../../../../../components/hunt-score-logic-selector";
import { MachineComparison } from "../../../../../components/machine-comparison";
import { StoreFavoriteButton } from "../../../../../components/store-favorite-button";
import {
  getMachineDetail,
  getStoreIdentity,
  readRouteSegment,
} from "../../../../../lib/data";
import { parseEventFilters } from "../../../../../lib/event-filters";
import {
  getDefaultHuntScoreLogicKey,
  listHuntScoreLogicOptions,
} from "../../../../../lib/hunt-score";
import {
  decodeHuntScoreLogicCookieValue,
  getHuntScoreLogicCookieName,
} from "../../../../../lib/hunt-score-logic-selection";
import {
  decodeMachineComparisonPeriodCookieValue,
  MACHINE_COMPARISON_PERIOD_COOKIE_NAME,
} from "../../../../../lib/machine-comparison-period";
import { normalizeDifferenceMode } from "../../../../../lib/machine-difference";
import {
  getSettingEstimateDefinition,
  normalizeSettingEstimateMode,
} from "../../../../../lib/setting-estimates";

export const dynamic = "force-dynamic";

async function readStoredHuntScoreLogicKey(storeId, defaultLogicKey = "") {
  const cookieStore = await cookies();
  return decodeHuntScoreLogicCookieValue(
    cookieStore.get(getHuntScoreLogicCookieName(storeId))?.value ?? "",
    defaultLogicKey,
  );
}

async function readStoredMachineComparisonPeriodOptions() {
  const cookieStore = await cookies();
  return decodeMachineComparisonPeriodCookieValue(
    cookieStore.get(MACHINE_COMPARISON_PERIOD_COOKIE_NAME)?.value ?? "",
  );
}

function hasSearchParamValue(searchParams, key) {
  const value = searchParams?.[key];
  return Array.isArray(value) ? value.length > 0 : value !== undefined;
}

function readSingleSearchParam(value) {
  return Array.isArray(value) ? value[0] ?? "" : value ?? "";
}

export async function generateMetadata({ params }) {
  const resolvedParams = await params;
  const storeId = resolvedParams.storeId;
  const machineName = readRouteSegment(resolvedParams.machineName);

  try {
    const store = await getStoreIdentity(storeId);
    return {
      title: store ? `${machineName}（${store.storeName}）` : machineName || "台データ",
    };
  } catch {
    return {
      title: machineName || "台データ",
    };
  }
}

export default async function MachineDetailPage({ params, searchParams }) {
  const resolvedParams = await params;
  const resolvedSearchParams = await searchParams;
  const storeId = resolvedParams.storeId;
  const machineName = readRouteSegment(resolvedParams.machineName);
  const storeIdentity = await getStoreIdentity(storeId).catch(() => null);
  const storeDefaultLogicKey = getDefaultHuntScoreLogicKey(storeIdentity?.storeName ?? "");
  const huntScoreLogicKey = await readStoredHuntScoreLogicKey(storeId, storeDefaultLogicKey);
  const initialPeriodOptions = await readStoredMachineComparisonPeriodOptions();
  const differenceMode = normalizeDifferenceMode(
    readSingleSearchParam(resolvedSearchParams?.differenceMode),
  );
  const displayDifferenceMode = normalizeDifferenceMode(
    readSingleSearchParam(resolvedSearchParams?.displayDifferenceMode),
  );
  const settingEstimateMode = normalizeSettingEstimateMode(
    readSingleSearchParam(resolvedSearchParams?.settingEstimateMode),
  );
  const hasDisplayDifferenceModeSearchParam = hasSearchParamValue(
    resolvedSearchParams,
    "displayDifferenceMode",
  );
  const hasHuntScoreDifferenceModeSearchParam = hasSearchParamValue(
    resolvedSearchParams,
    "differenceMode",
  );
  const hasSettingEstimateModeSearchParam = hasSearchParamValue(
    resolvedSearchParams,
    "settingEstimateMode",
  );
  const eventFilters = parseEventFilters(resolvedSearchParams);
  const hasEventFilterSearchParams =
    hasSearchParamValue(resolvedSearchParams, "dayTail") ||
    hasSearchParamValue(resolvedSearchParams, "zoro") ||
    hasSearchParamValue(resolvedSearchParams, "weekday") ||
    hasSearchParamValue(resolvedSearchParams, "monthDay");
  let detail;

  try {
    detail = await getMachineDetail(
      storeId,
      machineName,
      huntScoreLogicKey,
      differenceMode,
      settingEstimateMode,
    );
  } catch (error) {
    return (
      <main className="pageStack">
        <Breadcrumbs
          items={[
            { label: "店舗一覧", href: "/" },
            { label: "機種一覧", href: `/stores/${storeId}` },
            { label: machineName },
          ]}
        />
        <section className="statusPanel">
          <h2>台データを読み込めませんでした</h2>
          <p>{error instanceof Error ? error.message : "設定を確認してください。"}</p>
        </section>
      </main>
    );
  }

  if (!detail) {
    notFound();
  }

  const displayMachineName = detail.machineName ?? machineName;
  const machineBacktestHref = `/stores/${detail.store.id}/hunt-backtest?machine=${encodeURIComponent(
    displayMachineName,
  )}&machineTouched=1`;
  const settingEstimateDefinition = getSettingEstimateDefinition(displayMachineName);
  const initialEventFilters = hasEventFilterSearchParams
    ? eventFilters
    : detail.store.eventFilters;

  return (
    <main className="pageStack">
      <Breadcrumbs
        items={[
          { label: "店舗一覧", href: "/" },
          { label: detail.store.storeName, href: `/stores/${detail.store.id}` },
          { label: displayMachineName },
        ]}
      />

      <section className="heroPanel">
        <div className="heroCopy">
          <h1 className="pageTitle pageTitleCompact">{displayMachineName}</h1>
          <div className="storeContextLine">
            <StoreFavoriteButton
              store={{ id: detail.store.id, storeName: detail.store.storeName }}
              compact
            />
            <Link href={`/stores/${detail.store.id}`} className="storeContextLink">
              {detail.store.storeName}
            </Link>
          </div>
          {detail.huntScoreLogic ? (
            <p className="dataSourceLabel">適用中: {detail.huntScoreLogic.name}</p>
          ) : null}
          <div className="heroLinks simpleHeroLinks">
            <Link href={`/stores/${detail.store.id}`} className="externalLink">
              機種一覧へ戻る
            </Link>
            <Link href={machineBacktestHref} className="externalLink">
              バックテストを見る
            </Link>
            {detail.huntScoreHighlight ? (
              <Link
                href={`/stores/${detail.store.id}/machines/${encodeURIComponent(displayMachineName)}/hunt-score-verification`}
                className="externalLink"
              >
                ロジック検証
              </Link>
            ) : null}
            {detail.store.storeUrl ? (
              <a href={detail.store.storeUrl} target="_blank" rel="noreferrer" className="externalLink">
                店舗ページを開く
              </a>
            ) : null}
          </div>
          {detail.huntScoreLogic ? (
            <HuntScoreLogicSelector
              storeId={detail.store.id}
              selectedLogicKey={detail.huntScoreLogic.key}
              defaultLogicKey={getDefaultHuntScoreLogicKey(detail.store.storeName)}
              options={listHuntScoreLogicOptions()}
            />
          ) : null}
        </div>
      </section>

      {settingEstimateDefinition ? (
        <details className="tablePanel specDetailsPanel">
          <summary className="specDetailsSummary">
            {settingEstimateDefinition.displayName} 確率
          </summary>
          <div className="tableScroller directoryScroller">
            <table className="directoryTable neoSpecTable">
              <thead>
                <tr>
                  <th>設定</th>
                  <th>BIG確率</th>
                  <th>REG確率</th>
                  <th>合成確率</th>
                  {settingEstimateDefinition.rateTableExtraColumns.map((column) => (
                    <th key={column.field}>{column.label}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {settingEstimateDefinition.rateTable.map((row) => (
                  <tr key={row.setting}>
                    <th scope="row">{row.setting}</th>
                    <td>{row.bb}</td>
                    <td>{row.rb}</td>
                    <td>{row.combined}</td>
                    {settingEstimateDefinition.rateTableExtraColumns.map((column) => (
                      <td key={column.field}>{row[column.field] ?? "-"}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      ) : null}

      <MachineComparison
        storeId={detail.store.id}
        storeName={detail.store.storeName}
        machineName={displayMachineName}
        slotNumbers={detail.slotNumbers}
        slotLabels={detail.slotLabels}
        dateRows={detail.dateRows}
        storeDayStatuses={detail.storeDayStatuses}
        initialEventFilters={initialEventFilters}
        initialEventFiltersFromSearchParams={hasEventFilterSearchParams}
        huntScoreHighlight={detail.huntScoreHighlight}
        fullHuntScoreHighlightUrl={`/api/stores/${detail.store.id}/machines/${encodeURIComponent(displayMachineName)}/hunt-score-highlight`}
        initialDifferenceMode={detail.differenceMode}
        initialHuntScoreDifferenceModeFromSearchParams={hasHuntScoreDifferenceModeSearchParam}
        initialDisplayDifferenceMode={displayDifferenceMode}
        initialDisplayDifferenceModeFromSearchParams={hasDisplayDifferenceModeSearchParam}
        initialSettingEstimateMode={detail.settingEstimateMode}
        initialSettingEstimateModeFromSearchParams={hasSettingEstimateModeSearchParam}
        initialPeriodOptions={initialPeriodOptions}
        huntScoreAvailable={detail.huntScoreEnabled}
        preferDefaultEstimateOptions={Boolean(detail.huntScoreHighlight)}
      />
    </main>
  );
}
