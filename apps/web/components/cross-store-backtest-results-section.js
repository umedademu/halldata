"use client";

import Link from "next/link";
import { Fragment, useEffect, useState } from "react";

import { ExpandableTableRowsController } from "./expandable-table-rows-controller";
import { SortableTableController } from "./sortable-table-controller";
import { SortableTableHeader } from "./sortable-table-header";
import { StoreFavoriteButton } from "./store-favorite-button";
import { TableCopyButton } from "./table-copy-button";
import {
  canFilterCrossStoreRowsOnClient,
  filterAndRankCrossStoreBacktestRows,
  parseCrossStoreOptionsFromFormData,
} from "../lib/cross-store-backtest-client";
import {
  formatAverageGames,
  formatDecimal,
  formatNumber,
  formatPercent,
  formatPeriod,
  formatSignedNumber,
} from "../lib/format";
import {
  formatSettingEstimateScore,
  getSettingEstimateHighlightClass,
} from "../lib/setting-estimates";

function formatAverageDifference(value) {
  return Number.isFinite(value) ? formatSignedNumber(Math.round(value)) : "-";
}

function readProbabilitySortValue(value) {
  const match = /^1\/(\d+(?:\.\d+)?)$/u.exec(String(value ?? "").trim());
  return match ? Number(match[1]) : "";
}

function formatBacktestGrapeDenominator(value) {
  return Number.isFinite(value) ? value.toFixed(2) : "-";
}

function readSortNumber(value) {
  return Number.isFinite(value) ? value : "";
}

function BacktestMetricCell({ sortValue, children, title }) {
  return (
    <td data-sort-value={sortValue} title={title || undefined}>
      {children}
    </td>
  );
}

function formatBonusCountTitle(label, value) {
  return `${label}: ${formatNumber(value)}`;
}

function hasNonmatchingSummary(summary) {
  return Number(summary?.actualRowCount ?? 0) > 0;
}

function formatCrossStoreRankingMetricLabel(rankingMetric) {
  return rankingMetric === "differenceTotal" ? "合計差枚" : "平均機械割";
}

function CrossStoreNonmatchingRow({
  parentKey,
  summary,
  showGrapeColumn = false,
  showSettingDistribution = true,
}) {
  if (!hasNonmatchingSummary(summary)) {
    return null;
  }

  return (
    <tr
      className="backtestNonmatchingRow"
      data-expand-detail-row="1"
      data-expand-parent-key={parentKey}
      hidden
    >
      <td data-sort-value="">-</td>
      <th className="directoryNameCell" data-sort-value="非該当台">非該当台</th>
      <td data-sort-value="">-</td>
      <BacktestMetricCell sortValue={readSortNumber(summary.payoutRate)}>
        {formatPercent(summary.payoutRate)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageDifference)}>
        {formatAverageDifference(summary.averageDifference)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={summary.differenceTotal}>
        {formatSignedNumber(summary.differenceTotal)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={summary.gamesTotal}>
        {formatNumber(summary.gamesTotal)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageGames)}>
        {formatAverageGames(summary.averageGames)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageSetting)}>
        {formatSettingEstimateScore(summary.averageSetting)}
      </BacktestMetricCell>
      {showSettingDistribution ? (
        <>
          <BacktestMetricCell sortValue={readSortNumber(summary.setting35PlusRate)}>
            {formatPercent(summary.setting35PlusRate)}
          </BacktestMetricCell>
          <BacktestMetricCell sortValue={readSortNumber(summary.setting4PlusRate)}>
            {formatPercent(summary.setting4PlusRate)}
          </BacktestMetricCell>
          <BacktestMetricCell sortValue={readSortNumber(summary.setting45PlusRate)}>
            {formatPercent(summary.setting45PlusRate)}
          </BacktestMetricCell>
          <BacktestMetricCell sortValue={readSortNumber(summary.setting5PlusRate)}>
            {formatPercent(summary.setting5PlusRate)}
          </BacktestMetricCell>
        </>
      ) : null}
      <BacktestMetricCell sortValue={summary.actualRowCount}>
        {formatNumber(summary.actualRowCount)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.winRate)}>
        {formatPercent(summary.winRate)}
      </BacktestMetricCell>
      <td data-sort-value="">-</td>
      <td data-sort-value="">-</td>
      <td data-sort-value="">-</td>
      <td data-sort-value="">-</td>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageHuntScore)}>
        {formatDecimal(summary.averageHuntScore)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageUpperGap)}>
        {formatDecimal(summary.averageUpperGap)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.averageNextGap)}>
        {formatDecimal(summary.averageNextGap)}
      </BacktestMetricCell>
      <BacktestMetricCell
        sortValue={readProbabilitySortValue(summary.bbProbability)}
        title={formatBonusCountTitle("BB", summary.bbTotal)}
      >
        {summary.bbProbability ?? "-"}
      </BacktestMetricCell>
      <BacktestMetricCell
        sortValue={readProbabilitySortValue(summary.rbProbability)}
        title={formatBonusCountTitle("RB", summary.rbTotal)}
      >
        {summary.rbProbability ?? "-"}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readProbabilitySortValue(summary.combinedProbability)}>
        {summary.combinedProbability ?? "-"}
      </BacktestMetricCell>
      {showGrapeColumn ? (
        <BacktestMetricCell sortValue={readSortNumber(summary.grapeDenominator)}>
          {formatBacktestGrapeDenominator(summary.grapeDenominator)}
        </BacktestMetricCell>
      ) : null}
    </tr>
  );
}

function StoreRankingTable({
  rows,
  rankingMetric,
  showGrapeColumn = false,
  showSettingDistribution = true,
}) {
  const tableId = "cross-store-backtest-results";
  const rankingMetricLabel = formatCrossStoreRankingMetricLabel(rankingMetric);
  const settingDistributionColumnCount = showSettingDistribution ? 4 : 0;

  return (
    <section className="tablePanel directoryPanel">
      <SortableTableController tableId={tableId} />
      <ExpandableTableRowsController tableId={tableId} />
      <div className="tablePanelHeader">
        <div>
          <p className="sectionLabel">{rankingMetricLabel}ランキング</p>
          <h2 className="tablePanelTitle">店舗横断バックテスト結果</h2>
        </div>
        <TableCopyButton tableId={tableId} />
      </div>
      <div className="tableScroller directoryScroller">
        <table
          id={tableId}
          className="directoryTable huntCompactTable backtestResultTable crossStoreBacktestResultTable"
          data-sortable-table="1"
        >
          <thead>
            <tr>
              <SortableTableHeader columnIndex={0} initialDirection="asc">
                順位
              </SortableTableHeader>
              <SortableTableHeader
                columnIndex={1}
                type="text"
                initialDirection="asc"
                className="directoryNameHeader"
              >
                店舗名
              </SortableTableHeader>
              <SortableTableHeader columnIndex={2} type="text" initialDirection="asc">
                地域
              </SortableTableHeader>
              <SortableTableHeader columnIndex={3}>平均機械割</SortableTableHeader>
              <SortableTableHeader columnIndex={4}>平均差枚</SortableTableHeader>
              <SortableTableHeader columnIndex={5}>合計差枚</SortableTableHeader>
              <SortableTableHeader columnIndex={6}>合計G数</SortableTableHeader>
              <SortableTableHeader columnIndex={7}>平均G</SortableTableHeader>
              <SortableTableHeader columnIndex={8}>平均設定</SortableTableHeader>
              {showSettingDistribution ? (
                <>
                  <SortableTableHeader columnIndex={9}>推定3.5+</SortableTableHeader>
                  <SortableTableHeader columnIndex={10}>推定4.0+</SortableTableHeader>
                  <SortableTableHeader columnIndex={11}>推定4.5+</SortableTableHeader>
                  <SortableTableHeader columnIndex={12}>推定5.0+</SortableTableHeader>
                </>
              ) : null}
              <SortableTableHeader columnIndex={9 + settingDistributionColumnCount}>
                集計数
              </SortableTableHeader>
              <SortableTableHeader columnIndex={10 + settingDistributionColumnCount}>
                勝率
              </SortableTableHeader>
              <SortableTableHeader columnIndex={11 + settingDistributionColumnCount}>
                対象日数
              </SortableTableHeader>
              <SortableTableHeader columnIndex={12 + settingDistributionColumnCount}>
                集計日数
              </SortableTableHeader>
              <SortableTableHeader columnIndex={13 + settingDistributionColumnCount}>
                対象機種
              </SortableTableHeader>
              <SortableTableHeader columnIndex={14 + settingDistributionColumnCount}>
                設置数
              </SortableTableHeader>
              <SortableTableHeader columnIndex={15 + settingDistributionColumnCount}>
                狙い度
              </SortableTableHeader>
              <SortableTableHeader columnIndex={16 + settingDistributionColumnCount}>
                上差(同)
              </SortableTableHeader>
              <SortableTableHeader columnIndex={17 + settingDistributionColumnCount}>
                下差(同)
              </SortableTableHeader>
              <SortableTableHeader
                columnIndex={18 + settingDistributionColumnCount}
                initialDirection="asc"
              >
                BB率
              </SortableTableHeader>
              <SortableTableHeader
                columnIndex={19 + settingDistributionColumnCount}
                initialDirection="asc"
              >
                RB率
              </SortableTableHeader>
              <SortableTableHeader
                columnIndex={20 + settingDistributionColumnCount}
                initialDirection="asc"
              >
                合成
              </SortableTableHeader>
              {showGrapeColumn ? (
                <SortableTableHeader
                  columnIndex={21 + settingDistributionColumnCount}
                  initialDirection="asc"
                >
                  ブドウ
                </SortableTableHeader>
              ) : null}
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => {
              const nonmatchingSummary = row.nonmatchingSummary;
              const rowKey = `${tableId}:store:${row.store.id}`;
              return (
                <Fragment key={row.store.id}>
                  <tr
                    className={getSettingEstimateHighlightClass(row.averageSetting)}
                    data-expand-row-key={rowKey}
                  >
                    <td data-sort-value={row.rank}>{formatNumber(row.rank)}</td>
                    <th className="directoryNameCell" data-sort-value={row.store.storeName}>
                      <span className="storeNameWithFavorite">
                        {hasNonmatchingSummary(nonmatchingSummary) ? (
                          <span className="backtestExpandIndicator" aria-hidden="true">＋</span>
                        ) : null}
                        <StoreFavoriteButton
                          store={{ id: row.store.id, storeName: row.store.storeName }}
                          compact
                        />
                        <Link href={`/stores/${row.store.id}`}>{row.store.storeName}</Link>
                      </span>
                    </th>
                    <td
                      data-sort-value={
                        [row.store.prefectureName, row.store.areaName].filter(Boolean).join(" / ") ||
                        ""
                      }
                    >
                      {[row.store.prefectureName, row.store.areaName].filter(Boolean).join(" / ") ||
                        "-"}
                    </td>
                    <BacktestMetricCell sortValue={readSortNumber(row.payoutRate)}>
                      {formatPercent(row.payoutRate)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.averageDifference)}>
                      {formatAverageDifference(row.averageDifference)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={row.differenceTotal}>
                      {formatSignedNumber(row.differenceTotal)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={row.gamesTotal}>
                      {formatNumber(row.gamesTotal)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.averageGames)}>
                      {formatAverageGames(row.averageGames)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.averageSetting)}>
                      {formatSettingEstimateScore(row.averageSetting)}
                    </BacktestMetricCell>
                    {showSettingDistribution ? (
                      <>
                        <BacktestMetricCell sortValue={readSortNumber(row.setting35PlusRate)}>
                          {formatPercent(row.setting35PlusRate)}
                        </BacktestMetricCell>
                        <BacktestMetricCell sortValue={readSortNumber(row.setting4PlusRate)}>
                          {formatPercent(row.setting4PlusRate)}
                        </BacktestMetricCell>
                        <BacktestMetricCell sortValue={readSortNumber(row.setting45PlusRate)}>
                          {formatPercent(row.setting45PlusRate)}
                        </BacktestMetricCell>
                        <BacktestMetricCell sortValue={readSortNumber(row.setting5PlusRate)}>
                          {formatPercent(row.setting5PlusRate)}
                        </BacktestMetricCell>
                      </>
                    ) : null}
                    <BacktestMetricCell sortValue={row.actualRowCount}>
                      {formatNumber(row.actualRowCount)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.winRate)}>
                      {formatPercent(row.winRate)}
                    </BacktestMetricCell>
                    <td data-sort-value={row.targetDateCount}>
                      {formatNumber(row.targetDateCount)}
                    </td>
                    <td data-sort-value={row.matchedDateCount}>
                      {formatNumber(row.matchedDateCount)}
                    </td>
                    <td
                      title={row.selectedMachineNames.join("、")}
                      data-sort-value={row.selectedMachineCount}
                    >
                      {formatNumber(row.selectedMachineCount)}
                    </td>
                    <td data-sort-value={row.slotCount}>{formatNumber(row.slotCount)}</td>
                    <BacktestMetricCell
                      sortValue={readSortNumber(row.averageHuntScore)}
                      title={
                        row.huntScoreLogicName
                          ? `適用中の狙い度方式：${row.huntScoreLogicName}`
                          : undefined
                      }
                    >
                      {formatDecimal(row.averageHuntScore)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.averageUpperGap)}>
                      {formatDecimal(row.averageUpperGap)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(row.averageNextGap)}>
                      {formatDecimal(row.averageNextGap)}
                    </BacktestMetricCell>
                    <BacktestMetricCell
                      sortValue={readProbabilitySortValue(row.bbProbability)}
                      title={formatBonusCountTitle("BB", row.bbTotal)}
                    >
                      {row.bbProbability ?? "-"}
                    </BacktestMetricCell>
                    <BacktestMetricCell
                      sortValue={readProbabilitySortValue(row.rbProbability)}
                      title={formatBonusCountTitle("RB", row.rbTotal)}
                    >
                      {row.rbProbability ?? "-"}
                    </BacktestMetricCell>
                    <BacktestMetricCell
                      sortValue={readProbabilitySortValue(row.combinedProbability)}
                    >
                      {row.combinedProbability ?? "-"}
                    </BacktestMetricCell>
                    {showGrapeColumn ? (
                      <BacktestMetricCell sortValue={readSortNumber(row.grapeDenominator)}>
                        {formatBacktestGrapeDenominator(row.grapeDenominator)}
                      </BacktestMetricCell>
                    ) : null}
                  </tr>
                  <CrossStoreNonmatchingRow
                    parentKey={rowKey}
                    summary={nonmatchingSummary}
                    showGrapeColumn={showGrapeColumn}
                    showSettingDistribution={showSettingDistribution}
                  />
                </Fragment>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function syncUncontrolledCrossStoreChipStyles(form) {
  if (!form) {
    return;
  }

  for (const label of form.querySelectorAll("label.metricToggleChip")) {
    if (label.closest(".specialDaySettings")) {
      continue;
    }
    const input = label.querySelector('input[type="radio"], input[type="checkbox"]');
    if (!input || input.dataset.machineFilterOption === "1") {
      continue;
    }
    label.classList.toggle("metricToggleChipActive", Boolean(input.checked));
  }
}

export function CrossStoreBacktestResultsSection({
  formId,
  resultRequested,
  startDate,
  endDate,
  selectedMachineCount,
  showGrapeColumn = false,
  initialRows = [],
  initialScannedStoreCount = 0,
  initialRankedStoreCount = 0,
  initialRankingMetric = "payoutRate",
  initialShowSettingDistribution = false,
  allEvaluatedRows = null,
  loadedScope = null,
}) {
  const [rows, setRows] = useState(initialRows);
  const [scannedStoreCount, setScannedStoreCount] = useState(initialScannedStoreCount);
  const [rankedStoreCount, setRankedStoreCount] = useState(initialRankedStoreCount);
  const [rankingMetric, setRankingMetric] = useState(initialRankingMetric);
  const [showSettingDistribution, setShowSettingDistribution] = useState(
    initialShowSettingDistribution,
  );
  const [renderVersion, setRenderVersion] = useState(0);

  useEffect(() => {
    setRows(initialRows);
    setScannedStoreCount(initialScannedStoreCount);
    setRankedStoreCount(initialRankedStoreCount);
    setRankingMetric(initialRankingMetric);
    setShowSettingDistribution(initialShowSettingDistribution);
    setRenderVersion((current) => current + 1);
  }, [
    initialRankedStoreCount,
    initialRankingMetric,
    initialRows,
    initialScannedStoreCount,
    initialShowSettingDistribution,
  ]);

  useEffect(() => {
    if (!resultRequested || !formId || !Array.isArray(allEvaluatedRows) || !loadedScope) {
      return undefined;
    }

    const form = document.getElementById(formId);
    if (!form) {
      return undefined;
    }

    const handleSubmit = (event) => {
      const formData = new FormData(form);
      const parsedOptions = parseCrossStoreOptionsFromFormData(formData);
      if (!canFilterCrossStoreRowsOnClient(parsedOptions, loadedScope)) {
        return;
      }

      event.preventDefault();
      const next = filterAndRankCrossStoreBacktestRows(
        allEvaluatedRows,
        parsedOptions,
        loadedScope,
      );
      syncUncontrolledCrossStoreChipStyles(form);
      setRows(next.rows);
      setScannedStoreCount(next.scannedStoreCount);
      setRankedStoreCount(next.rankedStoreCount);
      setRankingMetric(next.rankingMetric);
      setShowSettingDistribution(next.showSettingDistribution);
      setRenderVersion((current) => current + 1);
    };

    form.addEventListener("submit", handleSubmit);
    return () => {
      form.removeEventListener("submit", handleSubmit);
    };
  }, [allEvaluatedRows, formId, loadedScope, resultRequested]);

  if (!resultRequested) {
    return (
      <section className="statusPanel">
        <h2>バックテスト結果はまだ表示していません</h2>
        <p>条件を選ぶと、各店舗のベストな狙い度方式で集計して選択した基準で並べます。</p>
      </section>
    );
  }

  if (rows.length === 0) {
    return (
      <section className="statusPanel">
        <h2>条件に合う店舗がありません</h2>
        <p>機種、期間、狙い度条件、最低集計台数を見直してください。</p>
      </section>
    );
  }

  return (
    <>
      <section className="cardsGrid summaryStrip">
        <article className="summaryCard">
          <p className="metaLabel">狙い度期間</p>
          <strong className="metaValue">{formatPeriod(startDate, endDate)}</strong>
        </article>
        <article className="summaryCard">
          <p className="metaLabel">対象店舗</p>
          <strong className="metaValue">{formatNumber(scannedStoreCount)}店</strong>
        </article>
        <article className="summaryCard">
          <p className="metaLabel">ランキング対象</p>
          <strong className="metaValue">{formatNumber(rankedStoreCount)}店</strong>
        </article>
        <article className="summaryCard">
          <p className="metaLabel">表示件数</p>
          <strong className="metaValue">{formatNumber(rows.length)}件</strong>
        </article>
        <article className="summaryCard">
          <p className="metaLabel">ランキング基準</p>
          <strong className="metaValue">
            {formatCrossStoreRankingMetricLabel(rankingMetric)}
          </strong>
        </article>
        <article className="summaryCard">
          <p className="metaLabel">対象機種</p>
          <strong className="metaValue">{formatNumber(selectedMachineCount)}機種</strong>
        </article>
      </section>
      <StoreRankingTable
        key={renderVersion}
        rows={rows}
        rankingMetric={rankingMetric}
        showGrapeColumn={showGrapeColumn}
        showSettingDistribution={showSettingDistribution}
      />
    </>
  );
}
