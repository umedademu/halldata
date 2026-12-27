"use client";

import Link from "next/link";
import { Fragment, useEffect, useRef, useState } from "react";

import { ExpandableTableRowsController } from "./expandable-table-rows-controller";
import { HuntBacktestGraph } from "./hunt-backtest-graph";
import { SortableTableController } from "./sortable-table-controller";
import { SortableTableHeader } from "./sortable-table-header";
import { TableCopyButton } from "./table-copy-button";
import {
  formatAverageGames,
  formatDecimal,
  formatNumber,
  formatPercent,
  formatPeriod,
  formatSignedNumber,
} from "../lib/format";
import {
  canReaggregateBacktestOnClient,
  parseBacktestOptionsFromFormData,
  reaggregateBacktestOnClient,
  unpackSnapshotsForClientBacktest,
} from "../lib/hunt-backtest-client";
import { getHuntMachineShortName } from "../lib/hunt-machine-display";
import {
  formatSettingEstimateScore,
  getSettingEstimateHighlightClass,
} from "../lib/setting-estimates";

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

function BacktestNonmatchingSummaryRow({
  parentKey,
  summary,
  label,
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
      <th className="directoryNameCell" data-sort-value={label}>{label}</th>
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
      <BacktestMetricCell sortValue={summary.actualRowCount}>
        {formatNumber(summary.actualRowCount)}
      </BacktestMetricCell>
      <BacktestMetricCell sortValue={readSortNumber(summary.winRate)}>
        {formatPercent(summary.winRate)}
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
      <BacktestMetricCell sortValue={readSortNumber(summary.payoutRate)}>
        {formatPercent(summary.payoutRate)}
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
    </tr>
  );
}

function BacktestResultTable({
  title,
  backtest,
  tableId,
  storeId,
  showGrapeColumn = false,
  showSettingDistribution = true,
}) {
  const totalNonmatchingSummary = backtest.total.nonmatchingSummary;
  const totalRowKey = `${tableId}:total`;
  const grapeColumnOffset = showGrapeColumn ? 1 : 0;

  return (
    <section className="tablePanel directoryPanel">
      <SortableTableController tableId={tableId} />
      <ExpandableTableRowsController tableId={tableId} />
      <div className="tablePanelHeader">
        <div>
          <p className="tablePanelTitle">{title}</p>
        </div>
        <TableCopyButton tableId={tableId} />
      </div>
      <div className="tableScroller directoryScroller">
        <table
          id={tableId}
          className="directoryTable huntCompactTable backtestResultTable huntBacktestResultTable"
          data-sortable-table="1"
        >
          <thead>
            <tr>
              <SortableTableHeader
                columnIndex={0}
                type="text"
                initialDirection="asc"
                className="directoryNameHeader"
              >
                機種名
              </SortableTableHeader>
              <SortableTableHeader columnIndex={1}>設置数</SortableTableHeader>
              <SortableTableHeader columnIndex={2}>狙い度</SortableTableHeader>
              <SortableTableHeader columnIndex={3}>上差(同)</SortableTableHeader>
              <SortableTableHeader columnIndex={4}>下差(同)</SortableTableHeader>
              <SortableTableHeader columnIndex={5}>集計数</SortableTableHeader>
              <SortableTableHeader columnIndex={6}>勝率</SortableTableHeader>
              <SortableTableHeader columnIndex={7}>合計差枚</SortableTableHeader>
              <SortableTableHeader columnIndex={8}>合計G数</SortableTableHeader>
              <SortableTableHeader columnIndex={9}>平均G</SortableTableHeader>
              <SortableTableHeader columnIndex={10} initialDirection="asc">
                BB率
              </SortableTableHeader>
              <SortableTableHeader columnIndex={11} initialDirection="asc">
                RB率
              </SortableTableHeader>
              <SortableTableHeader columnIndex={12} initialDirection="asc">
                合成
              </SortableTableHeader>
              {showGrapeColumn ? (
                <SortableTableHeader columnIndex={13} initialDirection="asc">
                  ブドウ
                </SortableTableHeader>
              ) : null}
              <SortableTableHeader columnIndex={13 + grapeColumnOffset}>機械割</SortableTableHeader>
              <SortableTableHeader columnIndex={14 + grapeColumnOffset}>平均設定</SortableTableHeader>
              {showSettingDistribution ? (
                <>
                  <SortableTableHeader columnIndex={15 + grapeColumnOffset}>
                    推定3.5+
                  </SortableTableHeader>
                  <SortableTableHeader columnIndex={16 + grapeColumnOffset}>
                    推定4.0+
                  </SortableTableHeader>
                  <SortableTableHeader columnIndex={17 + grapeColumnOffset}>
                    推定4.5+
                  </SortableTableHeader>
                  <SortableTableHeader columnIndex={18 + grapeColumnOffset}>
                    推定5.0+
                  </SortableTableHeader>
                </>
              ) : null}
            </tr>
          </thead>
          <tbody>
            <tr className="backtestTotalRow" data-sort-fixed="1" data-expand-row-key={totalRowKey}>
              <th className="directoryNameCell" data-sort-value="総計">
                {hasNonmatchingSummary(totalNonmatchingSummary) ? (
                  <span className="backtestExpandIndicator" aria-hidden="true">＋</span>
                ) : null}
                総計
              </th>
              <td data-sort-value={readSortNumber(backtest.total.slotCount)}>
                {formatNumber(backtest.total.slotCount)}
              </td>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.averageHuntScore)}>
                {formatDecimal(backtest.total.averageHuntScore)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.averageUpperGap)}>
                {formatDecimal(backtest.total.averageUpperGap)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.averageNextGap)}>
                {formatDecimal(backtest.total.averageNextGap)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={backtest.total.actualRowCount}>
                {formatNumber(backtest.total.actualRowCount)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.winRate)}>
                {formatPercent(backtest.total.winRate)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={backtest.total.differenceTotal}>
                {formatSignedNumber(backtest.total.differenceTotal)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={backtest.total.gamesTotal}>
                {formatNumber(backtest.total.gamesTotal)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.averageGames)}>
                {formatAverageGames(backtest.total.averageGames)}
              </BacktestMetricCell>
              <BacktestMetricCell
                sortValue={readProbabilitySortValue(backtest.total.bbProbability)}
                title={formatBonusCountTitle("BB", backtest.total.bbTotal)}
              >
                {backtest.total.bbProbability ?? "-"}
              </BacktestMetricCell>
              <BacktestMetricCell
                sortValue={readProbabilitySortValue(backtest.total.rbProbability)}
                title={formatBonusCountTitle("RB", backtest.total.rbTotal)}
              >
                {backtest.total.rbProbability ?? "-"}
              </BacktestMetricCell>
              <BacktestMetricCell
                sortValue={readProbabilitySortValue(backtest.total.combinedProbability)}
              >
                {backtest.total.combinedProbability ?? "-"}
              </BacktestMetricCell>
              {showGrapeColumn ? (
                <BacktestMetricCell sortValue={readSortNumber(backtest.total.grapeDenominator)}>
                  {formatBacktestGrapeDenominator(backtest.total.grapeDenominator)}
                </BacktestMetricCell>
              ) : null}
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.payoutRate)}>
                {formatPercent(backtest.total.payoutRate)}
              </BacktestMetricCell>
              <BacktestMetricCell sortValue={readSortNumber(backtest.total.averageSetting)}>
                {formatSettingEstimateScore(backtest.total.averageSetting)}
              </BacktestMetricCell>
              {showSettingDistribution ? (
                <>
                  <BacktestMetricCell sortValue={readSortNumber(backtest.total.setting35PlusRate)}>
                    {formatPercent(backtest.total.setting35PlusRate)}
                  </BacktestMetricCell>
                  <BacktestMetricCell sortValue={readSortNumber(backtest.total.setting4PlusRate)}>
                    {formatPercent(backtest.total.setting4PlusRate)}
                  </BacktestMetricCell>
                  <BacktestMetricCell sortValue={readSortNumber(backtest.total.setting45PlusRate)}>
                    {formatPercent(backtest.total.setting45PlusRate)}
                  </BacktestMetricCell>
                  <BacktestMetricCell sortValue={readSortNumber(backtest.total.setting5PlusRate)}>
                    {formatPercent(backtest.total.setting5PlusRate)}
                  </BacktestMetricCell>
                </>
              ) : null}
            </tr>
            <BacktestNonmatchingSummaryRow
              parentKey={totalRowKey}
              summary={totalNonmatchingSummary}
              label="非該当台 合計"
              showGrapeColumn={showGrapeColumn}
              showSettingDistribution={showSettingDistribution}
            />
            {backtest.summaries.map((summary) => {
              const shortMachineName = getHuntMachineShortName(summary.machineName);
              const nonmatchingSummary = summary.nonmatchingSummary;
              const rowKey = `${tableId}:machine:${summary.machineName}`;
              return (
                <Fragment key={summary.machineName}>
                  <tr
                    className={getSettingEstimateHighlightClass(summary.averageSetting)}
                    data-expand-row-key={rowKey}
                  >
                    <th
                      className="directoryNameCell"
                      data-sort-value={summary.machineName}
                      title={summary.machineName}
                    >
                      {hasNonmatchingSummary(nonmatchingSummary) ? (
                        <span className="backtestExpandIndicator" aria-hidden="true">＋</span>
                      ) : null}
                      <Link
                        href={`/stores/${storeId}/machines/${encodeURIComponent(summary.machineName)}`}
                        className="directoryPrimaryLink"
                      >
                        {shortMachineName}
                      </Link>
                    </th>
                    <td data-sort-value={readSortNumber(summary.slotCount)}>
                      {formatNumber(summary.slotCount)}
                    </td>
                    <BacktestMetricCell sortValue={readSortNumber(summary.averageHuntScore)}>
                      {formatDecimal(summary.averageHuntScore)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(summary.averageUpperGap)}>
                      {formatDecimal(summary.averageUpperGap)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(summary.averageNextGap)}>
                      {formatDecimal(summary.averageNextGap)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={summary.actualRowCount}>
                      {formatNumber(summary.actualRowCount)}
                    </BacktestMetricCell>
                    <BacktestMetricCell sortValue={readSortNumber(summary.winRate)}>
                      {formatPercent(summary.winRate)}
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
                    <BacktestMetricCell
                      sortValue={readProbabilitySortValue(summary.combinedProbability)}
                    >
                      {summary.combinedProbability ?? "-"}
                    </BacktestMetricCell>
                    {showGrapeColumn ? (
                      <BacktestMetricCell sortValue={readSortNumber(summary.grapeDenominator)}>
                        {formatBacktestGrapeDenominator(summary.grapeDenominator)}
                      </BacktestMetricCell>
                    ) : null}
                    <BacktestMetricCell sortValue={readSortNumber(summary.payoutRate)}>
                      {formatPercent(summary.payoutRate)}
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
                  </tr>
                  <BacktestNonmatchingSummaryRow
                    parentKey={rowKey}
                    summary={nonmatchingSummary}
                    label="非該当台"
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

function syncUncontrolledFormChipStyles(form, scoreMaxLimit) {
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

  if (Number.isFinite(scoreMaxLimit)) {
    const scoreMaxText = String(scoreMaxLimit);
    for (const input of form.querySelectorAll('input[name="scoreMin"], input[name="scoreMax"]')) {
      input.max = scoreMaxText;
    }
  }
}

export function HuntBacktestResultsSection({
  storeId,
  formId,
  resultRequested,
  initialRankingDateCount = 0,
  initialBacktest,
  initialFallbackNotice = "",
  packedSnapshots = null,
  loadedScope = null,
}) {
  const [backtest, setBacktest] = useState(initialBacktest);
  const [rankingDateCount, setRankingDateCount] = useState(initialRankingDateCount);
  const [fallbackNotice, setFallbackNotice] = useState(initialFallbackNotice);
  const [renderVersion, setRenderVersion] = useState(0);
  const unpackedSnapshotsRef = useRef(null);

  useEffect(() => {
    setBacktest(initialBacktest);
    setRankingDateCount(initialRankingDateCount);
    setFallbackNotice(initialFallbackNotice);
    unpackedSnapshotsRef.current = null;
    setRenderVersion((current) => current + 1);
  }, [initialBacktest, initialFallbackNotice, initialRankingDateCount, packedSnapshots]);

  useEffect(() => {
    if (!resultRequested || !formId || !packedSnapshots || !loadedScope) {
      return undefined;
    }

    const form = document.getElementById(formId);
    if (!form) {
      return undefined;
    }

    const handleSubmit = (event) => {
      const formData = new FormData(form);
      const parsedOptions = parseBacktestOptionsFromFormData(formData);
      if (!canReaggregateBacktestOnClient(parsedOptions, loadedScope)) {
        return;
      }

      event.preventDefault();
      if (!unpackedSnapshotsRef.current) {
        unpackedSnapshotsRef.current = unpackSnapshotsForClientBacktest(packedSnapshots);
      }

      const nextResult = reaggregateBacktestOnClient(
        unpackedSnapshotsRef.current,
        parsedOptions,
        loadedScope,
      );
      syncUncontrolledFormChipStyles(form, nextResult.backtest.scoreMaxLimit);
      setBacktest(nextResult.backtest);
      setRankingDateCount(nextResult.rankingDateCount);
      setFallbackNotice(
        nextResult.backtest.usedFallbackRange
          ? "期間指定が空欄だったため、直近日数の期間を日付範囲へ仮で入れています。"
          : "",
      );
      setRenderVersion((current) => current + 1);
    };

    form.addEventListener("submit", handleSubmit);
    return () => {
      form.removeEventListener("submit", handleSubmit);
    };
  }, [formId, loadedScope, packedSnapshots, resultRequested]);

  if (!resultRequested) {
    return (
      <section className="statusPanel">
        <h2>バックテスト結果はまだ表示していません</h2>
        <p>条件を選んでバックテストすると、対象機種の台データを読み込んで集計します。</p>
      </section>
    );
  }

  return (
    <>
      {fallbackNotice ? <p className="storeReserveHelp">{fallbackNotice}</p> : null}

      {rankingDateCount > 0 ? (
        <>
          <section className="cardsGrid summaryStrip">
            <article className="summaryCard">
              <p className="metaLabel">狙い度期間</p>
              <strong className="metaValue">
                {formatPeriod(backtest.startDate, backtest.endDate)}
              </strong>
            </article>
            <article className="summaryCard">
              <p className="metaLabel">対象集計日</p>
              <strong className="metaValue">{formatNumber(backtest.targetDateCount)}日</strong>
            </article>
            <article className="summaryCard">
              <p className="metaLabel">集計台数</p>
              <strong className="metaValue">{formatNumber(backtest.actualRowCount)}台</strong>
            </article>
          </section>

          {backtest.graphPoints.length > 0 ? (
            <HuntBacktestGraph
              groups={backtest.breakdowns.map((breakdown) => ({
                key: breakdown.key,
                title: breakdown.title,
                points: breakdown.graphPoints,
              }))}
            />
          ) : null}

          {backtest.hasMatches ? (
            backtest.breakdowns.map((breakdown, index) => (
              <BacktestResultTable
                key={`${breakdown.key}-${renderVersion}`}
                title={breakdown.title}
                backtest={breakdown}
                tableId={`store-backtest-${breakdown.key}-${index}`}
                storeId={storeId}
                showGrapeColumn={backtest.showGrapeColumn}
                showSettingDistribution={backtest.showSettingDistribution}
              />
            ))
          ) : (
            <section className="statusPanel">
              <h2>集計できる台がありません</h2>
              <p>期間、機種、順位、狙い度の条件を見直してください。</p>
            </section>
          )}
        </>
      ) : (
        <section className="statusPanel">
          <h2>バックテストを作れる日付がまだありません</h2>
          <p>対象機種の保存済みデータが増えると、ここで条件ごとの結果を確認できます。</p>
        </section>
      )}
    </>
  );
}
