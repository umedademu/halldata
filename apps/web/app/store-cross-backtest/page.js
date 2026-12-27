import Link from "next/link";

import { CrossStoreBacktestFormStateSync } from "../../components/cross-store-backtest-form-state-sync";
import { CrossStoreBacktestResultsSection } from "../../components/cross-store-backtest-results-section";
import { HuntBacktestMachineSelector } from "../../components/hunt-backtest-machine-selector";
import { HuntScoreLogicMultiSelect } from "../../components/hunt-score-logic-selector";
import { NativeGetForm } from "../../components/native-get-form";
import { ResultUrlTools } from "../../components/result-url-tools";
import { SpecialDayFilterSettings } from "../../components/special-day-filter-settings";
import { getCrossStoreBacktestDetail } from "../../lib/data";
import { formatNumber } from "../../lib/format";
import { SETTING_ESTIMATE_MODE_OPTIONS } from "../../lib/setting-estimates";

export const dynamic = "force-dynamic";
export const metadata = {
  title: "店舗横断バックテスト",
};

const DAY_TAIL_OPTIONS = Array.from({ length: 10 }, (_, index) => index);
const CROSS_STORE_BACKTEST_FORM_ID = "cross-store-backtest-condition-form";
const SETTING_DISTRIBUTION_OPTIONS = [
  { value: "hide", label: "非表示" },
  { value: "show", label: "表示" },
];
const WEEKDAY_OPTIONS = [
  { value: 1, label: "月曜" },
  { value: 2, label: "火曜" },
  { value: 3, label: "水曜" },
  { value: 4, label: "木曜" },
  { value: 5, label: "金曜" },
  { value: 6, label: "土曜" },
  { value: 0, label: "日曜" },
];

function readSingleSearchParam(value) {
  if (Array.isArray(value)) {
    return typeof value[0] === "string" ? value[0] : "";
  }
  return typeof value === "string" ? value : "";
}

function readMultiSearchParam(value) {
  if (Array.isArray(value)) {
    return value.filter((entry) => typeof entry === "string");
  }
  return typeof value === "string" ? [value] : [];
}

function readOptionalSearchParam(searchParams, key) {
  return Object.hasOwn(searchParams ?? {}, key)
    ? readSingleSearchParam(searchParams?.[key])
    : undefined;
}

function ScopedConditionRow({
  label,
  minName,
  maxName,
  requiredName,
  minValue,
  maxValue,
  requiredValue,
  minLabel = "下限",
  maxLabel = "上限",
  inputMin = "0",
  inputMax = "100",
  inputStep = "0.1",
}) {
  return (
    <div className="scopedConditionRow">
      <p className="scopedConditionLabel">{label}</p>
      <label className="scopedConditionField">
        <span>{minLabel}</span>
        <input
          type="number"
          name={minName}
          min={inputMin}
          max={inputMax}
          step={inputStep}
          defaultValue={minValue ?? ""}
          className="storeReserveInput"
        />
      </label>
      <label className="scopedConditionField">
        <span>{maxLabel}</span>
        <input
          type="number"
          name={maxName}
          min={inputMin}
          max={inputMax}
          step={inputStep}
          defaultValue={maxValue ?? ""}
          className="storeReserveInput"
        />
      </label>
      <input type="hidden" name={requiredName} value="0" />
      <label
        className={`metricToggleChip scopedConditionRequired ${
          requiredValue ? "metricToggleChipActive" : ""
        }`}
      >
        <input
          type="checkbox"
          name={requiredName}
          value="1"
          defaultChecked={requiredValue}
        />
        <span>必須</span>
      </label>
    </div>
  );
}

function ScoreDifferenceModeOptions({ value }) {
  return (
    <div className="metricToggleRow commonConditionModeOptions">
      <label
        className={`metricToggleChip ${value === "bonus" ? "metricToggleChipActive" : ""}`}
      >
        <input
          type="radio"
          name="scoreDifferenceMode"
          value="bonus"
          defaultChecked={value === "bonus"}
        />
        <span>設定1基準</span>
      </label>
      <label
        className={`metricToggleChip ${value === "estimated" ? "metricToggleChipActive" : ""}`}
      >
        <input
          type="radio"
          name="scoreDifferenceMode"
          value="estimated"
          defaultChecked={value === "estimated"}
        />
        <span>推定設定基準</span>
      </label>
      <label
        className={`metricToggleChip ${value === "minrepo" ? "metricToggleChipActive" : ""}`}
      >
        <input
          type="radio"
          name="scoreDifferenceMode"
          value="minrepo"
          defaultChecked={value === "minrepo"}
        />
        <span>みんレポ基準</span>
      </label>
    </div>
  );
}

function SettingEstimateModeOptions({ value }) {
  return (
    <div className="metricToggleRow commonConditionModeOptions">
      {SETTING_ESTIMATE_MODE_OPTIONS.map((option) => (
        <label
          key={option.value}
          className={`metricToggleChip ${
            value === option.value ? "metricToggleChipActive" : ""
          }`}
        >
          <input
            type="radio"
            name="settingEstimateMode"
            value={option.value}
            defaultChecked={value === option.value}
          />
          <span>{option.label}</span>
        </label>
      ))}
    </div>
  );
}

function SettingDistributionOptions({ value }) {
  return (
    <div className="metricToggleRow commonConditionModeOptions">
      {SETTING_DISTRIBUTION_OPTIONS.map((option) => (
        <label
          key={option.value}
          className={`metricToggleChip ${
            value === option.value ? "metricToggleChipActive" : ""
          }`}
        >
          <input
            type="radio"
            name="settingDistribution"
            value={option.value}
            defaultChecked={value === option.value}
          />
          <span>{option.label}</span>
        </label>
      ))}
    </div>
  );
}

export default async function CrossStoreBacktestPage({ searchParams }) {
  const resolvedSearchParams = await searchParams;
  const resultRequested = readSingleSearchParam(resolvedSearchParams?.show) === "1";
  const detail = await getCrossStoreBacktestDetail({
    resultRequested,
    logicKey: readMultiSearchParam(resolvedSearchParams?.logicKey),
    periodMode: readSingleSearchParam(resolvedSearchParams?.periodMode),
    recentDays: readSingleSearchParam(resolvedSearchParams?.recentDays),
    startDate: readSingleSearchParam(resolvedSearchParams?.startDate),
    endDate: readSingleSearchParam(resolvedSearchParams?.endDate),
    machineNames: readMultiSearchParam(resolvedSearchParams?.machine),
    machineTouched: readSingleSearchParam(resolvedSearchParams?.machineTouched),
    combineAimJuggler: readMultiSearchParam(resolvedSearchParams?.aimMachineGroup),
    combineHanabi: readMultiSearchParam(resolvedSearchParams?.hanabiMachineGroup),
    scoreDifferenceMode: readSingleSearchParam(resolvedSearchParams?.scoreDifferenceMode),
    differenceMode: readSingleSearchParam(resolvedSearchParams?.differenceMode),
    settingEstimateMode: readSingleSearchParam(resolvedSearchParams?.settingEstimateMode),
    settingDistribution: readSingleSearchParam(resolvedSearchParams?.settingDistribution),
    rankMin: readOptionalSearchParam(resolvedSearchParams, "rankMin"),
    rankMax: readOptionalSearchParam(resolvedSearchParams, "rankMax"),
    rankScope: readSingleSearchParam(resolvedSearchParams?.rankScope),
    machineRankMin: readOptionalSearchParam(resolvedSearchParams, "machineRankMin"),
    machineRankMax: readOptionalSearchParam(resolvedSearchParams, "machineRankMax"),
    selectedRankMin: readOptionalSearchParam(resolvedSearchParams, "selectedRankMin"),
    selectedRankMax: readOptionalSearchParam(resolvedSearchParams, "selectedRankMax"),
    scoreMin: readOptionalSearchParam(resolvedSearchParams, "scoreMin"),
    scoreMax: readOptionalSearchParam(resolvedSearchParams, "scoreMax"),
    nextGapScope: readSingleSearchParam(resolvedSearchParams?.nextGapScope),
    upperGapMin: readOptionalSearchParam(resolvedSearchParams, "upperGapMin"),
    upperGapMax: readOptionalSearchParam(resolvedSearchParams, "upperGapMax"),
    nextGapMin: readOptionalSearchParam(resolvedSearchParams, "nextGapMin"),
    nextGapMax: readOptionalSearchParam(resolvedSearchParams, "nextGapMax"),
    machineUpperGapMin: readOptionalSearchParam(resolvedSearchParams, "machineUpperGapMin"),
    machineUpperGapMax: readOptionalSearchParam(resolvedSearchParams, "machineUpperGapMax"),
    machineNextGapMin: readOptionalSearchParam(resolvedSearchParams, "machineNextGapMin"),
    machineNextGapMax: readOptionalSearchParam(resolvedSearchParams, "machineNextGapMax"),
    selectedUpperGapMin: readOptionalSearchParam(resolvedSearchParams, "selectedUpperGapMin"),
    selectedUpperGapMax: readOptionalSearchParam(resolvedSearchParams, "selectedUpperGapMax"),
    selectedNextGapMin: readOptionalSearchParam(resolvedSearchParams, "selectedNextGapMin"),
    selectedNextGapMax: readOptionalSearchParam(resolvedSearchParams, "selectedNextGapMax"),
    rankRequired: readMultiSearchParam(resolvedSearchParams?.rankRequired),
    machineRankRequired: readMultiSearchParam(resolvedSearchParams?.machineRankRequired),
    selectedRankRequired: readMultiSearchParam(resolvedSearchParams?.selectedRankRequired),
    scoreRequired: readMultiSearchParam(resolvedSearchParams?.scoreRequired),
    upperGapRequired: readMultiSearchParam(resolvedSearchParams?.upperGapRequired),
    nextGapRequired: readMultiSearchParam(resolvedSearchParams?.nextGapRequired),
    machineUpperGapRequired: readMultiSearchParam(resolvedSearchParams?.machineUpperGapRequired),
    machineNextGapRequired: readMultiSearchParam(resolvedSearchParams?.machineNextGapRequired),
    selectedUpperGapRequired: readMultiSearchParam(resolvedSearchParams?.selectedUpperGapRequired),
    selectedNextGapRequired: readMultiSearchParam(resolvedSearchParams?.selectedNextGapRequired),
    prefectures: readMultiSearchParam(resolvedSearchParams?.prefecture),
    areaKeys: readMultiSearchParam(resolvedSearchParams?.area),
    dayTails: readMultiSearchParam(resolvedSearchParams?.backtestDayTail),
    zoro: readSingleSearchParam(resolvedSearchParams?.backtestZoro) === "1",
    weekdays: readMultiSearchParam(resolvedSearchParams?.backtestWeekday),
    monthDays: readMultiSearchParam(resolvedSearchParams?.backtestMonthDay),
    minActualRows: readSingleSearchParam(resolvedSearchParams?.minActualRows),
    minMatchedDateCount: readSingleSearchParam(resolvedSearchParams?.minMatchedDateCount),
    minSlotCount: readSingleSearchParam(resolvedSearchParams?.minSlotCount),
    maxSlotCount: readSingleSearchParam(resolvedSearchParams?.maxSlotCount),
    limit: readSingleSearchParam(resolvedSearchParams?.limit),
    rankingMetric: readSingleSearchParam(resolvedSearchParams?.rankingMetric),
  });
  const locationFilterOpen =
    detail.selectedPrefectures.length > 0 || detail.selectedAreaKeys.length > 0;
  const crossStoreFormStateKey = JSON.stringify({
    periodMode: detail.periodMode,
    recentDays: detail.recentDays,
    startDate: detail.startDate ?? "",
    endDate: detail.endDate ?? "",
    machineNames: detail.selectedMachineNames,
    huntScoreLogicKeys: detail.huntScoreLogicKeys,
    combineAimJuggler: detail.combineAimJuggler,
    combineHanabi: detail.combineHanabi,
    scoreDifferenceMode: detail.scoreDifferenceMode,
    differenceMode: detail.differenceMode,
    settingEstimateMode: detail.settingEstimateMode,
    settingDistribution: detail.settingDistribution,
    selectedPrefectures: detail.selectedPrefectures,
    selectedAreaKeys: detail.selectedAreaKeys,
    dayTails: detail.eventFilters.dayTails,
    zoro: detail.eventFilters.zoro,
    weekdays: detail.eventFilters.weekdays,
    monthDays: detail.eventFilters.monthDays,
    minActualRows: detail.minActualRows,
    minMatchedDateCount: detail.minMatchedDateCount,
    minSlotCount: detail.minSlotCount ?? "",
    maxSlotCount: detail.maxSlotCount ?? "",
    limit: detail.limit,
    rankingMetric: detail.rankingMetric,
  });

  return (
    <main className="pageStack">
      <CrossStoreBacktestFormStateSync
        formId={CROSS_STORE_BACKTEST_FORM_ID}
        formStateKey={crossStoreFormStateKey}
      />
      <section className="heroPanel">
        <div className="heroCopy">
          <h1 className="pageTitle pageTitleCompact">店舗横断バックテスト</h1>
          <div className="heroLinks simpleHeroLinks">
            <Link href="/" className="externalLink">
              店舗一覧へ戻る
            </Link>
          </div>
        </div>
      </section>

      <section className="filterPanel">
        <NativeGetForm
          action="/store-cross-backtest"
          id={CROSS_STORE_BACKTEST_FORM_ID}
          className="backtestForm"
        >
          <input type="hidden" name="show" value="1" />
          <input type="hidden" name="machineTouched" value="1" />

          <details className="collapsibleControlGroup crossBacktestConditionGroup" open>
            <summary className="collapsibleControlHeader crossBacktestConditionSummary">
              <span className="sectionLabel">店舗横断条件</span>
              <span
                className="collapsibleControlStatus crossBacktestConditionStatus"
                aria-hidden="true"
              />
            </summary>
            <div className="collapsibleControlBody crossBacktestConditionBody">
              <div className="backtestBlock">
                <HuntScoreLogicMultiSelect
                  selectedLogicKeys={detail.huntScoreLogicKeys}
                  options={detail.logicOptions}
                  name="logicKey"
                  label="使用するロジック"
                />
              </div>
              <div className="backtestFieldGrid">
            <label className="storeReserveField backtestField">
              <span>最低集計台数</span>
              <input
                type="number"
                name="minActualRows"
                min="0"
                defaultValue={detail.minActualRows}
                className="storeReserveInput"
              />
            </label>
            <label className="storeReserveField backtestField">
              <span>最低集計日数</span>
              <input
                type="number"
                name="minMatchedDateCount"
                min="0"
                defaultValue={detail.minMatchedDateCount}
                className="storeReserveInput"
              />
            </label>
            <label className="storeReserveField backtestField">
              <span>最低設置台数</span>
              <input
                type="number"
                name="minSlotCount"
                min="0"
                defaultValue={detail.minSlotCount ?? ""}
                className="storeReserveInput"
              />
            </label>
            <label className="storeReserveField backtestField">
              <span>最大設置台数</span>
              <input
                type="number"
                name="maxSlotCount"
                min="0"
                defaultValue={detail.maxSlotCount ?? ""}
                className="storeReserveInput"
              />
            </label>
            <label className="storeReserveField backtestField">
              <span>表示件数</span>
              <input
                type="number"
                name="limit"
                min="1"
                max="300"
                defaultValue={detail.limit}
                className="storeReserveInput"
              />
            </label>
          </div>

          <div className="backtestBlock">
            <p className="filterControlLabel">ランキング基準</p>
            <div className="metricToggleRow">
              {[
                { value: "payoutRate", label: "平均機械割" },
                { value: "differenceTotal", label: "合計差枚" },
              ].map((metric) => (
                <label
                  key={metric.value}
                  className={`metricToggleChip ${
                    detail.rankingMetric === metric.value ? "metricToggleChipActive" : ""
                  }`}
                >
                  <input
                    type="radio"
                    name="rankingMetric"
                    value={metric.value}
                    defaultChecked={detail.rankingMetric === metric.value}
                  />
                  <span>{metric.label}</span>
                </label>
              ))}
            </div>
          </div>

          <div className="filterConditionBox">
            <p className="filterConditionBoxTitle">期間指定</p>
            <div className="periodConditionRow">
              <div className="periodModeGroup">
                <p className="filterControlLabel">指定方法</p>
                <div className="metricToggleRow">
                  <label
                    className={`metricToggleChip ${
                      detail.periodMode === "recent" ? "metricToggleChipActive" : ""
                    }`}
                  >
                    <input
                      type="radio"
                      name="periodMode"
                      value="recent"
                      defaultChecked={detail.periodMode === "recent"}
                    />
                    <span>直近日数</span>
                  </label>
                  <label
                    className={`metricToggleChip ${
                      detail.periodMode === "range" ? "metricToggleChipActive" : ""
                    }`}
                  >
                    <input
                      type="radio"
                      name="periodMode"
                      value="range"
                      defaultChecked={detail.periodMode === "range"}
                    />
                    <span>日付範囲</span>
                  </label>
                </div>
              </div>
              <div className="periodInputGroup">
                <label className="storeReserveField backtestField">
                  <span>直近日数</span>
                  <input
                    type="number"
                    name="recentDays"
                    min="1"
                    defaultValue={detail.recentDays}
                    className="storeReserveInput"
                  />
                </label>
                <label className="storeReserveField backtestField">
                  <span>開始日</span>
                  <input
                    type="date"
                    name="startDate"
                    defaultValue={detail.startDate ?? ""}
                    className="storeReserveInput"
                  />
                </label>
                <label className="storeReserveField backtestField">
                  <span>終了日</span>
                  <input
                    type="date"
                    name="endDate"
                    defaultValue={detail.endDate ?? ""}
                    className="storeReserveInput"
                  />
                </label>
              </div>
            </div>
          </div>

          <div className="filterConditionBox">
            <p className="filterConditionBoxTitle">特定日指定</p>
            <SpecialDayFilterSettings
              dayTailOptions={DAY_TAIL_OPTIONS}
              weekdayOptions={WEEKDAY_OPTIONS}
              selectedDayTails={detail.eventFilters.dayTails}
              selectedMonthDays={detail.eventFilters.monthDays}
              selectedWeekdays={detail.eventFilters.weekdays}
              zoro={detail.eventFilters.zoro}
            />
          </div>

          <HuntBacktestMachineSelector
            formId={CROSS_STORE_BACKTEST_FORM_ID}
            allMachineOptions={
              detail.allMachineOptions?.length > 0
                ? detail.allMachineOptions
                : detail.machineOptions
            }
            initialPeriodMode={detail.periodMode}
            initialStartDate={detail.startDate ?? ""}
            initialEndDate={detail.endDate ?? ""}
            initialSelectedMachineNames={detail.selectedMachineNames}
            initialCombineAimJuggler={detail.combineAimJuggler}
            initialCombineHanabi={detail.combineHanabi}
          />

          <div className="huntConditionRows">
            <div className="commonConditionPanel">
              <p className="scopedConditionColumnTitle">共通条件</p>
              <div className="commonConditionGrid">
                <ScopedConditionRow
                  label="狙い度"
                  minName="scoreMin"
                  maxName="scoreMax"
                  requiredName="scoreRequired"
                  minValue={detail.scoreMin}
                  maxValue={detail.scoreMax}
                  requiredValue={detail.scoreRequired}
                  inputMax={detail.scoreMaxLimit}
                />
                <div className="commonConditionMode">
                  <p className="commonConditionSubLabel">狙い度計算の差枚基準</p>
                  <ScoreDifferenceModeOptions value={detail.scoreDifferenceMode} />
                </div>
                <div className="commonConditionMode">
                  <p className="commonConditionSubLabel">設定推定基準</p>
                  <SettingEstimateModeOptions value={detail.settingEstimateMode} />
                </div>
                <div className="commonConditionMode">
                  <p className="commonConditionSubLabel">設定分布を表示</p>
                  <SettingDistributionOptions value={detail.settingDistribution} />
                </div>
              </div>
            </div>
            <div className="scopedConditionColumns">
              <div className="scopedConditionColumn">
                <p className="scopedConditionColumnTitle">同一機種内</p>
                <ScopedConditionRow
                  label="順位"
                  minName="machineRankMin"
                  maxName="machineRankMax"
                  requiredName="machineRankRequired"
                  minValue={detail.machineRankMin}
                  maxValue={detail.machineRankMax}
                  requiredValue={detail.machineRankRequired}
                  minLabel="開始"
                  maxLabel="終了"
                  inputMin="1"
                  inputMax={undefined}
                  inputStep={undefined}
                />
                <ScopedConditionRow
                  label="上差(同)"
                  minName="machineUpperGapMin"
                  maxName="machineUpperGapMax"
                  requiredName="machineUpperGapRequired"
                  minValue={detail.machineUpperGapMin}
                  maxValue={detail.machineUpperGapMax}
                  requiredValue={detail.machineUpperGapRequired}
                />
                <ScopedConditionRow
                  label="下差(同)"
                  minName="machineNextGapMin"
                  maxName="machineNextGapMax"
                  requiredName="machineNextGapRequired"
                  minValue={detail.machineNextGapMin}
                  maxValue={detail.machineNextGapMax}
                  requiredValue={detail.machineNextGapRequired}
                />
              </div>
              <div className="scopedConditionColumn">
                <p className="scopedConditionColumnTitle">選択機種内</p>
                <ScopedConditionRow
                  label="順位"
                  minName="selectedRankMin"
                  maxName="selectedRankMax"
                  requiredName="selectedRankRequired"
                  minValue={detail.selectedRankMin}
                  maxValue={detail.selectedRankMax}
                  requiredValue={detail.selectedRankRequired}
                  minLabel="開始"
                  maxLabel="終了"
                  inputMin="1"
                  inputMax={undefined}
                  inputStep={undefined}
                />
                <ScopedConditionRow
                  label="上差(全)"
                  minName="selectedUpperGapMin"
                  maxName="selectedUpperGapMax"
                  requiredName="selectedUpperGapRequired"
                  minValue={detail.selectedUpperGapMin}
                  maxValue={detail.selectedUpperGapMax}
                  requiredValue={detail.selectedUpperGapRequired}
                />
                <ScopedConditionRow
                  label="下差(全)"
                  minName="selectedNextGapMin"
                  maxName="selectedNextGapMax"
                  requiredName="selectedNextGapRequired"
                  minValue={detail.selectedNextGapMin}
                  maxValue={detail.selectedNextGapMax}
                  requiredValue={detail.selectedNextGapRequired}
                />
              </div>
            </div>
          </div>

          <div className="backtestBlock">
            <p className="filterControlLabel">実績差枚の集計基準</p>
            <div className="metricToggleRow">
              <label
                className={`metricToggleChip ${
                  detail.differenceMode === "bonus" ? "metricToggleChipActive" : ""
                }`}
              >
                <input
                  type="radio"
                  name="differenceMode"
                  value="bonus"
                  defaultChecked={detail.differenceMode === "bonus"}
                />
                <span>設定1基準</span>
              </label>
              <label
                className={`metricToggleChip ${
                  detail.differenceMode === "estimated" ? "metricToggleChipActive" : ""
                }`}
              >
                <input
                  type="radio"
                  name="differenceMode"
                  value="estimated"
                  defaultChecked={detail.differenceMode === "estimated"}
                />
                <span>推定設定基準</span>
              </label>
              <label
                className={`metricToggleChip ${
                  detail.differenceMode === "minrepo" ? "metricToggleChipActive" : ""
                }`}
              >
                <input
                  type="radio"
                  name="differenceMode"
                  value="minrepo"
                  defaultChecked={detail.differenceMode === "minrepo"}
                />
                <span>みんレポ基準</span>
              </label>
            </div>
          </div>

            </div>
          </details>

          <details className="collapsibleControlGroup crossBacktestConditionGroup" open={locationFilterOpen}>
            <summary className="collapsibleControlHeader crossBacktestConditionSummary">
              <span className="sectionLabel">地域条件</span>
              <span
                className="collapsibleControlStatus crossBacktestConditionStatus"
                aria-hidden="true"
              />
            </summary>
            <div className="collapsibleControlBody crossBacktestConditionBody">
              <div className="machineFilterGroups">
                <div className="machineFilterGroup">
                  <p className="machineFilterGroupLabel">都道府県</p>
                  <div className="metricToggleRow">
                    {detail.prefectureOptions.map((prefecture) => (
                      <label
                        key={prefecture.name}
                        className={`metricToggleChip ${
                          prefecture.checked ? "metricToggleChipActive" : ""
                        }`}
                      >
                        <input
                          type="checkbox"
                          name="prefecture"
                          value={prefecture.name}
                          defaultChecked={prefecture.checked}
                        />
                        <span>{prefecture.name}（{formatNumber(prefecture.count)}）</span>
                      </label>
                    ))}
                  </div>
                </div>
                <div className="machineFilterGroup">
                  <p className="machineFilterGroupLabel">地域</p>
                  {detail.areaOptionGroups.map((group) => (
                    <div key={group.prefectureName} className="machineFilterGroup">
                      <p className="machineFilterGroupLabel">{group.prefectureName}</p>
                      <div className="metricToggleRow">
                        {group.options.map((area) => (
                          <label
                            key={area.key}
                            className={`metricToggleChip ${
                              area.checked ? "metricToggleChipActive" : ""
                            }`}
                          >
                            <input
                              type="checkbox"
                              name="area"
                              value={area.key}
                              defaultChecked={area.checked}
                            />
                            <span>{area.areaName}（{formatNumber(area.count)}）</span>
                          </label>
                        ))}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            </div>
          </details>

          <div className="backtestButtonRow crossBacktestActionRow">
            <button type="submit" className="storeReserveButton backtestPrimaryButton">
              店舗横断バックテストを実行
            </button>
          </div>
        </NativeGetForm>
      </section>

      <ResultUrlTools active={resultRequested} />

      <CrossStoreBacktestResultsSection
        formId={CROSS_STORE_BACKTEST_FORM_ID}
        resultRequested={resultRequested}
        startDate={detail.startDate}
        endDate={detail.endDate}
        selectedMachineCount={detail.selectedMachineNames.length}
        showGrapeColumn={detail.showGrapeColumn}
        initialRows={detail.rows}
        initialScannedStoreCount={detail.scannedStoreCount}
        initialRankedStoreCount={detail.rankedStoreCount}
        initialRankingMetric={detail.rankingMetric}
        initialShowSettingDistribution={detail.showSettingDistribution}
        allEvaluatedRows={resultRequested ? detail.allEvaluatedRows : null}
        loadedScope={resultRequested ? detail.loadedCrossStoreScope : null}
      />
    </main>
  );
}
