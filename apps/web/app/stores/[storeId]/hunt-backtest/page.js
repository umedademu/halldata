import Link from "next/link";
import { cookies } from "next/headers";
import { notFound } from "next/navigation";

import { HuntBacktestAdoptionModeControl } from "../../../../components/hunt-backtest-adoption-mode-control";
import { HuntBacktestFormStateSync } from "../../../../components/hunt-backtest-form-state-sync";
import { Breadcrumbs } from "../../../../components/breadcrumbs";
import { HuntBacktestMachineSelector } from "../../../../components/hunt-backtest-machine-selector";
import { HuntBacktestResultsSection } from "../../../../components/hunt-backtest-results-section";
import { HuntScoreLogicMultiSelect } from "../../../../components/hunt-score-logic-selector";
import { NativeGetForm } from "../../../../components/native-get-form";
import { ResultUrlTools } from "../../../../components/result-url-tools";
import { SpecialDayFilterSettings } from "../../../../components/special-day-filter-settings";
import { StoreFavoriteButton } from "../../../../components/store-favorite-button";
import {
  getHuntScoreAnalysisPageDetail,
  getHuntScoreInitialPageDetail,
  getStoreIdentity,
} from "../../../../lib/data";
import {
  decodeHuntScoreLogicCookieValue,
  getHuntScoreLogicCookieName,
} from "../../../../lib/hunt-score-logic-selection";
import {
  getDefaultHuntScoreLogicKey,
  listHuntScoreLogicOptions,
} from "../../../../lib/hunt-score";
import {
  MACHINE_EVALUATION_BACKTEST_MODE_OPTIONS,
  MACHINE_EVALUATION_BACKTEST_MODE_MACHINE,
  decodeMachineEvaluationSettingsCookieValue,
  getMachineEvaluationCookieName,
  normalizeMachineEvaluationBacktestMode,
} from "../../../../lib/machine-evaluation";
import {
  SETTING_ESTIMATE_MODE_OPTIONS,
} from "../../../../lib/setting-estimates";

export const dynamic = "force-dynamic";
const DAY_TAIL_OPTIONS = Array.from({ length: 10 }, (_, index) => index);
const HUNT_BACKTEST_FORM_ID = "hunt-backtest-condition-form";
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

async function readStoredHuntScoreLogicKey(storeId, defaultLogicKey = "") {
  const cookieStore = await cookies();
  return decodeHuntScoreLogicCookieValue(
    cookieStore.get(getHuntScoreLogicCookieName(storeId))?.value ?? "",
    defaultLogicKey,
  );
}

async function readStoredMachineEvaluationSettings(storeId) {
  const cookieStore = await cookies();
  return decodeMachineEvaluationSettingsCookieValue(
    cookieStore.get(getMachineEvaluationCookieName(storeId))?.value ?? "",
  );
}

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

function MachineEvaluationBacktestModeOptions({ value }) {
  const normalizedValue = normalizeMachineEvaluationBacktestMode(value);
  return (
    <div className="metricToggleRow commonConditionModeOptions">
      {MACHINE_EVALUATION_BACKTEST_MODE_OPTIONS.map((option) => (
        <label
          key={option.value}
          className={`metricToggleChip ${
            normalizedValue === option.value ? "metricToggleChipActive" : ""
          }`}
        >
          <input
            type="radio"
            name="machineEvaluationMode"
            value={option.value}
            defaultChecked={normalizedValue === option.value}
          />
          <span>{option.label}</span>
        </label>
      ))}
    </div>
  );
}

export async function generateMetadata({ params }) {
  const resolvedParams = await params;
  const storeId = resolvedParams.storeId;

  try {
    const store = await getStoreIdentity(storeId);
    return {
      title: store ? `${store.storeName}のバックテスト` : "バックテスト",
    };
  } catch {
    return {
      title: "バックテスト",
    };
  }
}

export default async function HuntBacktestPage({ params, searchParams }) {
  const resolvedParams = await params;
  const resolvedSearchParams = await searchParams;
  const storeId = resolvedParams.storeId;
  const storeIdentity = await getStoreIdentity(storeId).catch(() => null);
  const storeDefaultLogicKey = getDefaultHuntScoreLogicKey(storeIdentity?.storeName ?? "");
  const resultRequested = readSingleSearchParam(resolvedSearchParams?.show) === "1";
  const huntScoreLogicKey = await readStoredHuntScoreLogicKey(storeId, storeDefaultLogicKey);
  const machineEvaluationSettings = await readStoredMachineEvaluationSettings(storeId);
  const requestedBacktestOptions = {
    periodMode: readSingleSearchParam(resolvedSearchParams?.periodMode),
    recentDays: readSingleSearchParam(resolvedSearchParams?.recentDays),
    startDate: readSingleSearchParam(resolvedSearchParams?.startDate),
    endDate: readSingleSearchParam(resolvedSearchParams?.endDate),
    machineNames: readMultiSearchParam(resolvedSearchParams?.machine),
    machineTouched: readSingleSearchParam(resolvedSearchParams?.machineTouched),
    huntScoreLogicKeys: readMultiSearchParam(resolvedSearchParams?.huntScoreLogicKey),
    logicConditionMode: readSingleSearchParam(resolvedSearchParams?.logicConditionMode),
    machineEvaluationMode: readSingleSearchParam(resolvedSearchParams?.machineEvaluationMode),
    beamHikariNeoSpatialSelection: readSingleSearchParam(
      resolvedSearchParams?.beamHikariNeoSpatialSelection,
    ),
    machineEvaluationSettings,
    combineAimJuggler: readMultiSearchParam(resolvedSearchParams?.aimMachineGroup),
    combineHanabi: readMultiSearchParam(resolvedSearchParams?.hanabiMachineGroup),
    scoreDifferenceMode: readSingleSearchParam(resolvedSearchParams?.scoreDifferenceMode),
    differenceMode: readSingleSearchParam(resolvedSearchParams?.differenceMode),
    settingEstimateMode: readSingleSearchParam(resolvedSearchParams?.settingEstimateMode),
    settingDistribution: readSingleSearchParam(resolvedSearchParams?.settingDistribution),
    rankMin: readSingleSearchParam(resolvedSearchParams?.rankMin),
    rankMax: readSingleSearchParam(resolvedSearchParams?.rankMax),
    rankScope: readSingleSearchParam(resolvedSearchParams?.rankScope),
    machineRankMin: readSingleSearchParam(resolvedSearchParams?.machineRankMin),
    machineRankMax: readSingleSearchParam(resolvedSearchParams?.machineRankMax),
    selectedRankMin: readSingleSearchParam(resolvedSearchParams?.selectedRankMin),
    selectedRankMax: readSingleSearchParam(resolvedSearchParams?.selectedRankMax),
    scoreMin: readSingleSearchParam(resolvedSearchParams?.scoreMin),
    scoreMax: readSingleSearchParam(resolvedSearchParams?.scoreMax),
    machineEvaluationScoreMin: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationScoreMin,
    ),
    machineEvaluationScoreMax: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationScoreMax,
    ),
    machineEvaluationRankMin: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationRankMin,
    ),
    machineEvaluationRankMax: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationRankMax,
    ),
    selectedMachineEvaluationRankMin: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationRankMin,
    ),
    selectedMachineEvaluationRankMax: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationRankMax,
    ),
    machineEvaluationNextGapMin: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationNextGapMin,
    ),
    machineEvaluationNextGapMax: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationNextGapMax,
    ),
    selectedMachineEvaluationNextGapMin: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationNextGapMin,
    ),
    selectedMachineEvaluationNextGapMax: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationNextGapMax,
    ),
    machineEvaluationUpperGapMin: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationUpperGapMin,
    ),
    machineEvaluationUpperGapMax: readSingleSearchParam(
      resolvedSearchParams?.machineEvaluationUpperGapMax,
    ),
    selectedMachineEvaluationUpperGapMin: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationUpperGapMin,
    ),
    selectedMachineEvaluationUpperGapMax: readSingleSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationUpperGapMax,
    ),
    nextGapScope: readSingleSearchParam(resolvedSearchParams?.nextGapScope),
    nextGapMin: readSingleSearchParam(resolvedSearchParams?.nextGapMin),
    nextGapMax: readSingleSearchParam(resolvedSearchParams?.nextGapMax),
    upperGapMin: readSingleSearchParam(resolvedSearchParams?.upperGapMin),
    upperGapMax: readSingleSearchParam(resolvedSearchParams?.upperGapMax),
    machineNextGapMin: readSingleSearchParam(resolvedSearchParams?.machineNextGapMin),
    machineNextGapMax: readSingleSearchParam(resolvedSearchParams?.machineNextGapMax),
    selectedNextGapMin: readSingleSearchParam(resolvedSearchParams?.selectedNextGapMin),
    selectedNextGapMax: readSingleSearchParam(resolvedSearchParams?.selectedNextGapMax),
    machineUpperGapMin: readSingleSearchParam(resolvedSearchParams?.machineUpperGapMin),
    machineUpperGapMax: readSingleSearchParam(resolvedSearchParams?.machineUpperGapMax),
    selectedUpperGapMin: readSingleSearchParam(resolvedSearchParams?.selectedUpperGapMin),
    selectedUpperGapMax: readSingleSearchParam(resolvedSearchParams?.selectedUpperGapMax),
    rankRequired: readMultiSearchParam(resolvedSearchParams?.rankRequired),
    machineRankRequired: readMultiSearchParam(resolvedSearchParams?.machineRankRequired),
    selectedRankRequired: readMultiSearchParam(resolvedSearchParams?.selectedRankRequired),
    scoreRequired: readMultiSearchParam(resolvedSearchParams?.scoreRequired),
    machineEvaluationScoreRequired: readMultiSearchParam(
      resolvedSearchParams?.machineEvaluationScoreRequired,
    ),
    machineEvaluationRankRequired: readMultiSearchParam(
      resolvedSearchParams?.machineEvaluationRankRequired,
    ),
    selectedMachineEvaluationRankRequired: readMultiSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationRankRequired,
    ),
    machineEvaluationNextGapRequired: readMultiSearchParam(
      resolvedSearchParams?.machineEvaluationNextGapRequired,
    ),
    selectedMachineEvaluationNextGapRequired: readMultiSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationNextGapRequired,
    ),
    machineEvaluationUpperGapRequired: readMultiSearchParam(
      resolvedSearchParams?.machineEvaluationUpperGapRequired,
    ),
    selectedMachineEvaluationUpperGapRequired: readMultiSearchParam(
      resolvedSearchParams?.selectedMachineEvaluationUpperGapRequired,
    ),
    nextGapRequired: readMultiSearchParam(resolvedSearchParams?.nextGapRequired),
    upperGapRequired: readMultiSearchParam(resolvedSearchParams?.upperGapRequired),
    machineNextGapRequired: readMultiSearchParam(resolvedSearchParams?.machineNextGapRequired),
    selectedNextGapRequired: readMultiSearchParam(resolvedSearchParams?.selectedNextGapRequired),
    machineUpperGapRequired: readMultiSearchParam(resolvedSearchParams?.machineUpperGapRequired),
    selectedUpperGapRequired: readMultiSearchParam(resolvedSearchParams?.selectedUpperGapRequired),
    dailySelectionMode: readMultiSearchParam(resolvedSearchParams?.dailySelectionMode),
    eventTouched: readSingleSearchParam(resolvedSearchParams?.backtestEventTouched) === "1",
    dayTails: readMultiSearchParam(resolvedSearchParams?.backtestDayTail),
    zoro: readSingleSearchParam(resolvedSearchParams?.backtestZoro) === "1",
    weekdays: readMultiSearchParam(resolvedSearchParams?.backtestWeekday),
    monthDays: readMultiSearchParam(resolvedSearchParams?.backtestMonthDay),
  };

  let detail;

  try {
    detail = resultRequested
      ? await getHuntScoreAnalysisPageDetail(
          storeId,
          "",
          20,
          requestedBacktestOptions,
          huntScoreLogicKey,
        )
      : await getHuntScoreInitialPageDetail(storeId, requestedBacktestOptions, huntScoreLogicKey);
  } catch (error) {
    return (
      <main className="pageStack">
        <Breadcrumbs
          items={[
            { label: "店舗一覧", href: "/" },
            { label: "店舗ページ", href: `/stores/${storeId}` },
            { label: "バックテスト" },
          ]}
        />
        <section className="statusPanel">
          <h2>バックテストを読み込めませんでした</h2>
          <p>{error instanceof Error ? error.message : "設定を確認してください。"}</p>
        </section>
      </main>
    );
  }

  if (!detail) {
    notFound();
  }

  const backtestFallbackNotice = resultRequested && detail.backtest.usedFallbackRange
    ? "期間指定が空欄だったため、直近日数の期間を日付範囲へ仮で入れています。"
    : "";
  const hasAnyBacktestMachines =
    (detail.backtest.allMachineOptions?.length ?? 0) > 0 ||
    detail.backtest.machineOptions.length > 0;
  const backtestFormStateKey = JSON.stringify({
    periodMode: detail.backtest.periodMode,
    recentDays: detail.backtest.recentDays,
    startDate: detail.backtest.startDate ?? "",
    endDate: detail.backtest.endDate ?? "",
    dayTails: detail.backtest.eventFilters.dayTails,
    zoro: detail.backtest.eventFilters.zoro,
    weekdays: detail.backtest.eventFilters.weekdays,
    monthDays: detail.backtest.eventFilters.monthDays,
    machineNames: detail.backtest.selectedMachineNames,
    huntScoreLogicKeys: detail.backtest.huntScoreLogicKeys,
    logicConditionMode: detail.backtest.logicConditionMode,
    machineEvaluationBacktestMode: detail.backtest.machineEvaluationBacktestMode,
    beamHikariNeoSpatialSelectionEnabled:
      detail.backtest.beamHikariNeoSpatialSelectionEnabled,
    combineAimJuggler: detail.backtest.combineAimJuggler,
    combineHanabi: detail.backtest.combineHanabi,
    dailySelectionMode: detail.backtest.dailySelectionMode,
    rankMin: detail.backtest.rankMin ?? "",
    rankMax: detail.backtest.rankMax ?? "",
    machineRankMin: detail.backtest.machineRankMin ?? "",
    machineRankMax: detail.backtest.machineRankMax ?? "",
    selectedRankMin: detail.backtest.selectedRankMin ?? "",
    selectedRankMax: detail.backtest.selectedRankMax ?? "",
    scoreMin: detail.backtest.scoreMin ?? "",
    scoreMax: detail.backtest.scoreMax ?? "",
    machineEvaluationScoreMin: detail.backtest.machineEvaluationScoreMin ?? "",
    machineEvaluationScoreMax: detail.backtest.machineEvaluationScoreMax ?? "",
    machineEvaluationRankMin: detail.backtest.machineEvaluationRankMin ?? "",
    machineEvaluationRankMax: detail.backtest.machineEvaluationRankMax ?? "",
    selectedMachineEvaluationRankMin:
      detail.backtest.selectedMachineEvaluationRankMin ?? "",
    selectedMachineEvaluationRankMax:
      detail.backtest.selectedMachineEvaluationRankMax ?? "",
    machineEvaluationNextGapMin: detail.backtest.machineEvaluationNextGapMin ?? "",
    machineEvaluationNextGapMax: detail.backtest.machineEvaluationNextGapMax ?? "",
    selectedMachineEvaluationNextGapMin:
      detail.backtest.selectedMachineEvaluationNextGapMin ?? "",
    selectedMachineEvaluationNextGapMax:
      detail.backtest.selectedMachineEvaluationNextGapMax ?? "",
    machineEvaluationUpperGapMin: detail.backtest.machineEvaluationUpperGapMin ?? "",
    machineEvaluationUpperGapMax: detail.backtest.machineEvaluationUpperGapMax ?? "",
    selectedMachineEvaluationUpperGapMin:
      detail.backtest.selectedMachineEvaluationUpperGapMin ?? "",
    selectedMachineEvaluationUpperGapMax:
      detail.backtest.selectedMachineEvaluationUpperGapMax ?? "",
    machineNextGapMin: detail.backtest.machineNextGapMin ?? "",
    machineNextGapMax: detail.backtest.machineNextGapMax ?? "",
    selectedNextGapMin: detail.backtest.selectedNextGapMin ?? "",
    selectedNextGapMax: detail.backtest.selectedNextGapMax ?? "",
    machineUpperGapMin: detail.backtest.machineUpperGapMin ?? "",
    machineUpperGapMax: detail.backtest.machineUpperGapMax ?? "",
    selectedUpperGapMin: detail.backtest.selectedUpperGapMin ?? "",
    selectedUpperGapMax: detail.backtest.selectedUpperGapMax ?? "",
    rankRequired: detail.backtest.rankRequired,
    machineRankRequired: detail.backtest.machineRankRequired,
    selectedRankRequired: detail.backtest.selectedRankRequired,
    scoreRequired: detail.backtest.scoreRequired,
    machineEvaluationScoreRequired: detail.backtest.machineEvaluationScoreRequired,
    machineEvaluationRankRequired: detail.backtest.machineEvaluationRankRequired,
    selectedMachineEvaluationRankRequired:
      detail.backtest.selectedMachineEvaluationRankRequired,
    machineEvaluationNextGapRequired: detail.backtest.machineEvaluationNextGapRequired,
    selectedMachineEvaluationNextGapRequired:
      detail.backtest.selectedMachineEvaluationNextGapRequired,
    machineEvaluationUpperGapRequired: detail.backtest.machineEvaluationUpperGapRequired,
    selectedMachineEvaluationUpperGapRequired:
      detail.backtest.selectedMachineEvaluationUpperGapRequired,
    machineNextGapRequired: detail.backtest.machineNextGapRequired,
    selectedNextGapRequired: detail.backtest.selectedNextGapRequired,
    machineUpperGapRequired: detail.backtest.machineUpperGapRequired,
    selectedUpperGapRequired: detail.backtest.selectedUpperGapRequired,
    scoreDifferenceMode: detail.backtest.scoreDifferenceMode,
    differenceMode: detail.backtest.differenceMode,
    settingEstimateMode: detail.backtest.settingEstimateMode,
    settingDistribution: detail.backtest.settingDistribution,
    rankScope: detail.backtest.rankScope,
  });
  const huntScoreLogicOptions = listHuntScoreLogicOptions();
  const logicConditionMode = detail.backtest.logicConditionMode === "and" ? "and" : "sum";
  const numericConditionsDisabled =
    detail.backtest.machineEvaluationBacktestMode === MACHINE_EVALUATION_BACKTEST_MODE_MACHINE;

  return (
    <main className="pageStack">
      <HuntBacktestFormStateSync
        storeId={detail.store.id}
        formId={HUNT_BACKTEST_FORM_ID}
        formStateKey={backtestFormStateKey}
        defaultLogicKey={getDefaultHuntScoreLogicKey(detail.store.storeName)}
      />
      <HuntBacktestAdoptionModeControl formId={HUNT_BACKTEST_FORM_ID} />
      <Breadcrumbs
        items={[
          { label: "店舗一覧", href: "/" },
          { label: detail.store.storeName, href: `/stores/${detail.store.id}` },
          { label: "バックテスト" },
        ]}
      />

      <section className="heroPanel">
        <div className="heroCopy">
          <h1 className="pageTitle pageTitleCompact">バックテスト</h1>
          <div className="storeContextLine">
            <StoreFavoriteButton
              store={{ id: detail.store.id, storeName: detail.store.storeName }}
              compact
            />
            <Link href={`/stores/${detail.store.id}`} className="storeContextLink">
              {detail.store.storeName}
            </Link>
          </div>
          <div className="heroLinks simpleHeroLinks">
            <Link href={`/stores/${detail.store.id}`} className="externalLink">
              店舗ページへ戻る
            </Link>
            <Link href={`/stores/${detail.store.id}/hunt-analysis`} className="externalLink">
              狙い度ランキングを見る
            </Link>
            {detail.store.storeUrl ? (
              <a href={detail.store.storeUrl} target="_blank" rel="noreferrer" className="externalLink">
                店舗ページを開く
              </a>
            ) : null}
          </div>
          {detail.store.storeName === "ビームヒカリ" ? (
            <p className="dataSourceLabel">
              ネオアイム空間選定:{" "}
              {detail.backtest.beamHikariNeoSpatialSelectionEnabled ? "使用" : "不使用"}
            </p>
          ) : null}
          <HuntScoreLogicMultiSelect
            selectedLogicKeys={detail.backtest.huntScoreLogicKeys}
            options={huntScoreLogicOptions}
            formId={HUNT_BACKTEST_FORM_ID}
          />
        </div>
      </section>

      {hasAnyBacktestMachines ? (
        <>
          <section className="filterPanel">
            <div>
              <p className="sectionLabel">翌営業日バックテスト</p>
            </div>
            <NativeGetForm
              key={backtestFormStateKey}
              id={HUNT_BACKTEST_FORM_ID}
              action={`/stores/${detail.store.id}/hunt-backtest`}
              className="backtestForm"
            >
              <input type="hidden" name="show" value="1" />
              <input type="hidden" name="backtestEventTouched" value="1" />

              <div className="filterConditionBox">
                <p className="filterConditionBoxTitle">期間指定</p>
                <div className="periodConditionRow">
                  <div className="periodModeGroup">
                    <p className="filterControlLabel">指定方法</p>
                    <div className="metricToggleRow">
                      <label
                        className={`metricToggleChip ${
                          detail.backtest.periodMode === "recent" ? "metricToggleChipActive" : ""
                        }`}
                      >
                        <input
                          type="radio"
                          name="periodMode"
                          value="recent"
                          defaultChecked={detail.backtest.periodMode === "recent"}
                        />
                        <span>直近日数</span>
                      </label>
                      <label
                        className={`metricToggleChip ${
                          detail.backtest.periodMode === "range" ? "metricToggleChipActive" : ""
                        }`}
                      >
                        <input
                          type="radio"
                          name="periodMode"
                          value="range"
                          defaultChecked={detail.backtest.periodMode === "range"}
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
                        defaultValue={detail.backtest.recentDays}
                        className="storeReserveInput"
                      />
                    </label>
                    <label className="storeReserveField backtestField">
                      <span>開始日</span>
                      <input
                        type="date"
                        name="startDate"
                        defaultValue={detail.backtest.startDate ?? ""}
                        className="storeReserveInput"
                      />
                    </label>
                    <label className="storeReserveField backtestField">
                      <span>終了日</span>
                      <input
                        type="date"
                        name="endDate"
                        defaultValue={detail.backtest.endDate ?? ""}
                        className="storeReserveInput"
                      />
                    </label>
                  </div>
                </div>
              </div>

              <div className="filterConditionBox">
                <p className="filterConditionBoxTitle">特定日指定</p>
                <SpecialDayFilterSettings
                  storeId={detail.store.id}
                  dayTailOptions={DAY_TAIL_OPTIONS}
                  weekdayOptions={WEEKDAY_OPTIONS}
                  selectedDayTails={detail.backtest.eventFilters.dayTails}
                  selectedMonthDays={detail.backtest.eventFilters.monthDays}
                  selectedWeekdays={detail.backtest.eventFilters.weekdays}
                  zoro={detail.backtest.eventFilters.zoro}
                  preferInitialValues={requestedBacktestOptions.eventTouched}
                />
              </div>

              <HuntBacktestMachineSelector
                formId={HUNT_BACKTEST_FORM_ID}
                allMachineOptions={
                  detail.backtest.allMachineOptions?.length > 0
                    ? detail.backtest.allMachineOptions
                    : detail.backtest.machineOptions
                }
                storeLatestDate={detail.backtest.storeLatestDate}
                initialPeriodMode={detail.backtest.periodMode}
                initialStartDate={detail.backtest.startDate ?? ""}
                initialEndDate={detail.backtest.endDate ?? ""}
                initialSelectedMachineNames={detail.backtest.selectedMachineNames}
                initialCombineAimJuggler={detail.backtest.combineAimJuggler}
                initialCombineHanabi={detail.backtest.combineHanabi}
                enableSlotCountSelection
                includeMachineTouchedInput
              />

              <div className="huntConditionRows">
                <div className="commonConditionPanel">
                  <p className="scopedConditionColumnTitle">共通条件</p>
                  <div className="commonConditionGrid">
                    <div className="commonConditionMode">
                      <p className="commonConditionSubLabel">狙い度計算の差枚基準</p>
                      <ScoreDifferenceModeOptions value={detail.backtest.scoreDifferenceMode} />
                    </div>
                    <div className="commonConditionMode">
                      <p className="commonConditionSubLabel">設定分布を表示</p>
                      <SettingDistributionOptions value={detail.backtest.settingDistribution} />
                    </div>
                    <div className="commonConditionMode">
                      <p className="commonConditionSubLabel">複数ロジック判定</p>
                      <div className="metricToggleRow commonConditionModeOptions">
                        <label
                          className={`metricToggleChip ${
                            logicConditionMode === "sum" ? "metricToggleChipActive" : ""
                          }`}
                        >
                          <input
                            type="radio"
                            name="logicConditionMode"
                            value="sum"
                            defaultChecked={logicConditionMode === "sum"}
                          />
                          <span>合計点</span>
                        </label>
                        <label
                          className={`metricToggleChip ${
                            logicConditionMode === "and" ? "metricToggleChipActive" : ""
                          }`}
                        >
                          <input
                            type="radio"
                            name="logicConditionMode"
                            value="and"
                            defaultChecked={logicConditionMode === "and"}
                          />
                          <span>各ロジックAND</span>
                        </label>
                      </div>
                    </div>
                    <div className="commonConditionMode">
                      <p className="commonConditionSubLabel">設定推定基準</p>
                      <SettingEstimateModeOptions value={detail.backtest.settingEstimateMode} />
                    </div>
                    <div className="commonConditionMode">
                      <p className="commonConditionSubLabel">機種別採用条件</p>
                      <MachineEvaluationBacktestModeOptions
                        value={detail.backtest.machineEvaluationBacktestMode}
                      />
                    </div>
                    {detail.store.storeName === "ビームヒカリ" ? (
                      <div className="commonConditionMode">
                        <p className="commonConditionSubLabel">ネオアイム空間選定</p>
                        <div className="metricToggleRow commonConditionModeOptions">
                          <label className="metricToggleChip">
                            <input
                              type="checkbox"
                              name="beamHikariNeoSpatialSelection"
                              value="on"
                              defaultChecked={
                                detail.backtest.beamHikariNeoSpatialSelectionEnabled
                              }
                            />
                            <span>使用する</span>
                          </label>
                        </div>
                      </div>
                    ) : null}
                  </div>
                </div>
                <fieldset
                  className="backtestNumericConditionSet"
                  data-backtest-numeric-condition-panel="1"
                  disabled={numericConditionsDisabled}
                  aria-disabled={numericConditionsDisabled ? "true" : "false"}
                >
                  <div className="scopedConditionColumns">
                    <div className="scopedConditionColumn">
                      <p className="scopedConditionColumnTitle">狙い度</p>
                      <ScopedConditionRow
                        label="点数"
                        minName="scoreMin"
                        maxName="scoreMax"
                        requiredName="scoreRequired"
                        minValue={detail.backtest.scoreMin}
                        maxValue={detail.backtest.scoreMax}
                        requiredValue={detail.backtest.scoreRequired}
                        inputMax={detail.backtest.scoreMaxLimit}
                      />
                    </div>
                    <div className="scopedConditionColumn">
                      <p className="scopedConditionColumnTitle">機種別</p>
                      <ScopedConditionRow
                        label="点数"
                        minName="machineEvaluationScoreMin"
                        maxName="machineEvaluationScoreMax"
                        requiredName="machineEvaluationScoreRequired"
                        minValue={detail.backtest.machineEvaluationScoreMin}
                        maxValue={detail.backtest.machineEvaluationScoreMax}
                        requiredValue={detail.backtest.machineEvaluationScoreRequired}
                        inputMax="100"
                      />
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
                        minValue={detail.backtest.machineRankMin}
                        maxValue={detail.backtest.machineRankMax}
                        requiredValue={detail.backtest.machineRankRequired}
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
                        minValue={detail.backtest.machineUpperGapMin}
                        maxValue={detail.backtest.machineUpperGapMax}
                        requiredValue={detail.backtest.machineUpperGapRequired}
                      />
                      <ScopedConditionRow
                        label="下差(同)"
                        minName="machineNextGapMin"
                        maxName="machineNextGapMax"
                        requiredName="machineNextGapRequired"
                        minValue={detail.backtest.machineNextGapMin}
                        maxValue={detail.backtest.machineNextGapMax}
                        requiredValue={detail.backtest.machineNextGapRequired}
                      />
                    </div>
                    <div className="scopedConditionColumn">
                      <p className="scopedConditionColumnTitle">同一機種内(機種別)</p>
                      <ScopedConditionRow
                        label="順位"
                        minName="machineEvaluationRankMin"
                        maxName="machineEvaluationRankMax"
                        requiredName="machineEvaluationRankRequired"
                        minValue={detail.backtest.machineEvaluationRankMin}
                        maxValue={detail.backtest.machineEvaluationRankMax}
                        requiredValue={detail.backtest.machineEvaluationRankRequired}
                        minLabel="開始"
                        maxLabel="終了"
                        inputMin="1"
                        inputMax={undefined}
                        inputStep={undefined}
                      />
                      <ScopedConditionRow
                        label="上差(同)"
                        minName="machineEvaluationUpperGapMin"
                        maxName="machineEvaluationUpperGapMax"
                        requiredName="machineEvaluationUpperGapRequired"
                        minValue={detail.backtest.machineEvaluationUpperGapMin}
                        maxValue={detail.backtest.machineEvaluationUpperGapMax}
                        requiredValue={detail.backtest.machineEvaluationUpperGapRequired}
                      />
                      <ScopedConditionRow
                        label="下差(同)"
                        minName="machineEvaluationNextGapMin"
                        maxName="machineEvaluationNextGapMax"
                        requiredName="machineEvaluationNextGapRequired"
                        minValue={detail.backtest.machineEvaluationNextGapMin}
                        maxValue={detail.backtest.machineEvaluationNextGapMax}
                        requiredValue={detail.backtest.machineEvaluationNextGapRequired}
                      />
                    </div>
                  </div>
                  <div className="scopedConditionColumns">
                    <div className="scopedConditionColumn">
                      <p className="scopedConditionColumnTitle">選択機種内</p>
                      <ScopedConditionRow
                        label="順位"
                        minName="selectedRankMin"
                        maxName="selectedRankMax"
                        requiredName="selectedRankRequired"
                        minValue={detail.backtest.selectedRankMin}
                        maxValue={detail.backtest.selectedRankMax}
                        requiredValue={detail.backtest.selectedRankRequired}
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
                        minValue={detail.backtest.selectedUpperGapMin}
                        maxValue={detail.backtest.selectedUpperGapMax}
                        requiredValue={detail.backtest.selectedUpperGapRequired}
                      />
                      <ScopedConditionRow
                        label="下差(全)"
                        minName="selectedNextGapMin"
                        maxName="selectedNextGapMax"
                        requiredName="selectedNextGapRequired"
                        minValue={detail.backtest.selectedNextGapMin}
                        maxValue={detail.backtest.selectedNextGapMax}
                        requiredValue={detail.backtest.selectedNextGapRequired}
                      />
                    </div>
                    <div className="scopedConditionColumn">
                      <p className="scopedConditionColumnTitle">選択機種内(機種別)</p>
                      <ScopedConditionRow
                        label="順位"
                        minName="selectedMachineEvaluationRankMin"
                        maxName="selectedMachineEvaluationRankMax"
                        requiredName="selectedMachineEvaluationRankRequired"
                        minValue={detail.backtest.selectedMachineEvaluationRankMin}
                        maxValue={detail.backtest.selectedMachineEvaluationRankMax}
                        requiredValue={detail.backtest.selectedMachineEvaluationRankRequired}
                        minLabel="開始"
                        maxLabel="終了"
                        inputMin="1"
                        inputMax={undefined}
                        inputStep={undefined}
                      />
                      <ScopedConditionRow
                        label="上差(全)"
                        minName="selectedMachineEvaluationUpperGapMin"
                        maxName="selectedMachineEvaluationUpperGapMax"
                        requiredName="selectedMachineEvaluationUpperGapRequired"
                        minValue={detail.backtest.selectedMachineEvaluationUpperGapMin}
                        maxValue={detail.backtest.selectedMachineEvaluationUpperGapMax}
                        requiredValue={detail.backtest.selectedMachineEvaluationUpperGapRequired}
                      />
                      <ScopedConditionRow
                        label="下差(全)"
                        minName="selectedMachineEvaluationNextGapMin"
                        maxName="selectedMachineEvaluationNextGapMax"
                        requiredName="selectedMachineEvaluationNextGapRequired"
                        minValue={detail.backtest.selectedMachineEvaluationNextGapMin}
                        maxValue={detail.backtest.selectedMachineEvaluationNextGapMax}
                        requiredValue={detail.backtest.selectedMachineEvaluationNextGapRequired}
                      />
                    </div>
                  </div>
                </fieldset>
              </div>

              <div className="backtestBlock">
                <p className="filterControlLabel">実績差枚の集計基準</p>
                <div className="metricToggleRow">
                  <label
                    className={`metricToggleChip ${
                      detail.backtest.differenceMode === "bonus" ? "metricToggleChipActive" : ""
                    }`}
                  >
                    <input
                      type="radio"
                      name="differenceMode"
                      value="bonus"
                      defaultChecked={detail.backtest.differenceMode === "bonus"}
                    />
                    <span>設定1基準</span>
                  </label>
                  <label
                    className={`metricToggleChip ${
                      detail.backtest.differenceMode === "estimated"
                        ? "metricToggleChipActive"
                        : ""
                    }`}
                  >
                    <input
                      type="radio"
                      name="differenceMode"
                      value="estimated"
                      defaultChecked={detail.backtest.differenceMode === "estimated"}
                    />
                    <span>推定設定基準</span>
                  </label>
                  <label
                    className={`metricToggleChip ${
                      detail.backtest.differenceMode === "minrepo" ? "metricToggleChipActive" : ""
                    }`}
                  >
                    <input
                      type="radio"
                      name="differenceMode"
                      value="minrepo"
                      defaultChecked={detail.backtest.differenceMode === "minrepo"}
                    />
                    <span>みんレポ基準</span>
                  </label>
                </div>
              </div>

              <div className="backtestBlock">
                <p className="filterControlLabel">選抜方法</p>
                <div className="metricToggleRow">
                  <input type="hidden" name="dailySelectionMode" value="" />
                  <label
                    className={`metricToggleChip ${
                      detail.backtest.dailySelectionMode === "machineTopNextGap"
                        ? "metricToggleChipActive"
                        : ""
                    }`}
                  >
                    <input
                      type="checkbox"
                      name="dailySelectionMode"
                      value="machineTopNextGap"
                      defaultChecked={detail.backtest.dailySelectionMode === "machineTopNextGap"}
                    />
                    <span>各機種1位から機種内下位境界差1位を1台選抜</span>
                  </label>
                </div>
              </div>

              <div className="backtestButtonRow">
                <button type="submit" className="storeReserveButton backtestPrimaryButton">
                  バックテストを実行
                </button>
              </div>
            </NativeGetForm>
          </section>

          <ResultUrlTools active={resultRequested} />

          <HuntBacktestResultsSection
            storeId={detail.store.id}
            formId={HUNT_BACKTEST_FORM_ID}
            resultRequested={resultRequested}
            initialRankingDateCount={detail.rankingDates.length}
            initialBacktest={detail.backtest}
            initialFallbackNotice={backtestFallbackNotice}
            packedSnapshots={detail.packedBacktestSnapshots ?? null}
            loadedScope={detail.loadedBacktestScope ?? null}
          />
        </>
      ) : (
        <section className="statusPanel">
          <h2>バックテストを作れる日付がまだありません</h2>
          <p>対象機種の保存済みデータが増えると、ここで条件ごとの結果を確認できます。</p>
        </section>
      )}
    </main>
  );
}
