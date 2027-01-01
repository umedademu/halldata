"use client";

import { useState } from "react";

import {
  classifyJugglerRbTone,
  extractPrimaryRbMetric,
  hasMechanicalPayoutMetric,
  isJugglerReportLabel,
  resolveMachineReportGrade,
  stripDiffAndWinRateFromTableText,
} from "../lib/store-reports/format-helpers";

function buildDetailTabs(report) {
  const eventLabel =
    report?.eventDayTabLabel || report?.eventDaySection?.tabLabel || "特定日";
  const specialSections = Array.isArray(report?.specialDaySections)
    ? report.specialDaySections
    : [];
  const normalLabel =
    report?.normalDayTabLabel || report?.normalDaySection?.tabLabel || "通常日";
  const verificationLabel =
    report?.verificationTabLabel ||
    report?.verificationSection?.tabLabel ||
    "特定日裏取り・特性・注意点";

  return [
    { key: "event", label: eventLabel },
    ...specialSections.map((section, index) => ({
      key: section?.key || `special-${index + 1}`,
      label: section?.tabLabel || section?.title || `特化日${index + 1}`,
    })),
    { key: "normal", label: normalLabel },
    { key: "verification", label: verificationLabel },
    { key: "all", label: "すべて表示" },
  ];
}

function parsePayoutNumber(payoutText) {
  const match = String(payoutText ?? "")
    .trim()
    .match(/^(-?\d+(?:\.\d+)?)%$/);
  return match ? Number(match[1]) : Number.NaN;
}

function getPayoutClassName(payoutText) {
  const value = parsePayoutNumber(payoutText);
  if (!Number.isFinite(value)) {
    return "storeReportMetricNeutral";
  }
  if (value >= 102) {
    return "storeReportMetricStrong";
  }
  if (value >= 100.5) {
    return "storeReportMetricPositive";
  }
  if (value < 99.5) {
    return "storeReportMetricNegative";
  }
  return "storeReportMetricNeutral";
}

function getPillToneClass(tone) {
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

function getRbBadgeClassName(rbText) {
  const tone = classifyJugglerRbTone(rbText);
  if (tone === "strong") {
    return "storeReportRbStrong";
  }
  if (tone === "positive") {
    return "storeReportRbPositive";
  }
  if (tone === "negative") {
    return "storeReportRbNegative";
  }
  return "storeReportRbNeutral";
}

function formatPairedRankColumnLabel(label, hasRank2) {
  const text = String(label ?? "");
  if (!hasRank2 || !text || /1位[／/]2位/.test(text)) {
    return text;
  }
  if (/狙い台1位/.test(text)) {
    return text.replace(/狙い台1位/g, "狙い台1位／2位");
  }
  if (/1位/.test(text)) {
    return text.replace(/1位/g, "1位／2位");
  }
  return text;
}

function MetricContent({
  payout,
  samples,
  detail,
  subNote = "",
  highlightSmallSample = false,
  emphasizeRb = false,
  rankTag = "",
  rankTagTone = "first",
}) {
  const extracted = emphasizeRb
    ? extractPrimaryRbMetric(detail, { payout })
    : { rbText: "", remainingDetail: detail };
  const preserveDetailWinRate = !hasMechanicalPayoutMetric(payout, detail);
  const cleanedDetail = stripDiffAndWinRateFromTableText(extracted.remainingDetail, {
    preserveWinRate: preserveDetailWinRate,
    unwrapOuterParens: true,
  });
  const cleanedSubNote = subNote
    ? stripDiffAndWinRateFromTableText(subNote, {
        preserveWinRate: !hasMechanicalPayoutMetric(payout, subNote),
      })
    : "";
  const isRank2SmallSample =
    Boolean(highlightSmallSample) || /少数参考|単日参考/.test(String(samples ?? ""));

  return (
    <div
      className={
        extracted.rbText
          ? "storeReportMetricCell storeReportMetricCellWithRb"
          : "storeReportMetricCell"
      }
    >
      <div className="storeReportMetricHead">
        {rankTag ? (
          <span
            className={`storeReportRankTag ${
              rankTagTone === "second" ? "storeReportRankTagSecond" : "storeReportRankTagFirst"
            }`}
          >
            {rankTag}
          </span>
        ) : null}
        <span className={`storeReportMetricValue ${getPayoutClassName(payout)}`}>{payout}</span>
        {extracted.rbText ? (
          <span className={`storeReportRbValue ${getRbBadgeClassName(extracted.rbText)}`}>
            {extracted.rbText}
          </span>
        ) : null}
        {samples ? (
          <span
            className={
              isRank2SmallSample && rankTagTone === "second"
                ? "storeReportMetricSample storeReportMetricSampleWarning"
                : "storeReportMetricSample"
            }
          >
            {samples}
          </span>
        ) : null}
      </div>
      {cleanedDetail ? <p className="storeReportMetricDetail">{cleanedDetail}</p> : null}
      {cleanedSubNote ? (
        <p
          className={
            highlightSmallSample
              ? "storeReportMetricSubNote storeReportMetricSubNoteWarning"
              : "storeReportMetricSubNote"
          }
        >
          {cleanedSubNote}
        </p>
      ) : null}
    </div>
  );
}

function MetricCell({
  payout,
  samples,
  detail,
  subNote = "",
  highlightSmallSample = false,
  emphasizeRb = false,
  rank2 = null,
}) {
  if (!rank2) {
    return (
      <MetricContent
        payout={payout}
        samples={samples}
        detail={detail}
        subNote={subNote}
        highlightSmallSample={highlightSmallSample}
        emphasizeRb={emphasizeRb}
      />
    );
  }

  return (
    <div className="storeReportMetricPair">
      <div className="storeReportMetricRankBlock">
        <MetricContent
          payout={payout}
          samples={samples}
          detail={detail}
          subNote={subNote}
          highlightSmallSample={highlightSmallSample}
          emphasizeRb={emphasizeRb}
          rankTag="1位"
          rankTagTone="first"
        />
      </div>
      <div className="storeReportMetricRankBlock storeReportMetricRankBlockSecond">
        <MetricContent
          payout={rank2.payout}
          samples={rank2.samples}
          detail={rank2.detail}
          highlightSmallSample={Boolean(rank2.smallSample)}
          emphasizeRb={emphasizeRb}
          rankTag="2位"
          rankTagTone="second"
        />
      </div>
    </div>
  );
}

function JugglerAuditCell({ text }) {
  const source = String(text ?? "").trim();
  const payoutWithParen = source.match(/^(-?\d+(?:\.\d+)?%)（([^）]+)）$/);
  if (payoutWithParen) {
    const [, payoutText, innerText] = payoutWithParen;
    const extracted = extractPrimaryRbMetric(innerText);
    const cleanedRemaining = stripDiffAndWinRateFromTableText(extracted.remainingDetail, {
      preserveWinRate: false,
      unwrapOuterParens: true,
    });
    if (extracted.rbText) {
      return (
        <div className="storeReportMetricCell storeReportMetricCellWithRb">
          <div className="storeReportMetricHead">
            <span className={`storeReportMetricValue ${getPayoutClassName(payoutText)}`}>
              {payoutText}
            </span>
            <span className={`storeReportRbValue ${getRbBadgeClassName(extracted.rbText)}`}>
              {extracted.rbText}
            </span>
          </div>
          {cleanedRemaining ? (
            <p className="storeReportMetricDetail">{cleanedRemaining}</p>
          ) : null}
        </div>
      );
    }
  }

  const standaloneRb = extractPrimaryRbMetric(source);
  if (standaloneRb.rbText && !/^(-?\d+(?:\.\d+)?%)/.test(source)) {
    const cleanedRemaining = stripDiffAndWinRateFromTableText(standaloneRb.remainingDetail, {
      preserveWinRate: !hasMechanicalPayoutMetric("", source),
      unwrapOuterParens: true,
    });
    return (
      <div className="storeReportMetricCell storeReportMetricCellWithRb">
        <div className="storeReportMetricHead">
          <span className={`storeReportRbValue ${getRbBadgeClassName(standaloneRb.rbText)}`}>
            {standaloneRb.rbText}
          </span>
        </div>
        {cleanedRemaining ? (
          <p className="storeReportMetricDetail">{cleanedRemaining}</p>
        ) : null}
      </div>
    );
  }

  return (
    <span className="storeReportTextCell">
      {stripDiffAndWinRateFromTableText(source, {
        preserveWinRate: !hasMechanicalPayoutMetric("", source),
      })}
    </span>
  );
}

function DaySectionContent({ section, showStanceColumn = false, statusBadge = "" }) {
  if (!section) {
    return null;
  }

  const categoryRows = Array.isArray(section.categoryRows) ? section.categoryRows : [];
  const machineGroups = Array.isArray(section.machineGroups) ? section.machineGroups : [];
  const hasCategoryNextRank2 = categoryRows.some((row) => Boolean(row.nextRank2));
  const hasMachineNextRank2 = machineGroups.some((group) =>
    (group.machines ?? []).some((machine) => Boolean(machine.nextRank2)),
  );
  const hasMachineRecentRank2 = machineGroups.some((group) =>
    (group.machines ?? []).some((machine) => Boolean(machine.recentRank2)),
  );
  const categoryBlockTitle = formatPairedRankColumnLabel(
    section.categoryBlockTitle || "4分野別まとめ（全台ベース vs 狙い台1位）",
    hasCategoryNextRank2,
  );
  const unitsColumnLabel = section.unitsColumnLabel || "現行台数";
  const baseColumnLabel = section.baseColumnLabel || "全台ベース";
  const nextColumnLabel = formatPairedRankColumnLabel(
    section.nextColumnLabel || "狙い台1位",
    hasCategoryNextRank2,
  );
  const recentColumnLabel = section.recentColumnLabel || "直近期間抜粋";
  const machineBlockTitle = section.machineBlockTitle || "主力機種 個別成績";
  const machineBaseColumnLabel = section.machineBaseColumnLabel || baseColumnLabel;
  const machineNextColumnLabel = formatPairedRankColumnLabel(
    section.machineNextColumnLabel || section.nextColumnLabel || "狙い台1位",
    hasMachineNextRank2,
  );
  const machineRecentColumnLabel = formatPairedRankColumnLabel(
    section.machineRecentColumnLabel || "直近期間 狙い台1位",
    hasMachineRecentRank2,
  );

  return (
    <div className="storeReportTabBody">
      <div className="storeReportSectionIntro">
        <h3 className="storeReportSubHeading">{section.title}</h3>
        <p className="storeReportSectionSubtitle">{section.subtitle}</p>
        {Array.isArray(section.highlightChips) && section.highlightChips.length > 0 ? (
          <ul className="storeReportChipList">
            {section.highlightChips.map((chip) => (
              <li key={chip} className="storeReportChip">
                {chip}
              </li>
            ))}
          </ul>
        ) : null}
      </div>

      {categoryRows.length > 0 ? (
        <div className="storeReportSubBlock">
          <h4 className="storeReportBlockTitle">{categoryBlockTitle}</h4>
          <div className="tableScroller">
            <table className="directoryTable storeReportTable">
              <thead>
                <tr>
                  <th>分野</th>
                  <th>{unitsColumnLabel}</th>
                  <th>{baseColumnLabel}</th>
                  <th>{nextColumnLabel}</th>
                  <th>{recentColumnLabel}</th>
                  <th>評価</th>
                </tr>
              </thead>
              <tbody>
                {categoryRows.map((row) => {
                  const emphasizeRb = isJugglerReportLabel(row.category);
                  return (
                    <tr
                      key={row.category}
                      className={row.isTotal ? "storeReportTotalRow" : undefined}
                    >
                      <td className="storeReportNameCell">{row.category}</td>
                      <td className="storeReportUnitsCell">{row.units}</td>
                      <td>
                        <MetricCell
                          payout={row.basePayout}
                          samples={row.baseSamples}
                          detail={row.baseDetail}
                          emphasizeRb={emphasizeRb}
                        />
                      </td>
                      <td>
                        <MetricCell
                          payout={row.nextPayout}
                          samples={row.nextSamples}
                          detail={row.nextDetail}
                          emphasizeRb={emphasizeRb}
                          rank2={row.nextRank2 ?? null}
                        />
                      </td>
                      <td className="storeReportTextCell">
                        {row.recentRank2 ? (
                          <div className="storeReportMetricPair">
                            <div className="storeReportMetricRankBlock">
                              {stripDiffAndWinRateFromTableText(row.recentDetail, {
                                preserveWinRate: !hasMechanicalPayoutMetric("", row.recentDetail),
                              })}
                            </div>
                            <div className="storeReportMetricRankBlock storeReportMetricRankBlockSecond">
                              <MetricContent
                                payout={row.recentRank2.payout}
                                samples={row.recentRank2.samples}
                                detail={row.recentRank2.detail}
                                highlightSmallSample={Boolean(row.recentRank2.smallSample)}
                                emphasizeRb={emphasizeRb}
                                rankTag="狙い台2位"
                                rankTagTone="second"
                              />
                            </div>
                          </div>
                        ) : (
                          stripDiffAndWinRateFromTableText(row.recentDetail, {
                            preserveWinRate: !hasMechanicalPayoutMetric("", row.recentDetail),
                          })
                        )}
                      </td>
                      <td className="storeReportGradeCell">
                        <span className={`storeReportPill ${getPillToneClass(row.gradeTone)}`}>
                          {row.grade}
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      ) : null}

      {machineGroups.length > 0 ? (
        <div className="storeReportSubBlock">
          <h4 className="storeReportBlockTitle">{machineBlockTitle}</h4>
          <div className="storeReportGroupStack">
            {machineGroups.map((group) => {
              const emphasizeRb = isJugglerReportLabel(group.groupTitle);
              return (
                <div key={group.groupTitle} className="storeReportMachineGroup">
                  <p className="storeReportGroupTitle">{group.groupTitle}</p>
                  <div className="tableScroller">
                    <table className="directoryTable storeReportTable storeReportMachineTable">
                      <thead>
                        <tr>
                          <th>機種名</th>
                          <th>台数</th>
                          <th>{machineBaseColumnLabel}</th>
                          <th>{machineNextColumnLabel}</th>
                          <th>{machineRecentColumnLabel}</th>
                          <th>評価</th>
                        </tr>
                      </thead>
                      <tbody>
                        {group.machines.map((machine) => {
                          const machineGrade = resolveMachineReportGrade(machine, {
                            groupTitle: group.groupTitle,
                            isNormalDay: showStanceColumn,
                            statusBadge,
                          });
                          return (
                            <tr key={machine.name}>
                              <td className="storeReportNameCell">
                                <div className="storeReportMachineNameWrap">
                                  <span className="storeReportMachineName">{machine.name}</span>
                                  {machine.note ? (
                                    <span className="storeReportMachineNote">{machine.note}</span>
                                  ) : null}
                                </div>
                              </td>
                              <td className="storeReportUnitsCell">{machine.units}</td>
                              <td>
                                <MetricCell
                                  payout={machine.basePayout}
                                  samples={machine.baseSamples}
                                  detail={machine.baseDetail}
                                  emphasizeRb={emphasizeRb}
                                />
                              </td>
                              <td>
                                <MetricCell
                                  payout={machine.nextPayout}
                                  samples={machine.nextSamples}
                                  detail={machine.nextDetail}
                                  subNote={machine.daySplit ?? ""}
                                  highlightSmallSample={Boolean(machine.hasSmallSampleWarning)}
                                  emphasizeRb={emphasizeRb}
                                  rank2={machine.nextRank2 ?? null}
                                />
                              </td>
                              <td>
                                <MetricCell
                                  payout={machine.recentPayout}
                                  samples={machine.recentSamples}
                                  detail={machine.recentDetail}
                                  emphasizeRb={emphasizeRb}
                                  rank2={machine.recentRank2 ?? null}
                                />
                              </td>
                              <td className="storeReportGradeCell">
                                <span
                                  className={`storeReportPill ${getPillToneClass(machineGrade.tone)}`}
                                >
                                  {machineGrade.grade}
                                </span>
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      ) : null}
    </div>
  );
}

function VerificationContent({ verification }) {
  if (!verification) {
    return null;
  }

  const auditTitle =
    verification.eventDayAuditTitle || "特定日裏取り（口コミ・登録日 vs 実データ）";
  const auditColumns = verification.auditColumns ?? {};
  const auditRows = Array.isArray(verification.eventDayAuditRows)
    ? verification.eventDayAuditRows
    : [];
  const habitSectionTitle =
    verification.habitSectionTitle || "店舗特有のクセ・仕掛けの実測ハイライト";
  const habitNotes = Array.isArray(verification.habitNotes)
    ? verification.habitNotes
    : Array.isArray(verification.tailRotationNotes)
      ? verification.tailRotationNotes
      : [];
  const storeTraits = Array.isArray(verification.storeTraits) ? verification.storeTraits : [];
  const cautions = Array.isArray(verification.cautions) ? verification.cautions : [];

  return (
    <div className="storeReportTabBody">
      {auditRows.length > 0 ? (
        <div className="storeReportSubBlock">
          <h3 className="storeReportSubHeading">{auditTitle}</h3>
          <div className="tableScroller">
            <table className="directoryTable storeReportTable">
              <thead>
                <tr>
                  <th>{auditColumns.label || "日区分・候補日"}</th>
                  <th>{auditColumns.overall || "全体ベース"}</th>
                  <th>{auditColumns.main || "主力機種ベース"}</th>
                  <th>{auditColumns.periodSplit || "前半 vs 後半"}</th>
                  <th>{auditColumns.jugglerRb || "ジャグラー（RB確率）"}</th>
                  <th>{auditColumns.verdict || "判定"}</th>
                </tr>
              </thead>
              <tbody>
                {auditRows.map((row) => {
                  const overallText = row.overall ?? row.all67Old ?? "—";
                  const mainText = row.main ?? row.main18All ?? "—";
                  const periodSplitText = row.periodSplit ?? row.oldVsNew ?? "—";
                  const rowHasPayout =
                    hasMechanicalPayoutMetric("", overallText) ||
                    hasMechanicalPayoutMetric("", mainText) ||
                    hasMechanicalPayoutMetric("", row.jugglerRb);
                  return (
                    <tr key={row.label}>
                      <td className="storeReportNameCell">{row.label}</td>
                      <td className="storeReportTextCell">
                        {stripDiffAndWinRateFromTableText(overallText, {
                          preserveWinRate: !rowHasPayout,
                        })}
                      </td>
                      <td className="storeReportTextCell">
                        {stripDiffAndWinRateFromTableText(mainText, {
                          preserveWinRate: !rowHasPayout,
                        })}
                      </td>
                      <td className="storeReportTextCell">
                        {stripDiffAndWinRateFromTableText(periodSplitText, {
                          preserveWinRate:
                            !rowHasPayout && !hasMechanicalPayoutMetric("", periodSplitText),
                        })}
                      </td>
                      <td>
                        <JugglerAuditCell text={row.jugglerRb} />
                      </td>
                      <td className="storeReportGradeCell">
                        <span className={`storeReportPill ${getPillToneClass(row.verdictTone)}`}>
                          {row.verdict}
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      ) : null}

      {habitNotes.length > 0 ? (
        <div className="storeReportSubBlock">
          <h3 className="storeReportSubHeading">{habitSectionTitle}</h3>
          <ul className="storeReportBulletList">
            {habitNotes.map((item) => (
              <li key={item}>{item}</li>
            ))}
          </ul>
        </div>
      ) : null}

      {storeTraits.length > 0 ? (
        <div className="storeReportSubBlock">
          <h3 className="storeReportSubHeading">4つの店舗特性の判定</h3>
          <div className="storeReportTraitGrid">
            {storeTraits.map((trait) => (
              <article key={trait.title} className="storeReportTraitCard">
                <h4>{trait.title}</h4>
                <p>{trait.body}</p>
              </article>
            ))}
          </div>
        </div>
      ) : null}

      {cautions.length > 0 ? (
        <div className="storeReportSubBlock">
          <h3 className="storeReportSubHeading">運用・データ品質上の注意点</h3>
          <ul className="storeReportBulletList">
            {cautions.map((item) => (
              <li key={item}>{item}</li>
            ))}
          </ul>
        </div>
      ) : null}
    </div>
  );
}

export function StoreInvestigationReport({ report }) {
  const [activeTab, setActiveTab] = useState("event");

  if (!report) {
    return null;
  }

  const detailTabs = buildDetailTabs(report);
  const specialSections = Array.isArray(report.specialDaySections)
    ? report.specialDaySections
    : [];
  const activeSpecialSection =
    specialSections.find(
      (section, index) => (section?.key || `special-${index + 1}`) === activeTab,
    ) ?? null;
  const detailPanelTitle =
    report.detailPanelTitle || "特定日・通常日 主力機種別成績と検証詳細";

  return (
    <>
      <section className="tablePanel storeReportPanel" aria-label={`${report.storeName}の調査サマリー`}>
        <div className="tablePanelHeader">
          <div>
            <p className="sectionLabel">要点まとめ</p>
            <h2 className="tablePanelTitle">調査サマリー</h2>
          </div>
        </div>

        <div className="storeReportCardGrid">
          {report.quickCards.map((card) => (
            <article key={card.id} className="storeReportSummaryCard">
              <p className="storeReportCardEyebrow">{card.eyebrow}</p>
              <h3 className="storeReportCardHeadline">{card.headline}</h3>
              <p className="storeReportCardHighlight">{card.highlight}</p>
              <ul className="storeReportCardBullets">
                {card.bullets.map((bullet) => (
                  <li key={bullet}>{bullet}</li>
                ))}
              </ul>
            </article>
          ))}
        </div>

        {report.logicStatusNotice ? (
          <p className="storeReportNotice">{report.logicStatusNotice}</p>
        ) : null}
      </section>

      <section className="tablePanel storeReportPanel" aria-label={`${report.storeName}の詳しい調査結果`}>
        <div className="tablePanelHeader">
          <div>
            <p className="sectionLabel">詳細データ</p>
            <h2 className="tablePanelTitle">{detailPanelTitle}</h2>
          </div>
        </div>

        <div className="storeReportTabs" role="tablist" aria-label="調査レポート詳細の切り替え">
          {detailTabs.map((tab) => {
            const isSelected = activeTab === tab.key;
            return (
              <button
                key={tab.key}
                type="button"
                role="tab"
                aria-selected={isSelected}
                className={
                  isSelected
                    ? "storeReportTabButton storeReportTabButtonActive"
                    : "storeReportTabButton"
                }
                onClick={() => setActiveTab(tab.key)}
              >
                {tab.label}
              </button>
            );
          })}
        </div>

        <div role="tabpanel">
          {activeTab === "event" ? (
            <DaySectionContent
              section={report.eventDaySection}
              statusBadge={report.statusBadge}
            />
          ) : activeSpecialSection ? (
            <DaySectionContent
              section={activeSpecialSection}
              statusBadge={report.statusBadge}
            />
          ) : activeTab === "normal" ? (
            <DaySectionContent
              section={report.normalDaySection}
              showStanceColumn
              statusBadge={report.statusBadge}
            />
          ) : activeTab === "verification" ? (
            <VerificationContent verification={report.verificationSection} />
          ) : (
            <div className="storeReportAllStack">
              <DaySectionContent
                section={report.eventDaySection}
                statusBadge={report.statusBadge}
              />
              {specialSections.map((section, index) => (
                <div key={section?.key || `special-${index + 1}`} className="storeReportAllStack">
                  <hr className="storeReportSectionDivider" />
                  <DaySectionContent section={section} statusBadge={report.statusBadge} />
                </div>
              ))}
              <hr className="storeReportSectionDivider" />
              <DaySectionContent
                section={report.normalDaySection}
                showStanceColumn
                statusBadge={report.statusBadge}
              />
              <hr className="storeReportSectionDivider" />
              <VerificationContent verification={report.verificationSection} />
            </div>
          )}
        </div>
      </section>
    </>
  );
}
