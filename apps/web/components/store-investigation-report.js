"use client";

import { useState } from "react";

import {
  classifyJugglerRbTone,
  extractPrimaryRbMetric,
  isJugglerReportLabel,
} from "../lib/store-reports";

const DETAIL_TABS = [
  { key: "event", label: "特定日（1・6・ゾロ目）" },
  { key: "normal", label: "通常日" },
  { key: "verification", label: "特定日裏取り・特性・注意点" },
  { key: "all", label: "すべて表示" },
];

function parsePayoutNumber(payoutText) {
  const match = String(payoutText ?? "").match(/(-?\d+(?:\.\d+)?)/);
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

function MetricCell({
  payout,
  samples,
  detail,
  subNote = "",
  highlightSmallSample = false,
  emphasizeRb = false,
}) {
  const extracted = emphasizeRb
    ? extractPrimaryRbMetric(detail)
    : { rbText: "", remainingDetail: detail };

  return (
    <div
      className={
        extracted.rbText
          ? "storeReportMetricCell storeReportMetricCellWithRb"
          : "storeReportMetricCell"
      }
    >
      <div className="storeReportMetricHead">
        <span className={`storeReportMetricValue ${getPayoutClassName(payout)}`}>{payout}</span>
        {extracted.rbText ? (
          <span className={`storeReportRbValue ${getRbBadgeClassName(extracted.rbText)}`}>
            {extracted.rbText}
          </span>
        ) : null}
        {samples ? <span className="storeReportMetricSample">{samples}</span> : null}
      </div>
      {extracted.remainingDetail ? (
        <p className="storeReportMetricDetail">{extracted.remainingDetail}</p>
      ) : null}
      {subNote ? (
        <p
          className={
            highlightSmallSample
              ? "storeReportMetricSubNote storeReportMetricSubNoteWarning"
              : "storeReportMetricSubNote"
          }
        >
          {subNote}
        </p>
      ) : null}
    </div>
  );
}

function JugglerAuditCell({ text }) {
  const source = String(text ?? "");
  const match = source.match(/^(-?\d+(?:\.\d+)?%)（(RB\s*1\/\d+(?:\.\d+)?)([^）]*)）$/);
  if (!match) {
    return <span className="storeReportTextCell">{source}</span>;
  }

  const [, payoutText, rawRbText, extraText] = match;
  const rbText = rawRbText.replace(/\s+/g, " ").trim();
  const extraNote = extraText.trim();

  return (
    <div className="storeReportMetricCell storeReportMetricCellWithRb">
      <div className="storeReportMetricHead">
        <span className={`storeReportMetricValue ${getPayoutClassName(payoutText)}`}>
          {payoutText}
        </span>
        <span className={`storeReportRbValue ${getRbBadgeClassName(rbText)}`}>{rbText}</span>
      </div>
      {extraNote ? <p className="storeReportMetricDetail">{extraNote}</p> : null}
    </div>
  );
}

function DaySectionContent({ section, showStanceColumn = false }) {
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

      <div className="storeReportSubBlock">
        <h4 className="storeReportBlockTitle">4分野別まとめ（全台ベース vs 次期新方式1位）</h4>
        <div className="tableScroller">
          <table className="directoryTable storeReportTable">
            <thead>
              <tr>
                <th>分野</th>
                <th>現行台数</th>
                <th>全台ベース</th>
                <th>次期新方式1位</th>
                <th>新規期参考</th>
                <th>評価</th>
              </tr>
            </thead>
            <tbody>
              {section.categoryRows.map((row) => {
                const emphasizeRb = isJugglerReportLabel(row.category);
                return (
                  <tr key={row.category} className={row.isTotal ? "storeReportTotalRow" : undefined}>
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
                      />
                    </td>
                    <td className="storeReportTextCell">{row.recentDetail}</td>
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

      <div className="storeReportSubBlock">
        <h4 className="storeReportBlockTitle">主力18機種 個別成績</h4>
        <div className="storeReportGroupStack">
          {section.machineGroups.map((group) => {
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
                        <th>全台ベース</th>
                        <th>次期新方式1位</th>
                        <th>直近新規期98日 1位</th>
                      </tr>
                    </thead>
                    <tbody>
                      {group.machines.map((machine) => (
                        <tr key={machine.name}>
                          <td className="storeReportNameCell">
                            <div className="storeReportMachineNameWrap">
                              <span className="storeReportMachineName">{machine.name}</span>
                              {showStanceColumn && machine.stance ? (
                                <span
                                  className={`storeReportPill storeReportPillCompact ${getPillToneClass(machine.stanceTone)}`}
                                >
                                  {machine.stance}
                                </span>
                              ) : null}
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
                            />
                          </td>
                          <td>
                            <MetricCell
                              payout={machine.recentPayout}
                              samples={machine.recentSamples}
                              detail={machine.recentDetail}
                              emphasizeRb={emphasizeRb}
                            />
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function VerificationContent({ verification }) {
  return (
    <div className="storeReportTabBody">
      <div className="storeReportSubBlock">
        <h3 className="storeReportSubHeading">特定日裏取り（口コミ・登録日 vs 実データ231日）</h3>
        <div className="tableScroller">
          <table className="directoryTable storeReportTable">
            <thead>
              <tr>
                <th>日区分・候補日</th>
                <th>全67機種（既存132日）</th>
                <th>主力18機種（全231日）</th>
                <th>既存期 vs 新規期</th>
                <th>ジャグラー6（RB確率）</th>
                <th>判定</th>
              </tr>
            </thead>
            <tbody>
              {verification.eventDayAuditRows.map((row) => (
                <tr key={row.label}>
                  <td className="storeReportNameCell">{row.label}</td>
                  <td className="storeReportTextCell">{row.all67Old}</td>
                  <td className="storeReportTextCell">{row.main18All}</td>
                  <td className="storeReportTextCell">{row.oldVsNew}</td>
                  <td>
                    <JugglerAuditCell text={row.jugglerRb} />
                  </td>
                  <td className="storeReportGradeCell">
                    <span className={`storeReportPill ${getPillToneClass(row.verdictTone)}`}>
                      {row.verdict}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <div className="storeReportSubBlock">
        <h3 className="storeReportSubHeading">毎日貫通「日付末尾＝台番末尾一致」の実測ハイライト</h3>
        <ul className="storeReportBulletList">
          {verification.tailRotationNotes.map((item) => (
            <li key={item}>{item}</li>
          ))}
        </ul>
      </div>

      <div className="storeReportSubBlock">
        <h3 className="storeReportSubHeading">4つの店舗特性の判定</h3>
        <div className="storeReportTraitGrid">
          {verification.storeTraits.map((trait) => (
            <article key={trait.title} className="storeReportTraitCard">
              <h4>{trait.title}</h4>
              <p>{trait.body}</p>
            </article>
          ))}
        </div>
      </div>

      <div className="storeReportSubBlock">
        <h3 className="storeReportSubHeading">運用・データ品質上の注意点</h3>
        <ul className="storeReportBulletList">
          {verification.cautions.map((item) => (
            <li key={item}>{item}</li>
          ))}
        </ul>
      </div>
    </div>
  );
}

export function StoreInvestigationReport({ report }) {
  const [activeTab, setActiveTab] = useState("event");

  if (!report) {
    return null;
  }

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
            <h2 className="tablePanelTitle">特定日・通常日 主力18機種別成績と検証詳細</h2>
          </div>
        </div>

        <div className="storeReportTabs" role="tablist" aria-label="調査レポート詳細の切り替え">
          {DETAIL_TABS.map((tab) => {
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
            <DaySectionContent section={report.eventDaySection} />
          ) : activeTab === "normal" ? (
            <DaySectionContent section={report.normalDaySection} showStanceColumn />
          ) : activeTab === "verification" ? (
            <VerificationContent verification={report.verificationSection} />
          ) : (
            <div className="storeReportAllStack">
              <DaySectionContent section={report.eventDaySection} />
              <hr className="storeReportSectionDivider" />
              <DaySectionContent section={report.normalDaySection} showStanceColumn />
              <hr className="storeReportSectionDivider" />
              <VerificationContent verification={report.verificationSection} />
            </div>
          )}
        </div>
      </section>
    </>
  );
}
