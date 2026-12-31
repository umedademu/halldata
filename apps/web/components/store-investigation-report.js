"use client";

import { useState } from "react";

const DETAIL_TABS = [
  { key: "event", label: "特定日（1・6・ゾロ目）" },
  { key: "normal", label: "通常日" },
  { key: "verification", label: "特定日裏取り・特性・注意点" },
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

function MetricCell({ payout, samples, detail, subNote = "", highlightSmallSample = false }) {
  return (
    <div className="storeReportMetricCell">
      <div className="storeReportMetricHead">
        <span className={`storeReportMetricValue ${getPayoutClassName(payout)}`}>{payout}</span>
        {samples ? <span className="storeReportMetricSample">{samples}</span> : null}
      </div>
      {detail ? <p className="storeReportMetricDetail">{detail}</p> : null}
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
              {section.categoryRows.map((row) => (
                <tr key={row.category} className={row.isTotal ? "storeReportTotalRow" : undefined}>
                  <td className="storeReportNameCell">{row.category}</td>
                  <td className="storeReportUnitsCell">{row.units}</td>
                  <td>
                    <MetricCell
                      payout={row.basePayout}
                      samples={row.baseSamples}
                      detail={row.baseDetail}
                    />
                  </td>
                  <td>
                    <MetricCell
                      payout={row.nextPayout}
                      samples={row.nextSamples}
                      detail={row.nextDetail}
                    />
                  </td>
                  <td className="storeReportTextCell">{row.recentDetail}</td>
                  <td className="storeReportGradeCell">
                    <span className={`storeReportPill ${getPillToneClass(row.gradeTone)}`}>
                      {row.grade}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <div className="storeReportSubBlock">
        <h4 className="storeReportBlockTitle">主力18機種 個別成績</h4>
        <div className="storeReportGroupStack">
          {section.machineGroups.map((group) => (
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
                          />
                        </td>
                        <td>
                          <MetricCell
                            payout={machine.nextPayout}
                            samples={machine.nextSamples}
                            detail={machine.nextDetail}
                            subNote={machine.daySplit ?? ""}
                            highlightSmallSample={Boolean(machine.hasSmallSampleWarning)}
                          />
                        </td>
                        <td>
                          <MetricCell
                            payout={machine.recentPayout}
                            samples={machine.recentSamples}
                            detail={machine.recentDetail}
                          />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ))}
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
                  <td className="storeReportTextCell">{row.jugglerRb}</td>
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
  const [isExpanded, setIsExpanded] = useState(false);
  const [activeTab, setActiveTab] = useState("event");

  if (!report) {
    return null;
  }

  return (
    <section className="tablePanel storeReportPanel" aria-label={`${report.storeName}の店舗調査レポート`}>
      <div className="storeReportHeader">
        <div className="storeReportHeaderMain">
          <div className="storeReportLabelRow">
            <span className="sectionLabel">店舗調査レポート</span>
            {report.statusBadge ? (
              <span className="storeReportPill storeReportPillTest">{report.statusBadge}</span>
            ) : null}
            {report.verdictBadge ? (
              <span className={`storeReportPill ${getPillToneClass(report.verdictTone)}`}>
                {report.verdictBadge}
              </span>
            ) : null}
          </div>
          <h2 className="tablePanelTitle storeReportTitle">{report.storeName} 調査サマリー</h2>
          <p className="storeReportMetaLine">
            <span>調査日：{report.analyzedDate}時点</span>
            <span>評価対象：{report.periodSummary}</span>
          </p>
          {report.locationSummary ? (
            <p className="storeReportLocationLine">{report.locationSummary}</p>
          ) : null}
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

      <div className="storeReportToggleRow">
        <button
          type="button"
          className="storeReportToggleButton"
          aria-expanded={isExpanded}
          onClick={() => setIsExpanded((current) => !current)}
        >
          <span>
            {isExpanded
              ? "詳しい調査レポートを閉じる"
              : "詳しい調査レポートを開く（特定日／通常日 主力18機種別成績・検証詳細）"}
          </span>
          <span className="storeReportToggleIcon" aria-hidden="true">
            {isExpanded ? "▲" : "▼"}
          </span>
        </button>
      </div>

      {isExpanded ? (
        <div className="storeReportDetailContainer">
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
            ) : (
              <VerificationContent verification={report.verificationSection} />
            )}
          </div>
        </div>
      ) : null}
    </section>
  );
}
