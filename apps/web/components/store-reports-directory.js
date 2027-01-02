"use client";

import Link from "next/link";
import { useMemo, useState } from "react";

const STATUS_FILTER_ALL = "all";
const RANK_FILTER_ALL = "all";
const RIVAL_FILTER_ALL = "all";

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

function normalizeQuery(value) {
  return String(value ?? "").trim().toLocaleLowerCase("ja");
}

export function StoreReportsDirectory({
  items,
  statusCounts,
  rankCounts = [],
  rivalCounts = [],
  jugglerHotBadge = null,
  minrepoBadge = null,
}) {
  const [selectedStatus, setSelectedStatus] = useState(STATUS_FILTER_ALL);
  const [selectedRank, setSelectedRank] = useState(RANK_FILTER_ALL);
  const [selectedRival, setSelectedRival] = useState(RIVAL_FILTER_ALL);
  const [jugglerHotOnly, setJugglerHotOnly] = useState(false);
  const [minrepoOnly, setMinrepoOnly] = useState(false);
  const [searchQuery, setSearchQuery] = useState("");

  const hotEmoji = jugglerHotBadge?.emoji || "🤡";
  const hotLabel = jugglerHotBadge?.label || "ジャグラー熱い";
  const hotDescription =
    jugglerHotBadge?.description || "ジャグラー分野の成績・配分が特に強い店舗";
  const jugglerHotCount = Number(jugglerHotBadge?.count ?? 0);

  const minrepoEmoji = minrepoBadge?.emoji || "Ⓜ️";
  const minrepoLabel = minrepoBadge?.label || "みんレポ取得可";
  const minrepoDescription =
    minrepoBadge?.description || "みんレポで最新データを継続取得できる店舗";
  const minrepoAvailableCount = Number(minrepoBadge?.count ?? 0);

  const filteredItems = useMemo(() => {
    const query = normalizeQuery(searchQuery);
    return items.filter((item) => {
      if (selectedStatus !== STATUS_FILTER_ALL && item.statusBadge !== selectedStatus) {
        return false;
      }
      if (selectedRank !== RANK_FILTER_ALL && item.overallRankKey !== selectedRank) {
        return false;
      }
      if (selectedRival !== RIVAL_FILTER_ALL && item.rivalLevelKey !== selectedRival) {
        return false;
      }
      if (jugglerHotOnly && !item.jugglerHot) {
        return false;
      }
      if (minrepoOnly && !item.minrepoAvailable) {
        return false;
      }
      if (!query) {
        return true;
      }
      const haystack = normalizeQuery(
        [
          item.storeName,
          item.displayEmoji,
          item.overallRankEmoji,
          item.overallRankLabel,
          item.overallRankShortLabel,
          item.jugglerHot ? `${hotEmoji} ${hotLabel}` : "",
          item.minrepoAvailable ? `${minrepoEmoji} ${minrepoLabel} みんレポ` : "",
          item.rivalLevelEmoji,
          item.rivalLevelLabel,
          item.areaLabel,
          item.eventDayLabel,
          item.verdictBadge,
          item.statusBadge,
        ].join(" "),
      );
      return haystack.includes(query);
    });
  }, [
    hotEmoji,
    hotLabel,
    items,
    jugglerHotOnly,
    minrepoEmoji,
    minrepoLabel,
    minrepoOnly,
    searchQuery,
    selectedRank,
    selectedRival,
    selectedStatus,
  ]);

  return (
    <section className="tablePanel reportsDirectoryPanel">
      <div className="reportsDirectoryHeader">
        <div>
          <p className="sectionLabel">店舗別リンク一覧</p>
          <h2 className="tablePanelTitle">
            調査レポート登録店舗（{filteredItems.length} / {items.length}店舗）
          </h2>
        </div>

        <label className="reportsDirectorySearch">
          <span className="reportsDirectorySearchLabel">店舗名・地域で絞り込み</span>
          <input
            type="search"
            value={searchQuery}
            onChange={(event) => setSearchQuery(event.target.value)}
            placeholder="例：ワンダーランド、博多、5の日"
            className="reportsDirectorySearchInput"
          />
        </label>
      </div>

      {rankCounts.length > 0 ? (
        <div
          className="reportsDirectoryFilterBar reportsDirectoryRankFilterBar"
          role="tablist"
          aria-label="総評ランクで絞り込み"
        >
          <button
            type="button"
            role="tab"
            aria-selected={selectedRank === RANK_FILTER_ALL}
            className={`storeReportTabButton ${selectedRank === RANK_FILTER_ALL ? "storeReportTabButtonActive" : ""}`}
            onClick={() => setSelectedRank(RANK_FILTER_ALL)}
          >
            総評すべて（{items.length}）
          </button>
          {rankCounts.map((entry) => (
            <button
              key={entry.key}
              type="button"
              role="tab"
              aria-selected={selectedRank === entry.key}
              title={entry.description}
              className={`storeReportTabButton ${selectedRank === entry.key ? "storeReportTabButtonActive" : ""}`}
              onClick={() => setSelectedRank(entry.key)}
            >
              {entry.emoji} {entry.label}（{entry.count}）
            </button>
          ))}
          {jugglerHotCount > 0 ? (
            <button
              type="button"
              aria-pressed={jugglerHotOnly}
              title={hotDescription}
              className={`storeReportTabButton ${jugglerHotOnly ? "storeReportTabButtonActive" : ""}`}
              onClick={() => setJugglerHotOnly((prev) => !prev)}
            >
              {hotEmoji} {hotLabel}（{jugglerHotCount}）
            </button>
          ) : null}
          {minrepoAvailableCount > 0 ? (
            <button
              type="button"
              aria-pressed={minrepoOnly}
              title={minrepoDescription}
              className={`storeReportTabButton ${minrepoOnly ? "storeReportTabButtonActive" : ""}`}
              onClick={() => setMinrepoOnly((prev) => !prev)}
            >
              {minrepoEmoji} {minrepoLabel}（{minrepoAvailableCount}）
            </button>
          ) : null}
        </div>
      ) : null}

      {rivalCounts.length > 0 ? (
        <div
          className="reportsDirectoryFilterBar"
          role="tablist"
          aria-label="ライバルの多さで絞り込み"
        >
          <button
            type="button"
            role="tab"
            aria-selected={selectedRival === RIVAL_FILTER_ALL}
            className={`storeReportTabButton ${selectedRival === RIVAL_FILTER_ALL ? "storeReportTabButtonActive" : ""}`}
            onClick={() => setSelectedRival(RIVAL_FILTER_ALL)}
          >
            並びすべて（{items.length}）
          </button>
          {rivalCounts.map((entry) => (
            <button
              key={entry.key}
              type="button"
              role="tab"
              aria-selected={selectedRival === entry.key}
              title={entry.description}
              className={`storeReportTabButton ${selectedRival === entry.key ? "storeReportTabButtonActive" : ""}`}
              onClick={() => setSelectedRival(entry.key)}
            >
              {entry.emoji} {entry.label}（{entry.count}）
            </button>
          ))}
        </div>
      ) : null}

      <div className="reportsDirectoryFilterBar" role="tablist" aria-label="掲載区分で絞り込み">
        <button
          type="button"
          role="tab"
          aria-selected={selectedStatus === STATUS_FILTER_ALL}
          className={`storeReportTabButton ${selectedStatus === STATUS_FILTER_ALL ? "storeReportTabButtonActive" : ""}`}
          onClick={() => setSelectedStatus(STATUS_FILTER_ALL)}
        >
          すべて（{items.length}）
        </button>
        {statusCounts.map((entry) => (
          <button
            key={entry.statusBadge}
            type="button"
            role="tab"
            aria-selected={selectedStatus === entry.statusBadge}
            className={`storeReportTabButton ${selectedStatus === entry.statusBadge ? "storeReportTabButtonActive" : ""}`}
            onClick={() => setSelectedStatus(entry.statusBadge)}
          >
            {entry.statusBadge}（{entry.count}）
          </button>
        ))}
      </div>

      {filteredItems.length > 0 ? (
        <ul className="reportsDirectoryGrid">
          {filteredItems.map((item) => (
            <li key={item.storeId} className="reportsDirectoryItem">
              <Link href={`/stores/${item.storeId}/report`} className="reportsDirectoryCard">
                <div className="reportsDirectoryCardTop">
                  <div className="reportsDirectoryStoreHeading">
                    <span className="reportsDirectoryStoreName">
                      {item.storeName}
                      {item.displayEmoji || item.overallRankEmoji ? (
                        <span
                          className="storeReportEmoji"
                          role="img"
                          aria-label={`総評：${item.displayEmoji || item.overallRankEmoji} ${item.overallRankLabel}${
                            item.jugglerHot ? `・${hotEmoji} ${hotLabel}` : ""
                          }${
                            item.rivalLevelEmoji && item.rivalLevelLabel
                              ? `・${item.rivalLevelEmoji} ${item.rivalLevelLabel}`
                              : ""
                          }`}
                          title={`総評：${item.displayEmoji || item.overallRankEmoji} ${item.overallRankLabel}${
                            item.jugglerHot ? `・${hotEmoji} ${hotLabel}` : ""
                          }${
                            item.rivalLevelEmoji && item.rivalLevelLabel
                              ? `・${item.rivalLevelEmoji} ${item.rivalLevelLabel}`
                              : ""
                          }（${item.overallRankDescription}）`}
                        >
                          {item.displayEmoji || item.overallRankEmoji}
                        </span>
                      ) : null}
                      {item.minrepoAvailable ? (
                        <span
                          className="storeMinrepoEmoji"
                          role="img"
                          aria-label={`${minrepoEmoji} ${minrepoLabel}`}
                          title={`${minrepoEmoji} ${minrepoLabel}（${minrepoDescription}）`}
                        >
                          {minrepoEmoji}
                        </span>
                      ) : null}
                    </span>
                    {item.distanceLabel ? (
                      <span className="reportsDirectoryDistance">{item.distanceLabel}</span>
                    ) : null}
                  </div>
                  <span className="reportsDirectoryJump">開く →</span>
                </div>

                <div className="reportsDirectoryBadges">
                  {item.overallRankEmoji && item.overallRankLabel ? (
                    <span
                      className={`storeReportPill ${getPillToneClass(item.overallRankTone)}`}
                      title={item.overallRankDescription}
                    >
                      {item.overallRankEmoji} {item.overallRankLabel}
                    </span>
                  ) : null}
                  {item.jugglerHot ? (
                    <span
                      className="storeReportPill storeReportPillStrong"
                      title={hotDescription}
                    >
                      {hotEmoji} {hotLabel}
                    </span>
                  ) : null}
                  {item.rivalLevelEmoji && item.rivalLevelLabel ? (
                    <span
                      className={`storeReportPill ${getPillToneClass(item.rivalLevelTone)}`}
                      title={item.rivalLevelDescription}
                    >
                      {item.rivalLevelEmoji} {item.rivalLevelLabel}
                    </span>
                  ) : null}
                  {item.minrepoAvailable ? (
                    <span className="storeReportPill storeReportPillGood" title={minrepoDescription}>
                      {minrepoEmoji} {minrepoLabel}
                    </span>
                  ) : null}
                  <span
                    className={`storeReportPill ${item.statusTone ? getPillToneClass(item.statusTone) : "storeReportPillTest"}`}
                  >
                    {item.statusBadge}
                  </span>
                  {item.verdictBadge ? (
                    <span className={`storeReportPill ${getPillToneClass(item.verdictTone)}`}>
                      {item.verdictBadge}
                    </span>
                  ) : null}
                </div>

                <div className="reportsDirectoryMeta">
                  <span>{item.eventDayLabel}</span>
                  {item.areaLabel ? <span>{item.areaLabel}</span> : null}
                  <span>調査日：{item.analyzedDate}</span>
                </div>
              </Link>
            </li>
          ))}
        </ul>
      ) : (
        <div className="reportsDirectoryEmpty">
          <p>条件に一致する調査レポートが見つかりませんでした。</p>
        </div>
      )}
    </section>
  );
}
