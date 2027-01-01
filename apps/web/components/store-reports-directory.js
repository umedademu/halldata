"use client";

import Link from "next/link";
import { useMemo, useState } from "react";

const STATUS_FILTER_ALL = "all";
const RANK_FILTER_ALL = "all";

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

export function StoreReportsDirectory({ items, statusCounts, rankCounts = [] }) {
  const [selectedStatus, setSelectedStatus] = useState(STATUS_FILTER_ALL);
  const [selectedRank, setSelectedRank] = useState(RANK_FILTER_ALL);
  const [searchQuery, setSearchQuery] = useState("");

  const filteredItems = useMemo(() => {
    const query = normalizeQuery(searchQuery);
    return items.filter((item) => {
      if (selectedStatus !== STATUS_FILTER_ALL && item.statusBadge !== selectedStatus) {
        return false;
      }
      if (selectedRank !== RANK_FILTER_ALL && item.overallRankKey !== selectedRank) {
        return false;
      }
      if (!query) {
        return true;
      }
      const haystack = normalizeQuery(
        [
          item.storeName,
          item.overallRankEmoji,
          item.overallRankLabel,
          item.overallRankShortLabel,
          item.areaLabel,
          item.eventDayLabel,
          item.verdictBadge,
          item.statusBadge,
        ].join(" "),
      );
      return haystack.includes(query);
    });
  }, [items, searchQuery, selectedRank, selectedStatus]);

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
                      {item.overallRankEmoji ? (
                        <span
                          className="storeReportEmoji"
                          role="img"
                          aria-label={`総評：${item.overallRankEmoji} ${item.overallRankLabel}`}
                          title={`総評：${item.overallRankEmoji} ${item.overallRankLabel}（${item.overallRankDescription}）`}
                        >
                          {item.overallRankEmoji}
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
