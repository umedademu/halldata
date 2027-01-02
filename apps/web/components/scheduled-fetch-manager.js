"use client";

import Link from "next/link";
import { useEffect, useMemo, useRef, useState } from "react";

import {
  DEFAULT_SCHEDULED_FETCH_TIME,
  MAX_SCHEDULED_FETCH_STORES,
  moveScheduledFetchStoreId,
  normalizeScheduledFetchStoreIds,
  reorderScheduledFetchStoreIds,
} from "../lib/scheduled-fetch";
import {
  STORE_REPORT_MINREPO_AVAILABLE_BADGE,
} from "../lib/store-reports/format-helpers";
import {
  MY_HALL_CHANGE_EVENT,
  readSavedMyHallStoreIds,
} from "./store-favorite-button";

const CATALOG_FILTER_OPTIONS = [
  { key: "all", label: "すべて" },
  { key: "unregistered", label: "未登録のみ" },
  { key: "registered", label: "登録中のみ" },
  { key: "with-report", label: "調査レポートあり" },
  { key: "fukuoka", label: "福岡県のみ" },
];

const RUN_STATUS_META = {
  completed: { label: "正常完了", tone: "ok" },
  partial: { label: "一部エラーあり", tone: "warn" },
  paused: { label: "一時停止中", tone: "neutral" },
  blocked: { label: "アクセス制限で中断", tone: "danger" },
  failed: { label: "実行失敗", tone: "danger" },
};

const STORE_RUN_STATUS_META = {
  updated: { label: "更新済み", tone: "ok" },
  up_to_date: { label: "最新済み", tone: "neutral" },
  skipped: { label: "対象外", tone: "neutral" },
  blocked: { label: "制限中断", tone: "danger" },
  failed: { label: "取得失敗", tone: "danger" },
};

function normalizeSearchText(value) {
  return String(value ?? "").trim().toLocaleLowerCase("ja");
}

function formatRegionLabel(store) {
  return [store?.prefectureName, store?.areaName].filter(Boolean).join(" / ") || "地域未設定";
}

function formatTokyoDateTime(isoText) {
  const text = String(isoText ?? "").trim();
  if (!text) {
    return "未実行";
  }
  const timestamp = Date.parse(text);
  if (!Number.isFinite(timestamp)) {
    return text;
  }
  try {
    return new Intl.DateTimeFormat("ja-JP", {
      timeZone: "Asia/Tokyo",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    }).format(new Date(timestamp));
  } catch {
    return text;
  }
}

function areStringArraysEqual(left, right) {
  if (left.length !== right.length) {
    return false;
  }
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) {
      return false;
    }
  }
  return true;
}

export function ScheduledFetchManager({
  initialConfig,
  initialStatus = null,
  eligibleStores = [],
  ineligibleStores = [],
}) {
  const eligibleById = useMemo(
    () => new Map(eligibleStores.map((store) => [store.id, store])),
    [eligibleStores],
  );

  const initialCleanStoreIds = useMemo(
    () =>
      normalizeScheduledFetchStoreIds(initialConfig?.storeIds).filter((id) =>
        eligibleById.has(id),
      ),
    [eligibleById, initialConfig?.storeIds],
  );

  const [savedConfig, setSavedConfig] = useState(() => ({
    enabled: initialConfig?.enabled !== false,
    scheduleTime: initialConfig?.scheduleTime || DEFAULT_SCHEDULED_FETCH_TIME,
    storeIds: initialCleanStoreIds,
    updatedAt: initialConfig?.updatedAt || "",
  }));
  const [draftEnabled, setDraftEnabled] = useState(savedConfig.enabled);
  const [draftStoreIds, setDraftStoreIds] = useState(savedConfig.storeIds);
  const [myHallStoreIds, setMyHallStoreIds] = useState([]);
  const [searchQuery, setSearchQuery] = useState("");
  const [catalogFilter, setCatalogFilter] = useState("all");
  const [isSaving, setIsSaving] = useState(false);
  const [feedback, setFeedback] = useState(null);
  const [draggedStoreId, setDraggedStoreId] = useState("");
  const draggedStoreIdRef = useRef("");
  const activeTouchPointerIdRef = useRef(null);

  useEffect(() => {
    const syncMyHall = () => {
      setMyHallStoreIds(readSavedMyHallStoreIds());
    };
    syncMyHall();
    window.addEventListener(MY_HALL_CHANGE_EVENT, syncMyHall);
    window.addEventListener("storage", syncMyHall);
    return () => {
      window.removeEventListener(MY_HALL_CHANGE_EVENT, syncMyHall);
      window.removeEventListener("storage", syncMyHall);
    };
  }, []);

  const draftStoreIdSet = useMemo(() => new Set(draftStoreIds), [draftStoreIds]);
  const myHallStoreIdSet = useMemo(() => new Set(myHallStoreIds), [myHallStoreIds]);

  const hasUnsavedChanges = useMemo(
    () =>
      draftEnabled !== savedConfig.enabled ||
      !areStringArraysEqual(draftStoreIds, savedConfig.storeIds),
    [draftEnabled, draftStoreIds, savedConfig.enabled, savedConfig.storeIds],
  );

  const registeredStores = useMemo(
    () => draftStoreIds.map((id) => eligibleById.get(id)).filter(Boolean),
    [draftStoreIds, eligibleById],
  );

  const statusByStoreId = useMemo(() => {
    const map = new Map();
    for (const item of initialStatus?.storeResults ?? []) {
      map.set(item.storeId, item);
    }
    return map;
  }, [initialStatus]);

  const unaddedEligibleFavoriteIds = useMemo(
    () =>
      myHallStoreIds.filter(
        (storeId) => eligibleById.has(storeId) && !draftStoreIdSet.has(storeId),
      ),
    [draftStoreIdSet, eligibleById, myHallStoreIds],
  );

  const excludedFavoriteStores = useMemo(
    () => ineligibleStores.filter((store) => myHallStoreIdSet.has(store.id)),
    [ineligibleStores, myHallStoreIdSet],
  );

  const filteredCatalogStores = useMemo(() => {
    const query = normalizeSearchText(searchQuery);
    return eligibleStores.filter((store) => {
      const isRegistered = draftStoreIdSet.has(store.id);
      if (catalogFilter === "unregistered" && isRegistered) {
        return false;
      }
      if (catalogFilter === "registered" && !isRegistered) {
        return false;
      }
      if (catalogFilter === "with-report" && !store.hasInvestigationReport) {
        return false;
      }
      if (catalogFilter === "fukuoka" && store.prefectureName !== "福岡県") {
        return false;
      }
      if (!query) {
        return true;
      }
      const haystack = normalizeSearchText(
        `${store.storeName} ${store.prefectureName} ${store.areaName}`,
      );
      return haystack.includes(query);
    });
  }, [catalogFilter, draftStoreIdSet, eligibleStores, searchQuery]);

  const handleToggleStore = (storeId) => {
    setFeedback(null);
    setDraftStoreIds((current) => {
      if (current.includes(storeId)) {
        return current.filter((id) => id !== storeId);
      }
      if (current.length >= MAX_SCHEDULED_FETCH_STORES) {
        setFeedback({
          tone: "error",
          text: `定期取得に登録できる店舗数は最大 ${MAX_SCHEDULED_FETCH_STORES} 店舗までです。`,
        });
        return current;
      }
      return [...current, storeId];
    });
  };

  const handleAddEligibleFavorites = () => {
    if (unaddedEligibleFavoriteIds.length === 0) {
      setFeedback({
        tone: "info",
        text: "お気に入り店舗のうち、みんレポで定期取得できる店舗はすでにすべて登録されています。",
      });
      return;
    }
    const merged = normalizeScheduledFetchStoreIds([
      ...draftStoreIds,
      ...unaddedEligibleFavoriteIds,
    ]);
    const addedCount = merged.length - draftStoreIds.length;
    setDraftStoreIds(merged);
    setFeedback({
      tone: "info",
      text: `お気に入りからみんレポ取得可の ${addedCount} 店舗を候補に追加しました。「この内容で保存する」を押すと確定します。`,
    });
  };

  const handleResetChanges = () => {
    setDraftEnabled(savedConfig.enabled);
    setDraftStoreIds(savedConfig.storeIds);
    setFeedback({
      tone: "info",
      text: "保存済みの設定に戻しました。",
    });
  };

  const clearDragState = () => {
    draggedStoreIdRef.current = "";
    activeTouchPointerIdRef.current = null;
    setDraggedStoreId("");
  };

  const handleReorderByOffset = (storeId, offset) => {
    if (isSaving) {
      return;
    }
    setFeedback(null);
    setDraftStoreIds((current) => {
      const fromIndex = current.indexOf(storeId);
      if (fromIndex < 0) {
        return current;
      }
      return reorderScheduledFetchStoreIds(current, fromIndex, fromIndex + offset);
    });
  };

  const handleCardDragStart = (event, storeId) => {
    if (isSaving) {
      event.preventDefault();
      return;
    }
    draggedStoreIdRef.current = storeId;
    setDraggedStoreId(storeId);
    setFeedback(null);
    if (event.dataTransfer) {
      event.dataTransfer.effectAllowed = "move";
      event.dataTransfer.setData("text/plain", storeId);
    }
  };

  const handleCardDragEnter = (event, targetStoreId) => {
    event.preventDefault();
    const activeId = draggedStoreIdRef.current;
    if (!activeId || activeId === targetStoreId) {
      return;
    }
    setDraftStoreIds((current) => moveScheduledFetchStoreId(current, activeId, targetStoreId));
  };

  const handleCardDragOver = (event) => {
    event.preventDefault();
    if (event.dataTransfer) {
      event.dataTransfer.dropEffect = "move";
    }
  };

  const handleCardDrop = (event, targetStoreId) => {
    event.preventDefault();
    const activeId =
      draggedStoreIdRef.current || event.dataTransfer?.getData("text/plain") || "";
    if (activeId && activeId !== targetStoreId) {
      setDraftStoreIds((current) => moveScheduledFetchStoreId(current, activeId, targetStoreId));
    }
    clearDragState();
  };

  const handleTouchHandlePointerDown = (event, storeId) => {
    if (isSaving || event.pointerType === "mouse") {
      return;
    }
    event.preventDefault();
    activeTouchPointerIdRef.current = event.pointerId;
    draggedStoreIdRef.current = storeId;
    setDraggedStoreId(storeId);
    setFeedback(null);
    if (typeof event.currentTarget.setPointerCapture === "function") {
      try {
        event.currentTarget.setPointerCapture(event.pointerId);
      } catch {
        // ポインタ捕捉できない環境でもドラッグ移動自体は継続します。
      }
    }
  };

  const handleTouchHandlePointerMove = (event) => {
    if (
      activeTouchPointerIdRef.current === null ||
      event.pointerId !== activeTouchPointerIdRef.current
    ) {
      return;
    }
    const activeId = draggedStoreIdRef.current;
    if (!activeId || typeof document === "undefined") {
      return;
    }
    const elementUnderPointer = document.elementFromPoint(event.clientX, event.clientY);
    const targetCard = elementUnderPointer?.closest?.("[data-scheduled-store-id]");
    const targetStoreId = targetCard?.getAttribute?.("data-scheduled-store-id") || "";
    if (targetStoreId && targetStoreId !== activeId) {
      setDraftStoreIds((current) => moveScheduledFetchStoreId(current, activeId, targetStoreId));
    }
  };

  const handleTouchHandlePointerUp = (event) => {
    if (
      activeTouchPointerIdRef.current !== null &&
      event.pointerId === activeTouchPointerIdRef.current
    ) {
      clearDragState();
    }
  };

  const handleSave = async () => {
    if (isSaving) {
      return;
    }
    setIsSaving(true);
    setFeedback(null);
    try {
      const response = await fetch("/api/scheduled-fetch", {
        method: "PATCH",
        headers: {
          "content-type": "application/json",
        },
        body: JSON.stringify({
          enabled: draftEnabled,
          storeIds: draftStoreIds,
        }),
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) {
        throw new Error(payload?.error || "定期取得設定を保存できませんでした。");
      }

      const nextConfig = {
        enabled: payload?.config?.enabled !== false,
        scheduleTime: payload?.config?.scheduleTime || DEFAULT_SCHEDULED_FETCH_TIME,
        storeIds: normalizeScheduledFetchStoreIds(payload?.config?.storeIds).filter((id) =>
          eligibleById.has(id),
        ),
        updatedAt: payload?.config?.updatedAt || new Date().toISOString(),
      };
      setSavedConfig(nextConfig);
      setDraftEnabled(nextConfig.enabled);
      setDraftStoreIds(nextConfig.storeIds);

      const rejectedCount = Array.isArray(payload?.rejectedStoreIds)
        ? payload.rejectedStoreIds.length
        : 0;
      const modeText = nextConfig.enabled
        ? `毎日 ${nextConfig.scheduleTime} 頃（日本時間）に自動取得します。`
        : "現在は一時停止に設定されています。";
      const rejectedNote =
        rejectedCount > 0
          ? `（更新停止・非対応の ${rejectedCount} 店舗は自動的に除外されました）`
          : "";
      setFeedback({
        tone: "success",
        text: `定期取得設定を保存しました（${nextConfig.storeIds.length}店舗）。${modeText}${rejectedNote}`,
      });
    } catch (error) {
      setFeedback({
        tone: "error",
        text: error instanceof Error ? error.message : "定期取得設定を保存できませんでした。",
      });
    } finally {
      setIsSaving(false);
    }
  };

  const latestRunStatusMeta = initialStatus
    ? RUN_STATUS_META[initialStatus.status] ?? { label: initialStatus.status, tone: "neutral" }
    : null;

  return (
    <div className="scheduledFetchStack">
      <section className="tablePanel scheduledFetchHeroPanel">
        <div className="scheduledFetchHeader">
          <div>
            <p className="sectionLabel">毎日 01:00 頃（日本時間）自動更新</p>
            <h1 className="scheduledFetchTitle">定期取得</h1>
            <p className="scheduledFetchLead">
              登録した店舗の最新データを毎日 01:00 頃にみんレポから1店舗ずつ順番に取得し、そのままWebアプリへ反映します。更新が止まっている店舗やみんレポ非対応店舗は登録対象外です。
            </p>
          </div>
          <div className="scheduledFetchModeControl">
            <button
              type="button"
              className={`scheduledFetchToggleButton ${
                draftEnabled ? "scheduledFetchToggleButtonOn" : "scheduledFetchToggleButtonOff"
              }`}
              aria-pressed={draftEnabled}
              onClick={() => {
                setFeedback(null);
                setDraftEnabled((current) => !current);
              }}
            >
              <span className="scheduledFetchToggleDot" aria-hidden="true" />
              <span>{draftEnabled ? "自動取得：有効" : "自動取得：一時停止"}</span>
            </button>
            <span className="scheduledFetchModeCaption">
              実行予定：毎日 {savedConfig.scheduleTime} 頃（日本時間）
            </span>
          </div>
        </div>

        <div className="scheduledFetchSummaryStrip">
          <div className="scheduledFetchStatCard">
            <span className="scheduledFetchStatLabel">定期取得の登録店舗</span>
            <strong className="scheduledFetchStatValue">{draftStoreIds.length}店舗</strong>
          </div>
          <div className="scheduledFetchStatCard">
            <span className="scheduledFetchStatLabel">みんレポ取得可（全体）</span>
            <strong className="scheduledFetchStatValue">
              {STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji} {eligibleStores.length}店舗
            </strong>
          </div>
          <div className="scheduledFetchStatCard">
            <span className="scheduledFetchStatLabel">設定の最終保存</span>
            <strong className="scheduledFetchStatValue scheduledFetchStatValueSmall">
              {savedConfig.updatedAt ? formatTokyoDateTime(savedConfig.updatedAt) : "未保存"}
            </strong>
          </div>
          <div className="scheduledFetchStatCard">
            <span className="scheduledFetchStatLabel">前回の自動取得</span>
            <strong className="scheduledFetchStatValue scheduledFetchStatValueSmall">
              {initialStatus?.finishedAt
                ? `${formatTokyoDateTime(initialStatus.finishedAt)}（更新${initialStatus.updatedStores}店）`
                : "まだ実行履歴なし"}
            </strong>
          </div>
        </div>

        <div className="scheduledFetchActionBar">
          <div className="scheduledFetchActionButtons">
            <button
              type="button"
              className="primaryButton scheduledFetchSaveButton"
              disabled={isSaving || !hasUnsavedChanges}
              onClick={handleSave}
            >
              {isSaving ? "保存中..." : "この内容で保存する"}
            </button>
            {hasUnsavedChanges ? (
              <button
                type="button"
                className="ghostButton"
                disabled={isSaving}
                onClick={handleResetChanges}
              >
                変更を戻す
              </button>
            ) : null}
            {unaddedEligibleFavoriteIds.length > 0 ? (
              <button
                type="button"
                className="ghostButton"
                disabled={isSaving}
                onClick={handleAddEligibleFavorites}
              >
                お気に入りから取得可店舗を追加（+{unaddedEligibleFavoriteIds.length}店舗）
              </button>
            ) : null}
          </div>
          {hasUnsavedChanges ? (
            <span className="scheduledFetchDirtyBadge">未保存の変更があります</span>
          ) : (
            <span className="scheduledFetchSyncedNote">保存済みの内容と一致しています</span>
          )}
        </div>

        {feedback ? (
          <p
            className={`scheduledFetchFeedback scheduledFetchFeedback-${feedback.tone}`}
            role="status"
          >
            {feedback.text}
          </p>
        ) : null}
      </section>

      <section className="tablePanel scheduledFetchSectionPanel">
        <div className="scheduledFetchSectionHeader">
          <div>
            <p className="sectionLabel">自動取得の対象リスト（優先順位順）</p>
            <h2 className="tablePanelTitle">
              登録中の店舗（{registeredStores.length}店舗）
            </h2>
          </div>
          <div className="scheduledFetchSectionHeaderRight">
            <p className="scheduledFetchSectionHint">
              カードをドラッグして取得する優先順位を並び替えられます。番号の若い店舗から順番に1店舗ずつ取得します。
            </p>
            {hasUnsavedChanges ? (
              <button
                type="button"
                className="primaryButton scheduledFetchInlineSaveButton"
                disabled={isSaving}
                onClick={handleSave}
              >
                {isSaving ? "保存中..." : "変更を保存する"}
              </button>
            ) : null}
          </div>
        </div>

        {registeredStores.length === 0 ? (
          <p className="scheduledFetchEmpty">
            現在、定期取得に登録されている店舗はありません。下の一覧から対象店舗を追加して保存してください。
          </p>
        ) : (
          <ol className="scheduledFetchRegisteredGrid">
            {registeredStores.map((store, index) => {
              const lastRun = statusByStoreId.get(store.id);
              const lastRunMeta = lastRun
                ? STORE_RUN_STATUS_META[lastRun.status] ?? {
                    label: lastRun.status,
                    tone: "neutral",
                  }
                : null;
              const isDragging = draggedStoreId === store.id;

              return (
                <li
                  key={store.id}
                  data-scheduled-store-id={store.id}
                  draggable={!isSaving}
                  onDragStart={(event) => handleCardDragStart(event, store.id)}
                  onDragEnter={(event) => handleCardDragEnter(event, store.id)}
                  onDragOver={handleCardDragOver}
                  onDrop={(event) => handleCardDrop(event, store.id)}
                  onDragEnd={clearDragState}
                  className={`scheduledFetchStoreCard scheduledFetchStoreCardActive scheduledFetchStoreCardDraggable ${
                    isDragging ? "scheduledFetchStoreCardDragging" : ""
                  }`}
                >
                  <div className="scheduledFetchStoreCardTop">
                    <span
                      className="scheduledFetchDragHandle"
                      title="ドラッグして優先順位を並び替え"
                      aria-label={`${store.storeName} をドラッグして優先順位を並び替え`}
                      onPointerDown={(event) => handleTouchHandlePointerDown(event, store.id)}
                      onPointerMove={handleTouchHandlePointerMove}
                      onPointerUp={handleTouchHandlePointerUp}
                      onPointerCancel={handleTouchHandlePointerUp}
                    >
                      ⋮⋮
                    </span>
                    <span className="scheduledFetchOrderBadge" title={`優先順位 ${index + 1}番目`}>
                      {index + 1}
                    </span>
                    <div className="scheduledFetchStoreHeading">
                      <Link
                        href={`/stores/${store.id}`}
                        draggable={false}
                        className="scheduledFetchStoreNameLink"
                      >
                        <span>{store.storeName}</span>
                        {store.reportRankEmoji ? (
                          <span
                            className="storeDirectoryReportEmoji"
                            aria-label={store.reportRankLabel || "調査レポートあり"}
                          >
                            {store.reportRankEmoji}
                          </span>
                        ) : null}
                        <span
                          className="storeDirectoryMinrepoEmoji"
                          aria-label={STORE_REPORT_MINREPO_AVAILABLE_BADGE.label}
                        >
                          {STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji}
                        </span>
                      </Link>
                      <span className="scheduledFetchStoreMeta">
                        {formatRegionLabel(store)}
                        {store.latestDate ? ` ・ 最新日 ${store.latestDate}` : ""}
                      </span>
                    </div>
                    <div className="scheduledFetchCardControls">
                      <button
                        type="button"
                        draggable={false}
                        className="scheduledFetchOrderMoveButton"
                        disabled={isSaving || index === 0}
                        aria-label={`${store.storeName} の優先順位を1つ上げる`}
                        title="優先順位を1つ上げる"
                        onClick={() => handleReorderByOffset(store.id, -1)}
                      >
                        ↑
                      </button>
                      <button
                        type="button"
                        draggable={false}
                        className="scheduledFetchOrderMoveButton"
                        disabled={isSaving || index === registeredStores.length - 1}
                        aria-label={`${store.storeName} の優先順位を1つ下げる`}
                        title="優先順位を1つ下げる"
                        onClick={() => handleReorderByOffset(store.id, 1)}
                      >
                        ↓
                      </button>
                      <button
                        type="button"
                        draggable={false}
                        className="scheduledFetchRemoveButton"
                        onClick={() => handleToggleStore(store.id)}
                      >
                        解除
                      </button>
                    </div>
                  </div>

                  <div className="scheduledFetchStoreCardFooter">
                    <div className="scheduledFetchStoreLinks">
                      <Link
                        href={`/stores/${store.id}`}
                        draggable={false}
                        className="scheduledFetchInlineLink"
                      >
                        店舗ページ
                      </Link>
                      {store.hasInvestigationReport ? (
                        <Link
                          href={`/stores/${store.id}/report`}
                          draggable={false}
                          className="scheduledFetchInlineLink"
                        >
                          調査レポート
                        </Link>
                      ) : null}
                    </div>
                    {lastRunMeta ? (
                      <span
                        className={`scheduledFetchStatusPill scheduledFetchStatusPill-${lastRunMeta.tone}`}
                        title={lastRun?.message || ""}
                      >
                        前回：{lastRunMeta.label}
                        {lastRun?.daysAdded > 0 ? `（+${lastRun.daysAdded}日）` : ""}
                      </span>
                    ) : null}
                  </div>
                </li>
              );
            })}
          </ol>
        )}
      </section>

      <section className="tablePanel scheduledFetchSectionPanel">
        <div className="scheduledFetchSectionHeader">
          <div>
            <p className="sectionLabel">手動追加・解除</p>
            <h2 className="tablePanelTitle">
              みんレポ取得可の店舗一覧（{filteredCatalogStores.length} / {eligibleStores.length}店舗）
            </h2>
          </div>
          <p className="scheduledFetchSectionHint">
            クリックで登録・解除を切り替え、上の「この内容で保存する」で反映します。
          </p>
        </div>

        <div className="scheduledFetchCatalogControls">
          <input
            type="search"
            className="reportsDirectorySearchInput"
            value={searchQuery}
            onChange={(event) => setSearchQuery(event.target.value)}
            placeholder="店舗名・都道府県・地域で絞り込み..."
            aria-label="みんレポ取得可店舗の検索"
          />
          <div className="reportsDirectoryFilterBar" role="group" aria-label="一覧絞り込み">
            {CATALOG_FILTER_OPTIONS.map((option) => (
              <button
                key={option.key}
                type="button"
                className={`storeReportTabButton ${
                  catalogFilter === option.key ? "storeReportTabButtonActive" : ""
                }`}
                onClick={() => setCatalogFilter(option.key)}
              >
                {option.label}
              </button>
            ))}
          </div>
        </div>

        {filteredCatalogStores.length === 0 ? (
          <p className="scheduledFetchEmpty">条件に一致する取得可能店舗はありません。</p>
        ) : (
          <ul className="scheduledFetchCatalogGrid">
            {filteredCatalogStores.map((store) => {
              const isRegistered = draftStoreIdSet.has(store.id);
              const isMyHall = myHallStoreIdSet.has(store.id);

              return (
                <li
                  key={store.id}
                  className={`scheduledFetchCatalogCard ${
                    isRegistered ? "scheduledFetchCatalogCardSelected" : ""
                  }`}
                >
                  <div className="scheduledFetchCatalogBody">
                    <div className="scheduledFetchCatalogNameRow">
                      <span className="scheduledFetchCatalogName">{store.storeName}</span>
                      {store.reportRankEmoji ? (
                        <span className="storeDirectoryReportEmoji">
                          {store.reportRankEmoji}
                        </span>
                      ) : null}
                      <span className="storeDirectoryMinrepoEmoji">
                        {STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji}
                      </span>
                      {isMyHall ? (
                        <span className="scheduledFetchFavoriteTag">お気に入り</span>
                      ) : null}
                    </div>
                    <span className="scheduledFetchStoreMeta">
                      {formatRegionLabel(store)}
                      {store.latestDate ? ` ・ 最新日 ${store.latestDate}` : ""}
                    </span>
                  </div>
                  <button
                    type="button"
                    className={`scheduledFetchCatalogToggle ${
                      isRegistered
                        ? "scheduledFetchCatalogToggleRegistered"
                        : "scheduledFetchCatalogToggleAdd"
                    }`}
                    aria-pressed={isRegistered}
                    onClick={() => handleToggleStore(store.id)}
                  >
                    {isRegistered ? "登録中" : "追加"}
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </section>

      {initialStatus ? (
        <section className="tablePanel scheduledFetchSectionPanel">
          <div className="scheduledFetchSectionHeader">
            <div>
              <p className="sectionLabel">自動実行ログ</p>
              <h2 className="tablePanelTitle">前回の定期取得結果</h2>
            </div>
            {latestRunStatusMeta ? (
              <span
                className={`scheduledFetchStatusPill scheduledFetchStatusPill-${latestRunStatusMeta.tone}`}
              >
                {latestRunStatusMeta.label}
              </span>
            ) : null}
          </div>

          <div className="scheduledFetchRunMeta">
            <span>開始：{formatTokyoDateTime(initialStatus.startedAt)}</span>
            <span>終了：{formatTokyoDateTime(initialStatus.finishedAt)}</span>
            <span>
              更新：{initialStatus.updatedStores}店 ／ 最新済み：{initialStatus.upToDateStores}店 ／ 失敗：{initialStatus.failedStores}店
            </span>
            <span>
              追加日数：{initialStatus.totalDaysAdded}日（{initialStatus.totalRecordsAdded.toLocaleString("ja-JP")}件）
            </span>
          </div>
          {initialStatus.message ? (
            <p className="scheduledFetchRunMessage">{initialStatus.message}</p>
          ) : null}

          {initialStatus.storeResults.length > 0 ? (
            <details className="scheduledFetchDetails">
              <summary className="scheduledFetchDetailsSummary">
                店舗ごとの実行結果を見る（{initialStatus.storeResults.length}店舗）
              </summary>
              <div className="scheduledFetchRunTableWrap">
                <table className="scheduledFetchRunTable">
                  <thead>
                    <tr>
                      <th>店舗名</th>
                      <th>結果</th>
                      <th>追加日数</th>
                      <th>最新日</th>
                      <th>詳細</th>
                    </tr>
                  </thead>
                  <tbody>
                    {initialStatus.storeResults.map((row) => {
                      const rowMeta = STORE_RUN_STATUS_META[row.status] ?? {
                        label: row.status,
                        tone: "neutral",
                      };
                      return (
                        <tr key={row.storeId}>
                          <td>{row.storeName || row.storeId}</td>
                          <td>
                            <span
                              className={`scheduledFetchStatusPill scheduledFetchStatusPill-${rowMeta.tone}`}
                            >
                              {rowMeta.label}
                            </span>
                          </td>
                          <td>{row.daysAdded > 0 ? `+${row.daysAdded}日` : "0日"}</td>
                          <td>{row.latestDate || "—"}</td>
                          <td>{row.message || "—"}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </details>
          ) : null}
        </section>
      ) : null}

      <section className="tablePanel scheduledFetchSectionPanel">
        <details className="scheduledFetchDetails">
          <summary className="scheduledFetchDetailsSummary">
            定期取得の対象外となっている店舗について（更新停止・非対応など：{ineligibleStores.length}店舗）
          </summary>
          <p className="scheduledFetchExcludedLead">
            みんレポで更新が停止している店舗や、みんレポ以外の取得元店舗は定期取得の候補から除外しています。更新が再開されて「{STORE_REPORT_MINREPO_AVAILABLE_BADGE.emoji}」対象に戻った場合は自動で一覧へ表示されます。
          </p>
          {excludedFavoriteStores.length > 0 ? (
            <div className="scheduledFetchExcludedGroup">
              <h3 className="scheduledFetchExcludedHeading">
                お気に入り店舗のうち対象外（{excludedFavoriteStores.length}店舗）
              </h3>
              <ul className="scheduledFetchExcludedList">
                {excludedFavoriteStores.map((store) => (
                  <li key={store.id} className="scheduledFetchExcludedItem">
                    <span>
                      {store.storeName}
                      {store.reportRankEmoji ? ` ${store.reportRankEmoji}` : ""}
                    </span>
                    <span className="scheduledFetchStoreMeta">
                      {store.ineligibleReason}
                      {store.latestDate ? `（最終日 ${store.latestDate}）` : ""}
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          ) : null}
        </details>
      </section>
    </div>
  );
}
