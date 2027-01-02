import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  DEFAULT_SCHEDULED_FETCH_TIME,
  DEFAULT_SCHEDULED_FETCH_TIMEZONE,
  MAX_SCHEDULED_FETCH_STORES,
  SCHEDULED_FETCH_CONFIG_PATH,
  SCHEDULED_FETCH_STATUS_PATH,
  isStoreEligibleForScheduledFetch,
  moveScheduledFetchStoreId,
  normalizeScheduledFetchConfig,
  normalizeScheduledFetchStatus,
  normalizeScheduledFetchStoreIds,
  normalizeScheduledFetchTime,
  reorderScheduledFetchStoreIds,
} from "../lib/scheduled-fetch.js";

const WEB_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const REPO_ROOT = path.resolve(WEB_ROOT, "..", "..");

test("定期取得設定の正規化が既定値・重複排除・上限・時刻検証を正しく扱う", () => {
  assert.equal(SCHEDULED_FETCH_CONFIG_PATH, "scheduled-fetch/config.json");
  assert.equal(SCHEDULED_FETCH_STATUS_PATH, "scheduled-fetch/status.json");

  const emptyConfig = normalizeScheduledFetchConfig(null);
  assert.deepEqual(emptyConfig, {
    version: 1,
    enabled: true,
    scheduleTime: DEFAULT_SCHEDULED_FETCH_TIME,
    timezone: DEFAULT_SCHEDULED_FETCH_TIMEZONE,
    storeIds: [],
    updatedAt: "",
  });

  const normalized = normalizeScheduledFetchConfig({
    enabled: false,
    scheduleTime: "01:30",
    storeIds: [" store-a ", "store-b", "store-a", "", null],
    updatedAt: "2027-01-02T12:00:00Z",
  });
  assert.equal(normalized.enabled, false);
  assert.equal(normalized.scheduleTime, "01:30");
  assert.deepEqual(normalized.storeIds, ["store-a", "store-b"]);
  assert.equal(normalized.updatedAt, "2027-01-02T12:00:00Z");

  assert.equal(normalizeScheduledFetchTime("99:99"), DEFAULT_SCHEDULED_FETCH_TIME);
  assert.equal(normalizeScheduledFetchTime("invalid"), DEFAULT_SCHEDULED_FETCH_TIME);
  assert.equal(normalizeScheduledFetchTime("00:05"), "00:05");

  const oversized = Array.from({ length: MAX_SCHEDULED_FETCH_STORES + 10 }, (_, idx) => `store-${idx}`);
  assert.equal(normalizeScheduledFetchStoreIds(oversized).length, MAX_SCHEDULED_FETCH_STORES);
});

test("定期取得の対象店舗判定がみんレポ現役更新店舗のみ許可し、空重複・停止店・非みんレポ店を除外する", () => {
  assert.equal(
    isStoreEligibleForScheduledFetch(
      {
        id: "store-1c88c3f8594d",
        storeName: "キャロル96津福本店",
        storeUrl: "https://min-repo.com/tag/%E3%83%91%E3%83%BC%E3%83%A9%E3%83%BC%E3%82%AD%E3%83%A3%E3%83%AD%E3%83%AB%E6%B4%A5%E7%A6%8F%E6%9C%AC%E5%BA%97/",
        latestDate: "2026-12-31",
        isPendingRegistration: false,
      },
      { minrepoAvailable: true },
    ),
    true,
  );

  // 最新日が空の旧重複店舗は除外
  assert.equal(
    isStoreEligibleForScheduledFetch(
      {
        id: "store-a92f3e2763c8",
        storeName: "キャロル96津福本店",
        storeUrl: "https://min-repo.com/tag/%E3%83%91%E3%83%BC%E3%83%A9%E3%83%BC%E3%82%AD%E3%83%A3%E3%83%AD%E3%83%AB96%E6%B4%A5%E7%A6%8F%E6%9C%AC%E5%BA%97/",
        latestDate: "",
        isPendingRegistration: false,
      },
      { minrepoAvailable: true },
    ),
    false,
  );

  // 更新停止店舗（minrepoAvailable=false）は除外
  assert.equal(
    isStoreEligibleForScheduledFetch(
      {
        id: "store-dcf4251c5115",
        storeName: "ビームヒカリ",
        storeUrl: "https://min-repo.com/tag/beam-by-hikari/",
        latestDate: "2026-09-03",
        isPendingRegistration: false,
      },
      { minrepoAvailable: false },
    ),
    false,
  );

  // みんレポ以外のURLは除外
  assert.equal(
    isStoreEligibleForScheduledFetch(
      {
        id: "store-other",
        storeName: "別サイト店舗",
        storeUrl: "https://www.slorepo.com/hall/2397/",
        latestDate: "2027-01-01",
        isPendingRegistration: false,
      },
      { minrepoAvailable: true },
    ),
    false,
  );
});

test("定期取得の実行結果ステータスの正規化が正しく動作する", () => {
  assert.equal(normalizeScheduledFetchStatus(null), null);
  assert.equal(normalizeScheduledFetchStatus({}), null);

  const status = normalizeScheduledFetchStatus({
    status: "completed",
    startedAt: "2027-01-03T16:00:00Z",
    finishedAt: "2027-01-03T16:04:12Z",
    scheduleTime: "01:00",
    totalStores: 24,
    updatedStores: 20,
    upToDateStores: 4,
    skippedStores: 0,
    failedStores: 0,
    totalDaysAdded: 20,
    totalRecordsAdded: 6400,
    message: "全24店舗を確認完了",
    storeResults: [
      {
        storeId: "store-2b7418153cd1",
        storeName: "玉屋555大橋店",
        status: "updated",
        previousLatestDate: "2027-01-01",
        latestDate: "2027-01-02",
        daysAdded: 1,
        recordsAdded: 320,
        addedDates: ["2027-01-02"],
        message: "2027-01-02 を保存",
      },
      { invalid: true },
    ],
  });

  assert.equal(status.status, "completed");
  assert.equal(status.updatedStores, 20);
  assert.equal(status.storeResults.length, 1);
  assert.equal(status.storeResults[0].storeId, "store-2b7418153cd1");
  assert.deepEqual(status.storeResults[0].addedDates, ["2027-01-02"]);
});

test("定期取得画面・API・上部メニュー・自動実行スクリプトの配線とクライアントバンドル分離が正しい", () => {
  const topNavSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "top-navigation.js"),
    "utf8",
  );
  assert.match(topNavSource, /href:\s*"\/scheduled-fetch"/);
  assert.match(topNavSource, /label:\s*"定期取得"/);

  const pageSource = fs.readFileSync(
    path.join(WEB_ROOT, "app", "scheduled-fetch", "page.js"),
    "utf8",
  );
  assert.match(pageSource, /getCloudScheduledFetchConfig/);
  assert.match(pageSource, /getCloudScheduledFetchStatus/);
  assert.match(pageSource, /isStoreEligibleForScheduledFetch/);
  assert.match(pageSource, /ScheduledFetchManager/);

  const clientSource = fs.readFileSync(
    path.join(WEB_ROOT, "components", "scheduled-fetch-manager.js"),
    "utf8",
  );
  assert.match(clientSource, /\/api\/scheduled-fetch/);
  assert.match(clientSource, /moveScheduledFetchStoreId/);
  assert.match(clientSource, /reorderScheduledFetchStoreIds/);
  assert.match(clientSource, /queueAutoSave/);
  assert.match(clientSource, /flushAutoSave/);
  assert.doesNotMatch(clientSource, /この内容で保存する/);
  assert.doesNotMatch(clientSource, /変更を保存する/);
  assert.match(clientSource, /onDragStart=/);
  assert.match(clientSource, /onDragEnter=/);
  assert.match(clientSource, /onDrop=/);
  assert.match(clientSource, /data-scheduled-store-id=/);
  assert.doesNotMatch(clientSource, /from\s+["']\.\.\/lib\/store-reports["']/);

  const apiSource = fs.readFileSync(
    path.join(WEB_ROOT, "app", "api", "scheduled-fetch", "route.js"),
    "utf8",
  );
  assert.match(apiSource, /export async function GET/);
  assert.match(apiSource, /export async function PATCH/);
  assert.match(apiSource, /isStoreEligibleForScheduledFetch/);

  const runnerSource = fs.readFileSync(
    path.join(REPO_ROOT, "apps", "gui", "run_scheduled_fetch.py"),
    "utf8",
  );
  assert.match(runnerSource, /class PacedMinRepoScraper/);
  assert.match(runnerSource, /random\.uniform/);
  assert.match(runnerSource, /scheduled-fetch\/config\.json/);
  assert.match(runnerSource, /scheduled-fetch\/status\.json/);
});

test("定期取得の優先順位並び替え関数が元の配列を壊さず安全に順序変更できる", () => {
  const original = ["store-1", "store-2", "store-3", "store-4"];

  // 後ろから先頭へドラッグ移動
  assert.deepEqual(reorderScheduledFetchStoreIds(original, 3, 0), [
    "store-4",
    "store-1",
    "store-2",
    "store-3",
  ]);
  // 先頭から途中へ移動
  assert.deepEqual(reorderScheduledFetchStoreIds(original, 0, 2), [
    "store-2",
    "store-3",
    "store-1",
    "store-4",
  ]);
  // ID指定でドラッグ先へ移動
  assert.deepEqual(moveScheduledFetchStoreId(original, "store-3", "store-1"), [
    "store-3",
    "store-1",
    "store-2",
    "store-4",
  ]);
  assert.deepEqual(moveScheduledFetchStoreId(original, "store-1", "store-4"), [
    "store-2",
    "store-3",
    "store-4",
    "store-1",
  ]);
  // 範囲外や存在しないID指定でも安全に元の順序を維持
  assert.deepEqual(reorderScheduledFetchStoreIds(original, -1, 2), original);
  assert.deepEqual(reorderScheduledFetchStoreIds(original, 1, 99), original);
  assert.deepEqual(moveScheduledFetchStoreId(original, "store-x", "store-1"), original);
  assert.deepEqual(moveScheduledFetchStoreId(original, "store-1", "store-1"), original);
  // 元の配列が変更されていないこと
  assert.deepEqual(original, ["store-1", "store-2", "store-3", "store-4"]);
});
