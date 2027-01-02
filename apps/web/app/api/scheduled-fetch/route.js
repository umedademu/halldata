import { NextResponse } from "next/server";

import {
  getCloudScheduledFetchConfig,
  getCloudScheduledFetchStatus,
  getStoreList,
  updateCloudScheduledFetchConfig,
} from "../../../lib/data";
import {
  isStoreEligibleForScheduledFetch,
  normalizeScheduledFetchStoreIds,
  normalizeScheduledFetchTime,
} from "../../../lib/scheduled-fetch";
import {
  getStoreInvestigationReportBadges,
  resolveStoreMinrepoAvailability,
} from "../../../lib/store-reports";

export const dynamic = "force-dynamic";

function errorResponse(message, status = 400) {
  return NextResponse.json({ error: message }, { status });
}

async function listEligibleMinrepoStoreIdSet() {
  const stores = await getStoreList();
  const referenceLatestDate = stores.reduce((latest, store) => {
    const candidate = String(store?.latestDate ?? "").trim();
    return candidate > latest ? candidate : latest;
  }, "");
  const eligibleIds = new Set();

  for (const store of stores) {
    const reportBadges = getStoreInvestigationReportBadges(store);
    const minrepoAvailable = resolveStoreMinrepoAvailability(
      store,
      reportBadges,
      referenceLatestDate,
    );
    if (isStoreEligibleForScheduledFetch(store, { minrepoAvailable })) {
      eligibleIds.add(store.id);
    }
  }

  return eligibleIds;
}

export async function GET() {
  try {
    const [config, status] = await Promise.all([
      getCloudScheduledFetchConfig(),
      getCloudScheduledFetchStatus(),
    ]);
    return NextResponse.json({ config, status });
  } catch (error) {
    return errorResponse(
      error instanceof Error ? error.message : "定期取得設定を読み込めませんでした。",
      500,
    );
  }
}

export async function PATCH(request) {
  try {
    const body = await request.json().catch(() => null);
    if (!body || typeof body !== "object") {
      return errorResponse("保存内容を読み取れませんでした。");
    }

    const currentConfig = await getCloudScheduledFetchConfig();
    const hasStoreIds = Array.isArray(body.storeIds);
    const hasEnabled = typeof body.enabled === "boolean";
    const hasScheduleTime = typeof body.scheduleTime === "string" && body.scheduleTime.trim() !== "";

    if (!hasStoreIds && !hasEnabled && !hasScheduleTime) {
      return errorResponse("更新する項目を指定してください。");
    }

    let nextStoreIds = currentConfig.storeIds;
    const rejectedStoreIds = [];

    if (hasStoreIds) {
      const requestedIds = normalizeScheduledFetchStoreIds(body.storeIds);
      const eligibleIds = await listEligibleMinrepoStoreIdSet();
      const acceptedIds = [];
      for (const storeId of requestedIds) {
        if (eligibleIds.has(storeId)) {
          acceptedIds.push(storeId);
        } else {
          rejectedStoreIds.push(storeId);
        }
      }
      nextStoreIds = acceptedIds;
    }

    const config = await updateCloudScheduledFetchConfig({
      enabled: hasEnabled ? body.enabled : currentConfig.enabled,
      scheduleTime: hasScheduleTime
        ? normalizeScheduledFetchTime(body.scheduleTime)
        : currentConfig.scheduleTime,
      storeIds: nextStoreIds,
      updatedAt: new Date().toISOString(),
    });

    return NextResponse.json({
      config,
      rejectedStoreIds,
    });
  } catch (error) {
    return errorResponse(
      error instanceof Error ? error.message : "定期取得設定を保存できませんでした。",
      500,
    );
  }
}
