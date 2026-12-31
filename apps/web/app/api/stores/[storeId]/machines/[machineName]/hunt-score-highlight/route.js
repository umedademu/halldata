import { NextResponse } from "next/server";

import {
  getMachineHuntScoreHighlight,
  getStoreIdentity,
} from "../../../../../../../lib/data";
import { getDefaultHuntScoreLogicKey } from "../../../../../../../lib/hunt-score";

export const dynamic = "force-dynamic";

export async function GET(request, { params }) {
  const resolvedParams = await params;
  const storeId = String(resolvedParams.storeId ?? "").trim();
  const machineName = decodeURIComponent(String(resolvedParams.machineName ?? "").trim());
  const searchParams = new URL(request.url).searchParams;
  const differenceMode = searchParams.get("differenceMode") ?? undefined;
  const settingEstimateMode = searchParams.get("settingEstimateMode") ?? undefined;
  const scope = String(searchParams.get("scope") ?? "").trim();
  const dateRange = {
    startDate: searchParams.get("startDate") ?? "",
    endDate: searchParams.get("endDate") ?? "",
  };
  const storeIdentity = await getStoreIdentity(storeId).catch(() => null);
  const huntScoreLogicKey = getDefaultHuntScoreLogicKey(storeIdentity?.storeName ?? "");
  const highlight = await getMachineHuntScoreHighlight(
    storeId,
    huntScoreLogicKey,
    differenceMode,
    settingEstimateMode,
    dateRange,
    scope === "machine" ? [machineName] : null,
  );

  if (!highlight) {
    return NextResponse.json({ error: "狙い度データがありません。" }, { status: 404 });
  }

  return NextResponse.json(highlight);
}
