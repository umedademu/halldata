import { createHash, createHmac } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

import {
  buildMachineEvaluationSettingsSignature,
  buildPrecomputedBacktestPayload,
  buildPrecomputedBacktestSnapshotPath,
  DEFAULT_PRECOMPUTED_BACKTEST_DAYS,
  isPrecomputedBacktestPayloadValid,
  listDefaultPrecomputeLogicKeysForStore,
  normalizeRawRecordsForPrecompute,
} from "../lib/backtest-precompute.js";
import {
  CROSS_STORE_MACHINE_INDEX_PATH,
  buildCrossStoreMachineIndexRecord,
  isCrossStoreMachineIndexRecordFresh,
  mergeCrossStoreMachineIndexPayload,
} from "../lib/cross-store-machine-index.js";
import {
  buildHuntScoreSnapshots,
  isHuntScoreTargetStore,
  listHuntScoreSourceMachineNamesForStoreMachines,
  listHuntScoreTargetMachineNamesForStoreMachines,
} from "../lib/hunt-score.js";
import {
  canonicalMachineName,
  listEquivalentMachineNames,
  normalizeDifferenceMode,
} from "../lib/machine-difference.js";
import {
  buildStoreMachineEvaluationSettings,
  decorateSnapshotsWithMachineEvaluation,
} from "../lib/machine-evaluation.js";
import { normalizeSettingEstimateMode } from "../lib/setting-estimates.js";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(SCRIPT_DIR, "..", "..", "..");
const DEFAULT_WEB_DATA_DIR = path.join(ROOT_DIR, "apps", "web", "public", "halldata-static");
const MACHINE_EVALUATION_HISTORY_WINDOW_DAYS = 60;
const SOURCE_BUFFER_DAYS = 70;
const NEXT_RESULT_BUFFER_DAYS = 7;

function loadEnvSettings(rootDir = ROOT_DIR) {
  const settings = {};
  for (const filename of ["env.local", ".env.local"]) {
    const filePath = path.join(rootDir, filename);
    if (!fs.existsSync(filePath)) {
      continue;
    }
    for (const rawLine of fs.readFileSync(filePath, "utf8").split(/\r?\n/u)) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#") || !line.includes("=")) {
        continue;
      }
      const cleaned = line.startsWith("export ") ? line.slice(7).trim() : line;
      const eqIndex = cleaned.indexOf("=");
      const key = cleaned.slice(0, eqIndex).trim();
      let value = cleaned.slice(eqIndex + 1).trim();
      if (
        value.length >= 2 &&
        ((value.startsWith('"') && value.endsWith('"')) ||
          (value.startsWith("'") && value.endsWith("'")))
      ) {
        value = value.slice(1, -1);
      }
      settings[key] = value;
    }
  }
  for (const [key, value] of Object.entries(process.env)) {
    if (typeof value === "string") {
      settings[key] = value;
    }
  }
  return settings;
}

function buildR2Client(settings) {
  const accountId = String(settings.CLOUDFLARE_ACCOUNT_ID ?? "").trim();
  const bucketName = String(settings.CLOUDFLARE_R2_BUCKET_NAME ?? "").trim();
  const accessKeyId = String(settings.CLOUDFLARE_R2_ACCESS_KEY_ID ?? "").trim();
  const secretAccessKey = String(settings.CLOUDFLARE_R2_SECRET_ACCESS_KEY ?? "").trim();
  const endpoint = (
    String(settings.CLOUDFLARE_R2_ENDPOINT ?? "").trim() ||
    (accountId ? `https://${accountId}.r2.cloudflarestorage.com` : "")
  ).replace(/\/+$/u, "");
  const publicBaseUrl = (
    String(settings.CLOUDFLARE_R2_PUBLIC_BASE_URL ?? "").trim() ||
    String(settings.CLOUDFLARE_R2_PUBLIC_URL ?? "").trim()
  ).replace(/\/+$/u, "");

  if (!endpoint || !bucketName || !accessKeyId || !secretAccessKey) {
    return null;
  }

  function signHeaders(method, normalizedKey, bodyBuffer, extraHeaders = {}) {
    const encodedKey = normalizedKey
      .split("/")
      .map((segment) => encodeURIComponent(segment))
      .join("/");
    const url = new URL(`${endpoint}/${encodeURIComponent(bucketName)}/${encodedKey}`);
    const now = new Date();
    const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/gu, "");
    const dateStamp = now.toISOString().slice(0, 10).replaceAll("-", "");
    const payloadHash = createHash("sha256").update(bodyBuffer).digest("hex");

    const headers = {
      host: url.host,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    };
    for (const [k, v] of Object.entries(extraHeaders)) {
      headers[k.toLowerCase()] = v;
    }
    const sortedHeaderNames = Object.keys(headers).sort();
    const canonicalHeaders = sortedHeaderNames
      .map((name) => `${name}:${String(headers[name]).trim()}\n`)
      .join("");
    const signedHeaders = sortedHeaderNames.join(";");
    const canonicalRequest = [
      method.toUpperCase(),
      url.pathname,
      "",
      canonicalHeaders,
      signedHeaders,
      payloadHash,
    ].join("\n");
    const credentialScope = `${dateStamp}/auto/s3/aws4_request`;
    const stringToSign = [
      "AWS4-HMAC-SHA256",
      amzDate,
      credentialScope,
      createHash("sha256").update(canonicalRequest, "utf8").digest("hex"),
    ].join("\n");

    const dateKey = createHmac("sha256", `AWS4${secretAccessKey}`).update(dateStamp, "utf8").digest();
    const regionKey = createHmac("sha256", dateKey).update("auto", "utf8").digest();
    const serviceKey = createHmac("sha256", regionKey).update("s3", "utf8").digest();
    const signingKey = createHmac("sha256", serviceKey).update("aws4_request", "utf8").digest();
    const signature = createHmac("sha256", signingKey).update(stringToSign, "utf8").digest("hex");

    headers.authorization = `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${credentialScope},SignedHeaders=${signedHeaders},Signature=${signature}`;
    return { url: url.toString(), headers };
  }

  async function requestWithRetry(method, relativePath, bodyBuffer = Buffer.alloc(0), extraHeaders = {}) {
    const normalizedKey = String(relativePath ?? "").replace(/\\/gu, "/").replace(/^\/+/u, "");
    let lastError = null;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const { url, headers } = signHeaders(method, normalizedKey, bodyBuffer, extraHeaders);
      try {
        const response = await fetch(url, {
          method,
          headers,
          body: method === "GET" || method === "HEAD" ? undefined : bodyBuffer,
        });
        if (response.status < 500 || attempt === 2) {
          return response;
        }
      } catch (error) {
        lastError = error;
        if (attempt === 2) {
          throw error;
        }
      }
      await new Promise((resolve) => setTimeout(resolve, 1000 * (attempt + 1)));
    }
    throw lastError ?? new Error(`R2 request failed: ${relativePath}`);
  }

  return {
    async readJson(relativePath) {
      const normalizedKey = String(relativePath ?? "").replace(/\\/gu, "/").replace(/^\/+/u, "");
      if (publicBaseUrl) {
        try {
          const publicUrl = `${publicBaseUrl}/${normalizedKey
            .split("/")
            .map((segment) => encodeURIComponent(segment))
            .join("/")}`;
          const response = await fetch(publicUrl, { cache: "no-store" });
          if (response.status === 404) {
            return null;
          }
          if (response.ok) {
            return response.json();
          }
        } catch {
          // Fall back to signed S3 GET below.
        }
      }
      const response = await requestWithRetry("GET", normalizedKey);
      if (response.status === 404) {
        return null;
      }
      if (!response.ok) {
        throw new Error(`R2 read failed (${response.status}): ${normalizedKey}`);
      }
      return response.json();
    },
    async writeJson(relativePath, payload, writeOptions = {}) {
      const body = Buffer.from(JSON.stringify(payload), "utf8");
      const headers = {
        "content-type": "application/json; charset=utf-8",
      };
      if (writeOptions?.cacheControl) {
        headers["cache-control"] = String(writeOptions.cacheControl);
      }
      const response = await requestWithRetry("PUT", relativePath, body, headers);
      if (!response.ok) {
        throw new Error(`R2 write failed (${response.status}): ${relativePath}`);
      }
      return body.length;
    },
  };
}

function buildLocalStorage(webDataDir) {
  return {
    async readJson(relativePath) {
      const targetPath = path.join(webDataDir, relativePath);
      if (!fs.existsSync(targetPath)) {
        return null;
      }
      return JSON.parse(fs.readFileSync(targetPath, "utf8"));
    },
    async writeJson(relativePath, payload) {
      const targetPath = path.join(webDataDir, relativePath);
      fs.mkdirSync(path.dirname(targetPath), { recursive: true });
      const text = JSON.stringify(payload);
      const tmpPath = `${targetPath}.${process.pid}.tmp`;
      fs.writeFileSync(tmpPath, text, "utf8");
      fs.renameSync(tmpPath, targetPath);
      return Buffer.byteLength(text, "utf8");
    },
  };
}

function shiftDateText(dateText, days) {
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(String(dateText ?? ""))) {
    return null;
  }
  const baseDate = new Date(`${dateText}T00:00:00Z`);
  if (Number.isNaN(baseDate.getTime())) {
    return null;
  }
  baseDate.setUTCDate(baseDate.getUTCDate() + days);
  return baseDate.toISOString().slice(0, 10);
}

function buildEventFiltersFromStore(store) {
  const dayTails = Array.isArray(store?.eventDayTails) ? store.eventDayTails : [];
  const monthDays = Array.isArray(store?.eventMonthDays) ? store.eventMonthDays : [];
  const weekdays = Array.isArray(store?.eventWeekdays) ? store.eventWeekdays : [];
  const zoro = Boolean(store?.eventZoro);
  return {
    dayTails,
    monthDays,
    weekdays,
    zoro,
    isActive: dayTails.length > 0 || monthDays.length > 0 || weekdays.length > 0 || zoro,
  };
}

function hasAnyConfiguredMachineEvaluation(settingRows = []) {
  return (Array.isArray(settingRows) ? settingRows : []).some((setting) =>
    Boolean(setting?.logicKey && setting?.conditionKey),
  );
}

export function computePrecomputedFilesForStore({
  staticStore,
  records,
  logicKeys = null,
  scoreDifferenceModes = ["bonus"],
  settingEstimateModes = ["bonus"],
  days = DEFAULT_PRECOMPUTED_BACKTEST_DAYS,
}) {
  const store = staticStore?.store ?? {};
  const storeId = String(store.id ?? "").trim();
  const storeName = String(store.storeName ?? store.store_name ?? "").trim();
  if (!storeId || !storeName || !isHuntScoreTargetStore(storeName)) {
    return [];
  }

  const normalizedRecords = normalizeRawRecordsForPrecompute(records, storeId);
  if (normalizedRecords.length === 0) {
    return [];
  }

  const allMachineNames = [
    ...new Set([
      ...(Array.isArray(staticStore?.machines)
        ? staticStore.machines.map((m) => String(m?.machineName ?? "").trim())
        : []),
      ...normalizedRecords.map((row) => String(row.machine_name ?? "").trim()),
    ].filter(Boolean)),
  ];
  const availableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    storeName,
    allMachineNames,
  );
  if (availableMachineNames.length === 0) {
    return [];
  }

  const sourceMachineNames = listHuntScoreSourceMachineNamesForStoreMachines(
    storeName,
    availableMachineNames,
  );
  const sourceMachineCanonicalSet = new Set(
    sourceMachineNames
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName)
      .filter(Boolean),
  );

  const allDates = [...new Set(normalizedRecords.map((row) => row.target_date))].sort();
  const earliestStoreDate = allDates[0] ?? null;
  const latestStoreDate =
    String(staticStore?.summary?.latestDate ?? "").trim() || allDates.at(-1) || null;
  if (!latestStoreDate) {
    return [];
  }

  const normalizedDays = days === "all" || !Number.isFinite(Number(days)) || Number(days) <= 0
    ? null
    : Math.floor(Number(days));
  const desiredStartDate = normalizedDays
    ? shiftDateText(latestStoreDate, -(normalizedDays - 1))
    : earliestStoreDate;
  const coversFullHistory =
    !normalizedDays || !earliestStoreDate || !desiredStartDate || earliestStoreDate >= desiredStartDate;
  const targetDateRange = coversFullHistory
    ? { startDate: earliestStoreDate, endDate: latestStoreDate }
    : { startDate: desiredStartDate, endDate: latestStoreDate };

  const sourceStartDate = coversFullHistory
    ? null
    : shiftDateText(desiredStartDate, -SOURCE_BUFFER_DAYS);
  const sourceEndDate = shiftDateText(latestStoreDate, NEXT_RESULT_BUFFER_DAYS);

  const storeRowsInRange = normalizedRecords.filter((row) => {
    if (sourceStartDate && row.target_date < sourceStartDate) {
      return false;
    }
    if (sourceEndDate && row.target_date > sourceEndDate) {
      return false;
    }
    return true;
  });
  const targetRowsInRange = storeRowsInRange.filter((row) =>
    sourceMachineCanonicalSet.has(canonicalMachineName(row.machine_name)),
  );
  if (targetRowsInRange.length === 0) {
    return [];
  }

  const defaultMachineEvaluationSettings = buildStoreMachineEvaluationSettings(
    storeName,
    availableMachineNames,
    {},
  );
  const hasDefaultMachineEval = hasAnyConfiguredMachineEvaluation(defaultMachineEvaluationSettings);
  const machineEvaluationSignature = buildMachineEvaluationSettingsSignature(
    defaultMachineEvaluationSettings,
  );
  const machineEvaluationMachineNames = hasDefaultMachineEval
    ? defaultMachineEvaluationSettings
        .filter((setting) => Boolean(setting?.logicKey && setting?.conditionKey))
        .map((setting) => setting.machineName)
    : [];
  const eventFilters = buildEventFiltersFromStore(store);

  const resolvedLogicKeys =
    Array.isArray(logicKeys) && logicKeys.length > 0
      ? [...new Set(logicKeys.map((k) => String(k ?? "").trim()).filter(Boolean))]
      : listDefaultPrecomputeLogicKeysForStore(storeName);

  const files = [];
  for (const scoreDiffModeRaw of scoreDifferenceModes) {
    const scoreDifferenceMode = normalizeDifferenceMode(scoreDiffModeRaw);
    for (const settingEstModeRaw of settingEstimateModes) {
      const settingEstimateMode = normalizeSettingEstimateMode(settingEstModeRaw);
      let sharedMachineEvaluationByDate = null;

      for (const logicKey of resolvedLogicKeys) {
        const shouldComputeMachineEvalNow =
          hasDefaultMachineEval && sharedMachineEvaluationByDate === null;
        const baseSnapshots = buildHuntScoreSnapshots(
          targetRowsInRange,
          targetRowsInRange,
          storeName,
          logicKey,
          scoreDifferenceMode,
          {
            targetDateRange,
            settingEstimateMode,
            machineEvaluationHistoryWindowDays: shouldComputeMachineEvalNow
              ? MACHINE_EVALUATION_HISTORY_WINDOW_DAYS
              : undefined,
            includeMachineEvaluationMetrics: shouldComputeMachineEvalNow,
            machineEvaluationMachineNames: shouldComputeMachineEvalNow
              ? machineEvaluationMachineNames
              : [],
          },
        );
        if (baseSnapshots.length === 0) {
          continue;
        }

        let decoratedSnapshots = baseSnapshots;
        if (shouldComputeMachineEvalNow) {
          decoratedSnapshots = decorateSnapshotsWithMachineEvaluation(
            baseSnapshots,
            defaultMachineEvaluationSettings,
            {
              storeName,
              dateSpecificRanking: false,
              beamHikariNeoSpatialSelectionEnabled: false,
              eventFilters,
            },
          );
          sharedMachineEvaluationByDate = new Map();
          for (const snapshot of decoratedSnapshots) {
            const evalByRowKey = new Map();
            for (const row of Array.isArray(snapshot?.rows) ? snapshot.rows : []) {
              if (row?.machineEvaluation) {
                evalByRowKey.set(String(row.rowKey ?? ""), row.machineEvaluation);
              }
            }
            sharedMachineEvaluationByDate.set(String(snapshot?.baseDate ?? ""), evalByRowKey);
          }
        } else if (hasDefaultMachineEval && sharedMachineEvaluationByDate) {
          decoratedSnapshots = baseSnapshots.map((snapshot) => {
            const evalByRowKey = sharedMachineEvaluationByDate.get(
              String(snapshot?.baseDate ?? ""),
            );
            if (!evalByRowKey || evalByRowKey.size === 0) {
              return snapshot;
            }
            return {
              ...snapshot,
              rows: (Array.isArray(snapshot?.rows) ? snapshot.rows : []).map((row) => {
                const sharedEval = evalByRowKey.get(String(row?.rowKey ?? ""));
                return sharedEval ? { ...row, machineEvaluation: sharedEval } : row;
              }),
            };
          });
        }

        const payload = buildPrecomputedBacktestPayload({
          staticStore,
          snapshots: decoratedSnapshots,
          logicKey,
          scoreDifferenceMode,
          settingEstimateMode,
          coverageStartDate: targetDateRange.startDate,
          coverageEndDate: targetDateRange.endDate,
          coversFullHistory,
          coversAllTargetMachines: true,
          includesDefaultMachineEvaluation: hasDefaultMachineEval,
          machineEvaluationSignature,
          availableMachineNames,
        });
        if (!payload) {
          continue;
        }

        const relativePath = buildPrecomputedBacktestSnapshotPath(
          storeId,
          logicKey,
          scoreDifferenceMode,
          settingEstimateMode,
        );
        files.push({
          path: relativePath,
          payload,
        });
      }
    }
  }

  return files;
}

async function loadTargetMachineRecordsForStaticStore(storage, staticStore) {
  const store = staticStore?.store ?? {};
  const storeName = String(store.storeName ?? store.store_name ?? "").trim();
  const machines = Array.isArray(staticStore?.machines) ? staticStore.machines : [];
  const allMachineNames = machines.map((m) => String(m?.machineName ?? "").trim()).filter(Boolean);
  const targetMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    storeName,
    allMachineNames,
  );
  const sourceMachineNames = listHuntScoreSourceMachineNamesForStoreMachines(
    storeName,
    targetMachineNames,
  );
  const allowedCanonicalSet = new Set(
    sourceMachineNames
      .flatMap((name) => listEquivalentMachineNames(name))
      .map(canonicalMachineName)
      .filter(Boolean),
  );
  const dataFiles = [
    ...new Set(
      machines
        .filter((machine) => allowedCanonicalSet.has(canonicalMachineName(machine?.machineName)))
        .map((machine) => String(machine?.dataFile ?? "").trim())
        .filter(Boolean),
    ),
  ];

  const recordGroups = await Promise.all(
    dataFiles.map(async (dataFile) => {
      const payload = await storage.readJson(dataFile);
      return Array.isArray(payload?.records) ? payload.records : [];
    }),
  );
  const inlineRecords = Array.isArray(staticStore?.records) ? staticStore.records : [];
  return [...inlineRecords, ...recordGroups.flat()];
}

async function buildCrossStoreMachineIndexFromStorage(storage, targets, options, preloadedStoresById = new Map()) {
  const existingIndex = options.force ? null : await storage.readJson(CROSS_STORE_MACHINE_INDEX_PATH);
  const existingStoresMap =
    existingIndex?.stores && typeof existingIndex.stores === "object"
      ? existingIndex.stores
      : {};
  const updatedRecords = {};
  let freshCount = 0;
  let fetchedCount = 0;
  let failedCount = 0;

  await runWithConcurrency(targets, Math.max(options.concurrency, 8), async (entry) => {
    const storeId = String(entry?.id ?? "").trim();
    if (!storeId) {
      return;
    }
    const existingRecord = existingStoresMap[storeId];
    if (!options.force && existingRecord && isCrossStoreMachineIndexRecordFresh(existingRecord, entry)) {
      freshCount += 1;
      return;
    }
    try {
      const staticStore =
        preloadedStoresById.get(storeId) ??
        (await storage.readJson(String(entry?.dataFile ?? "").trim() || `stores/${storeId}.json`));
      if (!staticStore || !staticStore.store) {
        return;
      }
      const record = buildCrossStoreMachineIndexRecord(staticStore, entry);
      if (record) {
        updatedRecords[storeId] = record;
        fetchedCount += 1;
      }
    } catch {
      failedCount += 1;
    }
  });

  const mergedPayload = mergeCrossStoreMachineIndexPayload(existingIndex, updatedRecords);
  let bytes = Buffer.byteLength(JSON.stringify(mergedPayload), "utf8");
  const updatedCount = Object.keys(updatedRecords).length;
  if (!options.dryRun && (updatedCount > 0 || !existingIndex)) {
    bytes = await storage.writeJson(CROSS_STORE_MACHINE_INDEX_PATH, mergedPayload, {
      cacheControl: "no-store",
    });
  }

  return {
    path: CROSS_STORE_MACHINE_INDEX_PATH,
    totalStores: Object.keys(mergedPayload.stores).length,
    freshStores: freshCount,
    updatedStores: updatedCount,
    fetchedStores: fetchedCount,
    failedStores: failedCount,
    sizeKB: Math.round(bytes / 1024),
  };
}

async function processStoreFromStorage(storage, storeEntry, options, loadedStoreSink = null) {
  const dataFile = String(storeEntry?.dataFile ?? "").trim() || `stores/${storeEntry.id}.json`;
  const staticStore = await storage.readJson(dataFile);
  if (!staticStore || !staticStore.store) {
    return { status: "skipped", reason: "missing-store" };
  }

  const storeId = String(staticStore.store.id ?? "").trim();
  if (loadedStoreSink && storeId) {
    loadedStoreSink.set(storeId, staticStore);
  }
  const storeName = String(staticStore.store.storeName ?? "").trim();
  if (!storeId || !storeName || !isHuntScoreTargetStore(storeName)) {
    return { status: "skipped", reason: "not-target-store" };
  }

  const availableMachineNames = listHuntScoreTargetMachineNamesForStoreMachines(
    storeName,
    (Array.isArray(staticStore.machines) ? staticStore.machines : []).map((m) => m?.machineName),
  );
  if (availableMachineNames.length === 0) {
    return { status: "skipped", reason: "no-target-machines" };
  }

  const defaultMachineEvaluationSettings = buildStoreMachineEvaluationSettings(
    storeName,
    availableMachineNames,
    {},
  );
  const hasDefaultMachineEval = hasAnyConfiguredMachineEvaluation(defaultMachineEvaluationSettings);
  const machineEvaluationSignature = buildMachineEvaluationSettingsSignature(
    defaultMachineEvaluationSettings,
  );
  const logicKeys =
    options.logicKeys.length > 0
      ? options.logicKeys
      : listDefaultPrecomputeLogicKeysForStore(storeName);

  if (!options.force) {
    const latestDate = String(staticStore?.summary?.latestDate ?? "").trim();
    const desiredStartDate =
      options.days === "all"
        ? null
        : shiftDateText(latestDate, -(Number(options.days) - 1));
    let allFresh = true;
    for (const diffMode of options.scoreDifferenceModes) {
      for (const setMode of options.settingEstimateModes) {
        for (const logicKey of logicKeys) {
          const relPath = buildPrecomputedBacktestSnapshotPath(storeId, logicKey, diffMode, setMode);
          const existing = await storage.readJson(relPath);
          if (
            !isPrecomputedBacktestPayloadValid(existing, {
              staticStore,
              logicKey,
              scoreDifferenceMode: diffMode,
              settingEstimateMode: setMode,
              targetDateRange: { startDate: desiredStartDate, endDate: latestDate },
              requireAllTargetMachines: true,
              requireDefaultMachineEvaluation: hasDefaultMachineEval,
              expectedMachineEvaluationSignature: machineEvaluationSignature,
            })
          ) {
            allFresh = false;
            break;
          }
        }
        if (!allFresh) {
          break;
        }
      }
      if (!allFresh) {
        break;
      }
    }
    if (allFresh) {
      return { status: "skipped", reason: "fresh", storeName };
    }
  }

  const records = await loadTargetMachineRecordsForStaticStore(storage, staticStore);
  const files = computePrecomputedFilesForStore({
    staticStore,
    records,
    logicKeys,
    scoreDifferenceModes: options.scoreDifferenceModes,
    settingEstimateModes: options.settingEstimateModes,
    days: options.days,
  });
  let totalBytes = 0;
  if (!options.dryRun) {
    for (const file of files) {
      totalBytes += await storage.writeJson(file.path, file.payload);
    }
  }
  return {
    status: "updated",
    storeName,
    fileCount: files.length,
    bytes: totalBytes,
  };
}

function parseCliArgs(argv) {
  const options = {
    stdin: false,
    stdout: false,
    allStores: false,
    buildMachineIndex: false,
    storeId: "",
    storeName: "",
    destination: "r2",
    webDataDir: DEFAULT_WEB_DATA_DIR,
    logicKeys: [],
    scoreDifferenceModes: ["bonus"],
    settingEstimateModes: ["bonus"],
    days: DEFAULT_PRECOMPUTED_BACKTEST_DAYS,
    concurrency: 4,
    limit: 0,
    force: false,
    dryRun: false,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--stdin") options.stdin = true;
    else if (arg === "--stdout") options.stdout = true;
    else if (arg === "--all-stores") options.allStores = true;
    else if (arg === "--build-machine-index") options.buildMachineIndex = true;
    else if (arg === "--force") options.force = true;
    else if (arg === "--dry-run") options.dryRun = true;
    else if (arg === "--store-id") options.storeId = String(argv[++i] ?? "").trim();
    else if (arg === "--store-name") options.storeName = String(argv[++i] ?? "").trim();
    else if (arg === "--destination") options.destination = String(argv[++i] ?? "r2").trim();
    else if (arg === "--web-data-dir") options.webDataDir = path.resolve(String(argv[++i] ?? ""));
    else if (arg === "--logic") {
      options.logicKeys.push(
        ...String(argv[++i] ?? "")
          .split(",")
          .map((v) => v.trim())
          .filter(Boolean),
      );
    } else if (arg === "--diff-mode") {
      options.scoreDifferenceModes = String(argv[++i] ?? "bonus")
        .split(",")
        .map((v) => v.trim())
        .filter(Boolean);
    } else if (arg === "--setting-mode") {
      options.settingEstimateModes = String(argv[++i] ?? "bonus")
        .split(",")
        .map((v) => v.trim())
        .filter(Boolean);
    } else if (arg === "--days") {
      const raw = String(argv[++i] ?? "").trim();
      options.days = raw === "all" ? "all" : Math.max(1, Number(raw) || DEFAULT_PRECOMPUTED_BACKTEST_DAYS);
    } else if (arg === "--concurrency") {
      options.concurrency = Math.max(1, Math.min(12, Number(argv[++i]) || 4));
    } else if (arg === "--limit") {
      options.limit = Math.max(0, Number(argv[++i]) || 0);
    }
  }
  return options;
}

async function readStdinText() {
  const chunks = [];
  for await (const chunk of process.stdin) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

async function runWithConcurrency(items, concurrency, worker) {
  const results = new Array(items.length);
  let nextIndex = 0;
  async function runner() {
    while (nextIndex < items.length) {
      const currentIndex = nextIndex;
      nextIndex += 1;
      results[currentIndex] = await worker(items[currentIndex], currentIndex);
    }
  }
  const workerCount = Math.min(concurrency, Math.max(1, items.length));
  await Promise.all(Array.from({ length: workerCount }, () => runner()));
  return results;
}

async function main() {
  const options = parseCliArgs(process.argv.slice(2));
  const startedAt = performance.now();

  if (options.stdin) {
    const rawText = await readStdinText();
    const input = JSON.parse(rawText);
    const files = computePrecomputedFilesForStore({
      staticStore: input.storePayload,
      records: input.records ?? [],
      logicKeys: input.logicKeys ?? (options.logicKeys.length > 0 ? options.logicKeys : null),
      scoreDifferenceModes: input.scoreDifferenceModes ?? options.scoreDifferenceModes,
      settingEstimateModes: input.settingEstimateModes ?? options.settingEstimateModes,
      days: input.days ?? options.days,
    });
    if (options.stdout) {
      process.stdout.write(JSON.stringify({ files }));
      return;
    }
    const storage =
      options.destination === "local"
        ? buildLocalStorage(options.webDataDir)
        : buildR2Client(loadEnvSettings(ROOT_DIR));
    if (!storage) {
      throw new Error("R2 の接続設定が見つかりません。");
    }
    for (const file of files) {
      await storage.writeJson(file.path, file.payload);
    }
    process.stdout.write(JSON.stringify({ updated: files.length }));
    return;
  }

  const storage =
    options.destination === "local"
      ? buildLocalStorage(options.webDataDir)
      : buildR2Client(loadEnvSettings(ROOT_DIR));
  if (!storage) {
    throw new Error(".env.local に R2 の接続情報を設定してください。");
  }

  let targets = [];
  if (options.storeId && !options.allStores) {
    targets = [{ id: options.storeId, dataFile: `stores/${options.storeId}.json` }];
  } else {
    const indexPayload = await storage.readJson("index.json");
    const stores = Array.isArray(indexPayload?.stores) ? indexPayload.stores : [];
    targets = stores.filter((entry) => entry?.dataFile && Number(entry?.recordCount ?? 0) > 0);
    if (options.storeName) {
      targets = targets.filter((entry) => String(entry?.storeName ?? "").includes(options.storeName));
    }
    if (options.limit > 0) {
      targets = targets.slice(0, options.limit);
    }
  }

  if (options.buildMachineIndex && !options.allStores && !options.storeId) {
    const indexSummary = await buildCrossStoreMachineIndexFromStorage(storage, targets, options);
    const elapsedSec = ((performance.now() - startedAt) / 1000).toFixed(1);
    console.log(
      JSON.stringify({
        machineIndex: indexSummary,
        dryRun: options.dryRun,
        elapsedSec: Number(elapsedSec),
      }),
    );
    return;
  }

  let updatedCount = 0;
  let skippedCount = 0;
  let failedCount = 0;
  let totalFiles = 0;
  let totalBytes = 0;
  const loadedStoresById = new Map();

  await runWithConcurrency(targets, options.concurrency, async (entry, idx) => {
    try {
      const result = await processStoreFromStorage(storage, entry, options, loadedStoresById);
      if (result.status === "updated") {
        updatedCount += 1;
        totalFiles += result.fileCount;
        totalBytes += result.bytes;
      } else {
        skippedCount += 1;
      }
      if ((idx + 1) % 25 === 0 || idx + 1 === targets.length) {
        console.error(
          `[${idx + 1}/${targets.length}] updated=${updatedCount} skipped=${skippedCount} failed=${failedCount}`,
        );
      }
    } catch (error) {
      failedCount += 1;
      console.error(
        `[ERROR] ${entry?.storeName ?? entry?.id}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  });

  let machineIndexSummary = null;
  if (
    options.buildMachineIndex ||
    (options.allStores && !options.storeName && options.limit === 0)
  ) {
    machineIndexSummary = await buildCrossStoreMachineIndexFromStorage(
      storage,
      targets,
      options,
      loadedStoresById,
    );
  }

  const elapsedSec = ((performance.now() - startedAt) / 1000).toFixed(1);
  console.log(
    JSON.stringify({
      targets: targets.length,
      updatedStores: updatedCount,
      skippedStores: skippedCount,
      failedStores: failedCount,
      filesWritten: totalFiles,
      totalKB: Math.round(totalBytes / 1024),
      machineIndex: machineIndexSummary,
      elapsedSec: Number(elapsedSec),
    }),
  );
}

const isEntrypoint =
  process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));
if (isEntrypoint) {
  main().catch((error) => {
    console.error(error instanceof Error ? error.stack || error.message : String(error));
    process.exitCode = 1;
  });
}
