export const DEFAULT_BACKTEST_ACTIVE_MACHINE_WINDOW_DAYS = 7;

export function normalizeBacktestDateInput(value) {
  const text = String(value ?? "").trim();
  return /^\d{4}-\d{2}-\d{2}$/u.test(text) ? text : null;
}

export function shiftBacktestDateInput(dateText, dayOffset) {
  const normalized = normalizeBacktestDateInput(dateText);
  if (!normalized || !Number.isFinite(dayOffset)) {
    return null;
  }

  const [year, month, day] = normalized.split("-").map(Number);
  const shifted = new Date(Date.UTC(year, month - 1, day + Math.trunc(dayOffset)));
  if (Number.isNaN(shifted.getTime())) {
    return null;
  }

  const shiftedYear = String(shifted.getUTCFullYear()).padStart(4, "0");
  const shiftedMonth = String(shifted.getUTCMonth() + 1).padStart(2, "0");
  const shiftedDay = String(shifted.getUTCDate()).padStart(2, "0");
  return `${shiftedYear}-${shiftedMonth}-${shiftedDay}`;
}

export function resolveBacktestPeriodDateRange(options = {}) {
  if (options?.periodMode !== "range") {
    return null;
  }

  let startDate = normalizeBacktestDateInput(options?.startDate);
  let endDate = normalizeBacktestDateInput(options?.endDate);

  if (startDate && !endDate) {
    endDate = startDate;
  } else if (!startDate && endDate) {
    startDate = endDate;
  }

  if (!startDate || !endDate) {
    return null;
  }

  return startDate <= endDate
    ? { startDate, endDate }
    : { startDate: endDate, endDate: startDate };
}

function readMachineEntryName(machine) {
  return String(machine?.machineName ?? machine?.name ?? "").trim();
}

export function filterMachinesForBacktestPeriod(machines, options = {}) {
  const normalizedMachines = (Array.isArray(machines) ? machines : [])
    .map((machine) => ({
      raw: machine,
      machineName: readMachineEntryName(machine),
      latestDate: normalizeBacktestDateInput(machine?.latestDate),
      earliestDate: normalizeBacktestDateInput(machine?.earliestDate),
      isRecentActive:
        typeof machine?.isRecentActive === "boolean" ? machine.isRecentActive : null,
    }))
    .filter((machine) => machine.machineName);

  const range = resolveBacktestPeriodDateRange(options);
  if (range) {
    return normalizedMachines
      .filter((machine) => {
        if (!machine.latestDate) {
          return false;
        }
        if (machine.latestDate < range.startDate) {
          return false;
        }
        if (machine.earliestDate && machine.earliestDate > range.endDate) {
          return false;
        }
        return true;
      })
      .map((machine) => machine.raw);
  }

  if (normalizedMachines.some((machine) => machine.isRecentActive !== null)) {
    return normalizedMachines
      .filter((machine) => machine.isRecentActive !== false)
      .map((machine) => machine.raw);
  }

  const recentWindowDays = Math.max(
    1,
    Math.trunc(Number(options?.recentWindowDays) || DEFAULT_BACKTEST_ACTIVE_MACHINE_WINDOW_DAYS),
  );
  const datedMachines = normalizedMachines.filter((machine) => Boolean(machine.latestDate));
  const latestDate =
    datedMachines.reduce((currentLatestDate, machine) => {
      if (!currentLatestDate || machine.latestDate > currentLatestDate) {
        return machine.latestDate;
      }
      return currentLatestDate;
    }, null) ?? normalizeBacktestDateInput(options?.fallbackLatestDate);
  const activeStartDate = shiftBacktestDateInput(latestDate, -(recentWindowDays - 1));

  if (!latestDate || !activeStartDate) {
    return normalizedMachines.map((machine) => machine.raw);
  }

  return datedMachines
    .filter((machine) => machine.latestDate >= activeStartDate && machine.latestDate <= latestDate)
    .map((machine) => machine.raw);
}

export function resolveTargetDateActiveRange(options = {}) {
  const requestedDate = normalizeBacktestDateInput(
    options?.targetDate ?? options?.requestedDate,
  );
  if (!requestedDate) {
    return null;
  }

  const storeLatestDate = normalizeBacktestDateInput(
    options?.storeLatestDate ?? options?.fallbackLatestDate,
  );
  const targetDate =
    options?.clampToStoreLatest === true && storeLatestDate && requestedDate > storeLatestDate
      ? storeLatestDate
      : requestedDate;
  const recentWindowDays = Math.max(
    1,
    Math.trunc(Number(options?.recentWindowDays) || DEFAULT_BACKTEST_ACTIVE_MACHINE_WINDOW_DAYS),
  );
  const activeStartDate = shiftBacktestDateInput(targetDate, -(recentWindowDays - 1));
  if (!activeStartDate) {
    return null;
  }

  return {
    targetDate,
    activeStartDate,
  };
}

export function filterMachinesForTargetDate(machines, options = {}) {
  const normalizedMachines = (Array.isArray(machines) ? machines : [])
    .map((machine) => ({
      raw: machine,
      machineName: readMachineEntryName(machine),
      latestDate: normalizeBacktestDateInput(machine?.latestDate),
      earliestDate: normalizeBacktestDateInput(machine?.earliestDate),
      isRecentActive:
        typeof machine?.isRecentActive === "boolean" ? machine.isRecentActive : null,
    }))
    .filter((machine) => machine.machineName);

  const derivedStoreLatestDate =
    normalizedMachines.reduce((currentLatestDate, machine) => {
      if (!machine.latestDate) {
        return currentLatestDate;
      }
      if (!currentLatestDate || machine.latestDate > currentLatestDate) {
        return machine.latestDate;
      }
      return currentLatestDate;
    }, null) ?? normalizeBacktestDateInput(options?.fallbackLatestDate);

  const targetRange = resolveTargetDateActiveRange({
    ...options,
    storeLatestDate: options?.storeLatestDate ?? derivedStoreLatestDate,
  });

  if (targetRange) {
    return normalizedMachines
      .filter((machine) => {
        if (!machine.latestDate) {
          return false;
        }
        if (machine.latestDate < targetRange.activeStartDate) {
          return false;
        }
        if (machine.earliestDate && machine.earliestDate > targetRange.targetDate) {
          return false;
        }
        return true;
      })
      .map((machine) => machine.raw);
  }

  return filterMachinesForBacktestPeriod(machines, {
    periodMode: "recent",
    fallbackLatestDate: options?.fallbackLatestDate,
    recentWindowDays: options?.recentWindowDays,
  });
}

export function aggregateCrossStoreTargetDateMachines(storeMachineEntries, options = {}) {
  const machineMap = new Map();
  const clampToStoreLatest = options?.clampToStoreLatest !== false;

  for (const storeEntry of Array.isArray(storeMachineEntries) ? storeMachineEntries : []) {
    const rawMachines = Array.isArray(storeEntry?.machines) ? storeEntry.machines : [];
    const activeMachines =
      storeEntry?.staticAlwaysVisible === true
        ? rawMachines
        : filterMachinesForTargetDate(rawMachines, {
            targetDate: options?.targetDate ?? options?.requestedDate,
            storeLatestDate: storeEntry?.storeLatestDate,
            fallbackLatestDate: storeEntry?.storeLatestDate,
            recentWindowDays: options?.recentWindowDays,
            clampToStoreLatest,
          });
    const seenMachineNamesInStore = new Set();

    for (const machine of activeMachines) {
      const name = readMachineEntryName(machine);
      if (!name || seenMachineNamesInStore.has(name)) {
        continue;
      }
      seenMachineNamesInStore.add(name);

      if (!machineMap.has(name)) {
        machineMap.set(name, {
          name,
          slotCount: 0,
          storeCount: 0,
        });
      }

      const aggregated = machineMap.get(name);
      const slotCount = Number(machine?.slotCount);
      if (Number.isFinite(slotCount) && slotCount > 0) {
        aggregated.slotCount += slotCount;
      }
      aggregated.storeCount += 1;
    }
  }

  return [...machineMap.values()];
}

export function resolveNextSelectedMachineNamesOnPeriodChange({
  previousVisibleNames = [],
  nextVisibleNames = [],
  selectedNames = [],
} = {}) {
  const uniquePreviousVisible = [
    ...new Set(previousVisibleNames.map((name) => String(name ?? "").trim()).filter(Boolean)),
  ];
  const uniqueNextVisible = [
    ...new Set(nextVisibleNames.map((name) => String(name ?? "").trim()).filter(Boolean)),
  ];
  const selectedSet = new Set(
    selectedNames.map((name) => String(name ?? "").trim()).filter(Boolean),
  );

  const wasAllPreviousSelected =
    uniquePreviousVisible.length > 0 &&
    uniquePreviousVisible.every((name) => selectedSet.has(name));

  if (wasAllPreviousSelected) {
    return uniqueNextVisible;
  }

  const nextVisibleSet = new Set(uniqueNextVisible);
  return uniqueNextVisible.filter((name) => selectedSet.has(name) && nextVisibleSet.has(name));
}
