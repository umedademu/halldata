"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import {
  AllMachineFilterButtons,
  MachineFilterCategoryButton,
} from "./hunt-machine-filter-tools";
import {
  aggregateCrossStoreTargetDateMachines,
  normalizeBacktestDateInput,
  resolveNextSelectedMachineNamesOnPeriodChange,
} from "../lib/backtest-machine-period";
import { formatNumber } from "../lib/format";
import { getHuntMachineShortName } from "../lib/hunt-machine-display";

function normalizeMachineNameList(values) {
  return [
    ...new Set(
      (Array.isArray(values) ? values : [])
        .map((value) => String(value ?? "").trim())
        .filter(Boolean),
    ),
  ];
}

function buildSortedCrossStoreMachineOptions(storeMachineEntries, targetDate) {
  return aggregateCrossStoreTargetDateMachines(storeMachineEntries, {
    targetDate,
    clampToStoreLatest: true,
  })
    .map((machine) => ({
      ...machine,
      shortName: getHuntMachineShortName(machine.name),
    }))
    .sort((left, right) => {
      if (right.slotCount !== left.slotCount) {
        return right.slotCount - left.slotCount;
      }
      return left.shortName.localeCompare(right.shortName, "ja");
    });
}

export function CrossStoreHuntRankingMachineSelector({
  formId,
  storeMachineEntries = [],
  initialDate = "",
  initialSelectedMachineNames = [],
}) {
  const rootRef = useRef(null);
  const [targetDate, setTargetDate] = useState(String(initialDate ?? ""));
  const [selectedMachineNames, setSelectedMachineNames] = useState(() =>
    normalizeMachineNameList(initialSelectedMachineNames),
  );

  const hasDateScopedStores = useMemo(
    () =>
      (Array.isArray(storeMachineEntries) ? storeMachineEntries : []).some(
        (entry) => entry?.staticAlwaysVisible !== true,
      ),
    [storeMachineEntries],
  );

  const visibleMachineOptions = useMemo(
    () => buildSortedCrossStoreMachineOptions(storeMachineEntries, targetDate),
    [storeMachineEntries, targetDate],
  );

  const selectedMachineNameSet = useMemo(
    () => new Set(selectedMachineNames),
    [selectedMachineNames],
  );

  const normalizedTargetDate = normalizeBacktestDateInput(targetDate);

  const stateRef = useRef({
    targetDate,
    visibleMachineOptions,
    selectedMachineNames,
  });
  stateRef.current = {
    targetDate,
    visibleMachineOptions,
    selectedMachineNames,
  };

  useEffect(() => {
    const form =
      (formId ? document.getElementById(formId) : null) ?? rootRef.current?.closest("form");
    if (!form) {
      return undefined;
    }

    const applyDateChange = (rawDate, { allowEmpty = false } = {}) => {
      const trimmed = String(rawDate ?? "").trim();
      const normalized = normalizeBacktestDateInput(trimmed);
      if (!normalized && !(allowEmpty && trimmed === "")) {
        return;
      }

      const nextDate = normalized ?? "";
      const current = stateRef.current;
      if (nextDate === current.targetDate) {
        return;
      }

      const previousVisibleNames = current.visibleMachineOptions.map((machine) => machine.name);
      const nextVisibleOptions = buildSortedCrossStoreMachineOptions(storeMachineEntries, nextDate);
      const nextVisibleNames = nextVisibleOptions.map((machine) => machine.name);
      const nextSelectedNames = resolveNextSelectedMachineNamesOnPeriodChange({
        previousVisibleNames,
        nextVisibleNames,
        selectedNames: current.selectedMachineNames,
      });

      setTargetDate(nextDate);
      setSelectedMachineNames(nextSelectedNames);
    };

    const handleFormChange = (event) => {
      const target = event.target;
      if (target instanceof HTMLInputElement && target.name === "date") {
        applyDateChange(target.value, { allowEmpty: true });
        return;
      }

      if (
        !(target instanceof HTMLInputElement) ||
        target.dataset.machineFilterOption !== "1" ||
        event.isTrusted
      ) {
        return;
      }

      const nextSelected = [...form.querySelectorAll('input[data-machine-filter-option="1"]')]
        .filter((input) => input.checked)
        .map((input) => String(input.value ?? "").trim())
        .filter(Boolean);
      setSelectedMachineNames([...new Set(nextSelected)]);
    };

    const handleFormInput = (event) => {
      const target = event.target;
      if (target instanceof HTMLInputElement && target.name === "date") {
        applyDateChange(target.value, { allowEmpty: false });
      }
    };

    form.addEventListener("change", handleFormChange);
    form.addEventListener("input", handleFormInput);

    return () => {
      form.removeEventListener("change", handleFormChange);
      form.removeEventListener("input", handleFormInput);
    };
  }, [formId, storeMachineEntries]);

  const handleCheckboxChange = (machineName, checked) => {
    const nextSelected = new Set(selectedMachineNames);
    if (checked) {
      nextSelected.add(machineName);
    } else {
      nextSelected.delete(machineName);
    }
    setSelectedMachineNames([...nextSelected]);
  };

  return (
    <div ref={rootRef} className="filterConditionBox rankingConditionBoxWide">
      <p className="filterConditionBoxTitle">表示機種</p>
      {hasDateScopedStores && normalizedTargetDate && visibleMachineOptions.length > 0 ? (
        <p className="storeReserveHelp">
          指定日（{normalizedTargetDate}）周辺にデータがあるジャグラー系機種を表示しています（
          {visibleMachineOptions.length}機種）。狙い度の日を変更すると、その時期の設置機種に切り替わります。
        </p>
      ) : null}
      {visibleMachineOptions.length > 0 ? (
        <div className="backtestBlock rankingCustomMachineFilter">
          <AllMachineFilterButtons />
          <div className="machineFilterGroups">
            <div className="machineFilterGroup">
              <p className="machineFilterGroupLabel">ジャグ系</p>
              <div className="machineGroupToggleRow">
                <MachineFilterCategoryButton category="juggler" label="ジャグ系のみ選択" />
                <MachineFilterCategoryButton
                  category="juggler"
                  label="ジャグ系のみ解除"
                  action="clear"
                />
              </div>
              <div className="metricToggleRow">
                {visibleMachineOptions.map((machine) => {
                  const checked = selectedMachineNameSet.has(machine.name);
                  return (
                    <label
                      key={machine.name}
                      className={`metricToggleChip ${checked ? "metricToggleChipActive" : ""}`}
                      title={machine.name}
                    >
                      <input
                        type="checkbox"
                        name="machine"
                        value={machine.name}
                        checked={checked}
                        onChange={(event) =>
                          handleCheckboxChange(machine.name, event.currentTarget.checked)
                        }
                        data-machine-filter-option="1"
                        data-machine-category="juggler"
                        data-machine-slot-count={machine.slotCount}
                      />
                      <span>
                        {machine.shortName}（{formatNumber(machine.storeCount)}店
                        {machine.slotCount > 0 ? `/${formatNumber(machine.slotCount)}台` : ""}）
                      </span>
                    </label>
                  );
                })}
              </div>
            </div>
          </div>
        </div>
      ) : (
        <p className="filterPanelStatus">
          {hasDateScopedStores && storeMachineEntries.length > 0 && normalizedTargetDate
            ? `指定日（${normalizedTargetDate}）周辺に該当するジャグラー系機種はありません。狙い度の日を見直してください。`
            : "選択店舗に狙い度対象のジャグラー系機種がありません。"}
        </p>
      )}
    </div>
  );
}
