"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import {
  AllMachineFilterButtons,
  MachineFilterCategoryButton,
} from "./hunt-machine-filter-tools";
import {
  filterMachinesForTargetDate,
  normalizeBacktestDateInput,
  resolveNextSelectedMachineNamesOnPeriodChange,
  resolveTargetDateActiveRange,
} from "../lib/backtest-machine-period";
import { groupHuntMachineOptions } from "../lib/hunt-machine-display";

function normalizeMachineNameList(values) {
  return [
    ...new Set(
      (Array.isArray(values) ? values : [])
        .map((value) => String(value ?? "").trim())
        .filter(Boolean),
    ),
  ];
}

function getVisibleGroupMemberNames(visibleMachineOptions, groupKey, groupedOptions) {
  const memberNames = [];
  for (const group of groupedOptions) {
    for (const option of group.options) {
      if (option.combinedGroupKey === groupKey && option.combinedRole === "member") {
        memberNames.push(option.name);
      }
    }
  }
  if (memberNames.length > 0) {
    return memberNames;
  }
  return visibleMachineOptions.map((option) => option.name).filter(Boolean);
}

export function HuntRankingMachineSelector({
  formId,
  allMachineOptions = [],
  storeLatestDate = null,
  initialDate = "",
  initialSelectedMachineNames = [],
  initialCombineAimJuggler = false,
  initialCombineHanabi = false,
  enableSlotCountSelection = true,
}) {
  const rootRef = useRef(null);
  const [targetDate, setTargetDate] = useState(String(initialDate ?? ""));
  const [selectedMachineNames, setSelectedMachineNames] = useState(() =>
    normalizeMachineNameList(initialSelectedMachineNames),
  );
  const [combineAimJuggler, setCombineAimJuggler] = useState(Boolean(initialCombineAimJuggler));
  const [combineHanabi, setCombineHanabi] = useState(Boolean(initialCombineHanabi));

  const visibleMachineOptions = useMemo(
    () =>
      filterMachinesForTargetDate(allMachineOptions, {
        targetDate,
        fallbackLatestDate: storeLatestDate,
      }),
    [allMachineOptions, storeLatestDate, targetDate],
  );

  const activeTargetRange = useMemo(
    () =>
      resolveTargetDateActiveRange({
        targetDate,
        fallbackLatestDate: storeLatestDate,
      }),
    [storeLatestDate, targetDate],
  );

  const selectedMachineNameSet = useMemo(
    () => new Set(selectedMachineNames),
    [selectedMachineNames],
  );

  const machineOptionGroups = useMemo(
    () =>
      groupHuntMachineOptions(
        visibleMachineOptions.map((machine) => ({
          name: machine.name,
          slotCount: machine.slotCount,
          checked: selectedMachineNameSet.has(machine.name),
        })),
        {
          combineAimJuggler,
          combineHanabi,
        },
      ),
    [combineAimJuggler, combineHanabi, selectedMachineNameSet, visibleMachineOptions],
  );

  const stateRef = useRef({
    targetDate,
    visibleMachineOptions,
    selectedMachineNames,
    machineOptionGroups,
  });
  stateRef.current = {
    targetDate,
    visibleMachineOptions,
    selectedMachineNames,
    machineOptionGroups,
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
      const nextVisibleMachines = filterMachinesForTargetDate(allMachineOptions, {
        targetDate: nextDate,
        fallbackLatestDate: storeLatestDate,
      });
      const nextVisibleNames = nextVisibleMachines.map((machine) => machine.name);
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
      if (
        (target instanceof HTMLInputElement || target instanceof HTMLSelectElement) &&
        target.name === "date"
      ) {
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

      const inputs = [...form.querySelectorAll('input[data-machine-filter-option="1"]')];
      const nextSelected = new Set();
      let nextCombineAim = false;
      let nextCombineHanabi = false;
      const { visibleMachineOptions: currentVisible, machineOptionGroups: currentGroups } =
        stateRef.current;

      for (const input of inputs) {
        if (!input.checked) {
          continue;
        }
        if (input.dataset.machineCombinedRole === "group") {
          const groupKey = String(input.dataset.machineCombinedGroupKey ?? "");
          if (groupKey === "aimJuggler") {
            nextCombineAim = true;
          } else if (groupKey === "hanabi") {
            nextCombineHanabi = true;
          }
          for (const memberName of getVisibleGroupMemberNames(
            currentVisible,
            groupKey,
            currentGroups,
          )) {
            nextSelected.add(memberName);
          }
        } else {
          nextSelected.add(String(input.value ?? "").trim());
        }
      }

      setCombineAimJuggler(nextCombineAim);
      setCombineHanabi(nextCombineHanabi);
      setSelectedMachineNames([...nextSelected].filter(Boolean));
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
  }, [allMachineOptions, formId, storeLatestDate]);

  const handleCheckboxChange = (machine, checked) => {
    const nextSelected = new Set(selectedMachineNames);

    if (machine.combinedRole === "group") {
      const groupKey = machine.combinedGroupKey;
      const memberNames = getVisibleGroupMemberNames(
        visibleMachineOptions,
        groupKey,
        machineOptionGroups,
      );
      if (groupKey === "aimJuggler") {
        setCombineAimJuggler(checked);
      } else if (groupKey === "hanabi") {
        setCombineHanabi(checked);
      }
      for (const memberName of memberNames) {
        if (checked) {
          nextSelected.add(memberName);
        } else {
          nextSelected.delete(memberName);
        }
      }
      setSelectedMachineNames([...nextSelected]);
      return;
    }

    if (machine.combinedRole === "member") {
      const groupKey = machine.combinedGroupKey;
      const isGroupCurrentlyCombined =
        (groupKey === "aimJuggler" && combineAimJuggler) ||
        (groupKey === "hanabi" && combineHanabi);

      if (checked && isGroupCurrentlyCombined) {
        const memberNames = getVisibleGroupMemberNames(
          visibleMachineOptions,
          groupKey,
          machineOptionGroups,
        );
        for (const memberName of memberNames) {
          nextSelected.delete(memberName);
        }
        if (groupKey === "aimJuggler") {
          setCombineAimJuggler(false);
        } else if (groupKey === "hanabi") {
          setCombineHanabi(false);
        }
        nextSelected.add(machine.name);
        setSelectedMachineNames([...nextSelected]);
        return;
      }

      if (checked) {
        if (groupKey === "aimJuggler") {
          setCombineAimJuggler(false);
        } else if (groupKey === "hanabi") {
          setCombineHanabi(false);
        }
        nextSelected.add(machine.name);
      } else {
        nextSelected.delete(machine.name);
      }
      setSelectedMachineNames([...nextSelected]);
      return;
    }

    if (checked) {
      nextSelected.add(machine.name);
    } else {
      nextSelected.delete(machine.name);
    }
    setSelectedMachineNames([...nextSelected]);
  };

  return (
    <div ref={rootRef} className="filterConditionBox rankingConditionBoxWide">
      <p className="filterConditionBoxTitle">表示機種</p>
      {activeTargetRange && visibleMachineOptions.length > 0 ? (
        <p className="storeReserveHelp">
          指定日（{activeTargetRange.targetDate}）周辺にデータがある対象機種を表示しています（
          {visibleMachineOptions.length}機種）。狙い度の日を変更すると、その時期の設置機種に切り替わります。
        </p>
      ) : null}
      {machineOptionGroups.length > 0 ? (
        <div className="backtestBlock rankingCustomMachineFilter">
          <AllMachineFilterButtons enableSlotCountSelection={enableSlotCountSelection} />
          <div className="machineFilterGroups">
            {machineOptionGroups.map((group) => (
              <div key={group.key} className="machineFilterGroup">
                <p className="machineFilterGroupLabel">{group.label}</p>
                <div className="machineGroupToggleRow">
                  <MachineFilterCategoryButton
                    category={group.key}
                    label={`${group.label}のみ選択`}
                  />
                  <MachineFilterCategoryButton
                    category={group.key}
                    label={`${group.label}のみ解除`}
                    action="clear"
                  />
                </div>
                <div className="metricToggleRow">
                  {group.options.map((machine) => (
                    <label
                      key={machine.name}
                      className={`metricToggleChip ${
                        machine.checked ? "metricToggleChipActive" : ""
                      }`}
                      title={machine.name}
                    >
                      <input
                        type="checkbox"
                        name="machine"
                        value={machine.name}
                        checked={Boolean(machine.checked)}
                        onChange={(event) =>
                          handleCheckboxChange(machine, event.currentTarget.checked)
                        }
                        data-machine-filter-option="1"
                        data-machine-category={machine.category}
                        data-machine-slot-count={machine.slotCount ?? ""}
                        data-machine-combined-group-key={machine.combinedGroupKey ?? ""}
                        data-machine-combined-role={machine.combinedRole ?? ""}
                      />
                      <span>{machine.optionLabel}</span>
                    </label>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div>
      ) : (
        <p className="storeReserveHelp">
          {activeTargetRange
            ? `指定日（${activeTargetRange.targetDate}）周辺に該当する対象機種はありません。狙い度の日を見直してください。`
            : "該当する対象機種がありません。狙い度の日を見直してください。"}
        </p>
      )}
    </div>
  );
}
