"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import {
  AllMachineFilterButtons,
  MachineFilterCategoryButton,
} from "./hunt-machine-filter-tools";
import {
  filterMachinesForBacktestPeriod,
  resolveBacktestPeriodDateRange,
  resolveNextSelectedMachineNamesOnPeriodChange,
} from "../lib/backtest-machine-period";
import { groupHuntMachineOptions } from "../lib/hunt-machine-display";

function readFormPeriodState(form, fallbackState) {
  if (!form) {
    return fallbackState;
  }

  const periodModeInput = form.querySelector('input[name="periodMode"]:checked');
  const startDateInput = form.querySelector('input[name="startDate"]');
  const endDateInput = form.querySelector('input[name="endDate"]');
  const periodMode = periodModeInput?.value === "range" ? "range" : "recent";
  const startDate = String(startDateInput?.value ?? "").trim();
  const endDate = String(endDateInput?.value ?? "").trim();

  return { periodMode, startDate, endDate };
}

function normalizeMachineNameList(values) {
  return [...new Set((Array.isArray(values) ? values : []).map((v) => String(v ?? "").trim()).filter(Boolean))];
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
  return visibleMachineOptions
    .map((option) => option.name)
    .filter(Boolean);
}

export function HuntBacktestMachineSelector({
  formId,
  allMachineOptions = [],
  storeLatestDate = null,
  initialPeriodMode = "recent",
  initialStartDate = "",
  initialEndDate = "",
  initialSelectedMachineNames = [],
  initialCombineAimJuggler = false,
  initialCombineHanabi = false,
  enableSlotCountSelection = false,
  includeMachineTouchedInput = false,
}) {
  const rootRef = useRef(null);
  const [periodState, setPeriodState] = useState({
    periodMode: initialPeriodMode === "range" ? "range" : "recent",
    startDate: String(initialStartDate ?? ""),
    endDate: String(initialEndDate ?? ""),
  });
  const [selectedMachineNames, setSelectedMachineNames] = useState(() =>
    normalizeMachineNameList(initialSelectedMachineNames),
  );
  const [combineAimJuggler, setCombineAimJuggler] = useState(Boolean(initialCombineAimJuggler));
  const [combineHanabi, setCombineHanabi] = useState(Boolean(initialCombineHanabi));

  const visibleMachineOptions = useMemo(
    () =>
      filterMachinesForBacktestPeriod(allMachineOptions, {
        periodMode: periodState.periodMode,
        startDate: periodState.startDate,
        endDate: periodState.endDate,
        fallbackLatestDate: storeLatestDate,
      }),
    [
      allMachineOptions,
      periodState.endDate,
      periodState.periodMode,
      periodState.startDate,
      storeLatestDate,
    ],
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

  const activeDateRange = useMemo(
    () => resolveBacktestPeriodDateRange(periodState),
    [periodState],
  );

  const stateRef = useRef({
    periodState,
    visibleMachineOptions,
    selectedMachineNames,
    machineOptionGroups,
  });
  stateRef.current = {
    periodState,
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

    const syncPeriodFromForm = () => {
      const current = stateRef.current;
      const nextPeriod = readFormPeriodState(form, current.periodState);
      if (
        nextPeriod.periodMode === current.periodState.periodMode &&
        nextPeriod.startDate === current.periodState.startDate &&
        nextPeriod.endDate === current.periodState.endDate
      ) {
        return;
      }

      const previousVisibleNames = current.visibleMachineOptions.map((machine) => machine.name);
      const nextVisibleMachines = filterMachinesForBacktestPeriod(allMachineOptions, {
        periodMode: nextPeriod.periodMode,
        startDate: nextPeriod.startDate,
        endDate: nextPeriod.endDate,
        fallbackLatestDate: storeLatestDate,
      });
      const nextVisibleNames = nextVisibleMachines.map((machine) => machine.name);
      const nextSelectedNames = resolveNextSelectedMachineNamesOnPeriodChange({
        previousVisibleNames,
        nextVisibleNames,
        selectedNames: current.selectedMachineNames,
      });

      setPeriodState(nextPeriod);
      setSelectedMachineNames(nextSelectedNames);
    };

    const syncSelectionFromExternalChange = (event) => {
      const target = event.target;
      if (!(target instanceof HTMLInputElement)) {
        return;
      }

      if (
        target.name === "periodMode" ||
        target.name === "startDate" ||
        target.name === "endDate"
      ) {
        syncPeriodFromForm();
        return;
      }

      if (target.dataset.machineFilterOption !== "1" || event.isTrusted) {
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
      if (
        target instanceof HTMLInputElement &&
        (target.name === "periodMode" ||
          target.name === "startDate" ||
          target.name === "endDate")
      ) {
        syncPeriodFromForm();
      }
    };

    form.addEventListener("change", syncSelectionFromExternalChange);
    form.addEventListener("input", handleFormInput);

    return () => {
      form.removeEventListener("change", syncSelectionFromExternalChange);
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
    <div ref={rootRef} className="filterConditionBox">
      <p className="filterConditionBoxTitle">機種選択</p>
      {includeMachineTouchedInput ? (
        <input type="hidden" name="machineTouched" value="1" />
      ) : null}
      {periodState.periodMode === "range" ? (
        activeDateRange ? (
          <p className="storeReserveHelp">
            指定期間（{activeDateRange.startDate}〜{activeDateRange.endDate}）にデータがある対象機種を表示しています（
            {visibleMachineOptions.length}機種）。
          </p>
        ) : (
          <p className="storeReserveHelp">
            開始日または終了日を入力すると、その時期に設置されていた対象機種へ切り替わります。
          </p>
        )
      ) : null}
      {machineOptionGroups.length > 0 ? (
        <>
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
        </>
      ) : (
        <p className="storeReserveHelp">
          指定した日付範囲に該当する対象機種はありません。開始日・終了日を見直してください。
        </p>
      )}
    </div>
  );
}
