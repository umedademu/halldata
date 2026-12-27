"use client";

import { useEffect, useRef, useState } from "react";

export function HuntRankingDateField({
  initialDate = "",
  rankingDateOptions = [],
  showQuickSelect = false,
}) {
  const inputRef = useRef(null);
  const [dateValue, setDateValue] = useState(String(initialDate ?? ""));

  useEffect(() => {
    setDateValue(String(initialDate ?? ""));
  }, [initialDate]);

  const matchedOption =
    (Array.isArray(rankingDateOptions) ? rankingDateOptions : []).find(
      (option) => option.date === dateValue,
    ) ?? null;

  const handleQuickSelectChange = (event) => {
    const nextDate = String(event.currentTarget.value ?? "").trim();
    if (!nextDate) {
      return;
    }

    setDateValue(nextDate);
    if (inputRef.current) {
      inputRef.current.value = nextDate;
      inputRef.current.dispatchEvent(new Event("change", { bubbles: true }));
    }
  };

  return (
    <div className="rankingDateGrid">
      <label className="storeReserveField">
        <span>狙い度の日</span>
        <input
          ref={inputRef}
          type="date"
          name="date"
          value={dateValue}
          onChange={(event) => setDateValue(event.currentTarget.value)}
          className="storeReserveInput"
        />
      </label>
      {showQuickSelect && Array.isArray(rankingDateOptions) && rankingDateOptions.length > 0 ? (
        <label className="storeReserveField">
          <span>集計候補日から選ぶ</span>
          <select
            value={matchedOption ? matchedOption.date : ""}
            onChange={handleQuickSelectChange}
            className="storeReserveInput"
          >
            {!matchedOption ? <option value="">カレンダーで指定中</option> : null}
            {rankingDateOptions.map((option) => (
              <option key={option.date} value={option.date}>
                {option.label}
              </option>
            ))}
          </select>
        </label>
      ) : null}
    </div>
  );
}
