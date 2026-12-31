export const WONDERLAND_HYAKUNEBASHI_LOGIC_KEY = "wonderland-hyakunebashi";
export const WONDERLAND_HYAKUNEBASHI_LOGIC_NAME = "ワンダーランド百年橋式";
export const WONDERLAND_HYAKUNEBASHI_WINDOW_DAYS = 7;
export const WONDERLAND_HYAKUNEBASHI_HISTORY_WINDOW_DAYS = 90;

const GAP_RESET_DAYS = 14;
const MS_PER_DAY = 86400000;
const BASE_SCORE = 36;
const HIST_CAP_SHORT = 48;
const HIST_CAP_FULL = 76;
const TAIL_MATCH_BONUS = 24;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター/u;
const OKISLO_PATTERN = /ハナハナ|沖ドキ|チバリヨ|ヤバチバ/u;
const HANAHANA_PATTERN = /ハナハナ/u;
const ATYPE_PATTERN =
  /ハナビ|花火|サンダー|ディスクアップ|バーサス|クランキー|ニューパルサー|クレア|シェイク|SHAKE|タコスロ|ケロット|アレックス|ドンちゃん|バーニング|ネオプラネット/iu;

function clamp(v, lo, hi) {
  return Math.min(hi, Math.max(lo, v));
}

function normalizeText(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function classifyWonderlandHyakunebashiCategory(machineName) {
  const n = normalizeText(machineName);
  if (JUGGLER_PATTERN.test(n)) {
    return "juggler";
  }
  if (OKISLO_PATTERN.test(n)) {
    return HANAHANA_PATTERN.test(n) ? "hanahana" : "okidoki";
  }
  if (ATYPE_PATTERN.test(n)) {
    return "atype";
  }
  return "at";
}

function parseIsoUtcMs(dateText) {
  const m = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!m) {
    return null;
  }
  const ms = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(later, earlier) {
  const a = parseIsoUtcMs(later);
  const b = parseIsoUtcMs(earlier);
  if (a === null || b === null) {
    return null;
  }
  return Math.round((a - b) / MS_PER_DAY);
}

function parseSlotInt(slotNumber) {
  const m = String(slotNumber ?? "").match(/\d+/u);
  return m ? Number.parseInt(m[0], 10) : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

function isHighContentRecord(rec, cat, avgG) {
  const g = rec.games;
  const bb = rec.bb;
  const rb = rec.rb;
  const diff = rec.diff;
  if (cat === "juggler" || cat === "atype") {
    return (
      g >= 3000 &&
      rb > 0 &&
      g / rb <= 300 &&
      bb + rb > 0 &&
      g / (bb + rb) <= 145
    );
  }
  if (cat === "hanahana") {
    const rbOk = rb > 0 && g / rb <= 400 && bb + rb > 0 && g / (bb + rb) <= 155;
    return g >= 3000 && (rbOk || diff >= 1500);
  }
  const payout = g > 0 ? ((g * 3 + diff) / (g * 3)) * 100 : 0;
  return g >= Math.max(2000, avgG * 0.9) && (diff >= 1500 || payout >= 106.0);
}

function sumWindow(hist, k) {
  const start = Math.max(0, hist.length - k);
  let g = 0;
  let diff = 0;
  let bb = 0;
  let rb = 0;
  for (let i = start; i < hist.length; i += 1) {
    g += hist[i].games;
    diff += hist[i].diff;
    bb += hist[i].bb;
    rb += hist[i].rb;
  }
  return { n: hist.length - start, g, diff, bb, rb };
}

export function buildWonderlandHyakunebashiScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = WONDERLAND_HYAKUNEBASHI_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || WONDERLAND_HYAKUNEBASHI_HISTORY_WINDOW_DAYS,
  );
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const d = businessDates[idx];
    if (d) {
      targetDates.add(d);
      if (!maxTargetDate || d > maxTargetDate) {
        maxTargetDate = d;
      }
    }
  }
  const scoreByDate = new Map();
  for (const d of targetDates) {
    scoreByDate.set(d, new Map());
  }
  if (targetDates.size === 0) {
    return scoreByDate;
  }

  const machineDataByName = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateRows = rowsByDate.get(date);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }
    for (const row of dateRows) {
      const gamesRaw = Number(row?.games_count);
      const games = Number.isFinite(gamesRaw) ? gamesRaw : 0;
      const machineName =
        typeof helpers?.normalizeMachineName === "function"
          ? helpers.normalizeMachineName(row?.machine_name)
          : String(row?.machine_name ?? "").trim();
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      const diffRaw =
        typeof helpers?.readDifferenceValue === "function"
          ? helpers.readDifferenceValue(row, machineName)
          : Number(row?.difference_value);
      const diff = Number.isFinite(diffRaw) ? diffRaw : 0;
      const hasActive = games > 0 || diff !== 0;
      if (!hasActive) {
        continue;
      }
      let entry = machineDataByName.get(machineName);
      if (!entry) {
        entry = { dates: [], slotsByDate: new Map() };
        machineDataByName.set(machineName, entry);
      }
      let slotMap = entry.slotsByDate.get(date);
      if (!slotMap) {
        slotMap = new Map();
        entry.slotsByDate.set(date, slotMap);
        entry.dates.push(date);
      }
      slotMap.set(slotNumber, {
        date,
        slotNumber,
        slotInt: parseSlotInt(slotNumber),
        games,
        bb:
          typeof helpers?.readEffectiveBbCount === "function"
            ? helpers.readEffectiveBbCount(row)
            : Number(row?.bb_count) || 0,
        rb:
          typeof helpers?.readEffectiveRbCount === "function"
            ? helpers.readEffectiveRbCount(row)
            : Number(row?.rb_count) || 0,
        diff,
      });
    }
  }

  for (const [machineName, entry] of machineDataByName.entries()) {
    const { dates: mDates, slotsByDate } = entry;
    const cat = classifyWonderlandHyakunebashiCategory(machineName);
    const usesVolScale = cat === "at" || cat === "okidoki";

    const dailyBase = mDates.map((d) => {
      const sm = slotsByDate.get(d);
      let g = 0;
      let rows = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (const r of sm.values()) {
        if (r.games > 0) {
          g += r.games;
          rows += 1;
          if (r.games >= 1500) {
            absAngSum += Math.abs((r.diff / r.games) * 1000);
            absAngCnt += 1;
          }
        }
      }
      return { date: d, g, rows, absAngSum, absAngCnt };
    });

    for (let di = 0; di < mDates.length; di += 1) {
      const baseDate = mDates[di];
      if (!targetDates.has(baseDate)) {
        continue;
      }

      const minCalDate = shiftIsoDate(baseDate, -(normalizedWindowDays - 1));
      let winStartIdx = di;
      while (winStartIdx > 0) {
        const prevD = mDates[winStartIdx - 1];
        if (minCalDate && prevD < minCalDate) {
          break;
        }
        const gap = diffCalendarDays(mDates[winStartIdx], prevD);
        if (gap !== null && gap > GAP_RESET_DAYS) {
          break;
        }
        winStartIdx -= 1;
      }

      let cumG = 0;
      let cumRows = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (let i = winStartIdx; i <= di; i += 1) {
        cumG += dailyBase[i].g;
        cumRows += dailyBase[i].rows;
        absAngSum += dailyBase[i].absAngSum;
        absAngCnt += dailyBase[i].absAngCnt;
      }
      const avgG = cumRows > 0 ? cumG / cumRows : 2800.0;
      const meanAbsAng = absAngCnt >= 20 ? absAngSum / absAngCnt : 300.0;
      const vs = usesVolScale ? clamp(meanAbsAng / 350.0, 1.0, 2.5) : 1.0;

      const baseSlotMap = slotsByDate.get(baseDate);
      const prevHcSlotInts = new Set();
      for (const r of baseSlotMap.values()) {
        if (r.slotInt !== null && isHighContentRecord(r, cat, avgG)) {
          prevHcSlotInts.add(r.slotInt);
        }
      }

      const nextCalDate = shiftIsoDate(baseDate, 1);
      const nextCalTail = nextCalDate ? Number(nextCalDate.slice(-1)) : -1;

      const outMap = scoreByDate.get(baseDate);
      for (const [slotNumber, curRec] of baseSlotMap.entries()) {
        const revHist = [];
        let newerDate = null;
        for (let i = di; i >= winStartIdx; i -= 1) {
          const d = mDates[i];
          const rec = slotsByDate.get(d)?.get(slotNumber);
          if (!rec) {
            break;
          }
          if (newerDate !== null) {
            const gap = diffCalendarDays(newerDate, d);
            if (gap !== null && gap > GAP_RESET_DAYS) {
              break;
            }
          }
          revHist.push(rec);
          newerDate = d;
        }
        revHist.reverse();
        const h = revHist.length;
        if (h === 0) {
          continue;
        }

        const w1 = sumWindow(revHist, 1);
        const w3 = sumWindow(revHist, 3);
        const w7 = sumWindow(revHist, 7);
        const w14 = sumWindow(revHist, 14);
        const w30 = sumWindow(revHist, 30);

        let lossStreak = 0;
        for (let i = h - 1; i >= 0; i -= 1) {
          if (revHist[i].diff < 0) {
            lossStreak += 1;
          } else {
            break;
          }
        }
        let loss7 = 0;
        for (let i = Math.max(0, h - 7); i < h; i += 1) {
          if (revHist[i].diff < 0) {
            loss7 += 1;
          }
        }
        const avgG30 = w30.n > 0 ? w30.g / w30.n : 0;

        let score = BASE_SCORE;
        score += clamp(-w7.diff / (3500.0 * vs), 0, 1) * 16.0;
        score += clamp(-w3.diff / (2500.0 * vs), 0, 1) * 8.0;
        score += clamp(-w14.diff / (5000.0 * vs), 0, 1) * 4.0;

        if (lossStreak >= 5) score += 9.0;
        else if (lossStreak >= 3) score += 9.0 * 0.65;
        else if (lossStreak >= 2) score += 9.0 * 0.3;

        if (loss7 >= 6) score += 5.0;
        else if (loss7 >= 5) score += 5.0 * 0.65;
        else if (loss7 >= 4) score += 5.0 * 0.3;

        if (w7.diff >= 2000.0 * vs) score -= 11.0;
        else if (w7.diff >= 1000.0 * vs) score -= 11.0 * 0.5;

        if (w1.diff >= 2000.0 * vs) score -= 7.0;
        else if (w1.diff >= 1000.0 * vs) score -= 7.0 * 0.4;

        if (cat === "at" && h >= 7 && avgG30 >= avgG * 1.15) {
          score -= 5.0;
        }

        if (cat !== "juggler" && curRec.slotInt !== null) {
          if (
            prevHcSlotInts.has(curRec.slotInt - 1) ||
            prevHcSlotInts.has(curRec.slotInt + 1)
          ) {
            score -= 5.0;
          }
        }

        const histCap = h < 5 ? HIST_CAP_SHORT : HIST_CAP_FULL;
        score = clamp(score, 0, histCap);

        if (curRec.slotInt !== null && curRec.slotInt % 10 === nextCalTail) {
          score += TAIL_MATCH_BONUS;
        }

        outMap.set(buildCandidateKey(machineName, slotNumber), Math.round(clamp(score, 0, 100)));
      }
    }
  }

  return scoreByDate;
}

export function calculateWonderlandHyakunebashiHuntScore(metrics, context = {}) {
  const scoreMap = context?.wonderlandHyakunebashiScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
