export const HINODE_ONOJO_F_LOGIC_KEY = "hinode-onojo-f";
export const HINODE_ONOJO_F_LOGIC_NAME = "HINODE大野城式F";
export const HINODE_ONOJO_F_WINDOW_DAYS = 7;
export const HINODE_ONOJO_F_HISTORY_WINDOW_DAYS = 90;

const MS_PER_DAY = 86400000;
const JUGGLER_BB_BASE_DENOMINATOR = 268.7;
const JUGGLER_PREV_RB_CUTOFF = 290;
const DIFF_STD_BASE = 1100;
const AT_CORE_RAW_MAX = 72;
const SIGN_PROXY_UNIT = 1000;
const MIN_REAL_RECORDS_FOR_STD = 60;
const NON_JUGGLER_FALLBACK_AVG_GAMES = 3000;

const JUGGLER_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴージャグラー|ゴージャグ|ハッピージャグラー|ウルトラミラクル|ミスタージャグラー/u;
const OKIDOKI_PATTERN = /沖ドキ|南国育ち|チバリヨ|ヤバチバ|花笠/u;
const ATYPE_PATTERN =
  /ケロット|ニューパルサー|ハナビ|タコスロ|アレックス|クレアの秘宝伝|サンダーv|バーサス|クランキー|ディスクアップ|ハナハナ|ボーナストリガー|bonus\s*trigger|約束の扉|(?<![a-z0-9])lbパチスロ|bt$|bt[^a-z]/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function scale(value, low, high, points) {
  if (!Number.isFinite(value) || high === low) {
    return 0;
  }
  return clamp((value - low) / (high - low), 0, 1) * points;
}

function readNum(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function buildCandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function getHinodeOnojoFMachineCategory(machineName) {
  const normalized = String(machineName ?? "").normalize("NFKC").trim();
  if (!normalized) {
    return "at";
  }
  if (JUGGLER_PATTERN.test(normalized)) {
    return "juggler";
  }
  if (OKIDOKI_PATTERN.test(normalized)) {
    return "okidoki";
  }
  if (ATYPE_PATTERN.test(normalized)) {
    return "atype";
  }
  return "at";
}

export function isHinodeOnojoFPlaceholderMachineDay(dayRows) {
  let hasActiveGames = false;
  let activeCount = 0;

  for (const row of Array.isArray(dayRows) ? dayRows : []) {
    const isActive = row.games > 0 || (row.rawDiff !== null && row.rawDiff !== 0);
    if (!isActive) {
      continue;
    }
    activeCount += 1;
    if (row.games > 0) {
      hasActiveGames = true;
    }
    if (
      row.rawDiff !== null &&
      !(Number.isInteger(row.rawDiff) && Math.abs(row.rawDiff) <= 1)
    ) {
      return false;
    }
  }

  return activeCount > 0 && hasActiveGames;
}

export function buildHinodeOnojoFScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config,
  helpers,
  windowDays = HINODE_ONOJO_F_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || HINODE_ONOJO_F_HISTORY_WINDOW_DAYS,
  );
  const targetDates = new Set();
  let maxTargetDate = "";
  for (const dateIndex of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const date = businessDates[dateIndex];
    if (date) {
      targetDates.add(date);
      if (!maxTargetDate || date > maxTargetDate) {
        maxTargetDate = date;
      }
    }
  }
  if (targetDates.size === 0) {
    return new Map();
  }

  const byMachineDate = new Map();
  for (const date of businessDates) {
    if (date > maxTargetDate) {
      break;
    }
    const dateMs = parseIsoDateUtcMs(date);
    if (dateMs === null) {
      continue;
    }
    const dateRows = rowsByDate.get(date);
    if (!Array.isArray(dateRows) || dateRows.length === 0) {
      continue;
    }

    for (const row of dateRows) {
      const rawDiff = readNum(row?.raw_difference_value) ?? readNum(row?.difference_value);
      const hasMeaningful =
        (typeof helpers?.hasMeaningfulResult === "function" && helpers.hasMeaningfulResult(row)) ||
        rawDiff !== null;
      if (!hasMeaningful) {
        continue;
      }

      const machineName =
        typeof helpers?.normalizeMachineName === "function"
          ? helpers.normalizeMachineName(row?.machine_name)
          : String(row?.machine_name ?? "").trim();
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }

      const games = readNum(row?.games_count) ?? 0;
      const bbRaw =
        typeof helpers?.readEffectiveBbCount === "function"
          ? helpers.readEffectiveBbCount(row)
          : readNum(row?.bb_count);
      const rbRaw =
        typeof helpers?.readEffectiveRbCount === "function"
          ? helpers.readEffectiveRbCount(row)
          : readNum(row?.rb_count);
      const bb = Number.isFinite(bbRaw) ? bbRaw : 0;
      const rb = Number.isFinite(rbRaw) ? rbRaw : 0;
      const selDiff =
        typeof helpers?.readSelectedDifferenceValue === "function"
          ? readNum(helpers.readSelectedDifferenceValue(row, machineName))
          : rawDiff;
      const bonusDiff =
        typeof helpers?.readBonusDifferenceValue === "function"
          ? readNum(helpers.readBonusDifferenceValue(row, machineName))
          : null;

      let dateMap = byMachineDate.get(machineName);
      if (!dateMap) {
        dateMap = new Map();
        byMachineDate.set(machineName, dateMap);
      }
      let slotMap = dateMap.get(date);
      if (!slotMap) {
        slotMap = new Map();
        dateMap.set(date, slotMap);
      }

      slotMap.set(slotNumber, {
        date,
        ms: dateMs,
        slotNumber,
        games,
        bb,
        rb,
        rawDiff,
        selDiff,
        bonusDiff,
      });
    }
  }

  const scoreByDate = new Map();
  for (const date of targetDates) {
    scoreByDate.set(date, new Map());
  }

  for (const [machineName, dateMap] of byMachineDate.entries()) {
    const category = getHinodeOnojoFMachineCategory(machineName);
    const machineDates = [...dateMap.keys()].sort();
    const machineMs = machineDates.map(parseIsoDateUtcMs);

    const dayIsSign = new Array(machineDates.length);
    const buckets = new Array(machineDates.length);
    for (let i = 0; i < machineDates.length; i += 1) {
      const slotMap = dateMap.get(machineDates[i]);
      const dayRows = [...slotMap.values()];
      const isSign = isHinodeOnojoFPlaceholderMachineDay(dayRows);
      dayIsSign[i] = isSign;

      let n = 0;
      let nReal = 0;
      let sumDiff = 0;
      let sumDiffSq = 0;
      let sumGames = 0;
      let sumBb = 0;
      let sumRb = 0;
      let nzBb = 0;
      let nzRb = 0;
      for (const rec of dayRows) {
        n += 1;
        sumGames += rec.games;
        sumBb += rec.bb;
        sumRb += rec.rb;
        if (rec.bb > 0) {
          nzBb += 1;
        }
        if (rec.rb > 0) {
          nzRb += 1;
        }
        if (!isSign) {
          const dv = rec.selDiff ?? rec.rawDiff ?? 0;
          nReal += 1;
          sumDiff += dv;
          sumDiffSq += dv * dv;
        }
      }
      buckets[i] = {
        ms: machineMs[i],
        n,
        nReal,
        sumDiff,
        sumDiffSq,
        sumGames,
        sumBb,
        sumRb,
        nzBb,
        nzRb,
      };
    }

    const slotHist = new Map();
    let head = 0;
    for (let i = 0; i < machineDates.length; i += 1) {
      const curDate = machineDates[i];
      const curMs = machineMs[i];
      const cutoffMs = curMs - (normalizedWindowDays - 1) * MS_PER_DAY;
      while (head <= i && buckets[head].ms < cutoffMs) {
        head += 1;
      }

      const slotMap = dateMap.get(curDate);
      for (const [slotNumber, rec] of slotMap.entries()) {
        let hist = slotHist.get(slotNumber);
        if (!hist) {
          hist = [];
          slotHist.set(slotNumber, hist);
        }
        hist.push({ ...rec, isSign: dayIsSign[i] });
        while (hist.length > 0 && hist[0].ms < cutoffMs) {
          hist.shift();
        }
      }

      if (!targetDates.has(curDate)) {
        continue;
      }

      let totN = 0;
      let totNReal = 0;
      let totSumDiff = 0;
      let totSumDiffSq = 0;
      let totGames = 0;
      let totBb = 0;
      let totRb = 0;
      let totNzBb = 0;
      let totNzRb = 0;
      for (let j = head; j <= i; j += 1) {
        const bucket = buckets[j];
        totN += bucket.n;
        totNReal += bucket.nReal;
        totSumDiff += bucket.sumDiff;
        totSumDiffSq += bucket.sumDiffSq;
        totGames += bucket.sumGames;
        totBb += bucket.sumBb;
        totRb += bucket.sumRb;
        totNzBb += bucket.nzBb;
        totNzRb += bucket.nzRb;
      }

      const avgGames = totN > 0 ? totGames / totN : NON_JUGGLER_FALLBACK_AVG_GAMES;
      let kDiff;
      if (category === "juggler") {
        kDiff = 1.0;
      } else if (totNReal >= MIN_REAL_RECORDS_FOR_STD) {
        const meanDiff = totSumDiff / totNReal;
        const stdDiff = Math.sqrt(Math.max(0, totSumDiffSq / totNReal - meanDiff * meanDiff));
        kDiff = clamp(stdDiff / DIFF_STD_BASE, 0.8, 3.5);
      } else {
        kDiff = category === "atype" ? 1.0 : 2.0;
      }

      const bbNzRatio = totN > 0 ? totNzBb / totN : 0;
      const rbNzRatio = totN > 0 ? totNzRb / totN : 0;
      let hitMode = "none";
      let hitRate = 0;
      let rbRate = 0;
      if (category === "atype" && bbNzRatio >= 0.4 && totGames > 0) {
        hitMode = "bb";
        hitRate = totBb / totGames;
      } else if (category === "okidoki" && (bbNzRatio >= 0.4 || rbNzRatio >= 0.4) && totGames > 0) {
        hitMode = "bb_plus_rb";
        hitRate = (totBb + totRb) / totGames;
      }
      if (rbNzRatio >= 0.4 && totGames > 0) {
        rbRate = totRb / totGames;
      }

      const targetDateMap = scoreByDate.get(curDate);
      for (const slotNumber of slotMap.keys()) {
        const rawHist = slotHist.get(slotNumber);
        if (!rawHist || rawHist.length === 0) {
          continue;
        }

        const hist = rawHist.map((item) => {
          let effDiff;
          let signDiff;
          if (item.isSign) {
            if (category === "juggler" && item.bonusDiff !== null) {
              effDiff = item.bonusDiff;
              signDiff =
                item.rawDiff !== null && item.rawDiff !== 0 ? item.rawDiff : effDiff;
            } else {
              const gRat = clamp(item.games / Math.max(500, avgGames), 0.15, 2.2);
              signDiff = item.rawDiff ?? 0;
              effDiff =
                signDiff < 0
                  ? -SIGN_PROXY_UNIT * kDiff * gRat
                  : signDiff > 0
                    ? SIGN_PROXY_UNIT * kDiff * gRat
                    : 0;
            }
          } else {
            effDiff = item.selDiff ?? item.rawDiff ?? 0;
            signDiff = effDiff;
          }
          return {
            games: item.games,
            bb: item.bb,
            rb: item.rb,
            effDiff,
            signDiff,
          };
        });

        const historyDays = hist.length;
        const cur = hist[historyDays - 1];
        const s3 = hist.slice(-3);
        const s4 = hist.slice(-4);
        const s5 = hist.slice(-5);

        const diff1 = cur.effDiff;
        const diff3 = s3.reduce((acc, item) => acc + item.effDiff, 0);
        const diff4 = s4.reduce((acc, item) => acc + item.effDiff, 0);
        const diff5 = s5.reduce((acc, item) => acc + item.effDiff, 0);
        const diff2to4 = diff4 - diff1;

        const games4 = s4.reduce((acc, item) => acc + item.games, 0);
        const bb4 = s4.reduce((acc, item) => acc + item.bb, 0);
        const rb4 = s4.reduce((acc, item) => acc + item.rb, 0);
        const lossDays5 = s5.filter((item) => item.signDiff < 0).length;

        let lossStreak = 0;
        let streakDiff = 0;
        for (let idx = historyDays - 1; idx >= 0; idx -= 1) {
          if (hist[idx].signDiff < 0) {
            lossStreak += 1;
            streakDiff += hist[idx].effDiff;
          } else {
            break;
          }
        }

        let winStreak = 0;
        for (let idx = historyDays - 1; idx >= 0; idx -= 1) {
          if (hist[idx].signDiff > 0) {
            winStreak += 1;
          } else {
            break;
          }
        }

        const winThreshold = 500 * kDiff;
        let diffSinceWin = 0;
        for (let idx = historyDays - 1; idx >= 0; idx -= 1) {
          if (hist[idx].effDiff >= winThreshold) {
            break;
          }
          diffSinceWin += hist[idx].effDiff;
        }

        const k = kDiff;
        const diffCoreScaled =
          5 +
          scale(diff5, 0, -5500 * k, 12) -
          scale(diff5, 0, 3000 * k, 10) +
          scale(diff2to4, 0, -4500 * k, 10) +
          scale(diffSinceWin, 0, -6000 * k, 16) +
          scale(streakDiff, 0, -5000 * k, 10) +
          Math.min(lossDays5, 5) * 2.0 +
          Math.min(lossStreak, 6) * 1.5 -
          (winStreak >= 3 ? 12 : winStreak >= 2 ? 8 : 0) -
          (diff3 >= 1500 * k ? 6 : 0);

        let rawScore;
        if (category === "juggler") {
          const bbDef4 = games4 / JUGGLER_BB_BASE_DENOMINATOR - bb4;
          const prevRbDen = cur.games > 0 && cur.rb > 0 ? cur.games / cur.rb : 9999;
          const prevRbUnpaid =
            cur.games >= 3000 && prevRbDen <= JUGGLER_PREV_RB_CUTOFF && diff1 <= 500;
          rawScore =
            diffCoreScaled +
            scale(bbDef4, 0, 16, 25) -
            scale(bbDef4, 0, -10, 8) +
            (diff4 <= -1500 && prevRbUnpaid ? 3 : 0);
        } else if (category === "okidoki") {
          let hitPts = 0;
          if (hitMode !== "none" && hitRate > 0 && games4 > 0) {
            const hit4 = bb4 + rb4;
            const exp4 = games4 * hitRate;
            const zDef = (exp4 - hit4) / Math.max(Math.sqrt(exp4), 2.0);
            hitPts = scale(zDef, 0, 2.0, 22) - scale(zDef, 0, -1.2, 8);
          }
          const g1Ratio = cur.games / Math.max(500, avgGames);
          const g1Pts = scale(g1Ratio, 0.85, 1.65, 10) - scale(g1Ratio, 0.65, 0.25, 6);
          rawScore = diffCoreScaled + hitPts + g1Pts;
        } else if (category === "atype") {
          let hitPts = 0;
          if (hitMode !== "none" && hitRate > 0 && games4 > 0) {
            const hit4 = bb4;
            const exp4 = games4 * hitRate;
            const zDef = (exp4 - hit4) / Math.max(Math.sqrt(exp4), 2.0);
            hitPts = scale(zDef, 0, 2.0, 25) - scale(zDef, 0, -1.2, 8);
          }
          let prevGoodUnpaid = false;
          if (cur.games >= 3000 && diff1 <= 500 * k && rbRate > 0) {
            prevGoodUnpaid = cur.rb / cur.games >= rbRate * 1.2;
          }
          rawScore = diffCoreScaled + hitPts + (diff4 <= -1500 * k && prevGoodUnpaid ? 3 : 0);
        } else {
          rawScore = diffCoreScaled * (100 / AT_CORE_RAW_MAX);
        }

        let clamped = clamp(rawScore, 0, 100);
        if (historyDays < 5) {
          clamped = Math.min(clamped, 50);
        }
        targetDateMap.set(buildCandidateKey(machineName, slotNumber), Math.round(clamped));
      }
    }
  }

  return scoreByDate;
}

export function calculateHinodeOnojoFHuntScore(metrics, context = {}) {
  const scoreMap = context?.hinodeOnojoFScoreByCandidateKey;
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildCandidateKey(metrics?.machineName, metrics?.slotNumber);
  const score = scoreMap.get(key);
  return Number.isFinite(score) ? score : null;
}
