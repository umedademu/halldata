export const BOOM_TENJIN_V2_LOGIC_KEY = "boom-tenjin-v2";
export const BOOM_TENJIN_V2_LOGIC_NAME = "BOOM天神式v2";
export const BOOM_TENJIN_V2_WINDOW_DAYS = 7;
export const BOOM_TENJIN_V2_HISTORY_WINDOW_DAYS = 90;
export const BOOM_TENJIN_V2_GAP_RESET_DAYS = 14;

const GAP_RESET_DAYS = BOOM_TENJIN_V2_GAP_RESET_DAYS;
const MS_PER_DAY = 86400000;

const WEIGHT_D7 = 24.0;
const WEIGHT_D14 = 10.0;
const WEIGHT_MX7 = 28.0;
const WEIGHT_COM7 = 18.0;
const WEIGHT_COM1 = 12.0;
const WEIGHT_LD7 = 8.0;
const WEIGHT_TOTAL =
  WEIGHT_D7 + WEIGHT_D14 + WEIGHT_MX7 + WEIGHT_COM7 + WEIGHT_COM1 + WEIGHT_LD7; // 100.0

const SCALE_D7 = 3200.0;
const SCALE_D14 = 5000.0;
const MID_MX7 = 1000.0;
const SCALE_MX7 = 1800.0;
const PRIOR_G_7 = 2500.0;
const PRIOR_G_1 = 1500.0;

const RB_MACHINE_PATTERN =
  /ジャグラー|アイム|マイジャグ|ファンキー|ゴーゴー|ハッピー|ウルトラ|ミスター|ハナハナ|マタドール|ハナビ|花火|サンダー|クレアの秘宝伝|約束の扉|バーサス|クランキー|ニューパルサー|ディスクアップ|タコスロ|ファミスタ|ケロット|ハイパーラッシュ|shakebonustrigger|シェイク|異世界かるてっとbt|不二子bt|アレックス|ハーレムエース|ドルアーガの塔|ハイハイシオサイ|ボーナストリガー|ジャックポット|ガメラ|エウレカセブン.*type-?art/iu;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function normalizeText(value) {
  return String(value ?? "").normalize("NFKC").replace(/\s+/gu, "").trim();
}

export function isBoomTenjinV2RbMachine(machineName) {
  const normalized = normalizeText(machineName);
  return Boolean(normalized) && RB_MACHINE_PATTERN.test(normalized);
}

function parseIsoUtcMs(dateText) {
  const match = String(dateText ?? "").match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isFinite(ms) ? ms : null;
}

function shiftIsoDate(dateText, deltaDays) {
  const ms = parseIsoUtcMs(dateText);
  if (ms === null) {
    return null;
  }
  return new Date(ms + deltaDays * MS_PER_DAY).toISOString().slice(0, 10);
}

function diffCalendarDays(laterDate, earlierDate) {
  const a = parseIsoUtcMs(laterDate);
  const b = parseIsoUtcMs(earlierDate);
  if (a === null || b === null) {
    return null;
  }
  return Math.round((a - b) / MS_PER_DAY);
}

export function buildBoomTenjinV2CandidateKey(machineName, slotNumber) {
  return `${String(machineName ?? "").trim()}\u0000${String(slotNumber ?? "").trim()}`;
}

export function computeBoomTenjinV2SlotScore(hist, machineStats) {
  const h = hist.length;
  if (h === 0) {
    return 50.0;
  }

  const vs = machineStats.vs;
  const anchorCom = machineStats.anchorCom;

  const lim7 = Math.min(7, h);
  const lim14 = Math.min(14, h);

  const g1 = hist[0].games;
  const bb1 = hist[0].bb;
  const rb1 = hist[0].rb;

  let g7 = 0;
  let d7 = 0;
  let bb7 = 0;
  let rb7 = 0;
  let ld7 = 0;
  let mx7 = -Infinity;

  for (let i = 0; i < lim7; i += 1) {
    const r = hist[i];
    g7 += r.games;
    d7 += r.diff;
    bb7 += r.bb;
    rb7 += r.rb;
    if (r.diff < 0) {
      ld7 += 1;
    }
    if (r.diff > mx7) {
      mx7 = r.diff;
    }
  }
  if (mx7 === -Infinity) {
    mx7 = 0;
  }

  let d14 = d7;
  for (let i = lim7; i < lim14; i += 1) {
    d14 += hist[i].diff;
  }

  const com7 = ((bb7 + rb7 + PRIOR_G_7 * (anchorCom / 1000.0)) / (g7 + PRIOR_G_7)) * 1000.0;
  const com1 = ((bb1 + rb1 + PRIOR_G_1 * (anchorCom / 1000.0)) / (g1 + PRIOR_G_1)) * 1000.0;

  const z =
    WEIGHT_D7 * Math.tanh(-d7 / (SCALE_D7 * vs)) +
    WEIGHT_D14 * Math.tanh(-d14 / (SCALE_D14 * vs)) +
    WEIGHT_MX7 * Math.tanh((MID_MX7 * vs - mx7) / (SCALE_MX7 * vs)) +
    WEIGHT_COM7 * Math.tanh((anchorCom - com7) / Math.max(1.0, anchorCom * 0.25)) +
    WEIGHT_COM1 * Math.tanh((anchorCom - com1) / Math.max(1.2, anchorCom * 0.35)) +
    WEIGHT_LD7 * ((ld7 / Math.max(1, lim7)) - 0.5) * 2.0;

  const ramp = 0.4 + 0.6 * Math.min(1.0, h / 7.0);
  const raw = 50.0 + z * ramp * (46.0 / WEIGHT_TOTAL);
  return Math.round(clamp(raw, 0.0, 99.0) * 10) / 10;
}

export function buildBoomTenjinV2ScoreByDate(
  businessDates,
  targetDateIndexes,
  rowsByDate,
  config = {},
  helpers = {},
  windowDays = BOOM_TENJIN_V2_HISTORY_WINDOW_DAYS,
) {
  const normalizedWindowDays = Math.max(
    1,
    Number(windowDays) || BOOM_TENJIN_V2_HISTORY_WINDOW_DAYS,
  );
  const gapResetDays =
    Number.isFinite(Number(config?.resetHistoryGapDays)) && Number(config.resetHistoryGapDays) > 0
      ? Number(config.resetHistoryGapDays)
      : GAP_RESET_DAYS;

  const targetDates = new Set();
  let maxTargetDate = "";
  for (const idx of Array.isArray(targetDateIndexes) ? targetDateIndexes : []) {
    const dt = businessDates[idx];
    if (dt) {
      targetDates.add(dt);
      if (!maxTargetDate || dt > maxTargetDate) {
        maxTargetDate = dt;
      }
    }
  }

  const scoreByDate = new Map();
  for (const dt of targetDates) {
    scoreByDate.set(dt, new Map());
  }
  if (targetDates.size === 0) {
    return scoreByDate;
  }

  const normalizeName =
    typeof helpers?.normalizeMachineName === "function"
      ? helpers.normalizeMachineName
      : (name) => String(name ?? "").trim();
  const readDiff =
    typeof helpers?.readDifferenceValue === "function"
      ? helpers.readDifferenceValue
      : (row) => Number(row?.difference_value);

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
      const bbRaw = Number(row?.bb_count);
      const bb = Number.isFinite(bbRaw) ? bbRaw : 0;
      const rbRaw = Number(row?.rb_count);
      const rb = Number.isFinite(rbRaw) ? rbRaw : 0;
      const machineName = normalizeName(row?.machine_name);
      const slotNumber = String(row?.slot_number ?? "").trim();
      if (!machineName || !slotNumber) {
        continue;
      }
      const diffRaw = readDiff(row, machineName);
      const diff = Number.isFinite(diffRaw) ? diffRaw : 0;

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
        games,
        diff,
        bb,
        rb,
      });
    }
  }

  for (const [machineName, entry] of machineDataByName.entries()) {
    const { dates: mDates, slotsByDate } = entry;
    const isRb = isBoomTenjinV2RbMachine(machineName);

    const dailyBase = mDates.map((d) => {
      const sm = slotsByDate.get(d);
      let g = 0;
      let bb = 0;
      let rb = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (const r of sm.values()) {
        if (r.games > 0) {
          g += r.games;
          bb += r.bb;
          rb += r.rb;
          if (r.games >= 1500) {
            absAngSum += Math.abs((r.diff / r.games) * 1000.0);
            absAngCnt += 1;
          }
        }
      }
      return { date: d, g, bb, rb, absAngSum, absAngCnt };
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
        if (gap !== null && gap > gapResetDays) {
          break;
        }
        winStartIdx -= 1;
      }

      let cumG = 0;
      let cumBb = 0;
      let cumRb = 0;
      let absAngSum = 0;
      let absAngCnt = 0;
      for (let i = winStartIdx; i <= di; i += 1) {
        cumG += dailyBase[i].g;
        cumBb += dailyBase[i].bb;
        cumRb += dailyBase[i].rb;
        absAngSum += dailyBase[i].absAngSum;
        absAngCnt += dailyBase[i].absAngCnt;
      }

      const meanAbsAng = absAngCnt >= 20 ? absAngSum / absAngCnt : 350.0;
      const anchorCom = cumG >= 20000 ? ((cumBb + cumRb) / cumG) * 1000.0 : 6.5;
      const vs = isRb ? 1.0 : clamp(meanAbsAng / 350.0, 1.0, 2.5);
      const machineStats = { vs, anchorCom };

      const dayOut = scoreByDate.get(baseDate);
      const todaySlotMap = slotsByDate.get(baseDate);

      for (const [slotNumber] of todaySlotMap.entries()) {
        const hist = [];
        let prevIdx = di;
        for (let i = di; i >= winStartIdx; i -= 1) {
          const sm = slotsByDate.get(mDates[i]);
          const rec = sm.get(slotNumber);
          if (!rec) {
            break;
          }
          if (i < di) {
            const gap = diffCalendarDays(mDates[prevIdx], mDates[i]);
            if (gap !== null && gap > gapResetDays) {
              break;
            }
          }
          hist.push(rec);
          prevIdx = i;
        }
        const sc = computeBoomTenjinV2SlotScore(hist, machineStats);
        dayOut.set(buildBoomTenjinV2CandidateKey(machineName, slotNumber), sc);
      }
    }
  }

  return scoreByDate;
}

export function calculateBoomTenjinV2HuntScore(metrics, context = {}) {
  const scoreMap =
    context?.boomTenjinV2ScoreByCandidateKey ??
    context?.boomTenjinV2ScoreByDate?.get(context?.baseDate);
  if (!(scoreMap instanceof Map)) {
    return null;
  }
  const key = buildBoomTenjinV2CandidateKey(metrics?.machineName, metrics?.slotNumber);
  const sc = scoreMap.get(key);
  return Number.isFinite(sc) ? sc : null;
}
