export function isJugglerReportLabel(label) {
  return /ジャグラー/.test(String(label ?? ""));
}

const EXTRACTABLE_PRIMARY_PAYOUT_PATTERN =
  /^(?:(?:推定|推計)?-?\d+(?:\.\d+)?%)$/;

const REFERENCE_RB_PREFIX_PATTERN =
  /(?:同期間ベース|全台ベース|特定日ベース|通常日ベース|ベース(?:勝率|参考)?|全日(?:1位|ベース)?|合算参考|他ジャグ\d*合算|8機種合算|第1期参考|個別RB未集計|未集計|狙い台1位|前半|後半|10台期|12月(?:特定日|通常日)|[0-9０-９]の日|／|→)/;

export function hasExtractablePrimaryPayout(payoutText) {
  const payout = String(payoutText ?? "").trim();
  return EXTRACTABLE_PRIMARY_PAYOUT_PATTERN.test(payout);
}

export function extractPrimaryRbMetric(detailText, options = {}) {
  const source = String(detailText ?? "");
  if (
    options &&
    Object.prototype.hasOwnProperty.call(options, "payout") &&
    options.payout !== undefined &&
    !hasExtractablePrimaryPayout(options.payout)
  ) {
    return {
      rbText: "",
      remainingDetail: source,
    };
  }

  let matched = null;
  for (const candidate of source.matchAll(/(?:・)?(RB\s*1\/\d+(?:\.\d+)?)/g)) {
    const matchIndex = candidate.index ?? 0;
    let depth = 0;
    let topLevelPrefix = "";
    for (let i = 0; i < matchIndex; i += 1) {
      const ch = source[i];
      if (ch === "（" || ch === "(" || ch === "［" || ch === "[") {
        depth += 1;
        continue;
      }
      if (ch === "）" || ch === ")" || ch === "］" || ch === "]") {
        depth = Math.max(0, depth - 1);
        continue;
      }
      if (depth === 0) {
        topLevelPrefix += ch;
      }
    }
    if (depth > 0) {
      continue;
    }
    if (REFERENCE_RB_PREFIX_PATTERN.test(topLevelPrefix)) {
      continue;
    }
    matched = candidate;
    break;
  }

  if (!matched) {
    return {
      rbText: "",
      remainingDetail: source,
    };
  }

  const rbText = matched[1].replace(/\s+/g, " ").trim();
  const matchIndex = matched.index ?? 0;
  const before = source.slice(0, matchIndex);
  const after = source.slice(matchIndex + matched[0].length);
  const joined = `${before}${after}`
    .replace(/^[・\s]+/, "")
    .replace(/[・\s]+$/, "")
    .replace(/・{2,}/g, "・")
    .replace(/・（/g, "（");

  return {
    rbText,
    remainingDetail: joined,
  };
}

export function parseRbDenominator(rbText) {
  const match = String(rbText ?? "").match(/1\/(\d+(?:\.\d+)?)/);
  return match ? Number(match[1]) : Number.NaN;
}

export function classifyJugglerRbTone(rbText) {
  const denominator = parseRbDenominator(rbText);
  if (!Number.isFinite(denominator)) {
    return "neutral";
  }
  if (denominator <= 300) {
    return "strong";
  }
  if (denominator <= 330) {
    return "positive";
  }
  if (denominator >= 370) {
    return "negative";
  }
  return "neutral";
}

export function hasMechanicalPayoutMetric(payoutText, detailText = "") {
  const payout = String(payoutText ?? "").trim();
  if (/^-?\d+(?:\.\d+)?%$/.test(payout)) {
    return true;
  }

  const detail = String(detailText ?? "");
  if (!detail) {
    return false;
  }

  const withoutRateLabels = detail.replace(
    /(?:ベース|全台|合算|通常日?|特定日|直近|前半|後半|符号期|高内容)?(?:勝率|高内容率)\s*[:：]?\s*\d+(?:\.\d+)?%/g,
    "",
  );
  return /(?:^|[^\d])(?:[789]\d|1[0-4]\d)\.\d+%/.test(withoutRateLabels);
}

function cleanTableTextPunctuation(text) {
  let out = String(text ?? "");
  for (let i = 0; i < 4; i += 1) {
    out = out
      .replace(/[（(]\s*[）)]/g, "")
      .replace(/[［\[]\s*[］\]]/g, "")
      .replace(/([（(［\[])\s*[・、,／:：]\s*/g, "$1")
      .replace(/\s*[・、,／:：]\s*([）)］\]])/g, "$1")
      .replace(/\s*・\s*・+\s*/g, "・")
      .replace(/\s*／\s*／+\s*/g, "／")
      .replace(/^[・、,／\s]+/, "")
      .replace(/[・、,／\s]+$/, "")
      .replace(/・([（(])/g, "$1")
      .replace(/\s{2,}/g, " ");
  }
  return out;
}

function unwrapOuterFullWidthParens(text) {
  const out = String(text ?? "").trim();
  if (!out.startsWith("（") || !out.endsWith("）")) {
    return out;
  }

  let depth = 0;
  for (let i = 0; i < out.length; i += 1) {
    if (out[i] === "（") {
      depth += 1;
    } else if (out[i] === "）") {
      depth -= 1;
    }
    if (depth === 0 && i < out.length - 1) {
      return out;
    }
  }
  return out.slice(1, -1).trim();
}

function stripDiffAndWinRateSegment(segment) {
  let out = String(segment ?? "");
  if (!out) {
    return "";
  }

  out = out.replace(
    /(?:平均(?:差枚)?|差枚)?\s*[+＋\-−±]?\d[\d,]*(?:\.\d+)?(?:[〜~][+＋\-−±]?\d[\d,]*(?:\.\d+)?)?枚(?:前後|超|未満)?/g,
    "",
  );
  out = out.replace(/(?:^|[・（(［\[／\s])(?:平均差枚|平均)(?=[・）)］\]／]|$)/g, (match) =>
    match.startsWith("平均") ? "" : match[0],
  );

  out = out.replace(
    /(?:ベース|全台|通常日?|特定日|合算|日別|符号期?|対全台|全|AT)?勝率\s*[:：]?\s*\d+(?:\.\d+)?%(?:[〜~]\d+(?:\.\d+)?%)?(?:比\s*[+＋\-−]\d+(?:\.\d+)?pt)?/g,
    "",
  );

  return cleanTableTextPunctuation(out);
}

export function stripDiffAndWinRateFromTableText(
  text,
  { unwrapOuterParens = false } = {},
) {
  const source = String(text ?? "");
  if (!source) {
    return "";
  }

  const parts = source.split(/(\s*(?:／|→)\s*)/);
  let rebuilt = "";
  for (let i = 0; i < parts.length; i += 1) {
    const part = parts[i];
    if (i % 2 === 1) {
      rebuilt += part;
    } else {
      rebuilt += stripDiffAndWinRateSegment(part);
    }
  }

  let out = cleanTableTextPunctuation(rebuilt);
  if (unwrapOuterParens) {
    out = unwrapOuterFullWidthParens(out);
  }
  return out;
}

function parsePercentageMetric(text) {
  const match = String(text ?? "")
    .trim()
    .match(/^(-?\d+(?:\.\d+)?)%$/);
  return match ? Number(match[1]) : Number.NaN;
}

function hasPrimarySmallSample(samplesText) {
  const source = String(samplesText ?? "");
  if (/少数参考|単日参考/.test(source)) {
    return true;
  }
  const match = source.match(/(?:^|[・（(])(\d+)件/);
  return Boolean(match && Number(match[1]) < 10);
}

export function resolveMachineReportGrade(
  machine,
  { groupTitle = "", isNormalDay = false, statusBadge = "" } = {},
) {
  if (machine?.grade) {
    return {
      grade: String(machine.grade),
      tone: machine.gradeTone || "neutral",
    };
  }

  const isJuggler = isJugglerReportLabel(groupTitle);
  const pBase = parsePercentageMetric(machine?.basePayout);
  const pNext = parsePercentageMetric(machine?.nextPayout);
  const pRecent = parsePercentageMetric(machine?.recentPayout);
  const primary = Number.isFinite(pNext) ? pNext : pBase;
  const primarySamples = Number.isFinite(pNext) ? machine?.nextSamples : machine?.baseSamples;

  const nextSamples = String(machine?.nextSamples ?? "");
  const baseSamples = String(machine?.baseSamples ?? "");
  const recentSamples = String(machine?.recentSamples ?? "");
  const nextPayoutText = String(machine?.nextPayout ?? "");
  const note = String(machine?.note ?? "");
  const stance = String(machine?.stance ?? "").trim();
  const stanceTone = String(machine?.stanceTone ?? "").trim();

  const isSmallSample = hasPrimarySmallSample(primarySamples);

  if (statusBadge === "見送り推奨") {
    if (stance) {
      return { grade: `D（${stance}）`, tone: "caution" };
    }
    return { grade: "D（見送り）", tone: "caution" };
  }

  const isGroupPureAvoid =
    /(?:見送り枠|見送り確定|完全見送り|回避枠|戦力外|原則見送り)/.test(groupTitle) &&
    !/現行主力|主力＋|注目スマスロ/.test(groupTitle);

  const isUnavailable =
    /評価保留|算出不可|実差枚なし|判定保留/.test(nextPayoutText) ||
    /0件（導入初日|実0日/.test(`${nextSamples} ${baseSamples} ${recentSamples}`);

  const isExplicitAvoid =
    /見送り|対象外|隔離|撤退|回避/.test(`${nextPayoutText} ${nextSamples}`) ||
    (!isNormalDay &&
      /(?:（見送り枠）|明確に見送り|回収エリアのため見送り|返済対象外のため見送り|見送り対象|見送り確定|完全見送り対象|最大\d+点キャップ隔離)/.test(
        note,
      ));

  const recentCollapsed = Number.isFinite(pRecent) && pRecent < 99.5;
  const rbDenom = isJuggler
    ? parseRbDenominator(
        extractPrimaryRbMetric(machine?.nextDetail, { payout: machine?.nextPayout }).rbText ||
          extractPrimaryRbMetric(machine?.baseDetail, { payout: machine?.basePayout }).rbText,
      )
    : Number.NaN;

  const computeNumericRank = () => {
    if (!Number.isFinite(primary)) {
      return null;
    }
    if (isJuggler) {
      if (primary >= 103.0 && !recentCollapsed && (!Number.isFinite(pRecent) || pRecent >= 101.0)) {
        return "S";
      }
      if (
        primary >= 102.5 &&
        Number.isFinite(pRecent) &&
        pRecent >= 102.5 &&
        Number.isFinite(rbDenom) &&
        rbDenom <= 300
      ) {
        return "S";
      }
      if (primary >= 101.8 && !recentCollapsed && (!Number.isFinite(pRecent) || pRecent >= 100.0)) {
        return "A";
      }
      if (primary >= 100.8 && !recentCollapsed) {
        return "B";
      }
      if (primary >= 100.0 || (primary >= 100.8 && recentCollapsed)) {
        return "C";
      }
      return "D";
    }

    if (primary >= 105.0 && !recentCollapsed && (!Number.isFinite(pRecent) || pRecent >= 102.0)) {
      return "S";
    }
    if (primary >= 104.0 && Number.isFinite(pRecent) && pRecent >= 104.0) {
      return "S";
    }
    if (primary >= 102.8 && !recentCollapsed && (!Number.isFinite(pRecent) || pRecent >= 100.5)) {
      return "A";
    }
    if (primary >= 101.2 && !recentCollapsed) {
      return "B";
    }
    if (primary >= 100.0 || (primary >= 101.2 && recentCollapsed)) {
      return "C";
    }
    return "D";
  };

  if (isNormalDay && stance) {
    if (/保留|再蓄積待ち|再取得待ち/.test(stance)) {
      return { grade: `保留（${stance}）`, tone: stanceTone || "neutral" };
    }
    if (stanceTone === "caution" || /見送り|回避|専用|撤退/.test(stance)) {
      const rank = stanceTone === "neutral" ? "C" : "D";
      return { grade: `${rank}（${stance}）`, tone: stanceTone || "caution" };
    }
    if (isUnavailable && !Number.isFinite(primary)) {
      const rank = stanceTone === "strong" ? "A" : stanceTone === "good" ? "B" : "保留";
      return { grade: `${rank}（${stance}）`, tone: stanceTone || "neutral" };
    }

    let rank =
      computeNumericRank() ||
      (stanceTone === "strong" ? "S" : stanceTone === "good" ? "A" : "C");
    if (isSmallSample && (rank === "S" || rank === "A")) {
      rank = "B";
    }
    if (stanceTone === "strong" && (rank === "B" || rank === "C")) {
      rank = "A";
    }
    if (stanceTone === "neutral" && (rank === "S" || rank === "A")) {
      rank = "C";
    }
    if (stanceTone === "good" && rank === "D") {
      rank = "C";
    }
    const tone =
      stanceTone ||
      (rank === "S" ? "strong" : rank === "A" || rank === "B" ? "good" : rank === "C" ? "neutral" : "caution");
    return { grade: `${rank}（${stance}）`, tone };
  }

  if (isExplicitAvoid) {
    return { grade: "D（見送り）", tone: "caution" };
  }
  if (isUnavailable) {
    return { grade: "保留（データ不足）", tone: "neutral" };
  }
  if (isGroupPureAvoid) {
    if (Number.isFinite(primary) && primary >= 101.5 && !recentCollapsed) {
      return { grade: "C（参考・見送り枠）", tone: "neutral" };
    }
    return { grade: "D（見送り）", tone: "caution" };
  }
  if (!Number.isFinite(primary)) {
    return { grade: "保留（参考）", tone: "neutral" };
  }

  let rank = computeNumericRank();
  if (isSmallSample) {
    if (rank === "D") {
      return { grade: "D（見送り・少数）", tone: "caution" };
    }
    if (rank === "S" || rank === "A" || rank === "B") {
      return { grade: "B（少数参考）", tone: "neutral" };
    }
    return { grade: "C（少数参考）", tone: "neutral" };
  }

  if (/様子見|優先度低|慎重|降格/.test(note) && (rank === "S" || rank === "A")) {
    rank = recentCollapsed ? "C" : "B";
  }

  if (rank === "S") {
    return { grade: "S（最優先）", tone: "strong" };
  }
  if (rank === "A") {
    return {
      grade: "A（主力）",
      tone: primary >= (isJuggler ? 102.5 : 104.0) ? "strong" : "good",
    };
  }
  if (rank === "B") {
    return { grade: "B（候補）", tone: "good" };
  }
  if (rank === "C") {
    if (recentCollapsed && primary >= (isJuggler ? 101.5 : 102.0)) {
      return { grade: "C（直近失速・慎重）", tone: "neutral" };
    }
    return { grade: "C（慎重）", tone: "neutral" };
  }
  return { grade: "D（見送り）", tone: "caution" };
}

export const STORE_REPORT_OVERALL_RANK_OPTIONS = Object.freeze([
  Object.freeze({
    key: "top",
    emoji: "🌈",
    label: "最優先・超優良",
    shortLabel: "最優先",
    description: "特定日・通常日とも非常に強い、または別格の主力店",
    tone: "strong",
  }),
  Object.freeze({
    key: "strong",
    emoji: "🔥",
    label: "優良・主力",
    shortLabel: "優良",
    description: "特定日や得意分野で安定して戦える優良店",
    tone: "good",
  }),
  Object.freeze({
    key: "moderate",
    emoji: "🍀",
    label: "ぼちぼち・条件付き",
    shortLabel: "ぼちぼち",
    description: "特定の日や一部機種に絞れば戦える店",
    tone: "neutral",
  }),
  Object.freeze({
    key: "avoid",
    emoji: "💀",
    label: "見送り推奨",
    shortLabel: "見送り",
    description: "回収傾向・手応え薄のため原則見送り",
    tone: "caution",
  }),
  Object.freeze({
    key: "paused",
    emoji: "⏳",
    label: "更新停止・再開待ち",
    shortLabel: "更新待ち",
    description: "過去実績は有望だがデータ更新停止中・再開待ち",
    tone: "caution",
  }),
]);

export const STORE_REPORT_OVERALL_RANK_BY_KEY = Object.freeze(
  Object.fromEntries(STORE_REPORT_OVERALL_RANK_OPTIONS.map((option) => [option.key, option])),
);

export const STORE_REPORT_JUGGLER_HOT_BADGE = Object.freeze({
  emoji: "🤡",
  label: "ジャグラー熱い",
  description: "ジャグラー分野の成績・配分が特に強い店舗（🌈・🔥の後に追加表示）",
});

export const STORE_REPORT_RIVAL_LEVEL_OPTIONS = Object.freeze([
  Object.freeze({
    key: "low",
    emoji: "🐢",
    label: "ライバル少",
    shortLabel: "少なめ",
    description: "通常の特定日でも並びが少なく狙い台を取りやすい穴場環境",
    tone: "strong",
  }),
  Object.freeze({
    key: "medium",
    emoji: "🐇",
    label: "ライバル普通",
    shortLabel: "普通",
    description: "通常の特定日でほどほどに並ぶ標準的な競争環境",
    tone: "neutral",
  }),
  Object.freeze({
    key: "high",
    emoji: "🦁",
    label: "ライバル多",
    shortLabel: "激戦",
    description: "特定日や土日・取材日に大行列や打ち切りが起きやすい激戦環境",
    tone: "caution",
  }),
]);

export const STORE_REPORT_RIVAL_LEVEL_BY_KEY = Object.freeze(
  Object.fromEntries(STORE_REPORT_RIVAL_LEVEL_OPTIONS.map((option) => [option.key, option])),
);

export const STORE_REPORT_MINREPO_AVAILABLE_BADGE = Object.freeze({
  emoji: "Ⓜ️",
  label: "みんレポ取得可",
  description: "みんレポで最新データを継続取得できる店舗",
});

export function resolveStoreReportOverallRank(report) {
  if (!report || typeof report !== "object") {
    return null;
  }

  const explicitKey = String(report.overallRank ?? "").trim();
  if (explicitKey && STORE_REPORT_OVERALL_RANK_BY_KEY[explicitKey]) {
    return STORE_REPORT_OVERALL_RANK_BY_KEY[explicitKey];
  }

  const statusBadge = String(report.statusBadge ?? "").trim();
  if (/見送り/.test(statusBadge)) {
    return STORE_REPORT_OVERALL_RANK_BY_KEY.avoid;
  }
  if (/更新停止|更新待ち/.test(statusBadge)) {
    return STORE_REPORT_OVERALL_RANK_BY_KEY.paused;
  }

  const verdictBadge = String(report.verdictBadge ?? "");
  if (/超SS|超S|毎日戦える|万能優良/.test(verdictBadge)) {
    return STORE_REPORT_OVERALL_RANK_BY_KEY.top;
  }
  if (report.verdictTone === "caution") {
    return STORE_REPORT_OVERALL_RANK_BY_KEY.avoid;
  }
  if (report.verdictTone === "strong") {
    return STORE_REPORT_OVERALL_RANK_BY_KEY.strong;
  }
  return STORE_REPORT_OVERALL_RANK_BY_KEY.moderate;
}

export function isStoreReportJugglerHot(report) {
  if (!report || typeof report !== "object" || !report.jugglerHot) {
    return false;
  }
  const rank = resolveStoreReportOverallRank(report);
  if (!rank || rank.key === "avoid" || rank.key === "paused") {
    return false;
  }
  return true;
}

export function resolveStoreReportRivalLevel(report) {
  if (!report || typeof report !== "object") {
    return null;
  }
  const explicitKey = String(report.rivalLevel ?? "").trim();
  if (explicitKey && STORE_REPORT_RIVAL_LEVEL_BY_KEY[explicitKey]) {
    return STORE_REPORT_RIVAL_LEVEL_BY_KEY[explicitKey];
  }
  return null;
}

export function isStoreReportMinrepoAvailable(report) {
  if (!report || typeof report !== "object") {
    return false;
  }
  return Boolean(report.minrepoAvailable);
}

export function isMinrepoStoreUrl(storeUrl) {
  return /^https?:\/\/(?:www\.)?min-repo\.com(?:\/|$)/i.test(String(storeUrl ?? "").trim());
}

function parseIsoDateUtcMs(dateText) {
  const match = String(dateText ?? "")
    .trim()
    .match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!match) {
    return Number.NaN;
  }
  return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
}

export function resolveStoreMinrepoAvailability(
  store,
  reportBadges = null,
  referenceLatestDate = "",
  freshWindowDays = 14,
) {
  if (reportBadges && typeof reportBadges === "object") {
    return Boolean(reportBadges.minrepoAvailable);
  }
  if (!isMinrepoStoreUrl(store?.storeUrl)) {
    return false;
  }
  const storeMs = parseIsoDateUtcMs(store?.latestDate);
  const refMs = parseIsoDateUtcMs(referenceLatestDate);
  if (!Number.isFinite(storeMs) || !Number.isFinite(refMs)) {
    return false;
  }
  const diffDays = (refMs - storeMs) / 86_400_000;
  return diffDays >= -1 && diffDays <= freshWindowDays;
}

export function resolveStoreReportDisplayEmoji(report) {
  const rank = resolveStoreReportOverallRank(report);
  if (!rank) {
    return "";
  }
  const jugglerEmoji = isStoreReportJugglerHot(report)
    ? STORE_REPORT_JUGGLER_HOT_BADGE.emoji
    : "";
  const rivalEmoji = resolveStoreReportRivalLevel(report)?.emoji ?? "";
  return `${rank.emoji}${jugglerEmoji}${rivalEmoji}`;
}
