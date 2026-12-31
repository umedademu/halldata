export function isJugglerReportLabel(label) {
  return /ジャグラー/.test(String(label ?? ""));
}

export function extractPrimaryRbMetric(detailText) {
  const source = String(detailText ?? "");
  const match = source.match(/(?:・)?(RB\s*1\/\d+(?:\.\d+)?)/);
  if (!match) {
    return {
      rbText: "",
      remainingDetail: source,
    };
  }

  const rbText = match[1].replace(/\s+/g, " ").trim();
  const matchIndex = match.index ?? 0;
  const before = source.slice(0, matchIndex);
  const after = source.slice(matchIndex + match[0].length);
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
