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

function stripDiffAndWinRateSegment(segment, preserveWinRate) {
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

  const keepWinRateHere =
    preserveWinRate || (/符号期/.test(out) && !hasMechanicalPayoutMetric("", out));
  if (!keepWinRateHere) {
    out = out.replace(
      /(?:ベース|全台|通常日?|特定日|合算)?勝率\s*[:：]?\s*\d+(?:\.\d+)?%(?:[〜~]\d+(?:\.\d+)?%)?(?:比\s*[+＋\-−]\d+(?:\.\d+)?pt)?/g,
      "",
    );
  }

  return cleanTableTextPunctuation(out);
}

export function stripDiffAndWinRateFromTableText(
  text,
  { preserveWinRate = false, unwrapOuterParens = false } = {},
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
      rebuilt += stripDiffAndWinRateSegment(part, preserveWinRate);
    }
  }

  let out = cleanTableTextPunctuation(rebuilt);
  if (unwrapOuterParens) {
    out = unwrapOuterFullWidthParens(out);
  }
  return out;
}
