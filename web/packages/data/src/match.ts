import type { LogLine, Predicate, Selector } from "@datafocal/api";

// The querier's tail sends every line as it lands, whatever was asked, so a follow keeps only
// the lines its selector's predicates match, as the querier's Matches decides a row: a field
// absent matches only exists, or eq "".

// valueOf is a line's field: its service, level or message, else the attribute of that name.
function valueOf(l: LogLine, field: string): string | undefined {
  switch (field) {
    case "service":
      return l.service;
    case "level":
      return l.level;
    case "message":
      return l.message;
    default:
      return l.attributes?.[field];
  }
}

// order is value against want: numerically when both are numbers, else as strings.
function order(value: string, want: string): number {
  const a = Number(value);
  const b = Number(want);
  if (value !== "" && want !== "" && Number.isFinite(a) && Number.isFinite(b)) return a - b;
  return value < want ? -1 : value > want ? 1 : 0;
}

function regex(value: string, want: string): boolean | undefined {
  try {
    return new RegExp(want).test(value);
  } catch {
    return undefined;
  }
}

const ops: Readonly<Record<string, (value: string, want: string) => boolean>> = {
  eq: (v, w) => v === w,
  ne: (v, w) => v !== w,
  match: (v, w) => v.includes(w),
  nomatch: (v, w) => !v.includes(w),
  regex: (v, w) => regex(v, w) === true,
  noregex: (v, w) => regex(v, w) === false,
  lt: (v, w) => order(v, w) < 0,
  le: (v, w) => order(v, w) <= 0,
  gt: (v, w) => order(v, w) > 0,
  ge: (v, w) => order(v, w) >= 0,
};

// matchesPredicate says whether l's field matches p.
function matchesPredicate(l: LogLine, p: Predicate): boolean {
  const value = valueOf(l, p.field ?? "");
  const want = p.value ?? "";
  if (p.op === "exists") return value !== undefined;
  if (value === undefined) return p.op === "eq" && want === "";
  return ops[p.op ?? "eq"]?.(value, want) ?? false;
}

// matches says whether l matches every predicate of s's where.
export const matches = (s: Selector, l: LogLine): boolean =>
  (s.where ?? []).every((p) => matchesPredicate(l, p));
