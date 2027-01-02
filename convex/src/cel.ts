import type { Value as ConvexValue } from "convex/values";

import type { ComparisonOperator } from "./operands";
import { isBigint, isBoolean, isNumber, isObject, isString, lookup } from "./narrowing";

// CEL's value semantics, as the in-memory evaluator needs them. Every function here is total: a
// value CEL would raise on comes back as `EVALUATION_ERROR`, which the evaluator propagates the way
// CEL propagates an error — through `&&`/`||` absorption, and to a deny at the root.

export const EVALUATION_ERROR = Symbol("Cerbos evaluation error");

export type EvaluationError = typeof EVALUATION_ERROR;

export type CelValue =
  | ConvexValue
  | undefined
  | EvaluationError
  | CelDuration
  | Hierarchy
  | CelValue[]
  | CelMap;

export interface CelMap {
  [key: string]: CelValue;
}

export const isEvaluationError = (value: CelValue): value is EvaluationError =>
  value === EVALUATION_ERROR;

export const asBoolean = (value: CelValue): boolean | EvaluationError =>
  isBoolean(value) ? value : EVALUATION_ERROR;

export const isRecord = (value: CelValue): value is CelMap =>
  typeof value === "object" &&
  value !== null &&
  !Array.isArray(value) &&
  !(value instanceof ArrayBuffer) &&
  !(value instanceof CelDuration) &&
  !(value instanceof Hierarchy);

/**
 * A CEL duration, in nanoseconds. A class rather than a bare bigint, which already carries both a
 * timestamp and an int beyond the safe range: a duration orders and equals only another duration.
 */
export class CelDuration {
  constructor(readonly nanos: bigint) {}
}

/** Reads a dotted path; an absent key at any level is CEL's missing-attribute error. */
export const getNestedValue = (obj: CelValue, path: string): CelValue => {
  let current: CelValue = obj;

  for (const part of path.split(".")) {
    if (
      !isRecord(current) ||
      !Object.prototype.hasOwnProperty.call(current, part)
    ) {
      return EVALUATION_ERROR;
    }

    current = current[part];
  }

  return current;
};

/** A number or an int beyond the safe range: `int()` returns a bigint only there. */
const isNumeric = (value: CelValue): value is number | bigint =>
  typeof value === "number" || typeof value === "bigint";

// JavaScript compares a bigint with a number exactly, so 2^53 + 1 never equals 2^53.
const numbersEqual = (left: number | bigint, right: number | bigint): boolean =>
  !Number.isNaN(left) && !Number.isNaN(right) && !(left < right || left > right);

const segmentsEqual = (left: readonly string[], right: readonly string[]): boolean =>
  left.length === right.length && isSegmentPrefix(left, right);

const bytesEqual = (left: ArrayBuffer, right: ArrayBuffer): boolean => {
  const [a, b] = [new Uint8Array(left), new Uint8Array(right)];

  return a.length === b.length && a.every((byte, index) => byte === b[index]);
};

const listsEqual = (left: CelValue[], right: CelValue[]): boolean =>
  left.length === right.length &&
  left.every((value, index) => valuesEqual(value, right[index]));

const mapsEqual = (left: CelMap, right: CelMap): boolean => {
  const keys = Object.keys(left);

  return (
    keys.length === Object.keys(right).length &&
    keys.every(
      (key) =>
        Object.prototype.propertyIsEnumerable.call(right, key) &&
        valuesEqual(left[key], right[key]),
    )
  );
};

/** CEL equality: values of two different types are unequal, never an error. */
export const valuesEqual = (left: CelValue, right: CelValue): boolean => {
  if (isNumeric(left) && isNumeric(right)) return numbersEqual(left, right);

  if (Object.is(left, right)) return true;

  if (left instanceof Hierarchy && right instanceof Hierarchy) {
    return segmentsEqual(left.segments, right.segments);
  }

  if (left instanceof CelDuration && right instanceof CelDuration) {
    return left.nanos === right.nanos;
  }

  if (left instanceof ArrayBuffer && right instanceof ArrayBuffer) {
    return bytesEqual(left, right);
  }

  if (Array.isArray(left) && Array.isArray(right)) return listsEqual(left, right);

  return isRecord(left) && isRecord(right) && mapsEqual(left, right);
};

/** Build an index only after scans have cost at least one full pass over the list. */
export const listMembership = (list: CelValue[]) => {
  let remaining = list.length;
  let index: Set<CelValue> | undefined;

  return (value: CelValue): boolean => {
    // Objects need structural equality. CEL also equates a bigint with its exact number.
    if (list.length < 16 || isObject(value) || isBigint(value) || value === undefined) {
      return list.some((member) => valuesEqual(member, value));
    }

    if (remaining <= 0 && !index) {
      if (list.some(isBigint)) remaining = Infinity;
      else index = new Set(list);
    }

    if (index) return !Number.isNaN(value) && index.has(value);

    return list.some((member) => {
      remaining--;

      return valuesEqual(member, value);
    });
  };
};

const ORDERINGS = {
  lt: (a, b) => a < b,
  le: (a, b) => a <= b,
  gt: (a, b) => a > b,
  ge: (a, b) => a >= b,
} satisfies Record<string, (a: number | bigint, b: number | bigint) => boolean>;

/** The pair `<` orders as CEL orders `left` and `right`; undefined where CEL has no ordering. */
const orderingKeys = (
  left: CelValue,
  right: CelValue,
): [number | bigint, number | bigint] | undefined => {
  // cel-go orders strings by their UTF-8 bytes, which is code point order. JavaScript's `<`
  // compares UTF-16 code units instead, and puts an astral character (a surrogate pair, from
  // 0xD800) before U+E000–U+FFFF.
  if (isString(left) && isString(right)) return [compareCodePoints(left, right), 0];

  // CEL orders bools, false before true.
  if (isBoolean(left) && isBoolean(right)) return [Number(left), Number(right)];

  if (isNumeric(left) && isNumeric(right)) return [left, right];

  if (left instanceof CelDuration && right instanceof CelDuration) {
    return [left.nanos, right.nanos];
  }

  return undefined;
};

export const compareValues = (
  operator: ComparisonOperator,
  left: CelValue,
  right: CelValue,
): boolean | EvaluationError => {
  if (isEvaluationError(left) || isEvaluationError(right)) {
    return EVALUATION_ERROR;
  }

  if (operator === "eq" || operator === "ne") {
    return valuesEqual(left, right) === (operator === "eq");
  }

  // An ordering against NaN is false, whatever the other operand is.
  if (Number.isNaN(left) || Number.isNaN(right)) return false;
  const keys = orderingKeys(left, right);

  return keys ? ORDERINGS[operator](...keys) : EVALUATION_ERROR;
};

/** Negative, zero or positive as `a` orders before, with or after `b` by Unicode code point. */
const compareCodePoints = (a: string, b: string): number => {
  let i = 0;
  let j = 0;

  while (i < a.length && j < b.length) {
    const x = a.codePointAt(i)!;
    const y = b.codePointAt(j)!;

    if (x !== y) return x < y ? -1 : 1;
    i += x > 0xffff ? 2 : 1;
    j += y > 0xffff ? 2 : 1;
  }

  return Number(i < a.length) - Number(j < b.length);
};

// -- hierarchies ---------------------------------------------------------------------------------

/**
 * Cerbos's `hierarchy` type: a list of path segments. The delimiter only splits the input, so
 * `hierarchy("a:b", ":")`, `hierarchy("a.b")` and `hierarchy(["a", "b"])` are the same value.
 */
export class Hierarchy {
  constructor(readonly segments: readonly string[]) {}
}

/** Go's `strings.Split`: an empty delimiter splits into code points, not UTF-16 units. */
export const splitHierarchy = (value: string, delimiter: string): Hierarchy =>
  new Hierarchy(delimiter === "" ? Array.from(value) : value.split(delimiter));

const isSegmentPrefix = (
  prefix: readonly string[],
  of: readonly string[],
): boolean => prefix.every((segment, index) => of[index] === segment);

/** `a.ancestorOf(d)`: `a`'s segments are a proper prefix of `d`'s. */
export const isStrictAncestor = (
  ancestor: Hierarchy,
  descendent: Hierarchy,
): boolean =>
  descendent.segments.length > ancestor.segments.length &&
  isSegmentPrefix(ancestor.segments, descendent.segments);

/** `a.overlaps(b)`: the shorter one's segments are a prefix of the longer one's, equal included. */
export const hierarchiesOverlap = (
  left: Hierarchy,
  right: Hierarchy,
): boolean =>
  left.segments.length <= right.segments.length
    ? isSegmentPrefix(left.segments, right.segments)
    : isSegmentPrefix(right.segments, left.segments);

// -- timestamps ----------------------------------------------------------------------------------

const RFC3339_TIMESTAMP =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;

const MIN_TIMESTAMP_NANOS = -62135596800000000000n;
const MAX_TIMESTAMP_NANOS = 253402300799999999999n;

const isLeapYear = (year: number): boolean =>
  year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);

const DAYS_IN_MONTH = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

const daysInMonth = (year: number, month: number): number =>
  month === 2 && isLeapYear(year) ? 29 : (DAYS_IN_MONTH[month - 1] ?? 0);

/** Nanoseconds since the epoch, so the nine fractional digits a plan carries are all compared. */
export const parseRfc3339Timestamp = (
  value: string,
): bigint | EvaluationError => {
  const match = RFC3339_TIMESTAMP.exec(value);

  if (!match) return EVALUATION_ERROR;
  const [, , , , , , , fraction = "", , offsetSign] = match;
  const part = (group: number): number => Number(match[group] ?? 0);
  const [year, month, day] = [part(1), part(2), part(3)];
  const [hour, minute, second] = [part(4), part(5), part(6)];
  const [offsetHour, offsetMinute] = [part(10), part(11)];

  const ranges: [number, number, number][] = [
    [year, 1, 9999],
    [month, 1, 12],
    [day, 1, daysInMonth(year, month)],
    [hour, 0, 23],
    [minute, 0, 59],
    [second, 0, 59],
    [offsetHour, 0, 23],
    [offsetMinute, 0, 59],
  ];

  if (!ranges.every(([field, min, max]) => field >= min && field <= max)) {
    return EVALUATION_ERROR;
  }

  const offsetMinutes = (offsetHour * 60 + offsetMinute) * (offsetSign === "-" ? -1 : 1);
  const instant = new Date(0);
  instant.setUTCFullYear(year, month - 1, day);
  instant.setUTCHours(hour, minute, second, 0);
  const epochMillis = instant.getTime() - offsetMinutes * 60_000;

  return checkedTimestamp(
    BigInt(epochMillis) * 1_000_000n + BigInt(fraction.padEnd(9, "0")),
  );
};

// -- durations -----------------------------------------------------------------------------------

const INT64_MIN_NANOS = -(2n ** 63n);
const INT64_MAX_NANOS = 2n ** 63n - 1n;
const TWO_TO_63 = 2n ** 63n;

const DURATION_UNITS = {
  ns: 1n,
  us: 1_000n,
  "\u00b5s": 1_000n,
  "\u03bcs": 1_000n,
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
} satisfies Record<string, bigint>;

const isDigit = (c: string | undefined): boolean =>
  c !== undefined && c >= "0" && c <= "9";

/**
 * Go's `leadingInt` and `leadingFraction`: the run of digits at the head of `s` as an integer, and
 * how many there are. For a whole part a value past 2^63 is an overflow (undefined); a fraction
 * drops the digits from the first one that would pass it, and `scale` counts only the digits kept.
 */
const leadingDigits = (
  s: string,
  fraction: boolean,
): { value: bigint; scale: number; length: number } | undefined => {
  let value = 0n;
  let scale = 1;
  let length = 0;
  let overflow = false;

  for (; isDigit(s[length]); length += 1) {
    if (overflow) continue;
    const next = value * 10n + BigInt(s.charCodeAt(length) - 48);

    if (next <= TWO_TO_63) {
      value = next;
      scale *= 10;
    } else if (fraction) {
      overflow = true;
    } else {
      return undefined;
    }
  }

  return { value, scale, length };
};

/** One `<number><unit>` term at the head of `s`: its nanoseconds and the rest of the string. */
const leadingDurationTerm = (s: string): [bigint, string] | undefined => {
  const whole = leadingDigits(s, false);

  if (whole === undefined) return undefined;
  let rest = s.slice(whole.length);
  const fraction = leadingDigits(rest.startsWith(".") ? rest.slice(1) : "", true)!;

  if (rest.startsWith(".")) rest = rest.slice(1 + fraction.length);

  if (whole.length + fraction.length === 0) return undefined;
  const unitLength = rest.search(/[.\d]|$/);
  const unit = lookup(DURATION_UNITS, rest.slice(0, unitLength));

  if (unit === undefined || whole.value > TWO_TO_63 / unit) return undefined;
  let nanos = whole.value * unit;

  if (fraction.value > 0n) {
    nanos += BigInt(Math.trunc(Number(fraction.value) * (Number(unit) / fraction.scale)));
  }

  return nanos > TWO_TO_63 ? undefined : [nanos, rest.slice(unitLength)];
};

/**
 * CEL's `duration(string)`, which is Go's `time.ParseDuration`, ported step for step: an optional
 * sign, then one or more decimal numbers each with a unit ("1h30m", "1.5s", "-90ms"), or a bare
 * "0". The fraction is applied the way Go applies it, through a float64 scale, so a value Go
 * rounds is rounded identically. Anything Go rejects, an int64 overflow included, is an error.
 */
export const parseCelDuration = (
  input: string,
): CelDuration | EvaluationError => {
  const negative = input.startsWith("-");
  let s = negative || input.startsWith("+") ? input.slice(1) : input;

  if (s === "0") return new CelDuration(0n);

  if (s === "") return EVALUATION_ERROR;
  let total = 0n;

  while (s !== "") {
    const term = leadingDurationTerm(s);

    if (term === undefined) return EVALUATION_ERROR;
    total += term[0];
    s = term[1];

    if (total > TWO_TO_63) return EVALUATION_ERROR;
  }

  if (negative) return new CelDuration(-total);

  return total > INT64_MAX_NANOS ? EVALUATION_ERROR : new CelDuration(total);
};

const inInt64 = (nanos: bigint): boolean =>
  nanos >= INT64_MIN_NANOS && nanos <= INT64_MAX_NANOS;

/** A duration from int64 nanoseconds; an overflow is an error, as cel-go reports it. */
export const checkedDuration = (
  nanos: bigint,
): CelDuration | EvaluationError =>
  inInt64(nanos) ? new CelDuration(nanos) : EVALUATION_ERROR;

/** A timestamp (nanoseconds since the epoch), an error outside CEL's 0001–9999 range. */
export const checkedTimestamp = (nanos: bigint): bigint | EvaluationError =>
  nanos < MIN_TIMESTAMP_NANOS || nanos > MAX_TIMESTAMP_NANOS
    ? EVALUATION_ERROR
    : nanos;

/**
 * Cerbos's `timeSince(t)`: Go's `now.Sub(t)`, which saturates at the int64 bounds rather than
 * failing. `nowNanos` is the evaluating clock — the query's, as the PDP's is its own.
 */
export const timeSince = (nowNanos: bigint, timestamp: bigint): CelDuration => {
  const nanos = nowNanos - timestamp;

  return new CelDuration(
    nanos > INT64_MAX_NANOS
      ? INT64_MAX_NANOS
      : nanos < INT64_MIN_NANOS
        ? INT64_MIN_NANOS
        : nanos,
  );
};

/** `getFullYear()`: the UTC year of a timestamp held as nanoseconds since the epoch. */
export const utcYear = (timestamp: bigint): number => {
  const millis = timestamp / 1_000_000n - (timestamp % 1_000_000n < 0n ? 1n : 0n);

  return new Date(Number(millis)).getUTCFullYear();
};

// -- type conversions: string(), double(), int() --------------------------------------------------

const GO_DECIMAL_FLOAT = /^[+-]?(?:\d[\d_]*(?:\.[\d_]*)?|\.[\d_]+)(?:[eE][+-]?[\d_]+)?$/;
const GO_HEX_FLOAT = /^([+-]?)0[xX](_?[\da-fA-F_]*)(?:\.([\da-fA-F_]*))?[pP]([+-]?[\d_]+)$/;

/** Go's strconv underscoreOK: an underscore only between digits, or after a base prefix. */
const underscoresOK = (literal: string): boolean => {
  const s = literal.replace(/^[+-]/, "");
  const hex = /^0[xX]/.test(s);
  let saw = hex ? "0" : "^";

  for (const c of hex ? s.slice(2) : s) {
    if (/\d/.test(c) || (hex && /[a-fA-F]/.test(c))) saw = "0";
    else if (c === "_") {
      if (saw !== "0") return false;
      saw = "_";
    } else if (saw === "_") return false;
    else saw = "!";
  }

  return saw !== "_";
};

/** Go's strconv.ParseFloat(s, 64), which cel-go's double() calls; undefined where it errors. */
const parseGoFloat = (literal: string): number | undefined => {
  if (/^[+-]?(?:inf|infinity)$/i.test(literal)) return literal.startsWith("-") ? -Infinity : Infinity;

  if (/^nan$/i.test(literal)) return NaN;

  if (!underscoresOK(literal)) return undefined;
  const hex = GO_HEX_FLOAT.exec(literal);
  let parsed: number;

  if (hex) {
    const [, sign, whole = "", fraction = "", exponent = ""] = hex;
    const digits = (whole + fraction).replaceAll("_", "");

    if (digits === "") return undefined;
    const scale = Number(exponent.replaceAll("_", "")) - 4 * fraction.replaceAll("_", "").length;
    const half = Math.trunc(scale / 2);
    // In two steps, so a power of two below the smallest subnormal does not round to 0 first.
    parsed = Number(BigInt(`0x${digits}`)) * 2 ** half * 2 ** (scale - half);
    parsed = sign === "-" ? -parsed : parsed;
  } else if (GO_DECIMAL_FLOAT.test(literal)) {
    parsed = Number(literal.replaceAll("_", ""));
  } else {
    return undefined;
  }

  return Number.isFinite(parsed) ? parsed : undefined;
};

const CEL_INT_STRING = /^[+-]?\d+$/;

/**
 * CEL renders a double with Go's `strconv.FormatFloat(d, 'g', -1, 64)`: the shortest digits that
 * round-trip, in exponent form when the decimal exponent is below -4 or at least 6 ("1e+06",
 * "-9.5e+18", "1e-05"), and plainly otherwise ("100000", "0.0001"). JavaScript's `String(n)`
 * switches to exponent form only at 1e21 and 1e-7, and spells the exponent differently, so only
 * the DIGITS are taken from JavaScript — `toExponential()` with no argument yields the same
 * shortest round-trip digits Go does — and the layout is Go's.
 */
const formatGoDouble = (value: number): string => {
  if (Number.isNaN(value)) return "NaN";

  if (!Number.isFinite(value)) return value > 0 ? "+Inf" : "-Inf";
  // JavaScript renders a negative zero as "0" where CEL renders "-0".
  const sign = value < 0 || Object.is(value, -0) ? "-" : "";

  if (value === 0) return `${sign}0`;

  const [mantissa = "", exponentPart = ""] = Math.abs(value)
    .toExponential()
    .split("e");

  const digits = mantissa.replace(".", "");
  const exponent = Number(exponentPart);

  if (exponent < -4 || exponent >= 6) {
    const fraction = digits.length > 1 ? `.${digits.slice(1)}` : "";
    const magnitude = String(Math.abs(exponent)).padStart(2, "0");

    return `${sign}${digits[0]}${fraction}e${exponent < 0 ? "-" : "+"}${magnitude}`;
  }

  const pointAt = exponent + 1;

  if (pointAt <= 0) return `${sign}0.${"0".repeat(-pointAt)}${digits}`;

  if (pointAt >= digits.length) {
    return `${sign}${digits}${"0".repeat(pointAt - digits.length)}`;
  }

  return `${sign}${digits.slice(0, pointAt)}.${digits.slice(pointAt)}`;
};

// A bool renders "true"/"false" in CEL and in JavaScript alike. That is why convex is one of the
// two adapters that lower `string()` over a boolean rather than refusing it — the SQL adapters
// cannot, because SQLite and MySQL store 1/0.
//
// A number renders as a double unless `int` says the operand is certainly a CEL int (`int()`,
// `size()`, int arithmetic). The two differ from 1e6 up ("1000000" against "1e+06"), and a number
// in a plan carries no type, so the caller decides from the expression. A bigint is only ever an
// int.
export const convertToString = (
  value: CelValue,
  int = false,
): string | EvaluationError => {
  if (isString(value)) return value;

  if (isBoolean(value)) return value ? "true" : "false";

  if (isBigint(value)) return value.toString();

  if (isNumber(value)) {
    return int && Number.isInteger(value)
      ? BigInt(value).toString()
      : formatGoDouble(value);
  }

  return EVALUATION_ERROR;
};

export const convertToDouble = (value: CelValue): number | EvaluationError => {
  if (isNumber(value)) {
    return Number.isFinite(value) ? value : EVALUATION_ERROR;
  }

  if (isBigint(value)) return Number(value);

  if (!isString(value)) return EVALUATION_ERROR;

  return parseGoFloat(value) ?? EVALUATION_ERROR;
};

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/**
 * An int as the evaluator carries it: a number while it is a safe integer, a bigint past that, so
 * `int("9007199254740993")` is not rounded onto 2^53. A zero is always the unsigned `0` — a CEL
 * int has no negative zero, and `int("-0")` and `int(-0.5)` are both 0.
 */
const celInt = (value: bigint): number | bigint | EvaluationError => {
  if (value < INT64_MIN || value > INT64_MAX) return EVALUATION_ERROR;
  const asNumber = Number(value);

  return Number.isSafeInteger(asNumber) ? asNumber : value;
};

export const convertToInt = (
  value: CelValue,
): number | bigint | EvaluationError => {
  if (isBigint(value)) return celInt(value);

  if (isNumber(value)) {
    // cel-go refuses a double at or beyond either int64 bound, -2^63 included.
    if (!Number.isFinite(value) || value <= -(2 ** 63) || value >= 2 ** 63) {
      return EVALUATION_ERROR;
    }

    return celInt(BigInt(Math.trunc(value)));
  }

  // Go's strconv.ParseInt: an optional sign, then decimal digits and nothing else. BigInt() alone
  // would also accept surrounding whitespace, which ParseInt rejects.
  if (!isString(value) || !CEL_INT_STRING.test(value)) {
    return EVALUATION_ERROR;
  }

  return celInt(BigInt(value));
};

// -- int arithmetic ------------------------------------------------------------------------------

const toBigInt = (value: CelValue): bigint | undefined => {
  if (isBigint(value)) return value;

  if (isNumber(value) && Number.isInteger(value)) {
    return BigInt(value);
  }

  return undefined;
};

export type ArithmeticOperator = "add" | "sub" | "mult" | "div" | "mod";

/**
 * CEL int arithmetic, exact over bigints. `/` and `%` truncate toward zero, as bigint division
 * does, where JavaScript's `/` over numbers gives 1.5 for 3 / 2. A zero divisor and an int64
 * overflow are errors.
 */
export const intArithmetic = (
  operator: ArithmeticOperator,
  left: CelValue,
  right: CelValue,
): number | bigint | EvaluationError => {
  const a = toBigInt(left);
  const b = toBigInt(right);

  if (a === undefined || b === undefined) return EVALUATION_ERROR;

  switch (operator) {
    case "add":
      return celInt(a + b);
    case "sub":
      return celInt(a - b);
    case "mult":
      return celInt(a * b);
    case "div":
      // INT64_MIN / -1 overflows, which celInt reports.
      return b === 0n ? EVALUATION_ERROR : celInt(a / b);
    case "mod":
      return b === 0n ? EVALUATION_ERROR : celInt(a % b);
  }
};
