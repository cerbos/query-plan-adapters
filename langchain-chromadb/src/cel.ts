import type { Value } from "@cerbos/core";

import { isBigint, isBoolean, isNumber, isObject, isString, lookup } from "./narrowing";
// CEL's value semantics, as the post-filter needs them. Every function here is total: a value CEL
// would raise on comes back as `EVALUATION_ERROR`, which the evaluator propagates the way CEL
// propagates an error — through `&&`/`||` absorption, and to a deny at the root.
//
// Ported from the convex adapter's evaluator and copied rather than shared: adapters share data, not
// code (docs/adr/0007-adapters-share-data-not-code.md). Where it departs from that evaluator it is
// to follow cel-go more closely: a timestamp is its own type rather than a bare bigint, so it never
// equals or orders against a number; int arithmetic is exact over bigints (`intArithmetic`);
// strings order by code point, as cel-go's byte-wise UTF-8 comparison does, not by UTF-16 code
// unit; and bools order, false before true.

export const EVALUATION_ERROR = Symbol("Cerbos evaluation error");

export type EvaluationError = typeof EVALUATION_ERROR;

/** A value as the post-filter evaluates it: metadata, a literal, or what an operator returns. */
export type CelValue =
  | string
  | number
  | bigint
  | boolean
  | null
  | undefined
  | EvaluationError
  | CelTimestamp
  | CelDuration
  | CelHierarchy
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
  !(value instanceof CelTimestamp) &&
  !(value instanceof CelDuration) &&
  !(value instanceof CelHierarchy);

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

/** A CEL timestamp: nanoseconds since the epoch, so all nine fractional digits are compared. */
export class CelTimestamp {
  constructor(readonly nanos: bigint) {}
}

/** A CEL duration: a signed count of nanoseconds, bounded as Go's `time.Duration` is (int64). */
export class CelDuration {
  constructor(readonly nanos: bigint) {}
}

/** A number, or an int beyond the safe range: `int()` returns a bigint only there. */
const isNumeric = (value: CelValue): value is number | bigint =>
  typeof value === "number" || typeof value === "bigint";

/** A timestamp or a duration: each equals, and orders against, only its own kind. */
const isTemporal = (value: CelValue): value is CelTimestamp | CelDuration =>
  value instanceof CelTimestamp || value instanceof CelDuration;

/** The nanoseconds of two timestamps or of two durations; undefined for any other pair. */
const temporalPair = (left: CelValue, right: CelValue): [bigint, bigint] | undefined =>
  isTemporal(left) && isTemporal(right) && left.constructor === right.constructor
    ? [left.nanos, right.nanos]
    : undefined;

const listsEqual = (left: CelValue[], right: CelValue[]): boolean =>
  left.length === right.length && left.every((value, index) => valuesEqual(value, right[index]));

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

/** CEL's heterogeneous equality: numbers compare by value across int and double, anything else by type. */
export const valuesEqual = (left: CelValue, right: CelValue): boolean => {
  if (isNumeric(left) && isNumeric(right)) {
    // JavaScript compares a bigint with a number exactly, so 2^53 + 1 never equals 2^53. A NaN
    // is neither below, above nor equal.
    return left <= right && left >= right;
  }

  if (isTemporal(left) || isTemporal(right)) {
    const nanos = temporalPair(left, right);

    return nanos !== undefined && nanos[0] === nanos[1];
  }

  if (left instanceof CelHierarchy && right instanceof CelHierarchy) {
    return listsEqual([...left.segments], [...right.segments]);
  }

  if (Object.is(left, right)) return true;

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

export type ComparisonOperator = "eq" | "ne" | "lt" | "le" | "gt" | "ge";

/**
 * How `left` orders against `right`: negative, zero or positive; NaN where neither orders before
 * the other (a NaN operand), so every ordered comparison is false; an error across types.
 */
const order = (left: CelValue, right: CelValue): number | EvaluationError => {
  // cel-go orders strings by their UTF-8 bytes, which is code point order. JavaScript's `<`
  // compares UTF-16 code units, which puts an astral character (a surrogate pair, 0xD800…)
  // before U+E000–U+FFFF.
  if (isString(left) && isString(right)) return compareCodePoints(left, right);

  // CEL orders bools: false < true.
  if (isBoolean(left) && isBoolean(right)) return Number(left) - Number(right);

  const [x, y]: [CelValue, CelValue] = temporalPair(left, right) ?? [left, right];

  if (Number.isNaN(x) || Number.isNaN(y)) return NaN;

  if (!isNumeric(x) || !isNumeric(y)) return EVALUATION_ERROR;

  return Number(x > y) - Number(x < y);
};

const ORDERED: Readonly<Record<Exclude<ComparisonOperator, "eq" | "ne">, (order: number) => boolean>> = {
  lt: (c) => c < 0,
  le: (c) => c <= 0,
  gt: (c) => c > 0,
  ge: (c) => c >= 0,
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
    // A hierarchy compares only with a hierarchy: anything else is no-such-overload in Cerbos.
    if ((left instanceof CelHierarchy) !== (right instanceof CelHierarchy)) {
      return EVALUATION_ERROR;
    }

    return valuesEqual(left, right) === (operator === "eq");
  }

  const ordered = order(left, right);

  return isEvaluationError(ordered) ? ordered : ORDERED[operator](ordered);
};

/** -1, 0 or 1 as `a` orders before, with or after `b` by Unicode code point. */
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

// -- int arithmetic ------------------------------------------------------------------------------

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/**
 * An int as the evaluator carries it: a number while it is a safe integer, a bigint past that, so
 * `int("9007199254740993")` is not rounded onto 2^53. Outside int64 it is CEL's overflow error.
 */
const celInt = (value: bigint): number | bigint | EvaluationError => {
  if (value < INT64_MIN || value > INT64_MAX) return EVALUATION_ERROR;
  const asNumber = Number(value);

  return Number.isSafeInteger(asNumber) ? asNumber : value;
};

const toBigInt = (value: CelValue): bigint | undefined => {
  if (isBigint(value)) return value;

  if (isNumber(value) && Number.isInteger(value)) {
    return BigInt(value);
  }

  return undefined;
};

/**
 * CEL int arithmetic, exact over bigints: `/` and `%` truncate toward zero (as bigint division
 * does), a zero divisor and an int64 overflow are errors.
 */
export const intArithmetic = (
  operator: "add" | "sub" | "mult" | "div" | "mod",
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

// -- hierarchies ---------------------------------------------------------------------------------

/**
 * A Cerbos hierarchy: its segments, as `hierarchy()` splits them. The delimiter is gone once the
 * path is split, so `hierarchy("a:b", ":")` and `hierarchy(["a", "b"])` are the same hierarchy.
 */
export class CelHierarchy {
  constructor(readonly segments: readonly string[]) {}
}

/**
 * `hierarchy(path)` and `hierarchy(path, delimiter)`: a string split on the delimiter (`.` by
 * default) as Go's `strings.Split` splits it, or a list whose elements are all strings.
 */
export const toHierarchy = (
  path: CelValue,
  delimiter?: CelValue,
): CelHierarchy | EvaluationError => {
  if (delimiter !== undefined) {
    if (!isString(path) || !isString(delimiter)) {
      return EVALUATION_ERROR;
    }

    // Go splits on an empty separator between UTF-8 sequences, so by code point, not code unit.
    return new CelHierarchy(
      delimiter === "" ? Array.from(path) : path.split(delimiter),
    );
  }

  if (path instanceof CelHierarchy) return path;

  if (isString(path)) return new CelHierarchy(path.split("."));

  if (Array.isArray(path) && path.every(isString)) {
    return new CelHierarchy(path);
  }

  return EVALUATION_ERROR;
};

/** Whether `prefix` is a prefix of `of` segment by segment, equal included. */
export const isSegmentPrefix = (
  prefix: CelHierarchy,
  of: CelHierarchy,
): boolean =>
  prefix.segments.length <= of.segments.length &&
  prefix.segments.every((segment, i) => of.segments[i] === segment);

/** `ancestor.ancestorOf(descendent)`: a proper prefix, so a hierarchy is not its own ancestor. */
export const isStrictAncestor = (
  ancestor: CelHierarchy,
  descendent: CelHierarchy,
): boolean =>
  ancestor.segments.length < descendent.segments.length &&
  isSegmentPrefix(ancestor, descendent);

// -- timestamps ----------------------------------------------------------------------------------

const RFC3339_TIMESTAMP =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;

const MIN_TIMESTAMP_NANOS = -62135596800000000000n;
const MAX_TIMESTAMP_NANOS = 253402300799999999999n;

const isLeapYear = (year: number): boolean =>
  year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);

const daysInMonth = (year: number, month: number): number =>
  [31, isLeapYear(year) ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1] ?? 0;

const inCalendar = (year: number, month: number, day: number): boolean =>
  year >= 1 && month >= 1 && day >= 1 && day <= daysInMonth(year, month);

const inClock = (hour: number, minute: number, second = 0): boolean =>
  hour <= 23 && minute <= 59 && second <= 59;

export const parseRfc3339Timestamp = (
  value: string,
): CelTimestamp | EvaluationError => {
  const match = RFC3339_TIMESTAMP.exec(value);

  if (!match) return EVALUATION_ERROR;

  const part = (group: number): number => Number(match[group] ?? 0);
  const [year, month, day, hour, minute, second] = [part(1), part(2), part(3), part(4), part(5), part(6)];
  const [offsetHour, offsetMinute] = [part(10), part(11)];

  if (!inCalendar(year, month, day) || !inClock(hour, minute, second) || !inClock(offsetHour, offsetMinute)) {
    return EVALUATION_ERROR;
  }

  const offsetMinutes = (offsetHour * 60 + offsetMinute) * (match[9] === "-" ? -1 : 1);
  const instant = new Date(0);
  instant.setUTCFullYear(year, month - 1, day);
  instant.setUTCHours(hour, minute, second, 0);
  const epochMillis = instant.getTime() - offsetMinutes * 60_000;

  if (!Number.isFinite(epochMillis)) return EVALUATION_ERROR;

  const fractionNanos = BigInt((match[7] ?? "").padEnd(9, "0"));

  return checkedTimestamp(BigInt(epochMillis) * 1_000_000n + fractionNanos);
};

/** The UTC calendar year, as cel-go's `getFullYear()` without a time zone reads it. */
export const utcYear = ({ nanos }: CelTimestamp): number => {
  const millis = nanos / 1_000_000n - (nanos % 1_000_000n < 0n ? 1n : 0n);

  return new Date(Number(millis)).getUTCFullYear();
};

/** cel-go's range check on every timestamp it makes: years 1 to 9999. */
const checkedTimestamp = (nanos: bigint): CelTimestamp | EvaluationError =>
  nanos < MIN_TIMESTAMP_NANOS || nanos > MAX_TIMESTAMP_NANOS
    ? EVALUATION_ERROR
    : new CelTimestamp(nanos);

// -- durations -----------------------------------------------------------------------------------

const DURATION_MAX = 2n ** 63n - 1n;
const DURATION_MIN = -(2n ** 63n);
const UINT_LIMIT = 2n ** 63n;

/** Go's `time.ParseDuration` unit table, the micro sign and the Greek mu both included. */
const DURATION_UNITS = {
  ns: 1n,
  us: 1_000n,
  "µs": 1_000n,
  "μs": 1_000n,
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
} satisfies Readonly<Record<string, bigint>>;

const isDigit = (c: string | undefined): boolean =>
  c !== undefined && c >= "0" && c <= "9";

/** Go's `leadingInt`: the value of the leading digits and their count; undefined past 2^63. */
const leadingInt = (s: string): { value: bigint; length: number } | undefined => {
  let value = 0n;
  let length = 0;

  for (; isDigit(s[length]); length++) {
    if (value > UINT_LIMIT / 10n) return undefined;
    value = value * 10n + BigInt(s.charCodeAt(length) - 48);

    if (value > UINT_LIMIT) return undefined;
  }

  return { value, length };
};

/** Go's `leadingFraction`: digits past int64 precision are dropped, not an error. */
const leadingFraction = (s: string) => {
  let value = 0n;
  let scale = 1;
  let length = 0;
  let overflow = false;

  for (; isDigit(s[length]); length++) {
    const next = value * 10n + BigInt(s.charCodeAt(length) - 48);

    overflow ||= value > DURATION_MAX / 10n || next > UINT_LIMIT;

    if (overflow) continue;
    value = next;
    scale *= 10;
  }

  return { value, scale, length };
};

/**
 * `duration()` of a string: Go's `time.ParseDuration`, which cel-go calls, ported step for step —
 * the overflow checks and the float64 arithmetic a fractional component goes through included, so
 * `"1.0000000001s"` rounds as Go rounds it.
 */
export const parseGoDuration = (input: string): CelDuration | EvaluationError => {
  const negative = input.startsWith("-");
  let s = negative || input.startsWith("+") ? input.slice(1) : input;

  if (s === "0") return new CelDuration(0n);

  if (s === "") return EVALUATION_ERROR;
  let total = 0n;

  while (s !== "") {
    const component = durationComponent(s);

    if (component === undefined) return EVALUATION_ERROR;
    total += component.nanos;
    s = component.rest;

    if (total > UINT_LIMIT) return EVALUATION_ERROR;
  }

  if (negative) return new CelDuration(-total);

  return total > DURATION_MAX ? EVALUATION_ERROR : new CelDuration(total);
};

/** One `<number><unit>` component off the front of `s`, in nanoseconds, and what follows it. */
const durationComponent = (s: string): { nanos: bigint; rest: string } | undefined => {
  const whole = leadingInt(s);

  if (whole === undefined) return undefined;
  let rest = s.slice(whole.length);
  const fraction = leadingFraction(rest.startsWith(".") ? rest.slice(1) : "");
  rest = rest.slice(rest.startsWith(".") ? 1 + fraction.length : 0);

  if (whole.length === 0 && fraction.length === 0) return undefined;
  const unitLength = rest.search(/[.\d]|$/);
  const unit = lookup(DURATION_UNITS, rest.slice(0, unitLength));

  if (unit === undefined || whole.value > UINT_LIMIT / unit) return undefined;

  return {
    nanos: whole.value * unit + BigInt(Math.trunc(Number(fraction.value) * (Number(unit) / fraction.scale))),
    rest: rest.slice(unitLength),
  };
};

const checkedDuration = (nanos: bigint): CelDuration | EvaluationError =>
  nanos < DURATION_MIN || nanos > DURATION_MAX
    ? EVALUATION_ERROR
    : new CelDuration(nanos);

/**
 * `timeSince(t)`: Cerbos binds it to Go's `now.Sub(t)`, which saturates at the bounds of a
 * `time.Duration` rather than overflowing.
 */
export const timeSince = (
  now: CelTimestamp,
  value: CelValue,
): CelDuration | EvaluationError => {
  if (!(value instanceof CelTimestamp)) return EVALUATION_ERROR;
  const nanos = now.nanos - value.nanos;

  return new CelDuration(
    nanos > DURATION_MAX
      ? DURATION_MAX
      : nanos < DURATION_MIN
        ? DURATION_MIN
        : nanos,
  );
};

/**
 * cel-go's timestamp and duration arithmetic: a timestamp plus or minus a duration, the difference
 * of two timestamps, and the sum or difference of two durations. A timestamp result outside years
 * 1 to 9999, or a duration result outside int64 nanoseconds, is cel-go's overflow error; any
 * other operand pair has no overload.
 */
export const temporalArithmetic = (
  operator: "add" | "sub",
  left: CelValue,
  right: CelValue,
): CelTimestamp | CelDuration | EvaluationError => {
  const sign = operator === "add" ? 1n : -1n;

  if (left instanceof CelTimestamp && right instanceof CelDuration) {
    return checkedTimestamp(left.nanos + sign * right.nanos);
  }

  if (
    operator === "add" &&
    left instanceof CelDuration &&
    right instanceof CelTimestamp
  ) {
    return checkedTimestamp(left.nanos + right.nanos);
  }

  if (left instanceof CelDuration && right instanceof CelDuration) {
    return checkedDuration(left.nanos + sign * right.nanos);
  }

  if (
    operator === "sub" &&
    left instanceof CelTimestamp &&
    right instanceof CelTimestamp
  ) {
    return checkedDuration(left.nanos - right.nanos);
  }

  return EVALUATION_ERROR;
};

/** A whole number at or past 2^53, alone or in a list: the plan's double may round a different int. */
export function containsInexactInteger(value: CelValue | Value): boolean {
  if (isNumber(value)) return Number.isInteger(value) && Math.abs(value) >= 2 ** 53;

  return Array.isArray(value) && value.some(containsInexactInteger);
}

// -- type conversions: string(), double(), int() --------------------------------------------------

const GO_SPECIAL_FLOAT = /^(?:[+-]?inf(?:inity)?|nan)$/i;
const GO_DECIMAL_FLOAT = /^[+-]?(?:[\d_]+(?:\.[\d_]*)?|\.[\d_]+)(?:[eE][+-]?\d[\d_]*)?$/;
const GO_HEX_FLOAT = /^([+-]?)0[xX]([\da-fA-F_]*)(?:\.([\da-fA-F_]*))?[pP]([+-]?\d[\d_]*)$/;

/** Go's strconv `underscoreOK`: each underscore sits between digits, or after a base prefix. */
function goUnderscoresOk(text: string): boolean {
  let body = text.replace(/^[+-]/, "");
  let saw = "^";
  const hex = /^0[xX]/.test(body);

  if (hex) {
    body = body.slice(2);
    saw = "0";
  }

  for (const char of body) {
    if (/\d/.test(char) || (hex && /[a-fA-F]/.test(char))) {
      saw = "0";
    } else if (char === "_") {
      if (saw !== "0") return false;
      saw = "_";
    } else {
      if (saw === "_") return false;
      saw = "!";
    }
  }

  return saw !== "_";
}

/** `m * 2^e` correctly rounded, through an exact decimal string. Infinity past the double range. */
function scaleByPowerOfTwo(mantissa: bigint, exponent: number): number {
  if (mantissa === 0n) return 0;
  const bits = mantissa.toString(2).length;

  if (bits + exponent > 1025) return Infinity;

  if (bits + exponent < -1080) return 0;

  if (exponent >= 0) return Number(mantissa << BigInt(exponent));

  const digits = (mantissa * 5n ** BigInt(-exponent)).toString().padStart(-exponent + 1, "0");

  return Number(`${digits.slice(0, exponent)}.${digits.slice(exponent)}`);
}

/**
 * Go's `strconv.ParseFloat(s, 64)`, which cel-go's `double()` of a string calls: decimal and
 * hexadecimal literals with digit-separating underscores, and Inf, Infinity and NaN in any case.
 * Undefined where ParseFloat errors, including a magnitude past the double range.
 */
function parseGoFloat(text: string): number | undefined {
  if (GO_SPECIAL_FLOAT.test(text)) {
    if (/nan/i.test(text)) return NaN;

    return text.startsWith("-") ? -Infinity : Infinity;
  }

  if (!goUnderscoresOk(text)) return undefined;
  const plain = text.replace(/_/g, "");
  let parsed: number | undefined;

  if (GO_DECIMAL_FLOAT.test(text)) {
    if (!/\d/.test(plain.split(/[eE]/)[0]!)) return undefined;
    parsed = Number(plain);
  } else {
    const hex = GO_HEX_FLOAT.exec(plain);

    if (hex === null) return undefined;
    const [, sign, whole = "", fraction = "", exponent = "0"] = hex;

    if (whole === "" && fraction === "") return undefined;
    const power = Math.max(-1e5, Math.min(1e5, Number(exponent))) - 4 * fraction.length;
    const magnitude = scaleByPowerOfTwo(BigInt(`0x${whole}${fraction}`), power);
    parsed = sign === "-" ? -magnitude : magnitude;
  }

  return Number.isFinite(parsed) ? parsed : undefined;
}

const CEL_INT_STRING = /^[+-]?\d+$/;

/**
 * CEL renders a double with Go's `strconv.FormatFloat(d, 'g', -1, 64)`: the shortest digits that
 * round-trip, in exponent form when the decimal exponent is below -4 or at least 6 ("1e+06",
 * "-9.5e+18", "1e-05"), and plainly otherwise ("100000", "0.0001"). Only the DIGITS are taken from
 * JavaScript — `toExponential()` with no argument yields the same shortest round-trip digits Go
 * does — and the layout is Go's.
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

/**
 * `string()` over a value the post-filter can meet. A number is a double unless it came from an
 * int-typed expression, and the two render identically for an integral value ("3"), so the
 * double rendering is exact for both; a bigint is only ever an int.
 */
export const convertToString = (value: CelValue): string | EvaluationError => {
  if (isString(value)) return value;

  if (isBoolean(value)) return value ? "true" : "false";

  if (isBigint(value)) return value.toString();

  if (isNumber(value)) return formatGoDouble(value);

  return EVALUATION_ERROR;
};

export const convertToDouble = (value: CelValue): number | EvaluationError => {
  if (isNumber(value)) return value;

  if (isBigint(value)) return Number(value);

  return (isString(value) ? parseGoFloat(value) : undefined) ?? EVALUATION_ERROR;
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
