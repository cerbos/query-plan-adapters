# Changelog

## Unreleased

- Under `allowPostFilter`, the post-filter now answers shapes it used to refuse with
  `UnsupportedOperatorError`:
  - arithmetic between a stored number and an integral literal (`R.attr.x + 1.0 > 2.0`,
    `R.attr.x / 2.0`), read as double arithmetic. The planner emits the same plan for
    `R.attr.x + 1`, which the PDP's `check()` answers with an error on every record
    ([#544](https://github.com/cerbos/query-plan-adapters/issues/544)): write the fractional
    literal. Arithmetic between two integral literals is still refused;
  - a divisor that reads, and `string()` of, a key declared `numericType: "integer"`, which holds
    no -0.0 for the client's JSON to lose;
  - `lowerAscii()`, `timestamp.getFullYear()` (UTC; the time zone overload is refused) and
    `dyn()`;
  - `hasAll`, `hasAny`, `hasOnly` and `hasExactly` between two lists neither of which is a
    literal, and the deprecated `has_intersection` spelling of `hasIntersection`, which also
    becomes a `$contains` filter over a `listElements` key;
  - arithmetic and casts over an element indexed out of a literal list (`int(x) / [1, 2][i]`).

## v0.5.0

- **Breaking:** `queryPlanToChromaDB` now throws `TypeError` for a non-boolean `allowPostFilter`, even on unconditional plans.

## v0.4.1

- Speeds up post-filtering large lists by reusing a lookup table within each `hasIntersection`,
  `intersect`, `except` or `isSubset` evaluation.

## v0.4.0

- `chromadb` is now a peer dependency (`^3.2.2`) instead of a dependency. The adapter imports
  only its `Where` type, so it no longer installs a second copy of the client beside yours. Under
  pnpm or Yarn, declare `chromadb` in your own `package.json` if you have not already.

- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.

- Fixed an over-grant in the post-filter: timestamp arithmetic that leaves years 1 to 9999
  (`timestamp(x) + duration("2562047h")`) is now an error, as in CEL, instead of a timestamp that
  compares unequal to everything under `!=` or a negation.

- The post-filter's `double()` of a string now reads what CEL reads (Go's `strconv.ParseFloat`):
  `NaN`, `Inf` and `Infinity` in any case, hexadecimal floats (`0x1p-2`) and digit-separating
  underscores (`1_000`). It used to treat these as errors and deny the record. `double()` of a
  NaN or infinite double now returns it unchanged.

- A whole-number literal between 2^63 and 2^64 (`x > 1e19`) is refused with
  `UnsupportedOperatorError`, or left to the post-filter, instead of reaching Chroma, which
  rejects it and fails the whole query. An `in` list holding a whole number Chroma reads as a
  float beside ones it reads as integers (`x in [0, 1e21]`) is split in two, since Chroma rejects
  a mixed list.

- **Breaking:** a whole-number literal at or past 2^53 in magnitude is refused beside an int
  (`int()`, `size()`, int arithmetic) or a key declared `numericType: "integer"`. The plan carries
  every number as a double, so `int(x) != 9007199254740993` arrives as `!= 9007199254740992`, and
  a value of exactly 2^53 would be granted where CEL denies it.

## v0.3.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
## v0.2.1

### Fixed over-grants

- A fractional literal compared with integer metadata (`x == 0.3`, `x > 2.5`, `x in [0.3]`) matched as if truncated toward zero, because the Chroma server truncates the literal and the client stores whole-valued doubles as integers. The literal is now bounded by the integers on either side of it (#732).

### Other changes

- Anything in place of a lambda that is not a `lambda` is refused with `UnsupportedOperatorError` (#756).
- The package no longer ships the test suites or the conformance harness (#751).
