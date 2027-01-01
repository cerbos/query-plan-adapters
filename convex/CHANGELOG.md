# Changelog

## Unreleased

- `postFilter` now evaluates shapes that used to throw `UnsupportedQueryPlanError`: `lowerAscii`,
  `getFullYear` (UTC; the time-zone overload still throws), the deprecated `has_intersection`
  spelling, `hasAny`, `hasAll`, `hasOnly` and `hasExactly` between any two lists (they needed
  exactly one literal list), a `matches` pattern that is not a constant string, a `dyn()` wrapper
  the planner kept, and a division whose denominator is itself a division of attributes and
  nonzero constants, such as `R.attr.a / (R.attr.b / R.attr.c)`.

## v0.6.0

- Fixed a post-filter error when division by a field minus a nonzero constant reached zero.
  For example, `(R.attr.aNumber - 4.0) / (R.attr.aNumber - 5.0)` now yields positive infinity
  when `aNumber` is 5, as it does in CEL.

- **Breaking:** `queryPlanToConvex` now throws `TypeError` for a call-level `nullAttributeRepresentation` other than `"omitted"` or `"explicit"` or a non-boolean `allowPostFilter`, even on unconditional plans.

## v0.5.1

- Speeds up post-filtering large lists. `hasAll` and `hasExactly` no longer expand into a separate
  check for each literal, and repeated membership checks can reuse a lookup table within a row.

## v0.5.0

- Fixes filters pushed to Convex for a field the mapper declares non-nullable. Convex keeps `-0`
  apart from `0` and orders `NaN` above `Infinity`, where CEL equates the zeros and makes every
  ordering against `NaN` false, so a stored `-0` matched `x != 0` and `x < 0` and a stored `NaN`
  matched `x > 0`.
- **Breaking:** an equality or `in` against a list or map literal holding a number, or against a
  `NaN` literal, is now evaluated by the post-filter instead of Convex's engine, so
  `aNumberList != [0.0]` no longer returns a document holding `[-0.0]`. Without
  `allowPostFilter: true` such a plan now throws where it used to return a filter.
- An integral literal outside int64, such as `x in [-9.5e18]`, no longer fails the whole query.
- **Breaking:** an int literal at or past 2^53 beside an int (`size(x) + 9007199254740993`,
  `int(x) == 9007199254740992`, `int(x) in [2^60]`) is refused with `UnsupportedQueryPlanError`.
  The plan carries every number as a double, which cannot say which int the policy wrote.
- `double()` of a string reads it as Cerbos does (Go's `strconv.ParseFloat`): digit-separating
  underscores (`"1_000"`), `"inf"`, `"Infinity"`, `"NaN"` and hexadecimal floats (`"0x1p4"`) no
  longer deny the document.
- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.

## v0.4.1

- The post-filter checks `key in map` directly, avoiding a scan of every map key for each candidate document.

## v0.4.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
- The package no longer ships the test suites or the conformance harness (`src/*.test.ts`,
  `src/corpus.ts`).

## v0.3.0

- `postFilter` compares two `bytes` values by their contents. It used to read each as an empty
  map, so any two were equal.

- **Breaking (types only):** `postFilter` takes a `GenericDocument` from `convex/server`, which is
  what `ctx.db` returns, where it took a `Record<string, unknown>`.

- Fixed an over-grant: arithmetic over a ternary takes the type of the arm the document selects, so `(c ? R.attr.d : int(x)) + int(x)` is CEL's int-beside-double error where `c` picks the double arm, where it was summed.

- `postFilter` reads a ternary whose branches are ints, or an element of a constant list of
  integral numbers, as a CEL int beside `int()`: `int(x) / (flag ? 2 : 1)` truncates as the PDP
  does, where it used to divide as JavaScript numbers and the negation over-granted
  ([#567](https://github.com/cerbos/query-plan-adapters/issues/567)).

- **Breaking:** arithmetic between `int()` and an operand whose numeric type the plan does not
  carry, such as a lambda binding, throws at translation. It used to compute JavaScript numbers,
  where CEL does int arithmetic over an int and errors over a double
  ([#567](https://github.com/cerbos/query-plan-adapters/issues/567)).

- **Breaking:** `queryPlanToConvex`, `QueryPlanToConvexResult` and `ConvexFilter` take no type
  arguments. The filter is typed `(q: FilterBuilder<GenericTableInfo>) => Expression<boolean>`
  from `convex/server`, which every table's `.filter()` accepts, so the `<Q, R>` a caller used to
  pass, and which nothing checked, is gone: delete it. `convex` is now a peer dependency
  ([#462](https://github.com/cerbos/query-plan-adapters/issues/462)).

- `postFilter` evaluates `matches()` with [re2js](https://github.com/le0pard/re2js), a port of
  RE2 and a new dependency, in place of the literal, anchor and trailing `.*` subset. Every pattern
  is matched as the PDP matches it. A pattern RE2 rejects (a lookaround, a backreference, a
  repetition past its budget of 1000) is CEL's evaluation error on every row, as it is in the PDP,
  where it used to throw at translation. The 21 `regex/*` cases the ledger listed now pass.

- **Breaking:** a `path: "split"` result carries `prefilter` and `postFilter`, and `postFilter`
  evaluates the whole condition. It used to carry the pushable conjuncts as `filter`, so a caller
  that applied `filter` without reading `path` over-granted. `ALWAYS_ALLOWED` and `ALWAYS_DENIED`
  no longer declare `filter` or `postFilter`
  ([#494](https://github.com/cerbos/query-plan-adapters/issues/494)).

- **Breaking:** `nullAttributeRepresentation` defaults to `"omitted"`. An entry that does not
  declare `nullable` is nullable, so its comparisons need `allowPostFilter: true`; declare
  `nullable: false` or pass `"explicit"` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499)).

- `postFilter` evaluates `has()`, which Cerbos 0.57.0 keeps in the plan as a `has` operator. A
  stored `null` is absent under `nullAttributeRepresentation: "omitted"`.

- `postFilter` evaluates the `list` and `struct` literals, `except`, `intersect`, `isSubset`, list
  `+`, `upperAscii`, `duration`, `timeSince` with timestamp and duration arithmetic, the
  two-variable `exists`/`all`/`exists_one`, and `index` on a map, all of which used to throw
  `UnsupportedQueryPlanError`. `hierarchy` values compare by segment, as Cerbos's do, rather than
  by delimiter and string.

- **Breaking:** under `nullAttributeRepresentation: "omitted"`, a mapper entry that does not
  declare `nullable` is treated as `nullable: true`, and `postFilter` reads a stored `null` as a
  missing attribute. Comparisons over such an entry are answered by `postFilter`, so they need
  `allowPostFilter: true`; the old pushed-down `q.neq(...)` and negations matched documents the
  field was missing from, which `check()` denies. Declare `nullable: false` on an entry that is
  always stored and never null to keep it on Convex's filter engine. `"explicit"` output is
  unchanged ([#493](https://github.com/cerbos/query-plan-adapters/issues/493)).

- **Breaking:** `postFilter` evaluates three more shapes as cel-go does (#554). Arithmetic between a
  certain int (`int()`, `size()`) and a double (a document field, a fractional constant,
  `double()`) is CEL's no-such-overload error, so `!(int(R.attr.n) + R.attr.d > 0.0)` no longer
  returns the rows the PDP denies. `in` over a map-valued attribute tests its keys, where it used
  to be an evaluation error. `string()` over an integral constant whose int or double type neither
  it nor a sibling ternary branch fixes, and whose int and double renderings differ
  (`string(R.attr.flag ? 1000000 : 0)`), now throws `UnsupportedQueryPlanError` at translation; it
  used to render the constant as the double `"1e+06"`. A ternary with an `int()` branch renders its
  int-literal branch as an int.

- `postFilter` evaluates five shapes as cel-go does (#545). Arithmetic over two ints (`int()`,
  `size()`, int arithmetic, next to an integral constant) is exact int64 arithmetic, so
  `int(R.attr.n) / 2` truncates toward zero instead of dividing to 1.5, and its negation no
  longer returns the rows the PDP denied. `string()` over an int renders plain decimal
  (`"1000000"`, not `"1e+06"`), including an int beyond 2^53. Strings order by code point, not
  UTF-16 code unit, so an astral character sorts after U+E000–U+FFFF. Bools order, `false < true`,
  where they used to be an evaluation error. `exists`, `exists_one`, `all`, `filter` and `map`
  over a map-valued attribute range over its keys, where they used to be an evaluation error.

- An ordering (`<`, `<=`, `>`, `>=`) against a literal is pushed to Convex only inside a guard
  confining the field to the literal's type, and `not` is pushed inward so the guard is never
  negated. Convex orders values across types, so a non-nullable field compared with a literal of
  another type used to match every document of the lower type (and, negated, of the higher one);
  CEL denies both. An ordering against null, a list or a map is now a constant false (#516).

- A shape the adapter cannot translate now throws `UnsupportedQueryPlanError`, an exported subclass
  of `Error`. What it translates is unchanged; an unmapped reference and a missing
  `allowPostFilter` opt-in stay a plain `Error`.
- **Breaking:** `%` now throws `UnsupportedQueryPlanError` unless each operand is a field read or
  certainly a CEL int (an integral constant, `int()`, `size()`, or int arithmetic over those). A
  field read as an operand now evaluates to CEL's no-such-overload error, since every attribute
  number is a double, and so does an int modulus by zero; JavaScript's `%` used to answer both.
- `int()` accepts a leading `+` and keeps an int beyond 2^53 exact, as Go's `strconv.ParseInt`
  does; `string()` over a double prints Go's `%g` spelling (`1e+06`, `-0`) instead of refusing
  outside a measured magnitude band; and division by a zero read from the document yields the
  signed infinity CEL does instead of throwing.

- **Breaking:** `QueryPlanToConvexResult` now requires a `path` discriminator on conditional
  results: `db` requires `filter`, `post` requires `postFilter`, and `split` requires both.
  Unconditional results carry neither function. Existing destructuring remains supported.
- Reuse the adversarial document schema for table validation, mutation arguments and stored types.
