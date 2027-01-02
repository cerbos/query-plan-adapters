# Changelog

## Unreleased

- A condition nested in another no longer multiplies its SQL at each level; the rows are unchanged.
  `exists`, `all`, `exists_one` and `size(filter())` read their list once instead of twice, and a
  ternary, a division, an `int` modulus and an `in` state a nested operand once instead of once per
  use. Three nested `exists` went from 3,270 characters reading the innermost list 8 times to 760
  reading it once; the 0.58.0 corpus went from 339,936 characters to 232,002.
- `hasIntersection`, `isSubset`, `hasAny`, `hasAll`, `hasOnly` and `hasExactly` are now translated
  between two stored lists, a `list()` of attributes, and one `map()` projection, instead of only
  a stored list against a literal list.
- `int()` over a `NUMBER` or `STRING` value and `double()` over a `NUMBER` value are now translated
  instead of refused. Int arithmetic (`+`, `-`, `*`, `/`, `%` beside `int()` or `size()`) is exact
  in 64 bits and UNKNOWN where CEL raises: an overflow, a zero divisor, a malformed string.
  `string()` of an int spells it as CEL does. `double()` over a string, and an `int()` value
  compared with a double attribute, stay refused.
- **Breaking:** fixed over-grants. A computed value (arithmetic, `size()`, `upperAscii()`, a
  ternary whose condition is UNKNOWN or whose arm reads an omitted attribute) compared with `null`
  matched the rows where CEL raises, and is now UNKNOWN there. `%` over a double expression such as `(x + 1.0) % 2` was computed where
  CEL has no overload, and is now refused like `%` over an attribute. `x in` a scalar read
  through a `Join` was translated as an equality where CEL has no overload, and is now UNKNOWN.
  `size()` or `upperAscii()` compared with a constant of another type went through DuckDB's
  implicit cast (`size(tags) == "2"` matched), and is now unequal as in CEL.
- `ValueType.FLOAT` declares a single-precision column. It is compared only with constants a float
  holds exactly, and refused elsewhere: `NUMBER` on such a column over-grants `> 0.1` and `!= 0.1`
  for an application that sends the PDP the value it reads as text.
- **Breaking:** fixed over-grants on a `TIMESTAMP` attribute: `matches()` read the epoch digits, and a negated
  `in` over a list of strings excluded nothing. A string match, `matches()`, `hierarchy()` or `in` a
  list of strings over one is now refused, as `==` already was.
- `size()` of a `DATE`, `UUID` or `ENUM` column declared `STRING` no longer fails the query.
- First release: `translate()` turns a `PlanResources` response from either Cerbos SDK client into a
  DuckDB `WHERE` fragment and its `?` parameters. Collections are `LIST` columns, to-one relations
  are `Join`s, and every shape DuckDB cannot be asked exactly raises `UnsupportedPlanError`.
- List operations run as `list_filter` lambdas over the `LIST` value instead of correlated `unnest`
  joins, an order of magnitude faster on large tables; `unnest` remains only where the predicate
  reads a `Join`.
- Fixed over-grants: `map(t, t.f)` compared with a list when an element lacks `f`; `x in (list +
  [..])` when the stored list is missing; `x in []` (for example from a ternary arm) when `x` is
  missing; `size(..) / n` now truncates like CEL integer division. Arithmetic mixing `size()` with
  a number attribute is refused, as CEL has no int/double overload. A shifted `timestamp()`
  that leaves CEL's year 1 to 9999 range is UNKNOWN. An int literal at or past 2^53 (beside
  `size()`, or in `%` and integer `/`) is refused: the plan carries it as a double, so its exact
  value is lost.
- Fixed over-grants: a computed `in` needle (a ternary, `upperAscii()`) that errors is UNKNOWN, and
  `hierarchy()` over a null value is UNKNOWN. A stored list that is NULL compares `==`/`!=` with a
  list literal as CEL's `null` does, instead of UNKNOWN.
- `timestamp(x) - duration` is now translated, guarded to CEL's range.
- **Breaking:** refused, as their CEL meaning is lost in storage: `size()` of a timestamp attribute,
  and a bare timestamp attribute compared with a string literal.
- Fixed queries DuckDB rejected: `%` or `/` by a `size()` that is zero, string `+` over two `Join`
  reads, a positional read of a `Join` list inside a list lambda, and macros over long principal
  lists (deep recursion).
