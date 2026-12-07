# Changelog

## Unreleased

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
- Fixed queries DuckDB rejected: `%` or `/` by a `size()` that is zero, string `+` over two `Join`
  reads, a positional read of a `Join` list inside a list lambda, and macros over long principal
  lists (deep recursion).
