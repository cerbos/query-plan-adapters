# Changelog

## Unreleased

### Fixed

- String concatenation with a to-one association column (`R.attr.parent.aString + "x"`) wrote the
  association's subquery as the text of a Ruby object, so a negated comparison over-granted.
- Int `+`, `-`, `*` and `/ -1` that overflow int64 are UNKNOWN, as CEL's overflow error denies the
  row. Before, SQLite computed a REAL and a whole constant bound as a double made PostgreSQL and
  MySQL compute in floating point, which over-granted. A constant past 2^53 in int arithmetic is
  refused, since the plan carries it as a double. On PostgreSQL, int arithmetic runs in `bigint`.
- `timestamp(x) ± duration` compared with an instant is UNKNOWN where the shift leaves CEL's
  timestamp range (years 1 to 9999). Before, a row near either end was granted.
- A string constant holding a NUL is refused on PostgreSQL and SQLite instead of failing the query.

### Changed

- `matches()` checks its 256-literal expansion limit before allocating prefix and suffix pairs, reducing memory use when a pattern exceeds that limit.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
