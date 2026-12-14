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
- **Breaking:** a string constant holding a NUL is refused on every store. It failed the query on
  PostgreSQL and SQLite.
- An `upperAscii()`/`lowerAscii()` needle in an association on MySQL compared under the column's
  case-folding collation and over-granted; it now compares byte for byte.
- `x in []` (an empty arm of a ternary) is UNKNOWN where `x` is a missing attribute, not FALSE,
  which over-granted under a negation.
- A shifted timestamp compared with an instant past year 9999 no longer fails the query on MySQL.
- **Breaking:** an int (int(), size(), int arithmetic) compared or computed with a whole number of
  2^53 or more is refused: the plan carries it as a double, so the policy's int is not known.
- **Breaking:** a temporal column not wrapped in `timestamp()` compared with a string literal is
  refused. CEL compares the RFC-3339 text the request carried, which the column does not keep.
- **Breaking:** `hierarchy()` with a delimiter read from a column raises `UnsupportedOperatorError`
  instead of `InvalidPlanError`.

### Changed

- `exists`, `all` and `exists_one` over an association whose body cannot be NULL (comparisons and
  `in` between columns the schema reports `allow_null: false` and constants, joined by `&&`, `||`
  and `!`) are a plain `EXISTS`, `NOT EXISTS` or count, without the subquery that looked for an
  erroring element. The associated table is no longer scanned for it (#801).
- `matches()` checks its 256-literal expansion limit before allocating prefix and suffix pairs, reducing memory use when a pattern exceeds that limit.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
