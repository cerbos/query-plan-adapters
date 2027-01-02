# Changelog

## Unreleased

### Added

- `Cerbos::Sequel.association(..., order_field:)` names the member column that orders a list's
  elements. With it `R.attr.tags[0]`, `R.attr.tags[0].name`, a whole list compared with `==` or
  `!=` against a list of constants, and the two-variable macros (`tags.exists(i, t, ...)`) are
  translated instead of refused; a position past the end is UNKNOWN, as CEL's error denies the
  row.
- `int()` over a string column is translated: a string spelled as CEL reads one (an optional
  sign and ASCII digits, within int64) is cast, and any other is UNKNOWN. It was refused.
- A `timestamp()` literal finer than a microsecond, as the planner folds `now()` into, is
  compared at the microsecond next to it on the side the comparison needs. It was refused.
- `lowerAscii()`, and `timestamp(x).getFullYear()` over a datetime column that holds UTC.
- Shapes that are a CEL error on every row are UNKNOWN instead of refused: a string function or
  `matches()` with a list operand, `hasIntersection` over a scalar, a ternary whose condition is
  not a boolean or with such an error in one arm, and a list where a condition belongs behind
  `dyn()`. `hasIntersection` against an empty list and the deprecated `has_intersection`
  spelling are translated.

### Fixed

- Fixed an under-grant: a ternary whose arm can be null, compared with null (`(R.attr.aBool ?
  R.attr.owner : "b") == null`), matched no row. The comparison is now made arm by arm, so a row
  that selects a null arm is returned and one whose condition is missing stays denied.
- **Breaking:** a column under the `enum` or `serialization` plugin (and so `column_encryption`)
  raises `Cerbos::Sequel::UnmappedAttributeError`. The filter compared the stored integer or
  encoded text with the name or decoded value the application sends, so `!=` and negated `in`
  returned every row.
- **Breaking:** a single-precision float column (PostgreSQL `real`, MySQL `FLOAT`, a declared
  `float(p)` up to 24 on SQLite) raises `Cerbos::Sequel::UnmappedAttributeError`: the database
  compares its binary value, so `score > 0.1` and `score != 0.1` matched a row holding `0.1`.
- **Breaking:** a column the table does not have, or one of a type the adapter does not recognise
  (blob, json, a PostgreSQL array, ...), raises `Cerbos::Sequel::UnmappedAttributeError` when a
  plan reads it.
- **Breaking:** `timestamp()` over a `date` column raises `Cerbos::Sequel::UnsupportedOperatorError`,
  as it does over any string column: the application sends a date as `YYYY-MM-DD`, which CEL's
  `timestamp()` rejects, so the PDP denies where the filter compared dates.
- PostgreSQL `uuid`, enum and `char(n)` columns and `date` columns on every store are compared as
  the text the application sends (a lower-case uuid, the enum's label, the value with its padding,
  `YYYY-MM-DD`). An upper-case uuid constant matched the column, `aDate == "2024-1-5"` matched
  5 January, `code == "ab"` matched `"ab   "`, and an enum ordered by declaration. A principal id
  that is not a uuid, or a label outside the enum, no longer fails the whole query on PostgreSQL.
  Equality with a canonical uuid or date, or with a `char(n)` constant of exactly n characters,
  still compares the column, so its index serves it.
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

- Nesting no longer multiplies the SQL. A macro inside a macro was written once for each question
  the outer macro asks of an element, so every level doubled the statement, and so did a ternary
  in a ternary's condition, `string()` of a boolean and chained int arithmetic (tripled). Each is
  now written once and the SQL grows linearly with the depth:
  `R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))`
  goes from 15 subqueries (8 over `labels`) to 7 (2 over `labels`), at any depth. The rows
  returned are unchanged. A ternary is now
  `CASE (NOT c) WHEN FALSE THEN a WHEN TRUE THEN b ELSE NULL END`. A macro whose body is a
  ternary or a comparison over another macro, and int arithmetic over guarded arithmetic, read
  the nested value as a column of a derived table that refers to the outer row, which MySQL
  accepts from 8.0.14.
- `exists`, `all` and `exists_one` over an association whose body cannot be NULL (comparisons and
  `in` between columns the schema reports `allow_null: false` and constants, joined by `&&`, `||`
  and `!`) are a plain `EXISTS`, `NOT EXISTS` or count, without the subquery that looked for an
  erroring element. The associated table is no longer scanned for it (#801).
- `matches()` checks its 256-literal expansion limit before allocating prefix and suffix pairs, reducing memory use when a pattern exceeds that limit.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
