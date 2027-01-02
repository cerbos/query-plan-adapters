# Changelog

## Unreleased

- Nested collection macros no longer double the SQL with each level. A macro spelled its body
  once for every question it asks of it, so three levels of `exists()`
  (`R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))`)
  held 8 subqueries over the innermost table, and PostgreSQL spent 2.8 s JIT-compiling a query that
  runs in 2 ms. `exists()` and `all()` now ask each question once, and an `exists_one()`, a
  `filter()` or a ternary condition that holds nested macros is evaluated once and its value read
  by name. The SQL grows linearly with the nesting depth, where it doubled per level, and selects
  the same rows.
- Fixed an over-grant: a ternary compared with null (`(R.attr.aBool ? R.attr.aString : "x") ==
  null`) matched the rows whose condition is missing, and the rows that select a missing attribute.
  One `CASE` is NULL for a null arm and for an error alike, so the comparison is now made arm by
  arm, each under its own null convention.

- `hasIntersection()` and `isSubset()`, and the `hasAny()`, `hasAll()`, `hasOnly()` and
  `hasExactly()` that lower to them, are translated between two stored lists, a stored list and
  its `map()` to one field, and a stored list and a list of attributes (`[R.attr.owner, "x"]`), as
  a macro over one list holding an `EXISTS` over the other. They were refused unless one side was
  a literal list. Each list is still evaluated whatever the other holds, so an absent to-one hop,
  an element missing the projected field or an erroring list element leaves the row out under
  both polarities (`collection/has-intersection/two-resource-lists`,
  `collection/except/variable-list-over-empty-list`,
  `collection/has-only/mapped-names-with-nameless-tag`).
- `double()` and `int()` over a column declared `ValueNumber` are translated where the result is
  compared or tested for membership: `double()` reads the column, and `int()` truncates it toward
  zero and is UNKNOWN outside int64 (`cast/int/negative-fraction`,
  `cast/int/double-truncation-bounds`, `cast/int/out-of-range-beside-relation`). They were refused.
  Over a string or an undeclared column, and under arithmetic or `string()`, they still are.
- `lowerAscii()` is translated, as `upperAscii()` is: a `REPLACE` per ASCII letter. It was refused
  as an unsupported operator.

## v0.5.0

- Added `ValueUUID`, `ValueEnum`, `ValueChar`, `ValueDate` and `ValueFloat`. A comparison on a
  `uuid`, `date` or native enum column failed the query with `operator does not exist: uuid =
  text`, and so did a principal id that is not a UUID, such as a service account name. Declared,
  these columns compare as the text the application sends: `!= P.id` with a non-UUID id allows
  the row, and an upper-case UUID matches nothing. Equality with a canonical UUID or date constant
  still reads the column's own type, so it can use the index.
- Fixed an over-grant: `code == "ab"` matched a `char(5)` holding `"ab   "`, since PostgreSQL's
  char comparison ignores trailing spaces. Declare such columns `ValueChar`. Equality and `in`
  against string constants first compare the column as `bpchar`, so its index still serves them.
- `ValueFloat` declares a `real` column. PostgreSQL widens `0.1f` to `0.10000000149011612` where
  the application sends `0.1`, so it is compared only with a constant a float holds exactly, or
  another `ValueFloat` column; arithmetic and `string()` over it are refused.
- Added `CheckColumns`, which reads the type of every column a `MapperMap` maps and refuses one the
  adapter does not compare exactly for its declared `ValueType`, such as an undeclared `char(n)`,
  `real`, `json` or array column. Call it at startup.

- **Breaking:** `Translate` now rejects negative placeholder offsets, offsets that overflow `int`
  when numbering arguments, and `WithNullRepresentation` values other than `NullOmitted` or `NullExplicit`.

## v0.4.0

- `exists`, `all` and `exists_one` over a relation whose body cannot be NULL (comparisons and `in`
  between columns declared `NotNull` and constants, joined by `&&`, `||` and `!`) are a plain
  `EXISTS`, `NOT EXISTS` or count, without the subquery that looked for an erroring element. The
  related table is no longer scanned for it (#801).
- Added `Entry.NotNull`, which declares a column NOT NULL.

## v0.3.0

- **Breaking:** refuses int arithmetic beside an attribute (`size(R.attr.tags) + R.attr.aDouble`), a CEL no-overload error since every attribute number is a double; `size()` of a `ValueTimestamp` column; and a bare `ValueTimestamp` column compared with a string literal, which CEL compares by the spelling the attribute was sent with.
- Fixed over-grants: `hierarchy()` of an explicit-null column is an error, an empty membership is UNKNOWN when the needle is NULL, the string functions count as never null, and a timestamp shifted by a duration past year 9999 errors under both polarities.
- A non-constant `%` divisor of zero no longer fails the query: it is UNKNOWN, as CEL's modulus-by-zero error denies.
- **Breaking:** `string()` over a column with no declared `ValueType`, and a comparison between such a
  column and one declared `ValueBool` or `ValueNumber`, are refused. The store coerced them: CEL spells
  the number 2147483647 `2.147483647e+09`, and MySQL reads `"a2"` as 0, equal to a stored `false`.
- **Breaking:** a whole-number literal from 2^53 to 2^63 is refused. The plan carries a CEL int as a
  double, which rounds it in that range.
- Fixed an over-grant: arithmetic over `size()` is CEL int arithmetic, but was lowered over doubles.
  `size(R.attr.name) / 2 > 1` now refuses instead of skipping CEL's truncation, and a product with a
  constant past 2^31, or a sum with one past 2^53, refuses instead of missing CEL's int64 overflow error.
- Fixed an over-grant: `+` between two string columns read through to-one relations, such as
  `R.attr.parent.name + R.attr.peer.name == "ab"`, was lowered as numeric addition. MySQL then
  compared 0 with the coerced constant and allowed rows CEL denies; PostgreSQL failed the query and
  SQLite returned no rows. A column declared `ValueString` keeps its type through a to-one hop.
- Fixed an over-grant: an equality between a field projection of a related list and a list literal (`R.attr.tags.map(t, t.name) != ["public"]`) admitted a row with an element missing that field, where `map()` errors.
- Fixed an over-grant: a negated membership in a stored list whose needle is computed (a ternary, arithmetic or concatenation) admitted rows where the needle errors and the list is empty, such as `!((R.attr.stepParent.aNumber > 0 ? 1.0 : 2.0) in R.attr.aNumberList)` on a row without a stepParent.
- Fixed an over-grant: an ordering between strings read through a to-one hop (`R.attr.parent.aString < R.attr.peer.aString`) now compares by code point under a linguistic database collation.
- A string constant holding a NUL is now refused with `ErrUnsupported` instead of failing the query.
- Raised the minimum `golang.org/x/crypto` (v0.59.0) and `github.com/klauspost/compress` (v1.20.5) in the module graph to clear GO-2026-5932 and GO-2026-6865.

## v0.2.1

- Reduced allocations when translating conditional plans by removing a copy of the expression tree.

## v0.2.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
- Requires `github.com/cerbos/cerbos/api/genpb` v0.58.0 (was v0.57.0), and is tested against
  Cerbos 0.58.0 and 0.57.0.
- **Breaking:** an ordering between two attributes neither of which declares a `ValueType` is
  refused. PostgreSQL ordered them under the columns' own collation, which under a linguistic one
  (ICU `en-US`) puts "one" before "One", an over-grant. Declare string columns `ValueString`.

## v0.1.1

- Fixed an over-grant on PostgreSQL: a timestamp literal with digits past the microsecond was rounded to the stored microsecond grid when bound, so `>=` and `<` could admit the row on the boundary.
- A `filter` or `map` in boolean position is translated before it becomes UNKNOWN, so a shape inside it the adapter cannot read is refused.
