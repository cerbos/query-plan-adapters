# Changelog

## Unreleased

### Changed

- A collection macro or ternary nested in another is rendered once, not once per reading: a
  depth-`d` chain of `exists`, `all`, `exists_one` or `size(filter(...))` over relations emits `d`
  correlated subqueries where it emitted `2^d − 1` (`3^d` for the counting forms), and a ternary
  nested in a ternary's condition no longer quadruples it. The rows are unchanged. The refusal
  for a plan past `withMaxMacroDepth` words its reason differently.

- On MySQL, `==` and `in` against string constants put `utf8mb4_0900_bin` on the constant instead
  of the column, so an index on the column serves them. The column side made MySQL read every row.

- `exists`, `all` and `exists_one` over a direct `Relation` whose body cannot be UNKNOWN (`==`,
  `!=` and `in` between a `String` attribute of the element that is the id or declared
  `@Basic(optional = false)` and string constants, joined by `&&`, `||` and `!`) are a plain
  `EXISTS`, `NOT EXISTS` or count. The scoring aggregate they replace ran once per outer row
  (#801).

### Added

- Translates `size()` of a `String` column or of a whole collection as an operand of int
  arithmetic: `size(R.attr.aString) / 2 > 1`, `size(R.attr.aString) % 3 == 1`,
  `int(R.attr.aNumber) + size(R.attr.tags) <= 16`. It was refused with
  `UnsupportedPlanShapeException`. A NULL string, a zero divisor and an int64 overflow stay CEL
  errors, which deny the row under both polarities.
- Translates `double(column)` compared with a number when the column is a `Byte`, `Short`,
  `Integer`, `Long` or `Double`: the PDP received the attribute as a double, so the column is
  compared as it is, and a NULL column is UNKNOWN. `double()` over a `String` column is still
  refused.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.

### Fixed

- A plan reading a column whose Java type is not `String`, `Boolean`, an integral type, `Double`,
  `BigDecimal` or a date-time throws `UnmappedAttributeException`. An enum, `UUID` or `Character`
  column was compared as a type mismatch, so `status != "DRAFT"` and `!(status in [...])` on an
  `@Enumerated` field returned every row, drafts included, and `==` returned none. A `Float`
  column compared its widened value with a constant the PDP may have read rounded. Map a
  read-only `String` view of an enum column instead (README, "Column types").
- A `String` attribute declared as a `char(n)` column (`columnDefinition` or
  `@JdbcTypeCode(SqlTypes.CHAR)`) throws `UnmappedAttributeException`. The database ignores the
  padding the PDP saw, so `code == "ab"` matched `"ab   "`.
- `startsWith`, `endsWith` and `contains` on a date-time column throw
  `UnsupportedPlanShapeException` instead of matching nothing.
- A date-time column `in` a list of strings, compared with a string on an attribute declared
  `EXPLICIT`, or a `java.util.Date` column compared with a string column, throws
  `UnsupportedPlanShapeException`. Each was decided as a type mismatch, so
  `!(R.attr.createdAt in ["2024-01-05T00:00:00Z"])` granted the row the PDP denies.

- `x in coll.map(t, ...)` is UNKNOWN when `x` errors, such as a field read through a missing to-one parent. It lowered to a count that is 0 over an empty collection, so `!(R.attr.parent.inner.aString in R.attr.tags.map(t, t.id))` granted rows CEL denies.
- `x in []` left by a ternary arm (`!(R.attr.s in (c ? [] : ["x"]))`) is UNKNOWN for a missing `x`, as CEL's error is, instead of false, which the negation granted.
- A macro body that reads only outer columns (`R.attr.aBoolList.all(v, R.attr.aString == "x")`) translates on PostgreSQL and MySQL. The aggregate over it read no column of its own subquery, so the database assigned it to the outer query and failed the whole query.
- A list attribute as the member of `in` (`R.attr.aNumberList in [1.0, 2.0]`) is refused. It was read as "any element is in the list", which granted rows CEL denies: CEL compares the whole list with each element.
- A timestamp column compared with a string, and `size()` of a timestamp column, are refused. Without `timestamp()` CEL compares and measures the string the PDP received, which the column does not keep.
- A string constant holding a NUL character in an equality or `in` is refused instead of failing the whole query on PostgreSQL.
- A whole-number literal at or past 2^53 in int arithmetic, or compared with an int expression, is refused with `UnsupportedPlanShapeException`. The plan carries every number as a double, which cannot say which int the policy wrote, so `int(R.attr.x) == 9007199254740993` matched 9007199254740992.
- A macro nested over `categories.subCategories` whose body reads a to-one association of the resource (`R.attr.parent.x`) LEFT-joins it inside the inner subquery. It was joined as an inner join there, so a missing parent made `!exists(...)` and `all(...)` grant rows CEL denies.
- `collection.map(t, t.field) != [..]` and `== [..]` are UNKNOWN when an element's `field` is missing, as CEL's map() error is. `!=` granted such rows.
- An `int` add, subtract or multiply by a constant guards only the overflow side that exists. A bound past int64 wrapped, so `int(x) - -2 < 16` and `int(x) * -1 < 0` matched nothing.
- An `Integer` or `Long` attribute `in` a list holding `2.5` or a number past the column's range drops that member instead of throwing Hibernate's `CoercionException`.
- A constant divided by a numeric attribute (`1.5 / R.attr.x != 3.3`) translates instead of throwing `ClassCastException`.
- `exists_one` over a literal list whose body calls `contains`, `startsWith` or `endsWith` on the element translates instead of throwing `MalformedPlanException`.
- `hasIntersection(collection.map(t, t.field), [])` keeps its UNKNOWN guard, so under a negation a row with a missing `field` is denied, as CEL's map() error denies it, instead of granted.
- Every read of a to-one association reuses one LEFT join instead of joining it again. A condition reading the parent many times reached MySQL's 61-table join limit and failed the whole query.
- A comparison of an `Integer` attribute against a whole constant outside the `Integer` range (`R.attr.count < 3000000000`) is translated, comparing the column as a long; Hibernate threw a `CoercionException` building the predicate.
