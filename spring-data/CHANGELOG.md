# Changelog

## Unreleased

### Changed

- Through the jpa core, a collection macro or ternary nested in another is rendered once: a
  depth-`d` chain of macros over relations emits `d` correlated subqueries where it emitted
  `2^d − 1`. The rows are unchanged.

- Through the jpa core, on MySQL `==` and `in` against string constants put `utf8mb4_0900_bin` on
  the constant instead of the column, so an index on the column serves them.

- Through the jpa core, `exists`, `all` and `exists_one` over a direct `Relation` whose body
  compares `@Basic(optional = false)` `String` attributes of the element with string constants
  are a plain `EXISTS`, `NOT EXISTS` or count, not an aggregate run once per outer row (#801).

### Added

- Through the jpa core, `size()` of a `String` column or of a whole collection translates as an
  operand of int arithmetic (`size(R.attr.aString) / 2 > 1`), and `double(column)` over a numeric
  column translates when compared with a number. Both were refused.

- `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos 0.58) translate
  through the jpa core, which lowers them to `hasIntersection` and `isSubset`.

### Fixed

- Through the jpa core, a plan reading an enum, `UUID`, `Character`, `Float` or other column type
  the adapter cannot compare, or a `String` declared as `char(n)`, throws
  `UnmappedAttributeException`. `status != "DRAFT"` and
  `!(status in [...])` on an `@Enumerated` field returned every row, drafts included. A date-time
  column `in` a list of strings, or compared with a string on an `EXPLICIT` attribute, throws
  `UnsupportedPlanShapeException` instead of granting rows the PDP denies.

- Picks up the jpa core fixes for the shapes property-based fuzzing found: an erroring needle in `x in coll.map(...)`, a missing `x` against an empty ternary arm, macro bodies that read only outer columns, list attributes as the member of `in`, timestamp columns compared with strings, and NUL string constants.
- A whole-number literal at or past 2^53 in int arithmetic, or compared with an int expression, is refused with `UnsupportedPlanShapeException`. The plan carries every number as a double, which cannot say which int the policy wrote, so `int(R.attr.x) == 9007199254740993` matched 9007199254740992.
- A macro nested over `categories.subCategories` whose body reads a to-one association of the resource (`R.attr.parent.x`) LEFT-joins it inside the inner subquery. It was joined as an inner join there, so a missing parent made `!exists(...)` and `all(...)` grant rows CEL denies (jpa fix).
- `collection.map(t, t.field) != [..]` and `== [..]` are UNKNOWN when an element's `field` is missing, as CEL's map() error is. `!=` granted such rows (jpa fix).
- An `int` add, subtract or multiply by a constant guards only the overflow side that exists. A bound past int64 wrapped, so `int(x) - -2 < 16` and `int(x) * -1 < 0` matched nothing (jpa fix).
- An `Integer` or `Long` attribute `in` a list holding `2.5` or a number past the column's range drops that member instead of throwing Hibernate's `CoercionException` (jpa fix).
- A constant divided by a numeric attribute (`1.5 / R.attr.x != 3.3`) translates instead of throwing `ClassCastException` (jpa fix).
- `exists_one` over a literal list whose body calls `contains`, `startsWith` or `endsWith` on the element translates instead of throwing `MalformedPlanException` (jpa fix).
- `hasIntersection(collection.map(t, t.field), [])` keeps its UNKNOWN guard, so under a negation a row with a missing `field` is denied, as CEL's map() error denies it, instead of granted (jpa fix).
- Every read of a to-one association reuses one LEFT join instead of joining it again. A condition reading the parent many times reached MySQL's 61-table join limit and failed the whole query (jpa fix).
- A comparison of an `Integer` attribute against a whole constant outside the `Integer` range (`R.attr.count < 3000000000`) is translated, comparing the column as a long; Hibernate threw a `CoercionException` building the predicate (jpa fix).
