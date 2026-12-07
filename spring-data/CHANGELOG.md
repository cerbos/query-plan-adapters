# Changelog

## Unreleased

### Added

- `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos 0.58) translate
  through the jpa core, which lowers them to `hasIntersection` and `isSubset`.

### Fixed

- A macro nested over `categories.subCategories` whose body reads a to-one association of the resource (`R.attr.parent.x`) LEFT-joins it inside the inner subquery. It was joined as an inner join there, so a missing parent made `!exists(...)` and `all(...)` grant rows CEL denies (jpa fix).
- `collection.map(t, t.field) != [..]` and `== [..]` are UNKNOWN when an element's `field` is missing, as CEL's map() error is. `!=` granted such rows (jpa fix).
- An `int` add, subtract or multiply by a constant guards only the overflow side that exists. A bound past int64 wrapped, so `int(x) - -2 < 16` and `int(x) * -1 < 0` matched nothing (jpa fix).
- An `Integer` or `Long` attribute `in` a list holding `2.5` or a number past the column's range drops that member instead of throwing Hibernate's `CoercionException` (jpa fix).
- A constant divided by a numeric attribute (`1.5 / R.attr.x != 3.3`) translates instead of throwing `ClassCastException` (jpa fix).
- `exists_one` over a literal list whose body calls `contains`, `startsWith` or `endsWith` on the element translates instead of throwing `MalformedPlanException` (jpa fix).
- `hasIntersection(collection.map(t, t.field), [])` keeps its UNKNOWN guard, so under a negation a row with a missing `field` is denied, as CEL's map() error denies it, instead of granted (jpa fix).
- Every read of a to-one association reuses one LEFT join instead of joining it again. A condition reading the parent many times reached MySQL's 61-table join limit and failed the whole query (jpa fix).
- A comparison of an `Integer` attribute against a whole constant outside the `Integer` range (`R.attr.count < 3000000000`) is translated, comparing the column as a long; Hibernate threw a `CoercionException` building the predicate (jpa fix).
