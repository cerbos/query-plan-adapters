# Changelog

## Unreleased

### Added

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.

### Fixed

- A macro nested over `categories.subCategories` whose body reads a to-one association of the resource (`R.attr.parent.x`) LEFT-joins it inside the inner subquery. It was joined as an inner join there, so a missing parent made `!exists(...)` and `all(...)` grant rows CEL denies.
- `collection.map(t, t.field) != [..]` and `== [..]` are UNKNOWN when an element's `field` is missing, as CEL's map() error is. `!=` granted such rows.
- An `int` add, subtract or multiply by a constant guards only the overflow side that exists. A bound past int64 wrapped, so `int(x) - -2 < 16` and `int(x) * -1 < 0` matched nothing.
- An `Integer` or `Long` attribute `in` a list holding `2.5` or a number past the column's range drops that member instead of throwing Hibernate's `CoercionException`.
- A constant divided by a numeric attribute (`1.5 / R.attr.x != 3.3`) translates instead of throwing `ClassCastException`.
- `exists_one` over a literal list whose body calls `contains`, `startsWith` or `endsWith` on the element translates instead of throwing `MalformedPlanException`.
- `hasIntersection(collection.map(t, t.field), [])` keeps its UNKNOWN guard, so under a negation a row with a missing `field` is denied, as CEL's map() error denies it, instead of granted.
- Every read of a to-one association reuses one LEFT join instead of joining it again. A condition reading the parent many times reached MySQL's 61-table join limit and failed the whole query.
- A comparison of an `Integer` attribute against a whole constant outside the `Integer` range (`R.attr.count < 3000000000`) is translated, comparing the column as a long; Hibernate threw a `CoercionException` building the predicate.
