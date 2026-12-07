# Changelog

## Unreleased

### Changed

- Conditional plans now resolve string indexes and list functions in one traversal, reducing translation overhead.

### Added

- Translates `hasAny` and `hasAll` (CEL list functions from Cerbos 0.58) against a literal list,
  as `hasIntersection`, in positive position only. `hasOnly` and `hasExactly` lower to `isSubset`, which the adapter does not
  translate, so they are refused.
- `ScalarType.INTEGER`, for a number in an `integer`, `short` or `byte` field. A comparison against a constant outside the 32-bit range (`R.attr.count < 3000000000`) is refused with `UnsupportedPlanShapeException`, where Elasticsearch rejected the query; such an element of an `in` list is dropped, as no document holds it. A `switch` over `ScalarType` needs the new case.

### Fixed

- `!has()` over a field in `nestedPaths` or `collectionFields` granted every row whose collection is empty, and every row at all for a nested path, where CEL denies them; `has()` over one denied them. Both are refused with `UnsupportedPlanShapeException`, since Elasticsearch does not index an empty array.
- A macro body that reads a request attribute outside the element (`R.attr.tags.exists(t, R.attr.owner == "x")`) and `hierarchy()` over a computed path or a delimiter read from a field threw `MalformedPlanException`; both are refused with `UnsupportedPlanShapeException`.

- `!has(R.attr.peer.aBool)` granted rows with no `peer`, where reading through the missing attribute is an error CEL denies. The refusal of a negated `has()` below an object covered only a parent the field map names itself; it now covers every attribute path with more than one segment.
- `size()` over a field declared `TIMESTAMP` matched nothing, as if CEL had no `size()` for it; CEL receives that attribute as a string and measures it, so `size(R.attr.createdAt) > 0` denied every row CEL allows. `hierarchy()` over one did the same, in both polarities. Both are refused with `UnsupportedPlanShapeException`.

### Breaking

- `timestamp(field)` compared with a literal is refused with `UnsupportedPlanShapeException` unless the field is declared `ScalarType.TIMESTAMP`. Over a `STRING` field the query compared the stored string, so `timestamp(R.attr.title) != timestamp("2036-06-06T06:06:06Z")` granted rows whose value is not a timestamp, where CEL errors and denies. Declare a `date` field CEL receives as a string as `TIMESTAMP`.
- `hasIntersection` against a scalar literal, and a field-first `in` against one, are refused with `UnsupportedPlanShapeException`. Both are CEL errors that deny every row; the terms query read the scalar as a one-element list and granted the rows holding it.
