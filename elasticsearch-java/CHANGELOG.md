# Changelog

## Unreleased

- Adds `ScalarType.FLOAT` for a `float` field. CEL reads a stored float as the double its shortest
  spelling names (`0.1f` is `0.1`), and Elasticsearch rounds a query term to the nearest float, so
  `>= 0.10000000149011612` on a field declared `NUMBER` returned the row holding `0.1f`. Under
  `FLOAT`, a constant no float reads as equals nothing, and an ordering against one throws
  `UnsupportedPlanShapeException`. Re-declare `float` fields as `FLOAT`.

### Fixed

- **Breaking.** Fixed an over-grant: `"x" in R.attr.f` and `hasIntersection(R.attr.f, [...])` over a field that holds a scalar returned the documents whose value matched, where CEL has no such overload and the PDP denies them. A term query cannot tell a scalar from an array, so both now throw `UnsupportedPlanShapeException` unless the field is declared in `collectionFields`, `nestedPaths` or `presentCollections`, or sits below a nested path. Declare every flat array a policy tests membership in with `withCollectionFields`. An operator override and an empty literal list are unaffected.
- `matches()` with a lazy repetition (`^a+?$`, `^a{2}?$`) no longer returns documents whose value is shorter than the repetition allows. Lucene has no lazy repetition and read the trailing `?` as "or nothing", so `^a+?$` matched the empty string. The marker is now dropped: it never changes whether the whole value matches.

### Changed

- Conditional plans now resolve string indexes and list functions in one traversal, reducing translation overhead.

### Added

- `lowerAscii()` of a field compared with a literal translates, as `upperAscii()` does: the planner-operator list did not name it, so it threw `UnsupportedPlanShapeException`.
- Translates `hasAny` and `hasAll` (CEL list functions from Cerbos 0.58) against a literal list,
  as `hasIntersection`, in positive position only. `hasOnly` and `hasExactly` lower to `isSubset`, which the adapter does not
  translate, so they are refused.
- `ScalarType.INTEGER`, for a number in an `integer`, `short` or `byte` field. A comparison against a constant outside the 32-bit range (`R.attr.count < 3000000000`) is refused with `UnsupportedPlanShapeException`, where Elasticsearch rejected the query; such an element of an `in` list is dropped, as no document holds it. A `switch` over `ScalarType` needs the new case.

- Comparisons with `null` and over `explicitNullAttributes` now translate instead of throwing `UnsupportedPlanShapeException`. For an attribute left out when NULL (the default), `x == null` matches no document and a `null` in an `in` list is inert. For one declared in `explicitNullAttributes`, a document without the field is the null: `x == null` selects it, `x != "a"`, `!(x == "a")` and `!(x in [...])` include it, and `has(x)` holds for every document. Declare an attribute only if every resource carries it, `null` where the column is NULL. A declared attribute below another one, or compared under an `eq`, `ne` or `in` override, is still refused.

- `Options.withPresentCollections` declares the `nestedPaths` and `collectionFields` every resource carries as a list, `[]` when empty. Over one, `all`, a negated `exists`, `in` or `hasIntersection` (flat or over a `map()` projection), `has()`, and `size() == 0` of a nested path translate, where they threw `UnsupportedPlanShapeException` because Elasticsearch cannot tell an empty array from a missing one. Leave a collection that can be `null` or absent undeclared. `Options` gains a seventh record component; the six-argument constructor remains.
- `!R.attr.tags.exists(t, t == "a")` and `R.attr.tags.all(t, t != "a")` over a flat array in `presentCollections` translate to `bool.must_not` + `terms`.

### Fixed

- `!has()` over a field in `nestedPaths` or `collectionFields` granted every row whose collection is empty, and every row at all for a nested path, where CEL denies them; `has()` over one denied them. Both are refused with `UnsupportedPlanShapeException`, since Elasticsearch does not index an empty array.
- A macro body that reads a request attribute outside the element (`R.attr.tags.exists(t, R.attr.owner == "x")`) and `hierarchy()` over a computed path or a delimiter read from a field threw `MalformedPlanException`; both are refused with `UnsupportedPlanShapeException`.

- `!has(R.attr.peer.aBool)` granted rows with no `peer`, where reading through the missing attribute is an error CEL denies. The refusal of a negated `has()` below an object covered only a parent the field map names itself; it now covers every attribute path with more than one segment.
- `size()` over a field declared `TIMESTAMP` matched nothing, as if CEL had no `size()` for it; CEL receives that attribute as a string and measures it, so `size(R.attr.createdAt) > 0` denied every row CEL allows. `hierarchy()` over one did the same, in both polarities. Both are refused with `UnsupportedPlanShapeException`.

- A macro nested in another whose body reads the outer element (`R.attr.categories.exists(c, c.subCategories.exists(s, s.name == c.name))`) threw `MalformedPlanException`; it is refused with `UnsupportedPlanShapeException`.

### Breaking

- A `collectionFields` or `nestedPaths` field compared with a scalar (`R.attr.tags == "a"`, `R.attr.tags < 3`, `R.attr.tags in ["a"]`) is refused with `UnsupportedPlanShapeException`. CEL compares the whole list and errors or denies; the term or range query matched any element and granted the row.
- A comparison of an object attribute (one whose field map entry has children, such as `R.attr.mainCategory`) with a scalar is refused with `UnsupportedPlanShapeException`: no indexed field holds the object, so the query matched nothing and its negation granted every row.
- `size()` compared with a whole number at or past 2^53 is refused with `UnsupportedPlanShapeException`: the plan carries such a literal as a double that no longer holds the integer CEL compares.

- `timestamp(field)` compared with a literal is refused with `UnsupportedPlanShapeException` unless the field is declared `ScalarType.TIMESTAMP`. Over a `STRING` field the query compared the stored string, so `timestamp(R.attr.title) != timestamp("2036-06-06T06:06:06Z")` granted rows whose value is not a timestamp, where CEL errors and denies. Declare a `date` field CEL receives as a string as `TIMESTAMP`.
- `hasIntersection` against a scalar literal, and a field-first `in` against one, are refused with `UnsupportedPlanShapeException`. Both are CEL errors that deny every row; the terms query read the scalar as a one-element list and granted the rows holding it.
