# Changelog

## Unreleased

- Performance, same rows: a condition that asks whether a nested boolean is decided no longer repeats
  it once per polarity. `exists_one`, `filter` and `map` whose body holds another macro, a boolean
  compared with a boolean (`R.attr.tags.exists(t, ...) == R.attr.aBool`) and `true in
  R.attr.tags.map(t, ...)` now grow with the square of the nesting depth, where each level
  multiplied the SQL by three to five: `exists_one` nested four deep went from 109 subqueries to 15.
  `exists_one` over a list literal of N elements reads each element once, where it read it N times.

- Fixed an over-grant: a negated `hasIntersection` between a stored list and a list that cannot be
  read on some row (`!hasIntersection(R.attr.tagNames, R.attr.mainCategory.subNames)` with no
  `mainCategory`, `!hasIntersection(R.attr.tagNames, [R.attr.aOptionalString])` with no
  `aOptionalString`) matched that row. The call is CEL's missing-attribute error there, which now
  stays denied under the negation.

- **Breaking:** `hierarchy(string(R.attr.n))` over a numeric column now throws
  `QueryPlanRefusedException`. It was translated as a CEL error, so a condition holding it denied
  rows Cerbos allows.

- `AttributeMap.Field` maps a `Guid` column (compared as its lowercase hyphenated text) and a
  `DateOnly` column (compared as `YYYY-MM-DD`), and a new `Field(name, path, text)` overload maps an
  enum column by the text the application sends for each value. Each threw `ArgumentException`.

- Translates `getFullYear()` of a timestamp column against a number literal, `dyn()`, the deprecated
  `has_intersection` spelling, `hasAll`, `hasAny`, `hasOnly`, `hasExactly` and `isSubset` between
  two lists neither of which is a literal, and `except` less a list read from the store. Each was
  refused.

- A shape CEL errors on whatever the row holds is translated as that error, which denies the row
  under both polarities, where it was refused: `hasIntersection` with an operand that is no list,
  `string()` of a list, a field selected from a list outside a macro, and arithmetic between a bare
  timestamp column and a number.

- **Breaking:** `QueryPlanOptions` takes the context's model: `new QueryPlanOptions<T>(provider,
  db.Model, attributes)`. The adapter reads each mapped column's store type from it.

- **Breaking:** fixes an over-grant on single-precision columns. A `float` property, or a `real`
  column on PostgreSQL or SQL Server, holding `0.1f` is `0.1` to CEL, so `!= 0.1` and `> 0.1`
  returned it. It is now compared only against constants a float holds exactly (`0.5`, `3`);
  anything else throws `UnmappedAttributeException`.

- **Breaking:** fixes an over-grant on PostgreSQL: a `character(n)` column holding `"ab   "` matched
  `== "ab"`, since PostgreSQL ignores the padding. A `character(n)` or `citext` column now throws
  `UnmappedAttributeException` on PostgreSQL.

- **Breaking:** EF Core now refuses division by a computed double when it cannot prove
  self-division. Previously, `!((x - 4.0) / (x - 5.0) > 0.0)` could allow a row with
  `x = 5` that Cerbos denies. Identical operands still support self-division.

- EF Core 11 on .NET 11 is supported and tested, with no change to the emitted SQL predicates. The
  package now references EF Core 10.0.0, not 10.0.15, so it no longer forces a newer 10.0.x patch.

- Fixes an over-grant: membership in a concatenation (`R.attr.scope in (R.attr.mainCategory.subNames + ["dept.eng"])`)
  allowed a row whose stored list is absent when the needle was in the literal part. CEL errors on the
  absent part, so the row is now denied.

- Fixes an over-grant: `!hierarchy(R.attr.owner).ancestorOf(...)` allowed rows whose explicit-null
  `owner` makes CEL's `hierarchy()` error.

- Fixes an over-grant: `!has(R.attr.parent.inner)` allowed rows with no `parent`, where CEL's
  `has()` errors because the object holding the field is absent.

- Fixes an over-grant: arithmetic over `size()` ran in doubles, so `!(size(x) * R.attr.aDouble > 5.0)`
  allowed rows where CEL errors on int times double, and an int64 overflow went unnoticed. `size()`
  is a CEL int, so it now takes int arithmetic, and `int(x) + size(y)` no longer makes the whole
  condition false.

- On PostgreSQL, int arithmetic that overflows int64 is unknown instead of failing the whole query
  with "bigint out of range".

- **Breaking:** an int literal at or past 2^53 (`int(x) * 4611686018427387904`, `int(x) == 9007199254740993`) is
  refused with `QueryPlanRefusedException`: the plan carries every number as a double, which may not
  hold the literal's exact value.

- **Breaking:** ordering `string()` of a number against a literal (`string(int(x)) <= "lse"`) is refused with
  `QueryPlanRefusedException`; it was read as an error, which denied rows CEL allows.

- `size()` of a list concatenated with a literal list (`size(R.attr.tagNames + ["a"])`) no longer
  throws `InvalidCastException`.

- Comparing a shifted timestamp against a literal near the end of the range
  (`timestamp(x) - duration("8760h") >= timestamp("9999-12-31T23:59:59Z")`) no longer throws
  `ArgumentOutOfRangeException`.

- On PostgreSQL and SQL Server, double arithmetic whose operands could overflow (past about 1e154
  for `*`) is unknown, so the row is denied, instead of failing the whole query.

- On PostgreSQL, equality or membership with a string literal holding a NUL is false on every row
  (text cannot hold NUL). Any other use of such a literal is refused with `QueryPlanRefusedException`
  instead of failing the whole query.

- Translating a conditional plan now reuses the parts of its protobuf expression tree that need no set-function rewrite.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
