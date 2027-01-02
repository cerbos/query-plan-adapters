# Changelog

## Unreleased

- Faster: the SQL for nested collection macros and nested ternaries now grows linearly with the
  nesting instead of multiplying at every level, and returns the same rows. `exists` and `all`
  held their body twice, `exists_one` and `size(filter(...))` four times, and a ternary held its
  condition four times: six nested `exists_one` emitted 476 KB of SQL with 1,365 subqueries and now
  emit 2 KB with 12. A ternary renders as `CASE (c) WHEN TRUE THEN a WHEN FALSE THEN b END`.
- `exists_one` over a literal list of more than 32 elements now translates instead of throwing
  `UnsupportedPlanShapeException`: it lowers to one score per element, no longer to a pairwise
  exclusion.
- Fixed an over-grant: a list read through a to-one relation, negated under `in` against a list
  of scalars (`!(R.attr.mainCategory.subNames in ["x", "y"])`), matched the rows that have no
  such relation. The membership is false only where the relation exists; an absent one is CEL's
  missing-attribute error, which now stays denied.
- These shapes now translate instead of throwing `UnsupportedPlanShapeException` or
  `UnmappedAttributeException`:
  - int arithmetic over one `size()` of a text column and constants (`size(R.attr.aString) / 2 > 1`),
    solved for the length as `int()` chains are. `size(...)` combined with an attribute number
    (`size(R.attr.aString) + R.attr.aNumber > 0`) has no CEL overload and is UNKNOWN.
  - a relation-mapped attribute compared with a scalar (`R.attr.tagNames == "public"`,
    `R.attr.aNumberList < 3`): CEL compares the list whole, so `==` is false, `!=` is true and an
    ordering is UNKNOWN.
  - a bare attribute `==` or `!=` a `timestamp()` literal: the attribute is a JSON value, never a
    timestamp, so `==` is false and `!=` is true where it is present.
  - an attribute compared with a condition (`R.attr.aBool == (R.attr.aString == R.attr.owner)`)
    and a condition looked for in a list attribute (`(R.attr.aNumber > 2) in R.attr.aBoolList`).
  - arithmetic `in` a list of numbers (`(R.attr.aNumber - R.attr.parent.aNumber) in [3.25, 10]`).
- **Breaking:** a single-precision `float` column is compared only against constants a float holds
  exactly (`0.5`, `3`); `R.attr.aFloat > 0.1`, arithmetic over it and a comparison with a double
  column now throw `UnsupportedPlanShapeException`. `!= 0.1` returned the row holding `0.1f`, which
  CEL reads as `0.1`.
- **Breaking:** a fixed-width `char(n)` column now throws `UnmappedAttributeException`. PostgreSQL
  and H2 ignored its trailing spaces, so `== "ab"` returned a row holding `"ab   "`.
- Fixed: a one-character `char()` column is compared byte for byte, like `varchar`; it followed the
  database collation, ordering case-insensitively on MySQL.
- **Breaking:** a string constant holding a NUL character (`R.attr.aString == "a\u0000x"`, or one in
  an `in` list) now throws `UnsupportedPlanShapeException` on every database. PostgreSQL text cannot
  hold one, so the query failed there.
- Fixed an over-grant: a list attribute `in` a list of scalars (`R.attr.aNumberList in [1, 2]`)
  compared elements, but CEL compares the whole list with each scalar, which is never equal. It is
  now false; a constant list holding lists or maps is refused.
- **Breaking:** `int()` comparisons, int arithmetic and `%` against a whole constant at or past 2^53
  (`int(R.attr.aString) != 9007199254740993`) now throw `UnsupportedPlanShapeException`. The plan
  carries the constant as a double, which past 2^53 cannot say which int the policy wrote.
- Fixed an over-grant: `string()` over an integer column printed plain digits, but CEL reads an
  attribute number as a double and prints one of a million or more in exponent form
  (`string(R.attr.aNumber) == "2147483647"` is false in CEL). `==`/`!=` against a literal is now
  solved as for a double column; other comparisons are UNKNOWN past a million.
- Fixed an over-grant: a negated membership of an attribute that errors in a projected relation
  (`!(R.attr.parent.inner.aString in R.attr.tags.map(t, t.id))`) allowed rows with no parent and no
  tags. CEL raises on the missing parent even over an empty list; the membership is now UNKNOWN there.
- Fixed an under-grant: an attribute mapped with an explicit null compared with `!=` against a string
  concatenation (`R.attr.coOwner != ("" + R.attr.aString)`) denied rows where it is null, which CEL
  allows.
- Fixed a query failure on PostgreSQL, SQLite and MySQL: a macro whose body reads only outer
  attributes (`R.attr.aBoolList.all(v, R.attr.aString == "x")`, `tags.exists_one(t, R.attr.aNumber > 1)`)
  emitted an aggregate the database assigns to the outer query, which it rejects.
- `exists_one()` over a literal list whose body calls `contains()`, `startsWith()` or `endsWith()` on
  the element now translates instead of throwing `MalformedPlanException`.

- Reduced translation work for conditional plans by stripping `dyn()` wrappers while rewriting list functions.

- Fixed an over-grant on SQLite: a `matches()` pattern with two `.*` gaps beside another condition
  (`aString.matches("^x.*a.*y$") && aNumber == 5`) rendered its own OR without parentheses, so the
  AND bound to one half of it and allowed rows the other condition denies.
- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
- Fixed an over-grant on SQLite: a timestamp literal finer than a millisecond
  (`timestamp(createdAt) >= timestamp("2020-03-15T10:30:00.000001Z")`) was bound at the millisecond
  Exposed stores there, so a row at `10:30:00.000` matched. The comparison is now solved at millisecond
  precision on SQLite, as it is at microsecond precision elsewhere.
- Fixed an over-grant on SQLite: `int()` over a signed string holding a NUL (`"-7\u0000x"`) read only the
  part before the NUL and converted it. Such a string is now an error, as in CEL.
- Fixed an over-grant on SQLite: `matches()` over a string holding a NUL (`"One\u0000x".matches("^o|e$")`)
  read the string only up to the NUL, so `e$` matched. A pattern of one part now compares every byte, and a
  pattern of several parts (`^.*a$`) denies a string holding a NUL, which it cannot compare exactly.
- Fixed an over-grant on MySQL: comparing two string columns where one is mapped with an explicit
  null (`parent.aOptionalString == owner`) compared them under the columns' collation, so "set"
  matched "SET". They now compare byte for byte, as every other string comparison does.
