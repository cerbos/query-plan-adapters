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

## v0.6.0

- **Breaking:** `Schema.Mapper` no longer infers a column whose type the adapter cannot compare
  exactly: bytes, JSON, `field.Other`, and a field whose `SchemaType` changes what the column
  holds (a `time.Time` stored as `date`, a float stored as `real`, a string stored as `citext`).
  Such an attribute is unmapped and refused, unless an override declares its `ValueType`. An
  override naming such a column without a `ValueType` is an error. Regenerate `CerbosSchema`:
  `entcerbos` now records enums, UUIDs and `SchemaType`s.
- UUID and enum fields are inferred as `ValueUUID` and `ValueEnum`, `float32` as `ValueFloat`, a
  string stored as `char(n)` as `ValueChar`, and a float stored as `numeric`/`decimal` as
  `ValueNumber`. A UUID field compared on PostgreSQL failed the query (`operator does not exist:
  uuid = text`), as did a native PostgreSQL enum and a principal id that is not a UUID.
- Fixed an over-grant on PostgreSQL: `code == "ab"` matched a `char(5)` holding `"ab   "`. A
  `ValueChar` column is compared with its padding. Equality and `in` against string constants
  first compare it as `bpchar`, so its index still serves them.
- Added `ValueDate` for a date column the application sends as `YYYY-MM-DD`. On SQLite it reads the
  stored text's first ten characters.
- **Breaking:** a `float32` field is inferred as `ValueFloat`, which compares only with a constant a
  float holds exactly, or another `ValueFloat` column, and refuses arithmetic and `string()`. The
  store widens `0.1f` to `0.10000000149011612` where the application sends `0.1`, so
  `R.attr.score > 0.1` returned a row holding `0.1f`.

- **Breaking:** `Translate` now rejects `WithNullRepresentation` values other than `NullOmitted` or `NullExplicit`.

## v0.5.1

- Fixes an over-grant on MySQL 9.7: `in` over a list with a fractional number
  (`R.attr.parent.aNumber in [2.5, 5.0]`) allowed rows holding 2 when the left side was a to-one
  relation's BIGINT column or another BIGINT expression. MySQL 9.7 rounds such a list to integers.
  The fractional members are now compared as doubles. MySQL 8.4 was not affected.

## v0.5.0

- `exists`, `all` and `exists_one` over a relation whose body cannot be NULL (comparisons and `in`
  between columns declared `NotNull` and constants, joined by `&&`, `||` and `!`) are a plain
  `EXISTS`, `NOT EXISTS` or count, without the subquery that looked for an erroring element. The
  related table is no longer scanned for it (#801).
- Added `Entry.NotNull`, `SchemaEntry.NotNull` and `SchemaType.NotNull`, which declare a column NOT
  NULL. `entcerbos` writes `SchemaType.NotNull` from the ent schema (the id and every field that is
  not `Optional`): regenerate `cerbos_schema.go` to pick it up.

## v0.4.0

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
- Fixed an over-grant on PostgreSQL: an ordering between a `ValueString` column read through a
  to-one relation and another attribute ran under the column's own collation instead of
  `COLLATE "C"`, so a linguistic collation ordered strings differently from CEL.
- **Breaking:** a string literal holding NUL is refused on every dialect; PostgreSQL failed the whole query.
- **Breaking:** int arithmetic (over `size()` or `int()`) beside an attribute number, `size()` of a
  `ValueTimestamp` column, and a bare `ValueTimestamp` attribute compared with a string literal are refused.
  CEL errors on the first, and counts or compares the RFC 3339 string the caller sent for the others.
- Fixed an over-grant: `timestamp(x) + duration(d)` compared under a negation admitted rows whose shift
  leaves year 9999, where CEL errors.
- Fixed over-grants under negation: `hierarchy()` over an explicit-null column, a membership left empty
  after dropping missing members, and a string function needle (`upperAscii()`, `trim()`, ...) in a
  relation list now yield UNKNOWN where CEL errors.
- `%` by a non-constant divisor such as `size()` yields UNKNOWN on zero instead of failing the query.
- Fixed an over-grant: an equality between a field projection of a related list and a list literal (`R.attr.tags.map(t, t.name) != ["public"]`) admitted a row with an element missing that field, where `map()` errors.
- Fixed an over-grant: a negated membership in a stored list whose needle is computed (a ternary, arithmetic or concatenation) admitted rows where the needle errors and the list is empty, such as `!((R.attr.stepParent.aNumber > 0 ? 1.0 : 2.0) in R.attr.aNumberList)` on a row without a stepParent.
- Raised the minimum `golang.org/x/crypto` (v0.59.0) and `github.com/klauspost/compress` (v1.20.5) in the module graph to clear GO-2026-5932 and GO-2026-6865.

## v0.3.1

- Reduced allocations when translating conditional plans by removing a copy of the expression tree.

## v0.3.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
- Requires `github.com/cerbos/cerbos/api/genpb` v0.58.0 (was v0.57.0), and is tested against
  Cerbos 0.58.0 and 0.57.0.
- **Breaking:** a comparison between two attributes neither of which declares a `ValueType` is
  refused on MySQL, and an ordering of two such attributes on PostgreSQL. The store compared them
  under the columns' own collation, so on MySQL `parent.name == owner` granted "set" against
  "SET", an over-grant. Declare string columns `ValueString`, or let `entcerbos` infer the types.

## v0.2.1

- Fixed an over-grant on PostgreSQL and MySQL: a timestamp literal with digits past the microsecond
  was rounded to the stored microsecond grid when bound, so `>=` and `<` could admit the row on
  the boundary. The comparison is now solved on the grid (`x >= c` as `x > floor(c)`, and `==`
  never holds).

## v0.2.0

- **Breaking:** `SchemaType.Table` is removed; nothing read it. Regenerate `cerbos_schema.go`.
- Added: `SchemaEdge.Unsupported` says why an edge has no join, and the error for an override on
  such an edge says it.
- Changed: a spelling that names two fields, or a field and an edge, is left unmapped inside a
  collection's elements too, as it already was at the root. Before, one of the two was kept at
  random.

## v0.1.0

- Added: mappers inferred from the ent schema. `ent.CerbosSchema.Mapper("Contact", nil)` maps every attribute named after an ent field or edge, with each relation's cardinality, join columns and M2M join table, and each column's value type, read from ent; a `SchemaMap` overrides only what the schema cannot say (renamed attributes, `Position`, element columns, `SubqueryFilter`, null conventions). `entcerbos.Extension` generates `CerbosSchema` with entc, and `entcerbos.Load` builds it at runtime. Declared `MapperMap`s are unchanged.
- Fixed over-grants on a default-configured database: on MySQL every string literal is bound as `CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin` and a string column compared with another column is read under it, and on PostgreSQL every string ordering runs under `COLLATE "C"`. MySQL's `utf8mb4_0900_ai_ci` no longer matches `"Finance"` for `== "finance"`, and a linguistic PostgreSQL collation no longer orders strings out of code-point order. A MySQL string comparison over a column with another collation can no longer use that column's index.
- Fixed: `size()` of a `filter()` over a to-one chain (`size(R.attr.mainCategory.subCategories.filter(...))`) is UNKNOWN where the chain's parent is absent, as the unfiltered count already was. A negated comparison over it returned every parentless row (`relation/size/negated-filtered-fractional-equals-to-one-chain`).
- Fixed: a column declared `ValueString`, `ValueNumber` or `ValueTimestamp` read where CEL needs a boolean (`!R.attr.aString`) renders as one UNKNOWN, CEL's type error, where PostgreSQL rejected the query and SQLite and MySQL over-granted.
- Newly translated, each proved by the corpus: `matches()` with a constant pattern. The pattern
  is parsed with Go's `regexp/syntax`, the parser CEL matches with, so what is valid and what it
  means are exactly CEL's, and it is lowered only when what it matches can be said with the
  predicates the adapter already emits exactly on every dialect: a finite set of literals under anchors (`IN`, or
  escaped `LIKE` prefix, suffix and substring tests), every character from a small set
  (`^[ab]+$`, a `REPLACE` per character), a run of non-newline characters (`^.+$`, `^.{8,}$`) and
  a prefix and suffix around one (`^a.*b$`). RE2's `(?i)` folds as RE2 does (`k` matches KELVIN
  SIGN), a pattern RE2 rejects is UNKNOWN, as CEL's evaluation error is, and any other pattern
  (a negated class, a word boundary, `(?s)`, `(?m)`) fails closed with `ErrUnsupported`. No
  pattern reaches a store's own regex engine: none of them is RE2, and SQLite has none. Also newly translated:
  `hierarchy(x, "")`, whose empty delimiter makes one segment per character; `==`/`!=` between a
  column declared `NullConventionExplicit` and one on the omitted convention, UNKNOWN where the
  omitted side is NULL and definite otherwise; a map literal compared with a column declared
  `ValueString`, `ValueNumber` or `ValueBool`, unequal wherever the column is present; and a list or
  map literal as the needle of `in` or an element of `hasIntersection()` against a relation whose
  element type is declared, which no stored scalar equals (`regex/matches/*`,
  `hierarchy/*/empty-delimiter`, `null/not-equals/field-to-field-mixed-null-conventions`,
  `type-mismatch/*/string-field-against-map-literal*`,
  `type-mismatch/in/list-literal-in-resource-string-list`,
  `type-mismatch/has-intersection/resource-string-list-against-map-element`).
- **Breaking:** `Result.Predicate` is never nil: `FALSE` for `KindAlwaysDenied`, where a nil
  predicate left the query unrestricted, and `TRUE` for `KindAlwaysAllowed`
  ([#494](https://github.com/cerbos/query-plan-adapters/issues/494)).
- **Breaking:** the default null representation is `NullOmitted`; pass
  `WithNullRepresentation(NullExplicit)` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499)).
- `has()`, which Cerbos 0.57.0 keeps in the plan as a `has` operator, translates from the
  attribute's null convention: `IS NOT NULL` under omitted, true under explicit, and the related
  row's existence for a scalar relation. A presence test through a to-many relation fails closed.
- **Breaking:** a bare attribute mapped `ValueTimestamp` compared with a `timestamp()` value
  (`R.attr.createdAt < now() - duration("24h")`) is answered as CEL answers it: CEL holds the bare
  attribute as its RFC 3339 string, so an ordering is a no-overload error (UNKNOWN, the row is
  excluded under both polarities), `==` is false and `!=` true. It used to compare the stored
  instants and returned rows the PDP denies (`type-mismatch/less-than/string-field-against-timestamp`).
  Wrap the attribute in `timestamp()` to compare instants.
- **Breaking:** a list or map literal that still reaches a plain value position fails closed. It
  used to be bound as one opaque parameter, which is how `"x" in (R.attr.flag ? ["x"] : [])` matched
  no row at all (`composition/derived-role/runtime-effective-derived-roles`); that shape now
  translates, with the ternary lifted above the membership.
- `!("x" in R.attr.list)` over a relation whose element is declared `NullConventionExplicit` keeps
  a row whose list holds a null and no `"x"`: CEL's `"x" == null` is false, where SQL's `=` was
  UNKNOWN and dropped the row (`membership/in/negated-literal-in-resource-list`).
- `Relation.Position` names the column holding each element's zero-based position. With it,
  `list[k]`, `list[k].field` and an ordered whole-list equality (`R.attr.list == ["a", "b"]`, also
  over `map()` and `except()`) translate; a position past the end, negative or fractional is UNKNOWN,
  as CEL's error. Newly translated too: `exists_one()`, `filter()` inside `size()` and `map()` over a
  literal list, as strict counts of their bodies; `size(except(a, b))` and `size(intersect(a, b))`
  for a stored list against a literal list; and a list in boolean position, which is UNKNOWN.
- Newly translated, each proved by the corpus: a ternary yielding a list, lifted above the
  comparison or membership it feeds; `+` between list literals, and `x in R.attr.list + [...]`
  as a disjunction of memberships; `x in [e1, …]` and `exists()`/`all()` over a list of computed
  elements, UNKNOWN unless every element evaluates; constant map literals, and
  `{"k": v, …}[x] == c`; `m["key"]` as the mapped member `m.key`; `isSubset()` of a stored list
  against a literal list; `except(a, b) == []` and `intersect(a, b) == []`; `c in` the result of
  `filter()` or `map()`; `upperAscii()`, as a `REPLACE` per ASCII letter so no collation's Unicode
  case folding applies; and `duration()`, `timestamp() ± duration` and `timeSince()`, folded into
  the constant side of the comparison. `timeSince()` reads the clock at translation, as `check()`
  reads it at evaluation.
- `x == null` and `x != null` over an attribute declared `NullConventionOmitted` now translate, to
  `CASE WHEN x IS NULL THEN NULL ELSE FALSE END` (`ELSE TRUE` for `!=`), instead of returning an
  error wrapping `ErrUnsupported`. A NULL column is CEL's missing-attribute error, which the `CASE`
  keeps UNKNOWN under any negation, and a column read through a to-one `ScalarRelation` renders the
  same way. Every other null operand against such an attribute is still refused, and the
  call-level `NullOmitted` is unchanged (#551).
- **Breaking:** `string()` over a numeric constant, directly or as a ternary branch
  (`string(R.attr.flag ? 1000000 : 0)`), now returns an error wrapping `ErrUnsupported`. The plan
  ships an int and a double constant as the same number, which CEL renders differently
  (`"1000000"` and `"1e+06"`), and SQLite's CAST says `"1000000.0"`, so the comparison denied the
  rows the PDP allowed and its negation returned them. A to-one relation used as a value
  (`"k" in R.attr.parent`) is refused at translation instead of emitting SQL that fails to run
  (#554).
- **Breaking:** `%` over an attribute, a comparison decided by the sign of an infinity from a zero
  column denominator, and `string()` over a `ValueNumber` column outside `==`/`!=` against a
  string constant (or against `"0"`/`"-0"`) now return an error wrapping `ErrUnsupported` instead of
  a filter that disagreed with CEL. `string(number) == "1e+06"` now lowers to a numeric comparison
  with the double CEL spells that way, and a list literal compared with a declared scalar column is
  unequal instead of failing in the driver.
- `string()` over a column declared `ValueBool` now translates, to
  `CASE WHEN col IS NULL THEN NULL WHEN col THEN 'true' ELSE 'false' END` cast to text, instead of
  returning an error wrapping `ErrUnsupported`. The `CASE` spells CEL's `"true"` and `"false"` on
  SQLite, PostgreSQL and MySQL alike, where a `CAST` renders a stored boolean as `"1"` on two of
  them (#418).
- `string()` over a boolean-valued expression (`string(R.attr.n > 3)`), or over a column declared
  `ValueBool` and read through a to-one `ScalarRelation`, is spelled through the same `CASE` as a
  plain `ValueBool` column. It used to emit a plain `CAST`, which SQLite and MySQL render as
  `"1"`/`"0"`, so a negated comparison with `"true"` returned rows the PDP denies (#470).
- `string()` over a ternary whose arms are all boolean (`string(R.attr.n > 3 ? R.attr.flag : false)`)
  is spelled through the same `CASE`, instead of a plain `CAST` of the ternary that SQLite and MySQL
  render as `"1"`/`"0"` (#538).
- **Breaking:** `Translate` rejects unknown `WithDialect` values with a configuration error.
  Use `dialect.SQLite` (the default), `dialect.Postgres` or `dialect.MySQL`; aliases and empty
  strings are no longer accepted.
