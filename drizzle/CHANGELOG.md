# Changelog

## Unreleased

- Nested `exists` and `all` over relations no longer double their SQL at each level. A macro is now TRUE when some element is TRUE and FALSE when no element is anything but FALSE, and an enclosing macro reads those two witnesses of a nested one directly instead of embedding its whole CASE twice, so each level adds one subquery per witness: three levels emit 6 subqueries instead of 9, and alternating `exists` and `all` seven deep emit 14 instead of 254. On PostgreSQL the old shape crossed the JIT cost threshold, and `R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))` took 2.7 s on a 58-row table, nearly all of it JIT compilation; it now takes 7 ms. The rows returned are unchanged.
- Fixed an over-grant: `in` and `hasIntersection` over a scalar read through a to-one relation (`"one" in R.attr.parent.aString`, `hasIntersection(R.attr.parent.aString, ["one"])`) matched the rows whose parent holds the value, also under a negation. CEL has no such overload, so the condition now denies every row, as it already did for a scalar on the resource itself.
- `isSubset`, `hasOnly`, `hasExactly` and `L.except(K) == []` against a literal list now translate over a list held in one `indexable` column (`R.attr.aNumberList.hasOnly([2, 3])`). They threw `UnsupportedQueryPlanError`.
- `in` with a computed needle against a literal list (`(R.attr.aBool ? R.attr.aNumber : R.attr.parent.aNumber) in [2.5, 5.0]`, `size(R.attr.aString) in [1, 2]`) and a logical connective compared with a boolean (`(R.attr.a && R.attr.b) == false`) now translate. They threw `UnsupportedQueryPlanError`.
- `size()` of a string or a list column divided by, or taken modulo, a non-zero whole constant (`size(R.attr.aString) / 2 > 1`) now translates as CEL's truncating int arithmetic. It threw `UnsupportedQueryPlanError`.
- `matches()` reads a repeated anchor (`^*a$`), a branch an anchor makes unmatchable (`a$b|^one$`) and anchors inside a pattern's only group (`(^o|e$)`). They threw `UnsupportedQueryPlanError`.
- Arithmetic, string concatenation, `upperAscii()` and `lowerAscii()` over a field read through a to-one relation (`R.attr.parent.aNumber - 0.5 != 2.5`) now translate when compared. They threw `UnsupportedQueryPlanError`.
- `double()` over a number column (`double(R.attr.parent.aNumber) >= 51.0`), `lowerAscii()` and the deprecated `has_intersection` spelling now translate. They threw `UnsupportedQueryPlanError`.

## v0.8.0

- Fixed an over-grant: a non-boolean attribute as a ternary condition (`R.attr.aNumber ? A : B`) took branch `B`. It is CEL's type error, which now denies every row.
- Fixed over-grants on PostgreSQL column types the corpus did not cover. A `uuid` compares as its lower-case text, so an upper-case constant no longer matches, and a principal id that is not a UUID no longer fails the whole query. A `char(n)` compares padded to `n`, as the driver returns it, so `code == "ab"` no longer matches a stored `"ab   "`. An enum compares and orders as its label's text, not by declaration order. A `real` compares as the double the driver reads, so a stored `0.1` is no longer `> 0.1` or `!= 0.1`. A `numeric` in number mode compares as a double.
- Fixed over-grants on MySQL `float` (a stored `0.1` matched `> 0.1`) and on a `date` in string mode on PostgreSQL and MySQL (`day == "2024-1-5"` matched `2024-01-05`). Both now compare as the value the driver reads: the float as its shortest round-tripping decimal, the date as its `YYYY-MM-DD` text.
- Queries keep the database's index on the compared column. On MySQL, `==`, `!=` and `in` against string literals put the byte-exact collation on the literal instead of the column, which made MySQL scan every row. `==` and `in` against a PostgreSQL `uuid` or `char(n)`, or a `date` in string mode, first compare the column in its own type.
- **Breaking:** a plan that reads a column of a type the adapter does not recognise now throws `UnsupportedQueryPlanError`, unless the attribute has a `transform`. That covers `date` in date mode, `numeric`/`decimal` and `bigint` in string or `bigint` mode (`price == "1.5"` matched `1.50`, whatever the application sends), `time`, `interval`, binary, network, geometric and vector columns, and `customType`. The README's "Column types" lists what is read.
- **Breaking:** `queryPlanToDrizzle` now throws `TypeError` for a call-level `nullAttributeRepresentation` other than `"omitted"` or `"explicit"`, even on unconditional plans.

## v0.7.1

- `exists`, `all` and `exists_one` over a relation whose body cannot be NULL (comparisons and `in` between `.notNull()` columns and constants, joined by `&&`, `||` and `!`) are a plain `EXISTS`, `NOT EXISTS` or count, without the second subquery that looked for an erroring element. That subquery read the whole related table; on PostgreSQL 18 with 10⁶ resources and 2 × 10⁶ tags, a first page under `R.attr.tags.exists(t, t.owner in P.attr.groups)` went from about 120 ms to 3 ms. The rows returned are unchanged.
- The matching subquery of a relation `exists` tests its body bare, not as `(body) is true`, so an index on the column the body compares can serve it.

## v0.7.0

- Fixed an over-grant: a timestamp attribute shifted by a duration and compared with a literal (`!(timestamp(R.attr.updatedAt) + duration("48h") < timestamp("2000-01-01T00:00:00Z"))`) matched rows whose shift passes year 9999, which CEL raises on. The comparison now requires the shift to stay in range under either polarity.
- Fixed an over-grant: CEL int arithmetic that leaves int64 (`int(R.attr.aNumber) * 4503599627370496 > 0`) is now NULL, as CEL raises, where SQL widened or wrapped it.
- Fixed an under-grant: a whole-list comparison over indexed storage (`R.attr.aNumberList != [0.0]`) treated an explicit null list, or any non-list value, as unknown. CEL compares it unequal.
- **Breaking:** refuses a string literal holding NUL on every store (PostgreSQL failed the query), `size()` of a `valueType: "timestamp"` attribute, and a to-one relation with no default `field` read as a value (it threw a plain `Error`).
- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.
- **Breaking:** a field selected from a to-many relation outside the `exists()`/`all()` that iterates it (`"x" in R.attr.categories.name`, `R.attr.categories.name.startsWith("b")`, `R.attr.categories.name == "x"`) now throws `UnsupportedQueryPlanError`. CEL reads `.name` of a list as an error that denies every row, and the adapter read it as "any element": an over-grant.
- **Breaking:** a list reached through a to-many relation compared with a list literal (`R.attr.mainCategory.subNames != ["finance"]`) now throws `UnsupportedQueryPlanError`. The literal was dropped and the comparison read as "has any element", so `!=` allowed rows whose list equals the literal.
- **Breaking:** a `valueType: "timestamp"` attribute compared with a value without `timestamp()` (`R.attr.createdAt == "2024-06-01T00:00:00.000Z"`) now throws `UnsupportedQueryPlanError`. CEL compares the attribute as a string, and the column compared instants, so another spelling of the same instant matched: an over-grant.
- **Breaking:** a whole number at or past 2^53 compared with, or computed with, a CEL int (`int()`, `size()`, int arithmetic) now throws `UnsupportedQueryPlanError`. The plan carries every number as a double, so `size(R.attr.tags) + 9007199254740993 == 9007199254740994` compared with the rounded literal: an over-grant.
- An attribute declared `nullAttributeRepresentation: "explicit"` compared by `==` or `!=` with an expression (`R.attr.coOwner != ("" + R.attr.owner)`) now answers a null value as CEL does. The row was denied.

## v0.6.1

- Reduces translation time for large constant map literals by checking each field name once for duplicates.

## v0.6.0

### Added

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.

### Fixed

- `int()` over a string holding a NUL (`"-7\u0000x"`) is an error on SQLite, as in CEL. SQLite's `substr()` and `length()` stop at the NUL, so the part before it was converted: an over-grant under negation.
- `+`, `-` and `*` over a stored number are computed in doubles, as CEL computes them. On PostgreSQL an integer column at its 32-bit maximum overflowed the integer addition and failed the whole query.
- `+`, `-` and `*` over `int()` of an integer column are computed in `bigint` on PostgreSQL, as CEL computes ints in 64 bits. A column at its 32-bit bounds (`int(aNumber) - 5` at -2147483648) overflowed and failed the whole query.

## v0.5.0

### Breaking

- Every relation subquery now ranges under its own alias, named by its path (`cerbos_<relation>`). A `subqueryFilter` or `transform` is rebound to the alias through its drizzle columns, but one that names the related table in raw SQL no longer reaches the related row. Write it with drizzle columns instead (#750).

### Fixed over-grants

- Two relations into the same table (`origin.country == destination.country`) compared the inner row with itself, and a relation from a table to itself (`manager.id == "e02"`) was not correlated with the outer row. Both returned rows the PDP denies (#750).
- MySQL with `HIGH_NOT_PRECEDENCE` in `sql_mode`: a negated comparison, `LIKE` or `IN` was emitted as `not x < ?`, which that mode parses as `(not x) < ?`. Every `not` now wraps its operand in parentheses (#757).
- A bare attribute compared with `==` or `!=` to `timestamp(...)` is decided by type, as CEL does: `==` is false and `!=` is true where the value is present. A comparison against a non-literal timestamp is refused (#755).

### Other changes

- A drizzle `alias()` table declared as a relation's `table` now works (#750).
- A `map` or `filter` in boolean position is checked for unknown operators before it becomes UNKNOWN, so they are refused (#756).
- On MySQL, `sql_mode` must not include `NO_BACKSLASH_ESCAPES` when the driver interpolates parameters on the client, as `mysql2`'s `query` does. The README now says so (#758).
- The package no longer ships the test suites or the conformance harness (#751).
