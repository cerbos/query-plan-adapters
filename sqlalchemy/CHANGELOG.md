# Changelog

## Unreleased

### Added

- `isSubset` over a `Relation`, its `map()` projection and a collection declared in `collection_columns`, so `hasOnly`, `hasExactly` and a list literal's `hasAll` against a stored collection translate where they raised `UnsupportedPlanError`. `relation_overrides()` gains an `isSubset` entry.
- The deprecated `has_intersection` spelling translates as `hasIntersection`.
- `lowerAscii()`, translated as `upperAscii()` is.
- `double()` of an attribute mapped to a numeric column is the column.
- `int()` of an attribute mapped to an `Integer` or `Float` column, compared with a whole literal, and `timestamp(x).getFullYear()` compared with a year, translate to a range of the bare column, which keeps its index. Under a `!`, or as an operand of anything but `&&` and `||`, the `int()` range sits in a `CASE` that is NULL outside int64, where `int()` is an error, so the row stays denied under either polarity.
- `%` with an attribute operand is UNKNOWN, which denies the row under either polarity as CEL's no-such-overload error does, where it raised `UnsupportedPlanError`.

### Changed

- A collection macro nested in another over a `Relation` no longer doubles its SQL at every level. `R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))` read the innermost table in 8 subqueries and now reads it in 2, and the SQL grows with the depth of nesting where it doubled. The rows returned are unchanged. `exists` and `all` stay `EXISTS` subqueries. Where a body that can be NULL holds a macro those cannot split (`exists_one`, `size(filter())`, `in` over `filter()`, a ternary), the enclosing macro evaluates it once per element in a derived table correlated with the outer query, which MySQL accepts from 8.0.14, and a ternary whose condition holds a macro renders as `CASE <condition> WHEN true ... WHEN false ... END`.

### Fixed

- Fixed an over-grant: a computed value CEL never holds as null, compared with null (`R.attr.aNumber + R.attr.aNumber == null`), matched the rows where an operand is missing, because `IS NULL` is true exactly where CEL raises. `==` is now false and `!=` true where the value exists, and the row stays denied where it does not.
- **Breaking:** a ternary that can select null, compared with null (`(R.attr.aBool ? R.attr.aString : "x") == null`), now raises `UnsupportedPlanError`. Its SQL `CASE` is NULL for a null arm and for a missing condition or attribute alike, so the filter returned rows Cerbos denies.

## v0.9.0

### Fixed

- **Breaking:** a column whose SQL comparison can disagree with the value the application sends is read as the application reads it, or refused with `UnsupportedPlanError`. See "Column types" in the README.
  - `Enum(PyEnum)` whose member names and values differ is refused: `!=` and negated `in` with the value granted every row stored by name. Map `cast(column, String)` if the application sends the stored label. Any other `Enum` compares its label as text, so a literal outside a PostgreSQL enum no longer fails the query and ordering is by code point, not declaration.
  - A single-precision float (`Float(p)` with `p <= 24`, and `Float()` or `REAL` on MySQL) is refused: `score > 0.1` and `score != 0.1` granted a stored `0.1`.
  - A UUID column compares only the lower-case hyphenated string: an upper-case UUID matched it on PostgreSQL. A string that is not a UUID, such as a service account's principal id, no longer fails the query, and `==` with psycopg 3 no longer fails with `operator does not exist: uuid = character varying`. On SQLite and MySQL `==` now matches, where it matched nothing. Ordering and string functions on it are refused.
  - `CHAR(n)` on PostgreSQL compares with its padding: `code == "ab"` granted a stored `"ab   "`.
  - `Date` compares as `YYYY-MM-DD` text: `day == "2024-1-5"` granted `2024-01-05` on PostgreSQL and MySQL, and failed the query under psycopg 3.
  - A `TypeDecorator` that converts values, and any other column type, such as `Time`, `Interval` or `LargeBinary`, is refused.
- With psycopg 3, `x in [1, 2.5]` over an `INTEGER` column granted `x == 2`: the driver cast `2.5` to the column's type. A number compared with a column is now bound as its own type, which also stops `x < 3000000000` failing with `integer out of range`.

- **Breaking:** `get_query` raises `TypeError` when a mapped expression adds an unjoined table to the outer query. A matching row in that table could admit every resource. Join the same table or alias via `table_mapping`, or use a correlated scalar subquery.
- **Breaking:** `get_query` raises `UnsupportedPlanError` for an unknown plan kind even when the plan carries a valid condition.

### Changed

- Queries keep the database's index on the compared column. `in` over a column is a plain `IN`, without a `CASE WHEN column IS NOT NULL` wrapper that hid the index on every store. On MySQL, `==` and `in` against string literals put the byte-exact collation on the literal instead of the column. `==` and `in` against a `CHAR(n)` (PostgreSQL) or `Date` (PostgreSQL, MySQL) column first compare the column in its own type. On 1M rows a 3-id `in` went from 66 ms to 0.2 ms on PostgreSQL.
- **Breaking:** requires Python 3.11 or newer. Python 3.10 reached end of life in October 2026.

## v0.8.1

### Changed

- `exists`, `all` and `exists_one` over a `Relation` whose body cannot be NULL (comparisons and `in` between `nullable=False` columns and constants, joined by `&&`, `||` and `!`) are a plain `EXISTS`, `NOT EXISTS` or count, without the subquery that looked for an erroring element. The related table is no longer scanned for it (#801).

## v0.8.0

### Fixed

- A ternary branch testing a never-null expression against a list holding `null`, such as `c ? x : ((a || b) in [true, null])`, matched the `null` member against the SQL NULL that stands for a CEL error, so rows CEL denies were granted. The branch now drops the `null` member, as the same test does outside a ternary.
- `in` whose needle is an expression CEL never evaluates to null, such as `R.attr.x.upperAscii() in R.attr.tagNames` or `R.attr.x + "" in R.attr.tagNames`, read a missing `x` as a `null` needle: it matched a stored `null` member, and under a negation it granted every row without `x`. CEL denies both. The membership is now UNKNOWN when such a needle is NULL.
- **Breaking:** arithmetic over `size()` was lowered as double arithmetic, while CEL's `size()` is an int: `!(size(R.attr.s) / 2 == 2)` granted rows of length 5 (CEL truncates to 2), `size(R.attr.s) * 1000000000000000000 > 0` granted rows past int64 (CEL errors), and `!(size(R.attr.s) + R.attr.n > 0)` granted rows where CEL has no int + double overload. Only `+` and `-` with whole constants or another `size()` still translate; the rest is refused with `UnsupportedPlanError`.
- `relation_overrides()`: a macro body testing membership in a ternary of lists, such as `R.attr.tags.all(t, "x" in (R.attr.aBool ? ["x"] : []))`, raised `AttributeError`. Membership in a value position now translates as it does in a condition.
- Division of a column by a to-one attribute (`R.attr.aDouble / R.attr.parent.aNumber`) raised `AttributeError` from SQLAlchemy's expression comparison. It is now refused with `UnsupportedPlanError`, as division by any other column is.
- **Breaking:** inference read a field past a to-many relationship (`R.attr.categories.name`) as a correlated scalar over any one related row, so `"business" in R.attr.categories.name` granted rows CEL denies (a list has no fields). It is now refused with `UnsupportedPlanError`; map the attribute with `related()` to read the column as a list.
- Membership in a list concatenation (`x in (R.attr.a + R.attr.b)`) matched in one operand while the other was missing, which CEL denies as an error. The membership is now UNKNOWN when either operand is.
- `==` and `!=` between an attribute declared `explicit` and an expression such as `"" + R.attr.owner` denied rows whose attribute is null, where CEL compares `null` with the string. A NULL attribute now compares as `null`, and a NULL expression stays an error.
- SQLite before 3.46: `upperAscii()` compared with a column inside a relation subquery overflowed the parser stack with its 26 nested `REPLACE` calls. SQLite now uses its ASCII-only `upper()`, guarded to NULL on a build whose `upper()` folds more than ASCII.
- **Breaking:** a whole-number literal of 2^53 or more compared with a CEL int (`size()`, or `+`/`-` over one) is refused with `UnsupportedPlanError`: the plan carries it as a double, which may already have lost its value.
- **Breaking:** a string constant holding a NUL character is refused with `UnsupportedPlanError` on every database: PostgreSQL text cannot hold one, so binding it failed the query.

## v0.7.1

- Conditional plans now translate without copying the decoded expression tree to normalize set functions.

## v0.7.0

### Added

- Translates `hasAny` and `hasAll` (CEL list functions from Cerbos 0.58) against a literal list,
  as `hasIntersection`. `hasOnly` and `hasExactly` lower to `isSubset`, which the adapter does not
  translate, so they are refused.

### Fixed

- MySQL: division read its column operands as single-precision floats (MySQL 8.0.17+ renders `CAST(x AS FLOAT)` that way), so `aDouble / 2.5 > 0.120000000000001` granted rows holding 0.3. Division now casts to `DOUBLE`.
- `relation_overrides()`: `hasIntersection(relation.map(...), [])` keeps the projection's error guard, so under a negation a row whose projection errors is denied, as CEL denies it, instead of granted.

## v0.6.2

### Changes

- An operator Cerbos plans do not contain is refused with `UnsupportedPlanError` before its operands are resolved (#756).
- `exists`, `all`, `exists_one`, `filter` and `map` without a lambda as the second operand, and a binary operator that does not have exactly two operands, are refused with `UnsupportedPlanError` (#756).
- The sdist no longer ships the test suites or the conformance harness (#751).
