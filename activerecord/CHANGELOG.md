# Changelog

## Unreleased

### Fixed

- Fixed an under-grant: a ternary whose arm can be null, compared with null (`(R.attr.aBool ? R.attr.owner : "b") == null`), matched no row. The comparison is now made arm by arm, so a row that selects a null arm is returned and one whose condition is missing stays denied.
- Fixed over-grants on PostgreSQL `uuid`, enum and `char(n)` columns and on `date` columns everywhere: each is compared as the text the application sends (a lower-case uuid, the enum's label, the value with its padding, `YYYY-MM-DD`). An upper-case uuid constant matched the column, `aDate == "2024-1-5"` matched 5 January, `code == "ab"` matched `"ab   "`, and an enum ordered by declaration. A principal id that is not a uuid, or a label outside the enum, no longer fails the whole query on PostgreSQL. Equality with a canonical uuid or date, or with a `char(n)` constant of exactly n characters, still compares the column, so its index serves the query.
- Fixed an over-grant on MySQL and SQLite: a comparison or other predicate compared as a bool value (`R.attr.aBool == (R.attr.a == R.attr.b)`, `(R.attr.n > 2) in R.attr.flags`) is parenthesised, where `a = b = c` was read as `(a = b) = c`. PostgreSQL rejected the same SQL.
- Fixed an over-grant: `int()` arithmetic that leaves int64 is CEL's overflow error, UNKNOWN under both polarities, where SQL computed it in doubles or widened it to a REAL. On PostgreSQL an integer column is computed in 64 bits, where `int(R.attr.n) * 3` failed the query past 32 bits. A whole constant of 2^53 or more beside an `int()` raises `Cerbos::ActiveRecord::UnsupportedOperatorError`: the plan carries it as a double, which cannot hold the int literal exactly.
- Fixed an over-grant: `x in (cond ? [] : [...])` keeps a missing `x` an error in the empty arm, where it was FALSE and its negation granted the row.
- Fixed an over-grant on SQLite: a timestamp compared across a duration whose literal side moves past year 9999 (`timestamp(R.attr.t) - duration("8760h") > timestamp("9999-06-30T00:00:00Z")`) raises `Cerbos::ActiveRecord::UnsupportedOperatorError`, where SQLite compared the text of a five-digit year below every stored one and MySQL failed the query.
- A string literal holding a NUL character no longer fails the query on SQLite; on PostgreSQL, whose text cannot hold one, `==`, `!=` and `in` against it treat it as equal to no stored value, and other uses raise `Cerbos::ActiveRecord::UnsupportedOperatorError` instead of an `ArgumentError`.
- Fixed an over-grant: a timestamp compared across a duration on a row whose shifted column leaves years 1 to 9999 is CEL's overflow error, UNKNOWN under both polarities, where the comparison was made on the moved literal.
- Fixed an over-grant on MySQL and MariaDB: `upperAscii()` of a column compared against a list of literals or a relation's values compares under `utf8mb4_0900_bin`, where the default collation matched other spellings.
- Fixed an over-grant: `hasIntersection` of a relation with a list literal holding a missing attribute (`!hasIntersection(R.attr.tagNames, [R.attr.nickname])`) is CEL's error, UNKNOWN under both polarities, where it was false and its negation granted the row.
- `hasIntersection` between two list literals is computed member by member, where it was UNKNOWN and denied every row.
- A duration, `timeSince()` or a timestamp shifted by a duration used where only a comparison can resolve it (as a condition, under `string()`, in `hasIntersection`, divided, or tested for membership in a relation) raises `Cerbos::ActiveRecord::UnsupportedOperatorError`, where it raised a `TypeError` or `ArgumentError`.
- `int(...) % 0` no longer fails the whole query on PostgreSQL with a division by zero; it is UNKNOWN, as CEL's error denies the row under either polarity.

### Changed

- **Breaking:** a single-precision float column (PostgreSQL `real`, a MySQL `FLOAT` such as a bare Rails `t.float` there, a declared `float(p)` up to 24 on SQLite) raises `Cerbos::ActiveRecord::UnmappedAttributeError`: the database compares its binary value, so `score > 0.1` and `score != 0.1` matched a row holding `0.1`.
- **Breaking:** `timestamp()` over a `date` column raises `Cerbos::ActiveRecord::UnsupportedOperatorError`, as it does over any string column: the application sends a date as `YYYY-MM-DD`, which CEL's `timestamp()` rejects, so the PDP denies where the filter compared dates.
- **Breaking:** a column type the adapter does not recognise (binary, json, a MySQL `SET`, ...) or an attribute whose type an `attribute` declaration replaces raises `Cerbos::ActiveRecord::UnmappedAttributeError` when a plan reads it, as an enum or serialized attribute does.
- **Breaking:** a temporal column read without `timestamp()` and compared with a string (`R.attr.createdAt == "2024-01-01T00:00:00Z"`, `<`) raises `Cerbos::ActiveRecord::UnsupportedOperatorError`: CEL compares the RFC-3339 text the request carried, whose spelling the column does not keep.
- **Breaking:** an `int()` compared with a whole number of 2^53 or more raises `Cerbos::ActiveRecord::UnsupportedOperatorError`: the plan carries it as a double, which cannot hold the int literal exactly.

- `matches()` checks its 256-literal expansion limit before allocating prefix and suffix pairs, reducing memory use when a pattern exceeds that limit.
- Nested `exists` and `all` no longer double their SQL at each level. A macro around another now reads the condition under which the inner one is true and the one under which it is false, each holding the inner body once, where it embedded the inner macro's whole `CASE` in both of its own subqueries. `R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))` emits 7 `SELECT`s instead of 15, 2 of them over the innermost table instead of 8, and each further level adds 2 where it doubled the count; a ternary whose condition is a macro holds 2 subqueries instead of 4. On PostgreSQL the old shape crossed the JIT cost threshold, so that filter took 3 s on a 58-row table, nearly all of it JIT compilation; it now takes 2 ms. The rows returned are unchanged.

- **Breaking:** a PostgreSQL array column mapped as a field raises `Cerbos::ActiveRecord::UnmappedAttributeError`, as an enum or serialized column does: CEL reads a list there, where the filter would compare one value per row.

- **Breaking:** a model whose connection is not SQLite, PostgreSQL, MySQL 8.0 or later, or MariaDB 11.4.5 or later raises `Cerbos::ActiveRecord::UnsupportedDatabaseError` at translation time, where it fell through to generic SQL. SQL Server and Oracle compare strings under case-folding default collations, so `R.attr.dept == "finance"` matched `"Finance"`; MariaDB before 11.4.5 has no `utf8mb4_0900_bin` and failed every string comparison at query time. MariaDB 11.4.5 and later is now covered by the conformance suite.

- Fixed over-grants on a default-configured database: every MySQL string comparison runs under `utf8mb4_0900_bin` and every PostgreSQL string ordering under `"C"`, so MySQL's `utf8mb4_0900_ai_ci` no longer matches `"Finance"` for `== "finance"`, and a linguistic PostgreSQL collation no longer orders strings out of code-point order.
- Fixed over-grants: a string, number or temporal column read where CEL needs a boolean (`!R.attr.aString`) is CEL's type error, UNKNOWN under both polarities, where it was read as a number; and a ternary whose arms are an `int()` and a double is kept as branches, so arithmetic over it is CEL's int-beside-double error on the rows that select the double arm.
- **Breaking:** `null_attribute_representation:` defaults to `:omitted`, where it defaulted to `:explicit`. A caller that sends explicit nulls and set nothing now gets `col == null` matching no row where it rendered `IS NULL`, and a refusal for the other null constants; pass `null_attribute_representation: :explicit` to keep the old output ([#499](https://github.com/cerbos/query-plan-adapters/issues/499), [ADR 0011](../docs/adr/0011-denial-fails-closed-in-the-result.md)).

- **Breaking:** under `null_attribute_representation: :explicit`, `==` and `!=` give an undeclared attribute the call's convention, as `in` already did, so a NULL column compares as a null value: `NULL != 'x'` and two NULL columns under `==` now match, where they were UNKNOWN. A field of a relation's struct elements is undeclared too, so declare `null_representation: :omitted` on one your application leaves out of the element when NULL. Under the `:omitted` default nothing changes ([#592](https://github.com/cerbos/query-plan-adapters/issues/592)).

- `in` between columns under mixed NULL conventions answers each side as its convention says, as `==` does, where it raised `Cerbos::ActiveRecord::UnsupportedOperatorError` ([#592](https://github.com/cerbos/query-plan-adapters/issues/592)).

### Performance

- On MySQL and MariaDB, `==`, `in` and `startsWith` against a literal are also written under the column's own collation, so an index on a string column serves them again, and its order serves `ORDER BY ... LIMIT`. A list page over 1M rows took 2 ms where it took 28 to 141 ms.
- `exists`, `all` and `exists_one` over a relation drop the subquery that looks for an erroring element when the body cannot be NULL (NOT NULL columns, or members guarded by `IS NOT NULL`). That subquery scanned the whole child table on PostgreSQL: `R.attr.tags.exists(t, t in [...])` over 2M tag rows took 55 ms where it took 633 ms.
- An integer column compared with a whole number from a principal attribute (`R.attr.level <= P.attr.clearance`) is compared as an integer, where PostgreSQL cast the column to `numeric` and could not use its index.

### Added

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
- Translations for shapes that raised `Cerbos::ActiveRecord::UnsupportedOperatorError`: a list or map literal as the needle of `contains`/`startsWith`/`endsWith`, the pattern of `matches()` or an operand of `<`, `<=`, `>` or `>=`, and `hasIntersection` over a scalar column, are CEL's type error, UNKNOWN; `hasIntersection(relation, [])` is false; the deprecated `has_intersection` spelling; a ternary with an erroring arm, taken arm by arm; `dyn(x)`, as `x`; and `(?i)^\w+$`-style sets of up to 128 characters.

- `order_field:` on `Cerbos::ActiveRecord.relation`, the column whose ascending order is the list's element order. It gives a translation to the shapes that read one, each of which raised `Cerbos::ActiveRecord::UnsupportedOperatorError` before:

  - `R.attr.tags[0]` and `R.attr.tags[0].name`, as the row at that `OFFSET` of the ordered subquery. The operator around the element is `UNKNOWN` where the position is past the end, as CEL's out-of-range error is, so `!(tags[1] == "x")` returns no one-element row; a negative or fractional position is that error on every row.
  - `R.attr.tags == [...]`, `R.attr.tags.map(t, t.id) == [...]` and `R.attr.tagNames.except([...]) == [...]`, as the same length and the element at each position equal to the literal's.
  - A two-variable macro, `R.attr.tags.exists(i, t, ...)`, binding the element's position.

  Without `order_field` these shapes still raise.

- `int()` over a string column, as a `CASE` that casts only where the string is spelled as Go's `strconv.ParseInt` reads it (an optional sign and ASCII digits, within int64) and is `NULL`, the error, elsewhere. It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. A whole literal beside an int is bound as an integer, so `int(R.attr.s) == 9007199254740992` stays exact on MySQL.

- A timestamp literal with sub-microsecond precision, such as the instant the planner folds `now() - duration("24h")` to, compared with a temporal column. It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. Every supported store keeps at most six fractional digits, so the literal is moved to the microsecond grid point that keeps the ordering exact; equality with an instant off the grid is false where the column holds a value.

- `has()`, which Cerbos 0.57.0 keeps in the plan as a `has` operator. It translates from the attribute's null convention: `IS NOT NULL` under `omitted`, true under `explicit`, and the related row's existence for a `relation`. A presence test over a collection relation raises a `Cerbos::ActiveRecord::Error`.

- `Cerbos::ActiveRecord.query_plan_to_relation` to translate a Cerbos `PlanResources` response into an `ActiveRecord::Relation`, with `Cerbos::ActiveRecord.field` and `Cerbos::ActiveRecord.relation` to map plan attributes onto the model ([#370](https://github.com/cerbos/query-plan-adapters/pull/370))

  Shapes the adapter cannot express faithfully raise a `Cerbos::ActiveRecord::Error` instead of emitting a filter.

- `string()` over a boolean column, translated as a `CASE` that spells `'true'` and `'false'` on every dialect ([#468](https://github.com/cerbos/query-plan-adapters/pull/468))

  It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`, because `CAST(col AS TEXT)` gives `"1"` on SQLite and MySQL.

- Support for Ruby 4.0 ([#508](https://github.com/cerbos/query-plan-adapters/pull/508))

- `==` and `!=` between a field attribute and `null` under the `:omitted` NULL convention, rendered as `CASE WHEN col IS NULL THEN NULL ELSE FALSE END` (`ELSE TRUE` for `!=`) ([#551](https://github.com/cerbos/query-plan-adapters/issues/551))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. A NULL column is a missing attribute, which CEL answers with an error, so the comparison is UNKNOWN and stays UNKNOWN under `not`. It applies to a root column and to one reached through a to-one path such as `parent.tag`. A null in an `in` or `hasIntersection` list, and a null given to an operator override of `eq` or `ne`, still raise.

- Translations for list and time shapes the conformance corpus added from the Cerbos planner's own tests. Each previously raised a `Cerbos::ActiveRecord::Error` (a `TypeError` for a list ternary):

  - `intersect` and `isSubset` over a relation mapped by `member_field` and a list of constants: `isSubset`, `size()` of the intersection, and `==`/`!=` of it against `[]`. `size(intersect(...))` counts duplicates from whichever list is shorter on the row, as Cerbos does. `==`/`!=` of an `except()` against `[]` compares its size with 0.
  - `in` over a list built with `+` from a relation and a literal list, over a ternary of literal lists (such as `runtime.effectiveDerivedRoles`), over `filter()` of a `member_field` relation, and over `map()` of a relation. `+` and `==` over a ternary of literal lists take each branch.
  - `upperAscii()`, as one `REPLACE` per ASCII letter, since SQL `UPPER` follows the locale and also folds non-ASCII letters.
  - `timeSince(timestamp(col))` against a duration, and `timestamp(col) ± duration(...)` against a timestamp literal, by moving the duration onto the constant side (`col < now - d`). `now` is the translation's clock, read once per plan.
  - `index` into a map literal by a string attribute, as a `CASE` with no `ELSE`, so a missing key is UNKNOWN like CEL's error; and `R.attr.m["key"]` by a constant key, which reads the mapping of `R.attr.m.key`.

  A two-variable comprehension (`exists(i, v, ...)`) raises `Cerbos::ActiveRecord::UnsupportedOperatorError` unless the relation declares `order_field` (above); over a map it still raises, since SQL cannot list a row's columns as map keys.

- `contains`, `startsWith`, `endsWith` and `size()` over a number or a boolean (a numeric or boolean column, a computed number or boolean, or a constant), translated as SQL `NULL` ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. CEL has no such overload, so every row is an error, decided by the declared type rather than the row's value. UNKNOWN denies under both polarities as the error does, and an operator applied to it (`==`, `in`, `string()` and the rest) is UNKNOWN too. A ternary over such an error, and these functions over a temporal column, still raise.

- A collection where a boolean belongs (`filter()`, `map()` or a mapped association as a condition, a conjunct or the operand of `!`), translated as SQL `NULL` ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. CEL's logical operators take only a boolean, so a list there is an error on every row.

- Arithmetic of an `int()` result beside an operand CEL certainly holds as something else (an attribute column, a computed double, a fractional constant), and `%` over such an operand, translated as SQL `NULL` ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. CEL has no overload mixing an int with a double, and `%` has no double overload, so every row is an error. Beside an operand whose type the plan does not settle, such as a ternary of whole constants, they still raise.

- `int()` over a double column, truncated toward zero inside CEL's range (-2^63, 2^63) and UNKNOWN outside it ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`, because PostgreSQL and MySQL round a `CAST`. The fraction is now dropped first (`TRUNC`, `TRUNCATE`; SQLite's `CAST` already truncates). `int()` over a decimal column still raises: CEL truncates the double nearest the stored value, which can differ.

- `==` and `!=` between two columns under mixed NULL conventions ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. The `:explicit` side's NULL is compared definitely as a null value, and a NULL on the other side, a missing attribute, makes the comparison UNKNOWN.

- Map literals and nested lists of constants, compared by CEL equality: `==` and `!=` against a column (always FALSE / TRUE, guarded for a missing attribute), `in` and `hasIntersection` with a list or map element, and a macro over a list of maps reading `m.field` ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. A map or list literal holding a column, one given to any other operator or to an operator override, and a ternary with a map arm still raise (a ternary with list arms is held for `in`, `==` and `+`, which take each arm). A field a map does not hold is a CEL error, UNKNOWN. `x in map` tests the map's keys, as CEL does.

- `filter()` and `map()` over a list of constants, and `except()` of a list of constants or a scalar relation, evaluated element by element: `size()` of a filtered list or a difference, and `in` over a projected list ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. An element whose body errors makes the whole list an error (UNKNOWN), as `filter()` and `map()` never ignore one, and a missing attribute inside `except()`'s right list errors the call. `except` follows Cerbos's `exceptList`, keeping duplicates. Any other use of these lists still raises.

- `matches()` over a string column with a constant pattern, lowered to exact string predicates without the store's regex engine ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  It previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError` for every pattern. A pattern is lowered when its matches are a finite set of literals under its anchors, every character from a small set, or a prefix and suffix around non-newline characters; `(?i)` folds as RE2 does. A pattern RE2 rejects is UNKNOWN, as CEL's error is. Any other pattern, a pattern held in a column, and a non-string-column receiver still raise. The lowering is drizzle's, ported; it reads a count with a leading zero (`{01}`) as literal text and rejects a nested repetition over 1000 copies, as RE2 does. An operator override for `matches` now replaces this built-in translation.

- `+`, `-` and `*` over a division that may be NaN or Infinity (`x / x + 1`), carried into the division's branches ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  They previously raised `Cerbos::ActiveRecord::UnsupportedOperatorError`. A non-finite constant is computed in Ruby with IEEE-754, and NaN beside a double stays NaN wherever that value is present. An Infinity beside a column, which might hold the opposite Infinity, and arithmetic between two such values still raise.
- `lowerAscii()` is translated, as `upperAscii()` is: each ASCII letter is replaced on its own, so `É` stays `É`.
- `hasAny`, `hasAll`, `hasOnly`, `hasExactly`, `hasIntersection` and `isSubset` are translated between two lists, where one of them had to be a list of constants: each list is a relation of scalar members, a `map()` projection to a scalar, or a list literal that may hold columns (`R.attr.tagNames.hasAny(R.attr.owners)`, `hasIntersection(R.attr.tagNames, R.attr.tags.map(t, t.id))`, `R.attr.tags.map(t, t.name).hasOnly(["public"])`).
- `size()` is translated over a `map()` projection, a list literal, a list built with `+` and a ternary of lists.
- A relation or a `map()` projection compared with a string, number, boolean or scalar column is translated as CEL decides it: `==` is false, `!=` is true and an ordering is an error that denies the row. `string()` of a list is that error too. Both raised `Cerbos::ActiveRecord::UnmappedAttributeError`.
- `==` and `!=` between a relation of scalar members with no `order_field` and a list literal whose elements are all one constant (`R.attr.names == ["finance"]`, `== []`) are translated: the comparison needs no order.
- `matches()` reads a repeated anchor as RE2 does: `^*a$` is `a$`, and `^+a$` is `^a$`. An alternative whose anchor has text on the wrong side of it (`a$b`, `a^b`) matches nothing, so `a$b|^one$` is `^one$`. Both raised `Cerbos::ActiveRecord::UnsupportedOperatorError`.
- `timestamp(R.attr.t).getFullYear()` compared with a whole number from 1 to 9998 is translated, as the instants that bound the year in UTC (`t >= <January 1> AND t < <next January 1>`). With a time zone argument, or anywhere but a comparison, it raises `Cerbos::ActiveRecord::UnsupportedOperatorError`.

### Changed

- `matches()` follows Go's `repeatIsValid` through an unbounded `{0,}` or `*`: the budget it has left reaches the repetitions inside, so `^((?:(a{10}){10}){0,}){11}$` is a pattern RE2 rejects, UNKNOWN on every row. It previously stopped counting at the zero and read the pattern as valid ([#597](https://github.com/cerbos/query-plan-adapters/issues/597)).

- A macro over a list built from attributes, such as `[R.attr.a, R.attr.b].exists(s, s == "x")`, is UNKNOWN when an element is missing, as CEL errors building the list. It previously OR-ed the bodies and returned a row whose other element matched.

- A bare temporal column (not wrapped in `timestamp()`) compared with a timestamp is answered as CEL answers a string against a timestamp: an ordering is UNKNOWN, `==` is false. It previously compared the column as an instant and returned rows the PDP denies.

- A sub-microsecond timestamp literal raises only where it would be bound into SQL, not where it is parsed, so a literal compared with another literal, or under a type mismatch, no longer raises.

- A whole-number constant on a ternary arm beside an `int()` arm is bound as an integer, so `string(c ? int(x) : 1000000) == "1000000"` matches the rows CEL allows when the plan comes from the Ruby SDK

  Every plan number is a protobuf double, so `Cerbos::Client#plan_resources` hands the constant over as `1000000.0`, which the `CASE` rendered and `string()` spelled as a double. The filter under-granted every row taking that arm. A raw JSON plan, where the constant decodes as an Integer, was unaffected.

- Arithmetic over a boolean, and `-`, `*`, `/` or `%` over a string, or `+` of a string and a number, is SQL `NULL`, the CEL error it is ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  Attributes are dynamically typed, so `R.attr.aString + R.attr.aNumber == "one5"` type-checks, and CEL has no such overload. The filter concatenated the two and returned the row, and SQLite and MySQL read a boolean or a string as a number. Filters only get narrower.

- `hasIntersection` against a map or a scalar constant is SQL `NULL`, CEL's no-overload error, where it answered FALSE and its negation granted every row ([#577](https://github.com/cerbos/query-plan-adapters/issues/577)). Against a column it raises.

- **Breaking:** arithmetic over a temporal column raises `Cerbos::ActiveRecord::UnsupportedOperatorError` ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  CEL reads a raw temporal attribute as an RFC-3339 string and a `timestamp()` as a timestamp that takes only a duration, so `R.attr.createdAt - 5` is an error, but SQLite and MySQL read the text as a number. A list or map literal in arithmetic, `string()` of a list, map or held collection, and a ternary with a held collection arm raise the same error where a Ruby `TypeError` escaped before.

- `== null`, `!= null` and `in` over a list holding `null` treat a NULL computed value (a connective, a quantifier, arithmetic, a `CASE`) as the CEL error it is, so the row is UNKNOWN ([#577](https://github.com/cerbos/query-plan-adapters/issues/577))

  CEL never holds a computed value as `null`. `(R.attr.aNumber > 1 && R.attr.aBool) in [false, null]` returned a row whose `aNumber` is NULL, because `IS NULL` read the error as a null value. Filters only get narrower: a ternary whose arm is an `:explicit` column that is NULL, compared with `null`, is now UNKNOWN where CEL would allow it.

- The conformance suite runs on PostgreSQL and MySQL as well as SQLite, and the fixes below are what those stores exposed ([#500](https://github.com/cerbos/query-plan-adapters/issues/500))

  Filters get narrower or stop failing; nothing that translated now raises.

  - `+`, `-` and `*` read an integer or decimal column as a double, as CEL reads every attribute number. PostgreSQL and MySQL computed `aNumber * 0.1` in exact decimal, so `aNumber * 0.1 == 0.3` held for 3, where CEL computes `0.30000000000000004`.
  - `%` by a column that is zero is UNKNOWN (`NULLIF`), as CEL's error is. PostgreSQL raised `division by zero` and failed the whole query.
  - `string()` of a string column casts to `CHAR` on MySQL, where `CAST(... AS VARCHAR)` was a syntax error.
  - A whole number in a plan beyond the int64 range (`R.attr.aDouble > -1e19`) is bound as a double, where ActiveRecord refused to bind it on PostgreSQL.
  - `ancestorOf`, `descendentOf` and `overlaps` over `hierarchy()` of a number or boolean column are UNKNOWN, as CEL's type error is. PostgreSQL refused the `LIKE` on a number.

- **Breaking:** `size()`, `contains`, `startsWith` and `endsWith` raise `Cerbos::ActiveRecord::UnsupportedOperatorError` for a numeric or boolean column ([#458](https://github.com/cerbos/query-plan-adapters/pull/458))

  See [#414](https://github.com/cerbos/query-plan-adapters/issues/414).

- **Breaking:** a comparison between raw temporal columns raises `Cerbos::ActiveRecord::UnsupportedOperatorError` unless both operands are wrapped in `timestamp()`, because SQL discards the RFC 3339 spelling that CEL compares ([#458](https://github.com/cerbos/query-plan-adapters/pull/458))

  See [#414](https://github.com/cerbos/query-plan-adapters/issues/414).

- **Breaking:** `in` with a list or map element raises `Cerbos::ActiveRecord::UnsupportedOperatorError` before SQL rendering ([#458](https://github.com/cerbos/query-plan-adapters/pull/458))

  See [#414](https://github.com/cerbos/query-plan-adapters/issues/414).

- Negated scalar-list macros, omitted scalar membership, hierarchy prefix shortcuts and NaN ordering preserve CEL's null and error behaviour through negation ([#458](https://github.com/cerbos/query-plan-adapters/pull/458))

  See [#414](https://github.com/cerbos/query-plan-adapters/issues/414).

- Comparisons between known different scalar types follow CEL equality and missing-value rules instead of letting SQL coerce (for example, `"0"` to a number) ([#458](https://github.com/cerbos/query-plan-adapters/pull/458))

  Two declared explicit nulls still compare equal.
  See [#414](https://github.com/cerbos/query-plan-adapters/issues/414).

- Constant NaN ordering follows Cerbos 0.55 ([#467](https://github.com/cerbos/query-plan-adapters/pull/467))

  An unordered comparison is false, so its negation is true.
  Under Cerbos 0.54 it was an evaluation error and stayed denied under negation.
  Missing attributes and other evaluation errors are unchanged.

- `in` and `hasIntersection` drop every literal whose CEL type differs from the elements' ([#505](https://github.com/cerbos/query-plan-adapters/pull/505))

  This applies to a relation mapped by `member_field` and to the `IN` list for a scalar column: `"2" in aNumberList` is false, where SQLite's REAL affinity read `'2'` as the number 2 and matched, and `aNumber in ["5", 2]` is `a_number IN (2)`.
  Filters get narrower; nothing that translated now raises.

- **Breaking:** `%` raises `Cerbos::ActiveRecord::UnsupportedOperatorError` unless both operands are `int()` results, `size()` results or whole constants

  Every number in a request attribute is a double, and CEL's `%` has no double overload, so `R.attr.n % 2` errors on every row where SQL computed a remainder.

- **Breaking:** `string()` over a numeric column is translated only in `==` and `!=` against a string literal, which compare the column with the double CEL spells that way; any other use, and a `"0"` or `"-0"` literal, raises `Cerbos::ActiveRecord::UnsupportedOperatorError`

  `CAST(col AS TEXT)` spells `2.0` as `"2.0"` and `1000000.0` as `"1000000.0"`, where CEL writes `"2"` and `"1e+06"`. `string(int(col))` still casts.

- `hierarchy()` accepts the empty delimiter, which splits a path into one segment per character, as Cerbos does

- Comparing a scalar with a list literal is false (UNKNOWN for a missing attribute), as in CEL, instead of failing with a `TypeError`

- `string()` over any boolean-valued operand spells `"true"`/`"false"`, as `string()` over a boolean column already did: a comparison, a logical operator, `in`, a string predicate, a collection macro, and a `member_field` element held in a boolean column ([#471](https://github.com/cerbos/query-plan-adapters/issues/471))

  They previously went through `CAST(... AS TEXT)`, which gives `"1"`/`"0"` on SQLite and MySQL, so `!(string(R.attr.n > 3) == "true")` returned rows the policy denies.
  A NULL or missing operand still leaves the row out under both polarities.

- **Breaking:** a division whose operands are both CEL ints, at least one an `int()` result or int arithmetic on one, is int division truncating toward zero, as CEL's is ([#545](https://github.com/cerbos/query-plan-adapters/issues/545))

  `int(R.attr.n) / 2 == 1` used to divide as doubles, so `int(3) / 2` was `1.5`, the row was dropped, and the negation returned it though the PDP denies it. The division is now `/` over integers (`DIV` on MySQL). Its divisor must be a non-zero constant: CEL's int division by zero is an error that denies the row, where PostgreSQL aborts the query, so any other int divisor raises `Cerbos::ActiveRecord::UnsupportedOperatorError`.

- **Breaking:** arithmetic between an `int()` result and an operand that is not certainly an int (a column, a fractional constant), and `string()` over a ternary of whole-number constants whose int and double spellings differ, raise `Cerbos::ActiveRecord::UnsupportedOperatorError` ([#554](https://github.com/cerbos/query-plan-adapters/issues/554))

  CEL has no overload mixing int and double, so `int(R.attr.n) + R.attr.d > 0.0` is an error that denies every row, where SQL added the two and its negation returned rows the PDP denies. The plan carries `1000000` and `1000000.0` as the same number, which CEL's `string()` spells `"1000000"` and `"1e+06"`; `string(R.attr.flag ? 1000000 : 0)` used to cast the int. A ternary with an `int()` arm fixes its other arm as an int and still translates.

- **Breaking:** `in` against a list literal holding a column compares each element under each column's own null convention, as `==` does, and raises `Cerbos::ActiveRecord::UnsupportedOperatorError` when the needle and a member column are under different conventions ([#574](https://github.com/cerbos/query-plan-adapters/issues/574))

  `a in [b]` added a both-NULL branch from the call's convention, never either column's declaration, and wrapped an `:explicit` needle in an `IS NOT NULL` guard meant for a list of constants. So two `:explicit` NULLs did not match, `!(a in [b])` returned that row and missed a value beside a NULL, and two `:omitted` NULLs matched under the call's default `:explicit`. A NULL `:omitted` column now makes the whole membership UNKNOWN, so `a in [b, 2]` no longer grants `a = 2` when `b` is missing.

- `value in R.attr.<relation>` compares an `:explicit` value against the related rows' member column under that declaration, whatever the call's `null_attribute_representation` says ([#591](https://github.com/cerbos/query-plan-adapters/issues/591))

  The both-NULL branch came from the call's convention, so under a call-level `:omitted` a NULL `:explicit` value never matched a NULL member, and `!(value in R.attr.<relation>)` returned that row though the PDP denies it.

### Removed

- Support for Ruby 3.2 ([#508](https://github.com/cerbos/query-plan-adapters/pull/508))

[Unreleased]: https://github.com/cerbos/query-plan-adapters/commits/main/activerecord
