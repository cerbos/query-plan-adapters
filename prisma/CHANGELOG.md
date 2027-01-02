# Changelog

## Unreleased

- Performance: a ternary whose condition is itself a ternary (`((a ? b : c) ? d : e) ? f : g`) no longer multiplies the `where` filter by four at every level of nesting. Five levels were more bound parameters than SQLite accepts and eight were a 3.7 MB filter; eight are now 6 kB, and the size grows polynomially with the depth. Every ternary's filter is also about a quarter smaller. The rows returned are unchanged.

- A mapped list compared with a string, number or boolean literal (`R.attr.tagNames == "public"`, `R.attr.aNumberList < 3.0`) is now settled as CEL decides it, `==` false, `!=` true and an ordering an error, where it was refused with `UnsupportedQueryPlanError`. A list reached through a to-one relation is still refused.

- `b in [true, null]` over a boolean expression `b` (a comparison, `&&`, `||`, a macro) is now translated as `b`, and `b in [false, ...]` as `!b`, where the membership was refused. `size()` of a number or boolean column as the member is settled as CEL's error.

- Fixed: `hasIntersection`, `hasAny`, `hasAll` and `in` reading a string, number or boolean column through a to-one relation as their list (`R.attr.parent.name.hasAny(["a"])`, `"a" in R.attr.parent.name`) were translated as an equality on that column, which returned rows the PDP denies: CEL has no such overload and raises an error on every row. They are now settled as that error.

- More CEL type errors are settled as the error decides the row, where they were refused with `UnsupportedQueryPlanError`: `hasIntersection` (and `hasAny`, `hasAll`) with a scalar column or a string or map literal on either side, `in` over a scalar column, and a comparison over arithmetic CEL has no overload for (`R.attr.aString * 0.0 == 0.0`, `R.attr.aBool + R.attr.n == 6.0`, `null + "x"`) or over a ternary whose condition is not a boolean.

- `dyn(x)` left in a plan is now read as `x`, its value in CEL, where the operator was refused with `UnsupportedQueryPlanError`.

- A field that is not a boolean read where CEL needs one (`R.attr.aString || R.attr.n == 5`, `!R.attr.aNumber`, a list, `R.attr.aNumber ? a : b`) is CEL's type error on every row. It is now settled as that error decides the row wherever the enclosing `!`, `&&`, `||`, `exists` and `all` fix it, like any other no-overload call, where it was refused with `UnsupportedQueryPlanError`. It is still refused elsewhere (a ternary's branch, an operand of `==`).

- Arithmetic nested on one number column with constants (`R.attr.n - 3.0 - 2.0 > 0.0`, `(R.attr.n + 1.0) * 2.0 > 11.0`) is now solved for the column like a single step, where it was refused with `UnsupportedQueryPlanError`.

- An ordering of an `Int` column against a number outside the 32-bit range (`R.attr.n < 3000000000`) is now translated as the ordering against the end of that range, which decides the same rows, where it was refused. `==`, `!=` and `in` against such a number are still refused.

## v8.0.0

- **Breaking:** `queryPlanToPrisma` now throws `TypeError` for a call-level `nullAttributeRepresentation` other than `"omitted"` or `"explicit"`, even on unconditional plans.

- Fixed: with `datamodel`, an enum field was left unmapped, so its filter named the attribute's path and Prisma rejected the query. It now maps to its column, and a literal outside the enum's members is settled as matching no row instead of bound. An enum column is translated only in `==`, `!=` and `in` against literals; anything else is refused with `UnsupportedQueryPlanError`.

- Fixed: on a PostgreSQL `@db.Uuid` column, a literal that is not a UUID (a principal id such as `"svc-reports"`) failed the whole query, and an upper-case UUID matched rows the PDP denies. Any literal that is not a lower-case, hyphenated UUID is now settled as matching no row. A uuid column is translated only in `==`, `!=` and `in` against literals.

- **Breaking:** with `datamodel`, a column whose type the adapter does not translate exactly is refused with `UnsupportedQueryPlanError` wherever a plan reads it: `Decimal`, `BigInt`, `Bytes` and `Json`, and any `@db` store type other than the defaults, `Text`, `VarChar`, the MySQL text types, `Uuid`, and millisecond timestamps. `@db.Char` padded strings, `@db.Citext` folded case, `@db.Real` single precision and `@db.Date` each returned rows the PDP denies; a `Decimal` compared with a string (`price == "1.5"`) matched. A datamodel written by an earlier `cerbos-prisma-datamodel` records no store types, so every column is refused until it is regenerated.

- `MapperConfig` gains `enumValues` and `nativeType`, which state an enum's members and a column's `@db` store type without `datamodel` (or override it), with the same effect.

## v7.0.0

- **Breaking:** the `@prisma/client` peer range is `^6.0.0 || ^7.0.0`; Prisma 5 is dropped. No CI job ran it, and on 5.0.0 a negated `startsWith` or `endsWith` through a to-one relation whose leaf is missing returns rows the PDP denies. CI now also runs 6.0.0 and 7.0.0, the lowest versions the range admits.

- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.

- Fixed an over-grant: an `Int` column `in` a list holding a fraction (`aNumber in [2.5, 5.0]`) matched the truncated value, because Prisma binds list members to the column type. Each fractional member is now an exact bracket that no integer satisfies.

- Fixed an over-grant: a lambda body that reads an enclosing element or a column of the row (`categories.exists(c, c.subCategories.exists(s, c.name == "x"))`) read that field from the iterated element. Such a reference is now refused with `UnsupportedQueryPlanError` unless the existing hoisting rewrites move it out of the lambda; before, the shapes it did not move either over-granted or failed in Prisma.

- **Breaking:** a field read through a to-many relation outside a macro (`categories.name == "x"`, or a to-many relation mapped as a dotted object such as `mainCategory.name`) is now refused with `UnsupportedQueryPlanError`. CEL raises on a field of a list, while a relation filter matched any related row, so `!(mainCategory.name == "x")` returned rows the PDP denies.

- **Breaking:** comparing a list, a map or a to-one relation with a scalar (`aNumberList == 1`, `parent != "x"`, `tagNames in ["a"]`) is now refused with `UnsupportedQueryPlanError`. CEL compares the whole value, so `!=` holds and an ordering raises, while a relation filter compared each related row; negated forms over-granted.

- **Breaking:** comparing a `dateTime` column with a string (`createdAt == "2024-01-01T00:00:00Z"`, `createdAt < "2025"`) is now refused with `UnsupportedQueryPlanError`. CEL compares the RFC 3339 string the PDP received, whose spelling the column does not keep. Wrap the attribute in `timestamp()`.

- **Breaking:** a string literal holding a NUL character is now refused with `UnsupportedQueryPlanError`. PostgreSQL rejects it in a text parameter and fails the whole query.

- **Breaking:** `size(x)` compared with a whole number at or past 2^53 is now refused with `UnsupportedQueryPlanError`, as `int()` comparisons are.

- Fixed an over-grant: `x in []` rendered as Prisma's constant false, so its negation returned rows whose column is NULL, which CEL denies. It is now a contradiction on the column itself, typed by the mapped `valueType`; a column with no `valueType` outside a relation is refused with `UnsupportedQueryPlanError`.

- Fixed an over-grant: `has()` on an attribute with no mapping (`has(R.attr.foo)`) matched every row under `nullAttributeRepresentation: "explicit"`. It is now refused with `UnsupportedQueryPlanError`.

- `int(x) == k` (and `!=`) with `|k|` at or past 2^53 is now refused with `UnsupportedQueryPlanError`: the plan carries every number as a double, so the int literal the policy wrote is not known. Before, `int(x) == 9007199254740993` matched 9007199254740992.

## v6.0.2

### Changed

- Translating `exists_one` and size comparisons over filtered literal lists counts each value in one pass, reducing translation time for large principal lists.

## v6.0.1

### Fixed

- `hasOnly`, `hasAll` with a literal receiver, and `all()` over a relation list read through a required column (`["finance"].hasAll(mainCategory.subNames)`) no longer fail with Prisma's "Argument `not` is missing": a column that is `NOT NULL` in the schema, or declared `nullable: false` in a relation's `fields`, gets no `not: null` guard.
- Membership in two or more booleans over a Boolean column (`aBoolList.hasOnly([true, false])`) no longer fails with Prisma's "Unknown argument `in`": it is an OR of equalities.

## v6.0.0

### Added

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.

### Fixed

- A principal attribute the planner leaves unresolved (`request.principal.attr.context` compared with a field in a ternary branch) throws `UnsupportedQueryPlanError`. It was rendered as a field reference that Prisma rejected.

### Fixed over-grants

- **Breaking:** `string(x) == "0"` or `== "-0"` over a number column throws `UnsupportedQueryPlanError`. It became `x = 0` or `x = -0`, which matches both 0.0 and -0.0 in every store, though CEL renders them as "0" and "-0", so one of them was allowed against the PDP.
- A negated macro over an `all` whose body nests another macro (`!categories.exists(c, c.subCategories.all(s, s.labels.exists(l, l.name == "gold")))`, `!categories.all(c, c.subCategories.exists(...))`) read an element whose nested macro errors (a label missing `name`) as false and allowed the row. The PDP denies it, and so does the adapter now.
- `!=` against arithmetic over a to-one relation's field (`parent.aNumber - 0.5 != 2.5`) negated the relation filter as a whole, so it allowed every row with no parent. The negation now applies inside the relation, and a row with no parent is denied as the PDP denies it.

### Breaking

- New mapper option `int32`, read from the schema when `datamodel` is passed: it declares a column a Prisma `Int`. A numeric constant outside the 32-bit range against such a column (`R.attr.count < 3000000000`, or `R.attr.count - 45.0 <= 2147483647.0` solved to `count <= 2147483692`) is refused with `UnsupportedQueryPlanError`. PostgreSQL rejected the bound parameter and failed the query; SQLite and MySQL answered it, and with `datamodel` passed they now refuse it too.

## v5.2.1

### Fixed over-grants

- MySQL with `HIGH_NOT_PRECEDENCE` in `sql_mode`: Prisma renders a negated single condition as `NOT x < ?`, which that mode parses as `(NOT x) < ?`, and does the same inside `every` and `isNot`. The adapter now negates a single condition `x` as `AND: [x, x]`, which Prisma renders in parentheses (#758).
- `all` over a boolean list with a bare element in condition position (`flags.all(b, b)`) treated a null element as false. It is a CEL error, so the row is now denied (#759).

### Fixed under-grants

- A negated membership test over a `filter` that reads an outer attribute (`!("public" in tags.filter(t, t.startsWith("p") && R.attr.flag))`) denied rows the PDP allows (#759).

### Other changes

- An operator Cerbos plans do not contain is refused with `UnsupportedQueryPlanError` before any rewrite runs, and so is a collection macro whose second operand is not a lambda (#756).
- The package no longer ships the test suites or the conformance harness (#751).
