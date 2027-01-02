# Changelog

## Unreleased

- Performance: the filter no longer multiplies in size with each level of nesting. A `filter()` or `map()` over the result of another (`R.attr.xs.filter(x, x > 0).filter(y, y < 9)`) or inside another's body, a `&&` or `||` nested in one that is compared as a value (`(R.attr.a || (R.attr.b && R.attr.c)) == R.attr.flag`), and a macro over a literal list of more than 10 elements nested in another were each written out two to eleven times per level: four chained `filter()` calls gave a 513 KB filter, now 19 KB. The documents returned are unchanged.

- Shapes that threw `UnsupportedQueryPlanError` now translate: `hasAll`, `hasAny`, `hasOnly` and `hasExactly` between two lists of the document (`R.attr.tagNames.hasAll(R.attr.labels)`); the deprecated `has_intersection` spelling; a `dyn()` wrapper, read as its operand; `matches` with a word boundary (`\b`, `\B`), a leading `(?s)`, or a quantified anchor (`^*`); and `hasIntersection` with a constant that is not a list, or `filter()`/`map()` over a constant list where CEL needs a boolean, which are CEL errors and match nothing under either polarity.

- Fixed an over-grant: `hasIntersection` between a scalar field of an embedded to-one subdocument and a list (`hasIntersection(R.attr.parent.aString, ["one"])`) returned the documents whose field is in the list, where CEL has no such overload and the PDP denies them. It now matches nothing under either polarity.

- Fixed an over-grant: `isSubset` against a list read per document (`isSubset(R.attr.tagNames, [R.attr.nickname, "other"])`, `R.attr.tagNames.isSubset(R.attr.parent.names)`) returned the documents whose first list is empty where the second cannot be evaluated: a missing attribute in the constructed list, an absent parent or list. CEL evaluates both lists and the PDP denies those documents. The two lists are now compared whole in one `$expr`, and the shape is refused inside a collection predicate.

- Fixed an under-grant: a negated `in` of a list reached through a relation against a constant list of scalars (`!(R.attr.mainCategory.subNames in ["x", "y"])`) matched nothing, where CEL finds no list in a list of scalars and the PDP allows every document whose relation is present.

- **Breaking:** under `nullAttributeRepresentation: "omitted"` (the default), a computed value compared with `null` (`R.attr.a + R.attr.b == null`, `(R.attr.flag ? R.attr.owner : "x") == null`) is refused like every other null operand; it returned a filter before.

## v6.0.0

- Added `valueType: "objectId"`, read from the schema for `ObjectId` paths and arrays of them. A constant that is not an ObjectId's lower-case hex equals no stored id, and an expression reads the field as its hex string.

- Fixed over-grants on `ObjectId` fields: `!(P.id in R.attr.members)` returned every document without a `valueParser`, a field compared with a string field (`R.attr.owner != R.attr.ownerName`) or inside a ternary returned documents even with one, and an upper-case hex constant matched the stored id. A principal id that is not an ObjectId no longer fails the whole query with a `CastError`.

- **Breaking:** a field with a `valueParser` and no `valueType: "objectId"` is refused inside an expression (a comparison with another field, a ternary, arithmetic) and as the receiver of `contains`, `startsWith`, `endsWith`, `matches` or a hierarchy function. These read the stored value, which the parser's constants may not compare with.

- **Breaking:** with `schema`, a path stored as a type the adapter does not recognise (`Buffer`, `Decimal128`, `UUID`, `BigInt`, or an array of one) is refused when the plan reads it, unless its mapper entry declares a `valueType` or `valueParser`. An unknown `valueType` in a mapper entry throws `TypeError`. `Double` and `Int32` paths are now read as `number`.

- **Breaking:** `queryPlanToMongoose` now throws `TypeError` for a call-level `nullAttributeRepresentation` other than `"omitted"` or `"explicit"`, even on unconditional plans.

## v5.0.0

- Fixed an over-grant: `!has(R.attr.parent.inner)` returned documents with no `parent`, which the PDP denies because `has()` selects through the missing parent. The negation now requires the enclosing to-one relation.

- Fixed under-grants: a variable read only in a ternary branch, or only in a macro body inside a comparison (`size(R.attr.tags.filter(t, R.attr.scope >= "")) < 5`), was required non-null or its to-one parent present for every document. It is now required only where the branch is selected, and a macro body over an empty list needs nothing.

- Fixed over-grants: MongoDB query operators match an array by any element, where CEL compares a list whole. A field with no declared `valueType` or `valueParser` compared with a scalar by `==`, `in` or an ordering (`R.attr.aNumberList == 1.0`) now excludes stored arrays. A to-one relation compared with a scalar (`R.attr.parent == null`, `R.attr.peer in ["x", null]`) now matches nothing, and `!=` matches only where the relation is stored.

- Fixed an over-grant: an operand of `&&` or `||` evaluated inside an expression (such as a ternary condition) read a missing nullable attribute or an absent to-one parent as a value, so `((R.attr.scope == "a" && R.attr.aBool) ? 1 : 2) == 2` returned documents with no `scope`. Such an operand is now an error there, as in CEL.

- Fixed an over-grant: `list.except([R.attr.parent.aString]) == []` was rewritten to a per-element membership, which never evaluated the second list over an empty first one. The rewrite now applies only when that list is a constant.

- **Breaking:** refuses a whole-number constant at or past 2^53 beside an int (`int()`, `size()`, `%` or arithmetic over one). The plan carries every number as a double, so `int(R.attr.x) != 9007199254740993` arrived as `9007199254740992` and granted a document holding that value. A large double compared with a double attribute still translates.

- **Breaking:** refuses a to-many relation compared with a scalar (`R.attr.tagNames == "public"`), which matched any element, and a to-one path stored through a to-many relation read inside an expression (`R.attr.mainCategory.name != R.attr.aString`), which read as the list of every element's field. Both over-granted.

- A list index constant past int32 (`R.attr.tagNames[2147483648] >= "a"`) no longer aborts the query in MongoDB; it is out of range on every document, as in CEL.

- Under `nullAttributeRepresentation: "omitted"`, refuses a plan with a `null` literal anywhere under a ternary, as it already refuses a `null` comparison operand elsewhere. Ternary branches lower to an aggregation expression that has no null guard.

- Fixed an under-grant: a field with no declared `valueType` compared by `!=` with a scalar (`R.attr.aBoolList != true`) now matches a stored array, which CEL never equals to a scalar.

- **Breaking:** refuses a field read through a to-many relation outside a macro (`R.attr.categories.name == "x"`), which MongoDB matched by any element where CEL raises; `size()` of a `dateTime` field, which CEL measures as the string the attribute was sent as; and a `map()` projection that does not read the element.

- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.

## v4.2.1

- Skips a full scan of the plan for null literals when translating with `nullAttributeRepresentation: "explicit"`.

## v4.2.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
## v4.1.2

### Fixed over-grants

- `matches()` on a number or boolean field has no CEL overload, so it errors and is false either way. It used to be lowered to `$regex`, so the negation `!x.matches(...)` returned rows the PDP denies (#755).

### Fixed under-grants

- `&&` and `||` used as a value (`(name && flag) == false`) required every operand to be a boolean. They now follow CEL's absorption: `&&` is false once any operand is false, and `||` is true once any is true, whatever the others raise (#759).

### Other changes

- An operator Cerbos plans do not contain is refused with `UnsupportedQueryPlanError` before translation (#756).
- The package no longer ships the test suites or the conformance harness (#751).
