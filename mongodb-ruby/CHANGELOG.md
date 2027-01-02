# Changelog

## Unreleased

- Performance: the filter no longer multiplies in size with each level of nesting. A `filter()` or
  `map()` over the result of another (`R.attr.xs.filter(x, x > 0).filter(y, y < 9)`) or inside
  another's body, a `&&` or `||` nested in one that is compared as a value
  (`(R.attr.a || (R.attr.b && R.attr.c)) == R.attr.flag`), and a macro over a literal list of more
  than 10 elements nested in another were each written out two to eleven times per level: four
  chained `filter()` calls gave a 513 KB filter, now 19 KB. The documents returned are unchanged.

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` between two lists neither of which is
  a literal (`R.attr.tags.hasAll(R.attr.required)`, `[R.attr.owner, "x"].hasOnly(R.attr.names)`),
  which were refused.
- Translates `lowerAscii()` as `$toLower` on a string, and `getFullYear()` of a timestamp as
  `$year` in UTC; both were refused.
- Translates the deprecated `has_intersection` spelling as `hasIntersection`, and `dyn()` around a
  list as the list. A list where CEL needs a boolean (`dyn(R.attr.tags.filter(...)) || ...`) and
  `hasIntersection` against a map are CEL errors: they now match no document under either
  polarity instead of being refused.
- Translates `==` and `!=` between a map constant and a field that declares a scalar `value_type`
  inside an expression (a ternary branch, a negated conjunction): the field never equals a map,
  as the filter form already answered. It was refused there.
- Fixed an over-grant: `hasIntersection` between a scalar field of an embedded to-one subdocument
  and a list (`hasIntersection(R.attr.parent.aString, ["one"])`) returned the documents whose field
  is in the list, where CEL has no such overload and the PDP denies them. It now matches nothing
  under either polarity.
- Fixed an under-grant: a negated `in` of a list reached through a relation against a constant list
  of scalars (`!(R.attr.mainCategory.subNames in ["x", "y"])`) matched nothing, where CEL finds no
  list in a list of scalars and the PDP allows every document whose relation is present.
- Added `value_type: :object_id` for a `BSON::ObjectId` field or an array of them. A constant that
  is an ObjectId's lower-case hex is sent as a `BSON::ObjectId`, any other constant equals no stored
  id, and an expression reads the field as its hex string. The README quick start now declares it:
  the mapping it showed before returned every document for `!=` and a negated `in` on an ObjectId
  `owner_id`.
- Fixed over-grants on ObjectId fields mapped with a `value_parser`: a field compared with a string
  field (`R.attr.owner != R.attr.ownerName`) or inside a ternary compared an ObjectId with a string,
  `hasIntersection` did not apply the parser, and a parser that accepted upper-case hex matched the
  stored id.
- **Breaking:** a field with a `value_parser` and no `value_type: :object_id` is refused inside an
  expression and as the receiver of `contains`, `startsWith`, `endsWith`, `matches` or a hierarchy
  function. These read the stored value, which the parser's constants may not compare with.
- **Breaking:** requires Ruby 3.3 or newer. Ruby 3.2 reached end of life in April 2026. CI now also
  runs Ruby 4.0.
- Fixes over-grants found by property-based fuzzing:
  - A field with no `value_type` or `value_parser` compared with a constant (`==`, `!=`, `in`,
    an ordering) matched an array stored there by any element. CEL compares the list whole, so
    `R.attr.list == 1` and `R.attr.list < 3` allowed documents the PDP denies. Such a comparison
    now also checks the field is not an array; declare `value_type` to keep the filter as it was.
  - A to-one relation compared with `null` (`R.attr.parent == null`, `in [null]`) matched
    documents with no related document, where CEL raises a missing-attribute error and denies.
    It now matches nothing, and `!= null` and `!= "x"` require the related document.
  - A to-many relation, or its projected field, compared with a scalar (`R.attr.tagNames ==
    "a"`) matched any element; it is now refused.
  - An int literal of 2^53 or more beside a CEL int (`int(R.attr.x) == 9007199254740993`,
    `size(...)`, `%`, int arithmetic) is now refused: the plan carries every number as a double,
    which cannot hold that int exactly, so the comparison could match the neighbouring value.
  - A field read through a to-many relation by a to-one path (`R.attr.mainCategory.name`,
    `R.attr.categories.name`) matched any element, and a negation matched rows with no related
    document. **Breaking:** it is now refused; map the path itself, or a relation declared with
    `requires_parent`.
  - A ternary whose condition `&&`s or `||`s a missing nullable attribute (`(R.attr.scope == "a"
    && R.attr.aBool) ? 1 : 2`) read the missing attribute as false and took the other branch.
- Fixes under-grants: a ternary required the attributes of the branch it did not select, and a
  `filter()` or `map()` value required every attribute its body reads even over an empty list.
- **Breaking:** refuses `size()` of a timestamp attribute (CEL measures the string sent, which a
  stored Date discards). A list index past int32 is an error on every document instead of a
  failed query.
- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
