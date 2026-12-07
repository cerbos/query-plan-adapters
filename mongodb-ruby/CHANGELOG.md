# Changelog

## Unreleased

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
  - A field read through a to-many relation by a to-one path (`R.attr.mainCategory.name`)
    inside an expression compared the list of every element's field; it is now refused there.
- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
