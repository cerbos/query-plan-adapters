# Changelog

## Unreleased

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
