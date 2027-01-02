# Changelog

## Unreleased

### Performance

- Wide Boolean plans and list comparisons now use Polars' row-wise reductions so the expression
  tree no longer grows one level deeper for every rule or list element.
- An operator nested in another no longer multiplies the expression at each level; the rows are
  unchanged. An operator reads each operand's value and its error, and stated the operand at every
  read: four nested int `%` serialised to 95 MB, and are now 76 KB. A nested operand is stated once,
  as a struct field the operator reads by name, and `exists_one`, `filter` and `map` state their
  body once. An `in` over a list column whose needle holds another such `in` still triples per
  level, down from six times.

### Added

- First release: `get_filter(plan, schema, attr_map)` translates a Cerbos query plan into one Polars
  expression for `DataFrame.filter` and `LazyFrame.filter`, eager or on the streaming engine. Every
  shape it cannot translate exactly raises `UnsupportedPlanError`. Needs Python 3.11+ and
  Polars 2.2+.
- `lowerAscii()` on a string and `getFullYear()` of a timestamp translate: the planner-operator
  list the adapter checks a plan against did not name them, so both raised `UnsupportedPlanError`.
- `"key" in m` over a struct column translates as `has(m.key)`, and `== null` / `!= null` on a
  `Datetime` column translate instead of raising `UnsupportedPlanError`.
- `timestamp()` over a millisecond or microsecond `Datetime` column, and a timestamp literal outside
  1677 to 2262, translate exactly instead of raising `UnsupportedPlanError`.
- `timestamp()` over a string column translates instead of raising `UnsupportedPlanError`: the
  string is read as Go's `time.Parse(time.RFC3339, s)` reads it, and one it rejects is an error.
- Hierarchies split on different delimiters are compared, and `hierarchy()` of a list literal of
  strings, such as `hierarchy(["projects", R.id])`, translates, instead of raising
  `UnsupportedPlanError`.
- A list indexed by a ternary over whole numbers, such as `[1, 2][R.attr.flag ? 1 : 0]`, translates,
  and one indexed by a fractional constant (`R.attr.tags[0.5]`) is the error CEL raises, instead of
  raising `UnsupportedPlanError`.

### Fixed

- A timestamp literal Go parses and the adapter did not (a one-digit hour, a comma before the
  fraction, more than nine fraction digits, a zone of `+24:00`) is no longer an error on every row,
  and one written in non-ASCII digits, which Go rejects, now is.

- A `Float32` column compared with a constant a float does not hold exactly, such as
  `R.attr.score > 0.1`, raises `UnsupportedPlanError`: an application reading the column as text
  sends the PDP `0.1`, which the filter's widened `0.10000000149011612` exceeds. Arithmetic and
  `string()` over one raise too.
- A `Date` column is read as its `YYYY-MM-DD` string, and a column of a type with no CEL reading
  (`Object`, `Binary`, `Time`, `Duration`) raises `UnsupportedPlanError` as soon as a plan reads it.
- A lambda body testing a resource column against a literal list, such as
  `R.attr.tags.all(t, R.attr.aString in ["a", "b"])`, no longer fails the query with a Polars
  `ShapeError` on a row whose list is empty.
- A lambda body testing whether a resource column contains the element, such as
  `R.attr.tags.exists(t, R.attr.aString.contains(t.name))`, no longer fails the query with a Polars
  `ShapeError` when a row with an empty list has a null column.
- An int beside a whole constant of 2^53 or more, such as `int(R.attr.aString) == 9007199254740992`,
  raises `UnsupportedPlanError`: the plan carries numbers as doubles, which cannot hold the int
  literal the policy wrote. A constant past int64 raised Polars' `InvalidOperationError` before.
- A timestamp shifted by a duration past what a nanosecond `Datetime` holds (after 2262 or before
  1677), such as `timestamp(R.attr.createdAt) + duration("2562047h")`, compares exactly instead of
  failing the query with Polars' `InvalidOperationError`.
- **Breaking:** a field read from a list column outside a macro, such as
  `R.attr.categories.name == "x"`, raises `UnsupportedPlanError` instead of `KeyError`.
