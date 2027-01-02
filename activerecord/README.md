# Cerbos ActiveRecord Query Plan Adapter

> [!WARNING]
> **A work-in-progress prototype. Do not use this to enforce access control in a live system.**
>
> - **Not released.** No version of this gem is on RubyGems. Version `0.1.0` is a placeholder.
> - **No real-world use.** Nobody runs this in production. Every result below comes from the
>   test corpus in this repository, and a corpus cannot find the shapes of policy, schema and
>   mapping that real applications have and this one has never seen.
> - **The interface can change without warning.** Method names, arguments and the shapes the
>   adapter accepts or refuses can all change, with no deprecation cycle before a first release.
> - **The mapping is yours to get right.** The conformance results prove the *translation*. They
>   cannot prove that your attribute map points at the rows your application put into the Cerbos
>   attributes — see [Mapping hazards](#mapping-hazards). A mistake there is an authorization bug
>   that no test in this repository can see.
>
> Read it, try it, and report what breaks. Do not put it in front of your data yet.

Translates a [Cerbos](https://cerbos.dev) query plan (`PlanResources`) into an
`ActiveRecord::Relation`, so the database applies your Cerbos policies. The result is an ordinary
relation: add scopes, ordering, pagination and eager loading as usual.

The adapter is **fail-closed**: a plan shape it cannot translate exactly raises a
`Cerbos::ActiveRecord::Error`. It never emits an approximate filter, never weakens an operator
(`exists_one` never becomes `exists`), and never lets an unescaped `LIKE` wildcard through.

## Install

The gem is not on RubyGems yet. Install it from this repository:

```ruby
# Gemfile
gem "cerbos" # the official Cerbos Ruby SDK
gem "cerbos-activerecord",
  git: "https://github.com/cerbos/query-plan-adapters.git",
  glob: "activerecord/*.gemspec"
```

Requirements:

- Ruby 3.3+
- ActiveRecord `>= 7.1, < 9.0` (CI tests 7.1 and 8.1)
- Cerbos PDP after v0.40
- The [Cerbos Ruby SDK](https://github.com/cerbos/cerbos-sdk-ruby) (`cerbos` gem) is the expected
  client but not a runtime dependency, because it pulls in a native `grpc` build. `plan:` also
  accepts a parsed `PlanResources` JSON Hash (from the REST API or a cache), or any object with
  `kind` and `condition`.

## Quick start

```ruby
require "cerbos"
require "cerbos/active_record"

cerbos = Cerbos::Client.new("localhost:3593", tls: false)

plan = cerbos.plan_resources(
  principal: {id: "user@example.com", roles: ["USER"]},
  resource: {kind: "document"},
  action: "view"
)

MAPPING = {
  "request.resource.attr.ownerId" => Cerbos::ActiveRecord.field("owner_id"),
  "request.resource.attr.status" => Cerbos::ActiveRecord.field("status"),
  "request.resource.attr.department" => Cerbos::ActiveRecord.field("owner.department"),
  "request.resource.attr.tags" => Cerbos::ActiveRecord.relation(
    :tags, member_field: "name", fields: {"name" => Cerbos::ActiveRecord.field("name")}
  )
}

begin
  documents = Cerbos::ActiveRecord.query_plan_to_relation(
    plan: plan, model: Document, attributes: MAPPING
  )
rescue Cerbos::ActiveRecord::Error => e
  # The plan has a shape the adapter cannot translate exactly. Deny, and report it.
  warn "Cerbos plan not translatable: #{e.message}"
  documents = Document.none
end

documents.where(archived: false).order(:created_at).limit(20)
```

You do not need to branch on the plan kind — every kind becomes a relation:

| Plan kind | Result |
| --- | --- |
| `KIND_ALWAYS_ALLOWED` | `model.all` |
| `KIND_ALWAYS_DENIED` | `model.none` |
| `KIND_CONDITIONAL` | `model.where(<translated condition>)` |

If you want to skip the database on a denial, check `plan.kind == :KIND_ALWAYS_DENIED` (the SDK
returns a symbol) before translating.

Errors, all subclasses of `Cerbos::ActiveRecord::Error`:

| Error | Raised when |
| --- | --- |
| `UnmappedAttributeError` | A plan variable is missing from the map, or used where its mapping cannot go (e.g. a relation where a column is needed) |
| `UnsupportedOperatorError` | An operator or operand shape has no exact SQL translation |
| `InvalidPlanError` | The plan is malformed, or holds a literal the adapter cannot represent (a hierarchy delimiter that is not a string) |
| `UnsupportedAssociationError` | An attribute maps to an association the adapter cannot turn into a correlated subquery |
| `UnsupportedDatabaseError` | The model's connection is not SQLite, PostgreSQL, MySQL 8.0 or later, or MariaDB 11.4.5 or later (SQL Server and Oracle are refused) |

## Mapping attributes

Every plan variable must be in the map, or translation raises. The adapter never guesses a column
from an attribute name. The key is the plan variable; the value describes where it lives on your
model, so policy names and column names are independent.

### `field` for scalar columns

```ruby
Cerbos::ActiveRecord.field("status")                 # a column on the model
Cerbos::ActiveRecord.field("owner.department")       # through belongs_to / has_one
Cerbos::ActiveRecord.field("parent.inner.a_string")  # several hops, each to-one
```

- A dotted path becomes a correlated scalar subquery, so it cannot multiply rows. A collection
  association anywhere in the path raises.
- A missing hop gives NULL, so the row is excluded — matching Cerbos, which denies on the missing
  path. This holds under `:explicit` too: a NULL column of a parent that exists is a null value,
  while a parent that does not exist denies the row under both polarities. An application that
  sends `null` for a field whose parent is missing gets fewer rows than `check()` allows for it,
  never more.
- The column must hold the value the application sends to Cerbos. An `enum` stores an integer
  where the application sends the name, a `serialize` or `encrypts` attribute stores its
  encoded form, and an `attribute` declaration replaces the type the column is read as, so
  mapping one raises `UnmappedAttributeError`, as a column the table does not have does. This
  applies to a relation's `member_field` and `fields` too.
- The column type must be one the adapter compares as CEL does: string, text, integer, float,
  decimal, boolean, date and the timestamp types, plus PostgreSQL `uuid`, enum and `char(n)`.
  Any other type raises `UnmappedAttributeError` when a plan reads it. A PostgreSQL `uuid`,
  enum, `char(n)` or any `date` column is compared as the text the application sends: a
  lower-case uuid, the enum's label, the value with its padding, `YYYY-MM-DD`. Equality with a
  canonical uuid or date still compares the column itself, so its index serves the query.
- A single-precision float column raises: PostgreSQL `real`, a MySQL `FLOAT` (which a bare Rails
  `t.float` creates there), or a declared `float(p)` up to 24 on SQLite. The database compares
  its binary value, which a constant such as `0.1` does not match where the application reads
  `0.1`. Use a double (`t.float limit: 53`) or a decimal.
- `R.id` is its own plan variable. Map it if a policy reads it:
  `"request.resource.id" => Cerbos::ActiveRecord.field("id")`.
- `null_representation:` — see [Declare the convention on the attribute](#declare-the-convention-on-the-attribute).

### `relation` for collections

```ruby
Cerbos::ActiveRecord.relation(
  :tags,
  member_field: "name",
  fields: {"name" => Cerbos::ActiveRecord.field("name"),
           "id" => Cerbos::ActiveRecord.field("id")}
)
```

- `member_field` is the column compared when the policy treats the collection as a list of
  values: `"urgent" in R.attr.tags` compares `tag.name`.
- `fields` maps member names used inside macro bodies: `R.attr.tags.exists(t, t.name == "x")`.
  An entry can itself be a `relation`, for multi-hop chains:
- `order_field` names the column whose ascending order is the list's element order. Without it
  a relation has no order, and every shape that reads one raises: `R.attr.tags[0]`,
  `R.attr.tags == ["a", "b"]`, `R.attr.tags.map(t, t.id) == [...]`, and a two-variable macro
  (`R.attr.tags.exists(i, t, ...)`). With it, `tags[0]` is the row at `OFFSET 0` of the
  subquery ordered by that column, `tags[0].name` reads a `fields` column of that row, and
  the comparison around the element is `UNKNOWN` where the position is past the end, as CEL's
  out-of-range error is, so `!(tags[1] == "x")` returns no one-element row. A negative or
  fractional position is that error on every row. Two rows with the same order value have no
  defined order, as they have none in the application's list.

```ruby
"request.resource.attr.categories" => Cerbos::ActiveRecord.relation(:categories, fields: {
  "subCategories" => Cerbos::ActiveRecord.relation(:sub_categories, fields: {
    "name" => Cerbos::ActiveRecord.field("name")
  })
})
```

A `has_many :through` is allowed and is expanded into joins inside **one** correlated subquery, so
`size(R.attr.categories.subCategories)` counts the final rows per resource. Each subquery gets
fresh aliases, so nested macros over the same association correlate correctly.

### A chain through a parent

For a dotted policy path such as `R.attr.mainCategory.subCategories`, map the **start** of the
path and nest each later step in `fields`:

```ruby
"request.resource.attr.mainCategory" => Cerbos::ActiveRecord.relation(:categories, fields: {
  "subCategories" => Cerbos::ActiveRecord.relation(:sub_categories, fields: {
    "name" => Cerbos::ActiveRecord.field("name")
  }),
  "subNames" => Cerbos::ActiveRecord.relation(:sub_categories, member_field: "name")
})
```

**Do not map the full path onto one flat `has_many :through`.** The joins are the same, but only
the nested form tells the adapter which hops are to-one parents. When a parent is absent, Cerbos
denies the row (missing path), while a subquery sees "no children" — so `all(...)`,
`!exists(...)` and `size(...) == 0` would read TRUE and return denied rows. With the nested form
the adapter requires the parent hops to exist. A directly mapped relation keeps the normal
empty-collection meaning (`!R.attr.tags.exists(...)` over zero tags is TRUE).

### Principal-attribute collections need no mapping

When a macro iterates a principal attribute, the plan carries the values, so
`P.attr.teams.exists(t, R.attr.owner == t)` becomes `owner = 'team-a' OR owner = 'team-b' ...`
(AND for `all`).

### Associations the adapter refuses

These raise `UnsupportedAssociationError`, because the association returns different rows from
the ones a subquery would read:

| Shape | Why |
| --- | --- |
| Polymorphic `belongs_to` | The target table is unknown until a row is read |
| Association with a scope (including the outer association of a `through:` chain) | The scope's conditions cannot be applied to the subquery's alias |
| Target model with a `default_scope` | Rows the scope hides are absent from the attributes Cerbos evaluates |
| `has_one` used as a collection | Nothing enforces one row; map it as a dotted `field` path instead |
| Association to an STI subclass | It filters on the inheritance column, whose value set depends on which subclasses Ruby has loaded. Point at the base class instead |
| Composite-key association | The correlated subquery joins on one column only |

Map the attribute to a plain, unscoped association, or use an operator override.

## Operator overrides

For a shape your database can express but portable SQL cannot (a dialect regex, JSON containment,
a full-text index), pass a callable. It receives the resolved operands and returns an Arel node:

```ruby
Cerbos::ActiveRecord.query_plan_to_relation(
  plan: plan, model: Document, attributes: MAPPING,
  operator_overrides: {
    "matches" => ->(column, pattern) { column.matches_regexp(pattern) }
  }
)
```

An override replaces the built-in translation for every pattern, including the ones the adapter
lowers itself (see below). Your store's regex dialect is not RE2, so an override like this one
accepts the differences the adapter refuses to.

Structural operators cannot be overridden: `and`, `or`, `not`, `if`, `lambda` and the collection
macros.

## The NULL convention of the caller

Your application can send a NULL column to Cerbos in two ways, and the plan looks identical for
both, so you must tell the adapter which one you use:

| Convention | What you send for a NULL column | `R.attr.x == null` |
| --- | --- | --- |
| `:omitted` (default) | No attribute | Missing-attribute error; Cerbos denies the row |
| `:explicit` | An attribute whose value is null | true in Cerbos; `IS NULL` agrees |

Set the fallback for the whole call with `null_attribute_representation:`. It defaults to
`:omitted`, the convention that fails closed when the guess is wrong; pass `:explicit` if you send
NULL columns as explicit nulls. Under `:omitted` a
NULL column is a missing attribute, which CEL answers with an error, and a present column is never
null. So `==` and `!=` between a field attribute and `null` are rendered UNKNOWN for a NULL column,
which stays UNKNOWN under any `not` above it:

```
eq(col, null)  ->  CASE WHEN col IS NULL THEN NULL ELSE FALSE END
ne(col, null)  ->  CASE WHEN col IS NULL THEN NULL ELSE TRUE END
```

This holds for a column reached through a to-one path such as `parent.tag`, where an absent parent
is NULL too. Every other null constant is refused under `:omitted`: a null in an `in` or
`hasIntersection` list, and a null given to an operator override of `eq` or `ne`, since the
override would receive it:

```ruby
Cerbos::ActiveRecord.query_plan_to_relation(
  plan: plan, model: Document, attributes: MAPPING,
  null_attribute_representation: :omitted # the default, spelled out
)
# => Cerbos::ActiveRecord::UnsupportedOperatorError when the plan holds such a null constant
```

See [#302](https://github.com/cerbos/query-plan-adapters/issues/302) and
[#551](https://github.com/cerbos/query-plan-adapters/issues/551).

### Declare the convention on the attribute

One policy suite can use both conventions, so declare it per nullable attribute:

```ruby
MAPPING = {
  "request.resource.attr.owner" => Cerbos::ActiveRecord.field("owner", null_representation: :explicit),
  "request.resource.attr.tag" => Cerbos::ActiveRecord.field("tag", null_representation: :omitted),
  "request.resource.attr.title" => Cerbos::ActiveRecord.field("title") # NOT NULL: inherits the call's value
}
```

A declaration affects only `eq`, `ne` and `in`, which CEL evaluates to a definite boolean over
null. With `:explicit` they are written so they are never SQL UNKNOWN:

```
eq(col, c)     ->  col IS NOT NULL AND col = c
ne(col, c)     ->  NOT (col IS NOT NULL AND col = c)
in(col, [cs])  ->  col IS NOT NULL AND col IN (cs)
eq(a, b)       ->  (a IS NULL AND b IS NULL) OR (a IS NOT NULL AND b IS NOT NULL AND a = b)
```

An undeclared attribute takes the call's `null_attribute_representation:` in all three, so under
`:explicit` it gets these expansions too
([#592](https://github.com/cerbos/query-plan-adapters/issues/592)). That includes a field of a
relation's struct elements: declare `:omitted` on one your application leaves out of the element
when NULL. Ordering and string operators are unchanged: CEL raises no-overload on a null receiver,
which denies exactly like UNKNOWN.

A column-to-column `eq` or `ne` under mixed conventions answers each side as its convention says:
the `:explicit` side's NULL is a null value, compared definitely, and the other side's NULL is a
missing attribute, which makes the comparison UNKNOWN under both polarities.

```text
ne(e, o)  ->  CASE WHEN o IS NULL THEN NULL ELSE NOT (e IS NOT NULL AND e = o) END
```

See [#308](https://github.com/cerbos/query-plan-adapters/issues/308) and
[ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md).

A list literal holding a column, `a in [b, "x"]`, compares each element as `eq` would, under each
column's own convention (an undeclared column takes the call's): two `:explicit` columns use the
`eq(a, b)` expansion above, an `:explicit` column beside a constant is guarded `IS NOT NULL`, and a
NULL `:omitted` column or computed value (`b + 1`) anywhere in the membership makes the whole
membership UNKNOWN, since CEL fails to build the list. A needle and a member column under different
conventions answer each as its own convention says, as `eq` does
([#574](https://github.com/cerbos/query-plan-adapters/issues/574),
[#592](https://github.com/cerbos/query-plan-adapters/issues/592)).

> [!WARNING]
> **On Cerbos 0.56.0 and earlier, do not guard with `has()`: write `R.attr.x != null`.** An
> attribute the plan request omits is unknown to those planners, which assume the data layer
> supplies it, so they fold `has(R.attr.x)` to true: alone it plans as `ALWAYS_ALLOWED`, and
> `has(R.attr.x) && R.attr.y > 0` plans as `R.attr.y > 0`, which never excludes a row missing `x`.
> From 0.57.0 the planner keeps `has(R.attr.x)` in the plan, and the adapter translates it from
> `x`'s null convention or refuses it: under `omitted` a row has `x` when its value is not null, and
> under `explicit` every row has it. The planner still drops a `has(R.attr.x)` that only guards an
> access to `x`, as in `has(R.attr.x) && R.attr.x == "a"`, because that access already denies a row
> without `x`.

## Collations

CEL compares strings byte for byte and orders them by code point. The adapter does not trust the
column's collation for that:

- **MySQL and MariaDB:** every string literal is quoted as `CONVERT('…' USING utf8mb4) COLLATE
  utf8mb4_0900_bin`, and a `string` or `text` column compared with another column is read under
  the same collation, so `==`, `in`, `contains`, `startsWith`, `endsWith` and ordering are
  byte-exact and NO PAD even under the default `utf8mb4_0900_ai_ci`, on the columns or on the
  connection. String columns must use the `utf8mb4` character set. An `==`, `in` or
  `startsWith` against a literal is also written under the column's own collation, which any
  byte-equal value satisfies, so an index on the column still serves it.
- **PostgreSQL:** equality is exact under any deterministic collation and is left alone. Every
  ordering over a string runs under `COLLATE "C"`, since a linguistic collation such as
  `en_US.UTF-8` sorts `"One"` after `"a"`
  ([#489](https://github.com/cerbos/query-plan-adapters/issues/489)). Avoid nondeterministic ICU
  collations and `citext`.
  MariaDB has `utf8mb4_0900_bin` from 11.4.5, the lowest version the adapter accepts.
- **SQLite:** set `PRAGMA case_sensitive_like = ON`. The default `BINARY` collation orders by code
  point.

On MySQL and MariaDB, `sql_mode` must not include `NO_BACKSLASH_ESCAPES`. Rails quotes a literal
with backslash escapes, which that mode reads as literal backslashes, so a constant in the SQL is no
longer the one in the policy. The conformance harness's `mysql-no-backslash-escapes`
[store variant](../conformance/README.md#store-variants) cannot even create its schema through
Trilogy in that mode.

The conformance suite runs on SQLite, PostgreSQL (initialised under ICU's `en-US`), MySQL and
MariaDB (each on the server's default collation). The other suites run on SQLite.

Any other store raises `UnsupportedDatabaseError` at translation time. SQL Server's and Oracle's
default collations fold case, so string equality would match rows CEL does not, and Oracle stores
`""` as NULL.

## How the adapter keeps the three-valued logic

CEL denies a row whose condition errors (missing attribute, missing field). SQL UNKNOWN behaves
the same — neither a predicate nor its negation selects it — so the translation preserves UNKNOWN
instead of collapsing it to a boolean. You will see this in the SQL:

- A ternary becomes a `CASE` with **no `ELSE`**, so an UNKNOWN condition yields NULL even under a
  `NOT`.
- A CEL error that the declared types decide, whatever the row holds, becomes `NULL`: a string
  function or `size()` over a number or a boolean, a list where a boolean belongs, an `int()`
  beside a non-int. UNKNOWN denies under both polarities as the error does, and any strict
  operator over it (`==`, `in`, `string()`) stays UNKNOWN. A `NULL` from a computed value, which
  CEL never holds as `null`, is read as that error by `== null` and `in [..., null]` too.
- `matches()` is never handed to the store's regex engine, since none is RE2: MySQL's lets `$`
  match before a final newline, and SQLite has none. The adapter parses the pattern and lowers it
  only when its matches are a finite set of literals under its anchors (`=`, or `LIKE` prefix,
  suffix or substring), every character drawn from a small set (`REPLACE` each one away until
  nothing is left), or a prefix and suffix around a run of non-newline characters. `(?i)` folds
  as RE2 does, including KELVIN SIGN and LONG S. A repeated anchor is the anchor, or nothing when
  it may repeat zero times (`^*a$` is `a$`), and an alternative whose anchor has text on the wrong
  side (`a$b`) matches nothing. A pattern RE2 rejects is CEL's error, UNKNOWN.
  Any other pattern raises; use an operator override for it.
- Each collection macro becomes a `CASE` with its own error guard: `exists` ignores errors if any
  element is true, `all` if any element is false, `exists_one` never does. An `exists` or `all`
  inside another macro's body, or as a ternary's condition, is read there as the condition under
  which it is true or false, not as its whole `CASE`, so each level of nesting adds two
  subqueries where embedding the `CASE` would double them.
- `string()` over a boolean — a boolean column, or any comparison, logical operator, `in` or
  string predicate — becomes `CASE WHEN b THEN 'true' WHEN NOT (b) THEN 'false' END`, again with
  no `ELSE`, so a NULL stays NULL (a plain `CAST` gives `"1"` on SQLite and MySQL). Any other
  `string()` is a `CAST` to `TEXT`, or to `CHAR` on MySQL, whose `CAST` accepts no `TEXT`.

## Supported operators

Most of the corpus translates directly: `LIKE … ESCAPE` for string operators, correlated `COUNT`
subqueries for relation sizes and `exists_one`, arithmetic and string length computed in the
database, and plain correlated predicates for model-to-model comparisons. `intersect`, `except`
and `isSubset` over a relation of scalar members become `EXISTS` and `COUNT` subqueries;
`hasIntersection`, `isSubset`, `hasAny`, `hasAll`, `hasOnly` and `hasExactly` between two lists (a
relation of scalar members, a `map()` projection to a scalar, or a list literal that may hold
columns) become nested `EXISTS` subqueries that compare member with member; `size()` counts a
`map()` projection, a list literal and a list built with `+`; a list compared with a scalar is
false under `==`, true under `!=` and an error under an ordering, as CEL decides it; `in` over a
list built with `+`, `filter()` or `map()` tests each part; a duration (`timeSince()`,
`timestamp(x) + duration(...)`) moves onto the constant side, as `x < now - d`;
`timestamp(x).getFullYear()` compared with a whole number becomes the instants that bound the year,
as `x >= <January 1> AND x < <next January 1>`; and `upperAscii()` and `lowerAscii()` replace each
ASCII letter on its own, since SQL `UPPER` and `LOWER` also fold `é`.

Three shapes need a word on how they stay exact:

- **A list read by position** (`order_field`, above): `tags[0]`, `tags == [...]`,
  `tags.map(t, t.id) == [...]`, `tagNames.except([...]) == [...]` and `tags.exists(i, t, ...)`.
  Whole-list equality is the same length and the element at each position equal to the literal's,
  as CEL compares lists: `["public", "public"]` does not match `["public"]`, and
  `["private", "public"]` does not match `["public", "private"]`. A null element equals only a
  `null` in the literal; a literal of another type than the column equals no element.
- **`int()` over a string column.** CEL reads the whole string as Go's `strconv.ParseInt` does,
  or errors: `"+051"` is 51, `"51 "`, `"1e3"` and `"9223372036854775808"` are errors. The cast
  is reached only where the spelling (an optional sign and ASCII digits, nothing else) and the
  magnitude (at most 19 digits, the 19-digit ones at most `2^63 - 1`, or `2^63` with a minus)
  pass, and the `CASE` is `NULL` elsewhere, the error. SQLite and PostgreSQL check the spelling
  with `TRIM`, MySQL with an anchored `REGEXP` (`\A[+-]?[0-9]+\z`). The result is an int, so
  `int(R.attr.s) == 9007199254740992` binds the literal as an integer and `i6`'s `2^53 + 1`
  stays unequal on MySQL, which compares a `BIGINT` with a double literal as doubles.
- **A `now()` literal.** The planner folds `now() - duration("24h")` to an instant with
  nanosecond precision, and ActiveRecord binds a `Time` at microseconds. Every supported store
  keeps at most six fractional digits, so a column's instant is on the microsecond grid, and an
  ordering against the literal is the same ordering against the grid point on the right side
  of it: `col < t` is `col < ceil(t)` and `col <= t` is `col <= floor(t)`. Equality with an
  instant off the grid is false on every row that holds a value, and a missing one stays the
  error.

What raises (the full list, with reasons, is [`conformance-ledger.json`](conformance-ledger.json)):

| Case | Why the adapter raises |
| --- | --- |
| `arithmetic/divide/field-by-field` | Division by another column. The sign of a zero denominator decides ±Infinity, and SQL cannot tell `-0.0` from `0.0`. Dividing a value by itself, or by a constant, is fine. |
| `cast/timestamp/malformed-string` | `timestamp()` on a text column would order by text, not by instant. Map a `datetime` column. |
| `cast/double/malformed-string` | CEL parses the whole string or errors; SQL reads leading digits (`CAST('1junk' AS REAL)` is `1.0` on SQLite), and a double's spellings (`1e3`, `.5`, `Inf`) have no portable check. `int()` over a string column is translated: see below. |
| `collection/exists/map-keys`, `collection/exists/negated-map-keys` | A macro over the to-one `parent` ranges over a map's keys. A to-one association is not a collection, and SQL cannot list which of a row's columns are non-NULL as keys. |
| `collection/exists/two-variable-map-key-and-value` | A two-variable comprehension over a map binds each key beside its value, and SQL cannot list a row's columns as keys. Over a relation with `order_field` the first variable binds the element's position. |
| `cast/string/from-negative-zero-double` | `string()` over a double is compared as the number its literal spells in CEL (`"1e+06"` is `1000000.0`), since SQL spells doubles differently. `"-0"` and `"0"` are refused: SQL cannot tell `-0.0` from `0.0`. |

The adapter also raises on an `and`/`or` with no operands and on any operator with the wrong
number of operands. The planner never emits these, but the adapter accepts plans from any source.

## Conformance contract

`spec/conformance_spec.rb` replays every plan recorded in
[`../conformance/golden/`](../conformance/README.md), for both pinned PDPs, against the corpus
rows and compares the ids with the ones `check()` allowed. It needs no PDP. Each plan reaches the
adapter through the Cerbos Ruby SDK: `Cerbos::Client#plan_resources` calls an in-process gRPC
stub (`spec/support/stub_pdp.rb`) that answers with the recorded plan, so the adapter receives
the SDK's output types (a Symbol kind, and every number as a Float), not the JSON on disk. It
runs on SQLite, PostgreSQL and MySQL, and every store gives the same results. On the current PDP (Cerbos 0.58.0),
cases that return exactly the allowed rows, out of every golden case in the tier:

| Tier | Passed / total |
| --- | --- |
| core | 44 / 45 |
| extended | 117 / 124 |
| adversarial | 705 / 790 |

Every other case is either refused with a `Cerbos::ActiveRecord::Error`, which the harness
asserts, or listed as a known wrong result. [`conformance-ledger.json`](conformance-ledger.json)
gives the reason for each. A case whose golden file records a `plannerDivergence` for the PDP is
skipped, because the plan and `check()` disagree and no adapter can pass it. On 0.58.0 those are
three extended cases and four adversarial cases. In `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated` the
planner drops the int type of the literal in `R.attr.x + 1`, so the plan is the double spelling's, while `check()` has no double + int overload and denies every row; write `1.0`. In `type-mismatch/in/number-field-in-scalar-principal` and
`type-mismatch/in/string-field-in-dyn-string` the planner rewrites `in` over a scalar container to
`==`, which `check()` refuses as a type error
([#596](https://github.com/cerbos/query-plan-adapters/issues/596)). In the other three, all `composition/*`, a DENY condition reads `aNumber`, which j2 lacks: the plan's `not(...)` of it
denies j2, while `check()` receives `aNumber` as absent, treats the erroring DENY as not matching
and lets the ALLOW stand ([#530](https://github.com/cerbos/query-plan-adapters/issues/530)).

## Mapping hazards

The conformance table covers the **plan**. The other half of the contract is the **mapping**:

> The rows that a subquery of the adapter sees must be the same rows that your application put
> into the resource attributes.

If they differ, the filter returns rows the PDP denies, and no corpus case can see it. Each
hazard below was a real over-grant found while building this adapter
([#314](https://github.com/cerbos/query-plan-adapters/issues/314)):

| Hazard | Position | Mechanism to check |
| --- | --- | --- |
| A filtered association | **Rejected** | `has_many …, -> { where(…) }`. The scope cannot be applied to the subquery's alias. `through:` chains are expanded first, so a scope on the outer association is caught too. |
| A default scope on the target model | **Rejected** | `default_scope` on the association's target. The application applies it on every read; the subquery would not. |
| Subtype discrimination | **Rejected** | An association to an STI subclass also filters on the inheritance column, whose value set depends on which subclasses are loaded. Map onto the base class, or use an operator override. |
| A to-one relation used as a collection | **Rejected** | `has_one`. The application reads one row; the subquery would see all of them. Map it as a dotted field path. |
| A composite association key | **Rejected** | The adapter builds a single-column equality and refuses rather than join on the first column only. |
| An absent to-one parent | **Proved by the corpus** | Write `R.attr.parent.children` as a nested `relation` mapping, not one flat `has_many :through`, so the adapter requires the parent hops to exist. See [A chain through a parent](#a-chain-through-a-parent). The `relation/*/…to-one-chain` cases hold it under every polarity. |

Five of the six are rejected because the adapter builds its subquery from the association
reflection and can detect them there.

## Behaviour changes

See [CHANGELOG.md](CHANGELOG.md).

## Example application

[`example/`](example/) runs the shared demo domain against the packed gem:
`../demo/scripts/run-example.sh activerecord` from this directory. See
[example/README.md](example/README.md).

## Development

Everything runs in Docker; you do not need Ruby locally, and no suite needs a PDP.

```bash
./scripts/test.sh                                   # all suites
./scripts/test.sh spec/conformance_spec.rb          # the conformance harness alone
ADAPTER_TEST_DB=postgres ./scripts/test.sh spec/conformance_spec.rb   # on PostgreSQL (or mysql, mariadb)
RUBY_VERSION=3.3 ACTIVERECORD_VERSION=7.1 ./scripts/test.sh
./scripts/lint.sh                                   # RuboCop on Standard, via `rake lint`
./scripts/docs.sh                                   # YARD, failing on a warning or an undocumented object
```

The `tests` service mounts the repository root, because the suites read `../conformance/`.
`ADAPTER_TEST_DB` picks the store: `sqlite` (the default, in memory), `postgres`, `mysql` or
`mariadb`, which `scripts/test.sh` starts from `docker-compose.yaml` with the images pinned in
[`POSTGRES_IMAGE`](POSTGRES_IMAGE), [`MYSQL_IMAGE`](MYSQL_IMAGE) and
[`MARIADB_IMAGE`](MARIADB_IMAGE). Any other value fails.
`ADAPTER_TEST_MARIADB_IMAGE_FILE=MARIADB_NEXT_IMAGE` runs the MariaDB leg on the newest LTS instead.
Specs run in random order; rerun a failure with the seed RSpec prints (`--seed N`).

| Suite | What it covers |
| --- | --- |
| `spec/conformance_spec.rb` | The conformance harness over [`../conformance/`](../conformance/README.md): one mapping, every recorded plan, and the ledger |
| `spec/adapter_contract_spec.rb` | What a caller supplies: mapper forms, operator overrides, the per-call NULL convention, the four plan transports, refused association shapes |
