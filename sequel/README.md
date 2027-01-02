# Cerbos Sequel Query Plan Adapter

> [!WARNING]
> **A work-in-progress prototype. Do not use this to enforce access control in a live system.**
>
> - **Not released.** No version of this gem is on RubyGems. Version `0.1.0` is a placeholder.
> - **No real-world use.** Nobody runs this in production. Every result below comes from the
>   test corpus in this repository, and a corpus is not a deployment: it cannot find the shapes
>   of policy, schema and mapping that real applications have and this one has never seen.
> - **The interface can change without warning.** Method names, arguments and the shapes that
>   the adapter accepts or refuses can all still change, and there is no deprecation cycle
>   until a first release.
> - **The mapping is yours to get right.** The conformance results below prove the
>   *translation*. They cannot prove that your attribute map points at the rows your
>   application put into the Cerbos attributes — see [Mapping hazards](#mapping-hazards). A
>   mistake there is an authorization bug that no test in this repository can see.
>
> Read it, try it, and report what breaks. Do not put it in front of your data yet.

An adapter that changes a [Cerbos](https://cerbos.dev) query plan (`PlanResources`) into a
filtered [Sequel](https://sequel.jeremyevans.net) `Dataset`. Thus the database applies the
authorization rules from your Cerbos policies, and your application code does not.

The result is a usual dataset of your model. Thus you can add filters, an order, pagination
and eager loading to it:

```ruby
documents = Cerbos::Sequel.query_plan_to_dataset(
  plan: plan, model: Document, attributes: MAPPING
)

documents.where(archived: false).order(:created_at).limit(20).all
```

## The adapter is fail-closed

If the adapter cannot translate a shape of plan correctly, it **raises an error**. It does not
give a filter that is only approximately correct. This is the primary guarantee of the adapter.
An incorrect filter is an authorization bug, because it gives rows that the PDP denies. An
error is a bug report.

The adapter never changes an operator into a weaker operator. It never changes `exists_one`
into `exists`. If it cannot escape a `LIKE` needle, it never lets the wildcards stay.

### Conformance contract

`spec/conformance_spec.rb` replays every plan recorded in
[`../conformance/golden/`](../conformance/README.md), for both pinned PDPs, against the corpus
rows and compares the ids with the ones `check()` allowed. It needs no PDP. Each plan reaches the
adapter through the Cerbos Ruby SDK: `Cerbos::Client#plan_resources` calls an in-process gRPC
stub (`spec/support/stub_pdp.rb`) that answers with the recorded plan, so the adapter receives
the SDK's output types (a Symbol kind, and every number as a Float), not the JSON on disk. It runs
on SQLite, PostgreSQL and MySQL, and every store gives the same results. On the current PDP (Cerbos 0.58.0),
cases that return exactly the allowed rows, out of every golden case in the tier:

| Tier | Passed / total |
| --- | --- |
| core | 44 / 45 |
| extended | 117 / 124 |
| adversarial | 674 / 790 |

Every other case is refused with a `Cerbos::Sequel::Error`, which the harness asserts.
[`conformance-ledger.json`](conformance-ledger.json) gives the reason for each. None is a known
wrong result. A case whose golden file records a `plannerDivergence` for the PDP is skipped,
because the plan and `check()` disagree and no adapter can pass it: on 0.58.0 those are three
extended cases and four adversarial cases. In `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated` the plan
drops the int type of the literal in `R.attr.x + 1`, while `check()` has no double + int overload
and denies every row: write `1.0`. In `type-mismatch/in/number-field-in-scalar-principal` and
`type-mismatch/in/string-field-in-dyn-string` the planner rewrites `in` over a scalar container
to `==`, which `check()` refuses as a type error
([#596](https://github.com/cerbos/query-plan-adapters/issues/596)). In the three `composition/*`
cases a DENY condition reads an
attribute one row lacks, which the plan and `check()` treat differently
([#530](https://github.com/cerbos/query-plan-adapters/issues/530)).

Some shapes that are CEL errors on every row are translated rather than refused, as SQL
UNKNOWN, which denies under both polarities exactly as the error does:

- `size()`, `contains`, `startsWith` or `endsWith` over a number or a boolean (a numeric or
  boolean column, a computed number or boolean, or a constant). CEL has no such overload, so
  the declared type decides the error, whatever the row holds.
- A collection where a boolean belongs: `filter()`, `map()` or a mapped association as a
  condition, a conjunct or the operand of `!`. CEL's logical operators take only a boolean.
- An `int()` result beside an attribute, a double or a string, and `%` over an attribute. CEL
  has no overload mixing an int with anything else and no `%` over doubles, and every number in
  a request attribute is a double.

Map literals (`{"a": 1}`) and nested lists are held as constants and compared by CEL
equality without reaching SQL: a scalar column never equals one (FALSE, or UNKNOWN where the
attribute is missing), a list or map needle is never a member of a mapped association, and
`exists`/`all` over a list of maps read each map's fields (`t.name`), a missing key being UNKNOWN.

`size()` of `filter()` over a list of constants, `size()` of `except()` (an association's
members, or constants, minus a list), and `in` over `map()` of a list of constants are
translated element by element; an element's error makes the whole list UNKNOWN, as it does in
CEL.

`exists`, `all` and `exists_one` over an association look for an element whose body errors with a
second subquery. A body that compares only columns the schema reports `allow_null: false` with
constants cannot error, and is a plain `EXISTS`, `NOT EXISTS` or count.

`intersect`, `except` and `isSubset` over an association of scalar members become `EXISTS` and
`COUNT` subqueries, held until `size()` or a comparison with `[]` gives them a meaning that needs
no element order. `in` over a list built with `+`, over a ternary's list arms, or over `filter()`
or `map()` of an association tests each part. A map literal indexed by a string attribute is a
`CASE` with no `ELSE`, so a missing key is UNKNOWN. A duration (`timeSince()`,
`timestamp(x) + duration(...)`) moves onto the constant side, as `x < now - d`, with the
translation's clock read once per plan. `upperAscii()` and `lowerAscii()` replace each ASCII
letter on its own, since SQL `UPPER` and `LOWER` also fold `é`. `timestamp(x).getFullYear()` is
the year of a datetime column that holds UTC.

A `timestamp()` literal finer than a microsecond, which the planner folds `now()` into, is moved
to the microsecond next to it on the side the comparison needs (`x < t` is `x < ceil(t)`,
`x <= t` is `x <= floor(t)`), since no supported store keeps a finer instant; `==` with it is
false for every stored value.

`int()` over a string column casts only a string spelled as CEL reads one (an optional sign and
ASCII digits, within int64), checked in SQL without the store's own lenient parse, and is
UNKNOWN for every other string, where CEL raises.

`matches()` is parsed by the adapter, never handed to the store (no store's regex dialect is
RE2, CEL's engine), and lowered only when what it matches can be said with the exact string
predicates: a finite set of literals under its anchors (`^ab$` is `=`, `^h` is `startsWith`,
`e$` is `endsWith`, `\d` is `contains` any digit), every character from a small set
(`^[ab@#]+$`, through `REPLACE`), or a prefix and a suffix around a run of `.`, which excludes a
newline (`^a.*b$`). A top-level alternation is the OR of its branches; `(?i)` folds case as RE2
does, including `k` to KELVIN SIGN and `s` to LONG S. A pattern RE2 rejects (a lookahead, `a**`,
a backreference) is an error in CEL, so it is UNKNOWN. The lowering is drizzle's.

`+`, `-` and `*` over one division that may be NaN or an Infinity move into the branches the
division leaves: a finite branch computes in SQL, a non-finite constant in Ruby with IEEE-754,
and NaN beside a number column is NaN wherever the column is present and UNKNOWN where it is
missing. The comparison around the result then resolves each branch.

`int()` over a double column truncates toward zero on every dialect (SQLite's `CAST` to
`INTEGER`, `TRUNC` on PostgreSQL, `TRUNCATE` on MySQL, then an exact `CAST`), inside a `CASE`
that is NULL outside CEL's range `(-2^63, 2^63)` and for a NaN, where CEL raises.

The refusals fall into a few mechanisms:

| Shape | Why the adapter raises an error |
| --- | --- |
| A division whose denominator is a second column | IEEE-754 keeps the sign of a zero, and `2.0 / -0.0` is -Infinity while `2.0 / 0.0` is +Infinity. SQL cannot tell `-0.0` from `0.0`. A division of a value by itself stays safe, and so does a constant denominator. |
| Arithmetic between two divisions that can give NaN or Infinity, or an Infinity beside a column | SQL has no NaN and no signed Infinity to carry, and a column's stored value might be the opposite Infinity. |
| `int()` beside, or `%` over, an operand whose CEL type the plan does not settle (a ternary of whole constants) | The plan carries `2` and `2.0` as the same number, so whether CEL raises cannot be known. |
| `matches()` with a pattern outside the lowered forms below (a negated class, `\b`, a flag other than a leading `(?i)`, more than 256 literals), or over anything but a string column | No store's regex dialect is RE2, so a pattern is never handed to the store. |
| `list[i]`, a two-variable comprehension (`exists(i, v, ...)`) or a whole list compared with `==`, over an association mapped without `order_field`; a two-variable comprehension over a map | An association's rows have no order without an `ORDER BY` the plan does not carry, and SQL cannot list a row's columns as map keys. |
| `double()` or `timestamp()` over a text column; `int()` over a decimal column | CEL reads the WHOLE string or makes an error, but SQL reads the digits at the front. A decimal's attribute is the double nearest it, which can truncate to a different whole number. |
| `getFullYear()` with a time zone argument, over a zoned column (PostgreSQL `timestamp with time zone`, MySQL `TIMESTAMP`), or when `database_timezone` is not UTC | The year CEL reads is the instant's year in UTC, and the column's would follow the session's or the database's zone. |
| `string()` over a ternary of whole constants, or a double compared with `"0"`/`"-0"` | The plan carries `1000000` and `1000000.0` as the same number, which CEL spells differently; SQL cannot tell `-0.0` from `0.0`. |
| `has()` over a collection association, or over a chain through one | CEL always holds a list, empty or not, but nothing says the caller sends one for every row, so a presence test over it has no SQL form. |
| A list difference compared as a whole or over an association of unknown member type, a map attribute's keys, a map literal holding a column | None has a scalar SQL form. |
| Two raw temporal columns | CEL compares RFC-3339 spellings without `timestamp()`. |

The adapter also raises an error for a plan whose `and` or `or` carries no operands, and for any
operator that carries the wrong number of operands. The planner does not make those shapes, but
this adapter accepts a plan from any source, and a plan that lost or gained an operand must not
become a wider filter.

### Mapping hazards

The table above is about the **plan**. The other half of the contract is the **mapping**:

> The rows that a subquery of the adapter sees must be the same rows that your application put
> into the resource attributes.

When the two differ, the filter gives rows that the PDP denies and no action in the corpus can
see it ([#314](https://github.com/cerbos/query-plan-adapters/issues/314)). This adapter builds
each subquery from the association reflection, so it can see most of these hazards and refuses
them:

| Hazard | Position | Mechanism to check |
| --- | --- | --- |
| A filtered association | **Rejected** | `conditions:`, a block, a custom `dataset:` or `limit:` on the association. The adapter cannot put those onto the alias that it makes for the correlated subquery. |
| A target model over a filtered dataset | **Rejected** | `Sequel::Model(DB[:tags].where(visible: true))`. Every read of the application applies the filter and the subquery would not. |
| Subtype discrimination | **Rejected** | The `single_table_inheritance` plugin filters the dataset of a subclass on its key column, so an association that points at a subclass is refused by the same check. An association that points at the base class is permitted. |
| A to-one association used as a collection | **Rejected** | `one_to_one`. Nothing makes the database keep one row. Map a to-one association as a field path with dots. |
| A `one_through_one` in a field path | **Rejected** | Nothing makes the join table hold one row per owner, so a scalar subquery through it could read any of several. |
| A composite association key | **Rejected** | The adapter builds one equality for the correlated subquery and refuses the association instead of joining on the first column only. |
| An absent to-one parent | **Proved by the corpus** | Write a path such as `R.attr.parent.children` as a NESTED `association` mapping. See [A chain through a parent](#a-chain-through-a-parent). The `relation/*/…to-one-chain` cases hold it under every polarity. |

### The NULL convention of the caller

There are two ways to send a NULL column to Cerbos, and the query plan looks the same for both.
You must tell the adapter which one your application uses.

| `null_attribute_representation:` | What your application sends for a NULL column | `R.attr.x == null` |
| --- | --- | --- |
| `:explicit` | An attribute whose value is null | Cerbos gives true, and `IS NULL` agrees |
| `:omitted` (the default) | No attribute at all | CEL raises a missing-attribute error, and Cerbos denies the row |

`:omitted` is the default because it fails closed when the guess is wrong. If you send NULL
columns as explicit nulls, pass `null_attribute_representation: :explicit`.

Under `:omitted` a NULL column is a missing attribute, which CEL answers with an error, and a
present column is never null. So `==` and `!=` between a field attribute and `null` are rendered
UNKNOWN for a NULL column, which stays UNKNOWN under any `not` above it:

```
eq(col, null)  ->  CASE WHEN col IS NULL THEN NULL ELSE FALSE END
ne(col, null)  ->  CASE WHEN col IS NULL THEN NULL ELSE TRUE END
```

This holds for a column reached through a to-one path such as `parent.tag`, where an absent parent
is NULL too. Every other null constant is refused under `:omitted`: a null in an `in` or
`hasIntersection` list, and a null given to an operator override of `eq` or `ne`, since the
override would receive it. See [#302](https://github.com/cerbos/query-plan-adapters/issues/302)
and [#551](https://github.com/cerbos/query-plan-adapters/issues/551).

`null_attribute_representation:` is the fallback for the whole call. Declare the convention on
each attribute that can be NULL, with `null_representation:` on the mapping:

```ruby
MAPPING = {
  "request.resource.attr.owner" => Cerbos::Sequel.field("owner", null_representation: :explicit),
  "request.resource.attr.tag" => Cerbos::Sequel.field("tag", null_representation: :omitted),
  "request.resource.attr.title" => Cerbos::Sequel.field("title")  # NOT NULL: declares nothing
}
```

A declaration of `:explicit` changes only `eq`, `ne` and `in`, the operators that CEL
calculates to a definite boolean over a null value:

```
eq(col, c)     ->  col IS NOT NULL AND col = c
ne(col, c)     ->  NOT (col IS NOT NULL AND col = c)
in(col, [cs])  ->  col IS NOT NULL AND col IN (cs)
eq(a, b)       ->  (a IS NULL AND b IS NULL) OR (a IS NOT NULL AND b IS NOT NULL AND a = b)
```

Two columns may mix the conventions. The side that does not declare `:explicit` is a missing
attribute when NULL, so the comparison is UNKNOWN there, and the explicit side answers its null
definitely wherever the other side is present:

```
eq(e, o)  ->  CASE WHEN o IS NULL THEN NULL ELSE (e IS NOT NULL AND e = o) END
ne(e, o)  ->  CASE WHEN o IS NULL THEN NULL ELSE NOT (e IS NOT NULL AND e = o) END
```
Refer to [#308](https://github.com/cerbos/query-plan-adapters/issues/308) and
[ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md).

> [!WARNING]
> **On Cerbos 0.56.0 and earlier, do not guard with `has()`: write `R.attr.x != null`.** An
> attribute the plan request omits is unknown to those planners, which assume the data layer
> supplies it, so they fold `has(R.attr.x)` to true: alone it plans as `ALWAYS_ALLOWED`, and
> `has(R.attr.x) && R.attr.y > 0` plans as `R.attr.y > 0`, which never excludes a row missing `x`.
> From 0.57.0 the planner keeps `has(R.attr.x)` in the plan, and the adapter translates it from
> `x`'s null convention or refuses it: under `:omitted` a row has `x` when its value is not null,
> under `:explicit` every row has it, and a to-one association mapped with
> `Cerbos::Sequel.association` is present when its row exists. Through a to-one path such as
> `parent.x`, a row with no parent is UNKNOWN, as CEL's missing-path error is. The planner still
> drops a `has(R.attr.x)` that only guards an access to `x`, as in
> `has(R.attr.x) && R.attr.x == "a"`, because that access already denies a row without `x`.

### Collations

CEL compares strings byte for byte and orders them by code point. The adapter does not trust the
column's collation for that:

- **MySQL:** every string literal is written as `(CONVERT('…' USING utf8mb4) COLLATE
  utf8mb4_0900_bin)`, and a string column compared with another column is read under the same
  collation, so `==`, `in`, `contains`, `startsWith`, `endsWith` and ordering are byte-exact and
  NO PAD even under the default `utf8mb4_0900_ai_ci`, on the columns or on the connection
  ([#474](https://github.com/cerbos/query-plan-adapters/issues/474)). String columns must use the
  `utf8mb4` character set, and a comparison over a column whose own collation differs cannot use
  that column's index.
- **PostgreSQL:** equality is exact under any deterministic collation and is left alone. Every
  ordering over a string runs under `COLLATE "C"`, since a linguistic collation such as
  `en_US.UTF-8` sorts `"One"` after `"a"`
  ([#489](https://github.com/cerbos/query-plan-adapters/issues/489)). Avoid nondeterministic ICU
  collations and `citext`.
- **SQLite:** set `PRAGMA case_sensitive_like = ON`. The default `BINARY` collation orders by code
  point.

### Timestamps are compared in the database timezone

The adapter reads each `timestamp()` literal as a UTC `Time`, and Sequel converts it into
`Sequel.database_timezone` when it writes the SQL. Set that to the zone your columns hold — on
SQLite a datetime is text, and a literal in another zone compares as the wrong instant.

On MySQL, declare timestamp columns `datetime(6)` and connect with `fractional_seconds: true`.
Without that option Sequel's MySQL adapter drops the fraction of every Time it writes, so a row
0.123456 seconds past a policy's literal is stored on it and matches. The adapter refuses a
literal with a fraction on such a connection, and reads `now()` to the second.

The conformance harness replays the corpus on SQLite, PostgreSQL (initialised under ICU's `en-US`)
and MySQL (the default `utf8mb4_0900_ai_ci` on the columns and the connection,
`fractional_seconds: true`). The contract
suite runs on SQLite only.

## Requirements

- Ruby 3.3 or a later version
- Sequel 5.69 or a later 5.x (CI tests 5.69 and the newest release). 5.69 is the first release with the trilogy adapter, the MySQL driver the conformance harness runs on
- On MySQL, 8.0.14 or a later version: a macro or int arithmetic nested in another reads its
  value through a derived table that refers to the outer row (see "Nesting does not multiply the
  SQL")
- Cerbos after v0.40
- The official [Cerbos Ruby SDK](https://github.com/cerbos/cerbos-sdk-ruby)
  (the [`cerbos`](https://rubygems.org/gems/cerbos) gem)

This gem has no runtime dependency on `cerbos`: that SDK uses gRPC, and a dependency on it
would install a native `grpc` build in applications that speak to the PDP with REST. The
`plan:` parameter accepts a `Cerbos::Output::PlanResources` directly, the JSON of a
`PlanResources` response after a parse, or any object that has `kind` and `condition`.

## Installation

```bash
bundle add cerbos-sequel cerbos
```

## Usage

```ruby
require "cerbos"
require "cerbos/sequel"

cerbos = Cerbos::Client.new("localhost:3593", tls: false)

plan = cerbos.plan_resources(
  principal: {id: "user@example.com", roles: ["USER"]},
  resource: {kind: "document"},
  action: "view"
)

MAPPING = {
  "request.resource.attr.ownerId" => Cerbos::Sequel.field("owner_id"),
  "request.resource.attr.status" => Cerbos::Sequel.field("status"),
  "request.resource.attr.department" => Cerbos::Sequel.field("owner.department"),
  "request.resource.attr.tags" => Cerbos::Sequel.association(
    :tags,
    member_field: "name",
    fields: {"name" => Cerbos::Sequel.field("name")}
  )
}

documents = Cerbos::Sequel.query_plan_to_dataset(
  plan: plan, model: Document, attributes: MAPPING
)
```

Inside `Cerbos`, the constant `Sequel` is this adapter. Write `::Sequel` for the library in code
that is nested in a `Cerbos` module.

`model:` is a `Sequel::Model` subclass, or a dataset of one such as
`Document.where(tenant_id: tenant)`; the filter is then added to that dataset. The associations
and the column types are read from the model, so a plain `DB[:documents]` is refused.

For a runnable application that uses the published gem, refer to [`example/`](example/).

| Kind of plan | Result |
| --- | --- |
| `KIND_ALWAYS_ALLOWED` | the dataset, unfiltered |
| `KIND_ALWAYS_DENIED` | `dataset.where(false)`, which selects no row and still composes |
| `KIND_CONDITIONAL` | `dataset.where(<the condition after the translation>)` |

### The attribute map

The map must contain each plan variable. If it does not, the translation raises an error. The
adapter does not select a column from the name of an attribute.

#### `field` for scalar columns

```ruby
Cerbos::Sequel.field("status")            # a column on the model
Cerbos::Sequel.field("owner.department")  # through a many_to_one or a one_to_one
```

A path with dots goes through to-one associations, and each hop must be to-one. The adapter
makes a **correlated scalar subquery** for it, so the path cannot increase the number of rows
in the result. A hop that does not exist gives NULL, the comparison is UNKNOWN, and the row
stays out of the result — as it does in Cerbos, which denies a missing path.

The column must hold the value the application sends to Cerbos, in a type the adapter compares
as CEL does. Mapping anything else raises `UnmappedAttributeError` when a plan reads it:

- a column the table does not have;
- a column under the `enum` plugin, which stores an integer where the application sends the name,
  or under `serialization` (and so `column_encryption`), which stores the encoded form;
- a single-precision float: PostgreSQL `real`, a MySQL `FLOAT`, or a declared `float(p)` up to 24
  on SQLite. The database compares its binary value, which a constant such as `0.1` does not
  match where the application reads `0.1`. Use a double or a decimal;
- any type outside string, integer, float, decimal, boolean, date, time and timestamp, PostgreSQL
  `uuid`, enum and `char(n)`, and a MySQL `ENUM`.

A PostgreSQL `uuid`, enum, `char(n)` or any `date` column is compared as the text the application
sends: a lower-case uuid, the enum's label, the value with its padding, `YYYY-MM-DD`. Equality
with a canonical uuid or date still compares the column itself, so its index serves the query.

The primary key is its own plan variable, so map it by name if a policy reads `R.id`:

```ruby
"request.resource.id" => Cerbos::Sequel.field("id")
```

#### `association` for collections

```ruby
Cerbos::Sequel.association(
  :tags,
  member_field: "name",
  fields: {"name" => Cerbos::Sequel.field("name")}
)
```

- `association` names a `one_to_many` or a `many_to_many`. A `many_to_many` becomes its join
  table and its target in one correlated subquery.
- `member_field` replaces the element when the policy uses the collection as a list of simple
  values. Thus `"urgent" in R.attr.tags` compares with `tag.name`.
- `fields` maps the member names in the bodies of the lambdas, and an entry can be another
  `association`. This is how the adapter resolves a chain with more than one hop.
- `order_field` names the member column whose ascending order is the order of the elements,
  with one value for each row of an owner: `Cerbos::Sequel.association(:tags, member_field:
  "name", order_field: "position")`. With it `R.attr.tags[0]`, `R.attr.tags[0].name`,
  `R.attr.tags == ["a", "b"]` and the two-variable macros (`tags.exists(i, t, ...)`) are
  translated: the element at a position is a scalar subquery (`ORDER BY` the column,
  `LIMIT 1 OFFSET` the position), and every operator over it is UNKNOWN where the position is
  past the end, as CEL's out-of-range error denies the row. A negative or fractional position is
  that error on every row. Without `order_field` those shapes are refused. Two rows of one owner
  with the same order value have no defined order, so keep the column unique for each owner.

Each subquery gets new table aliases. Thus a macro on an association inside another macro on
the same association correlates to the outer row.

#### A chain through a parent

A path that the policy writes with dots, such as `R.attr.mainCategory.subCategories`, is mapped
from its START, with each step after it in `fields`:

```ruby
"request.resource.attr.mainCategory" => Cerbos::Sequel.association(:categories, fields: {
  "subCategories" => Cerbos::Sequel.association(:sub_categories, fields: {
    "name" => Cerbos::Sequel.field("name")
  }),
  "subNames" => Cerbos::Sequel.association(:sub_categories, member_field: "name")
})
```

CEL cannot read a field from a list, so every step before the last one is a to-ONE parent. When
that parent is absent, your application sends no attribute, and Cerbos denies the row. A
subquery cannot tell an absent parent from a parent with no children, so the adapter requires
the parent hops to exist and a row without a parent stays out of the result under **both**
polarities. An association that you map directly keeps the usual meaning of an empty
collection: `!R.attr.tags.exists(...)` over zero tags is still TRUE.

#### A macro over a principal attribute

When a collection is a principal attribute, the planner sends the list itself. The adapter
evaluates the body of the lambda one time for each element and joins the results with OR for
`exists`, or with AND for `all`. You need no mapping for such a collection.

#### `operator_overrides` for translations that are specific to your schema

```ruby
Cerbos::Sequel.query_plan_to_dataset(
  plan: plan, model: Document, attributes: MAPPING,
  operator_overrides: {
    "matches" => ->(column, pattern) { Sequel.like(column, Regexp.new(pattern)) }
  }
)
```

The adapter gives the operands to an override after it resolves them, and the override gives a
Sequel expression. You cannot override the structural operators: `and`, `or`, `not`, `if`,
`lambda` and the collection macros.

## How the adapter keeps the three-valued logic

CEL denies a resource if the evaluation of its condition makes an error. The UNKNOWN value of
SQL has the same behaviour: a predicate does not select it, and the negation of that predicate
does not select it. The translation keeps UNKNOWN and does not change it into a boolean:

- **A ternary becomes a `CASE` whose `ELSE` is `NULL`.** If the condition is UNKNOWN, the `CASE`
  gives NULL, and the row stays out of the result under a `NOT` too. It is written
  `CASE (NOT c) WHEN FALSE THEN a WHEN TRUE THEN b ELSE NULL END`, which holds the condition once.
- **A collection macro becomes a `CASE` expression and not only an `EXISTS` subquery**, with a
  guard for an element whose body made an error that matches what each CEL quantifier does with
  one.

### Nesting does not multiply the SQL

A macro asks more than one question of each element: whether its body is TRUE, and whether it is
UNKNOWN. Each question is a subquery that holds the body, so a body that is itself a macro would
double at every level. The SQL grows linearly with the nesting instead:

- **A macro, `!`, `&&` or `||` directly inside a macro** is not embedded as its `CASE`. The outer
  macro reads from it the one condition each subquery needs (is TRUE, is FALSE, is not TRUE, is
  not FALSE), and each of those is built from one such condition of the level below.
  `R.attr.categories.exists(c, c.subCategories.exists(s, s.labels.exists(l, l.name == "gold")))`
  has two subqueries over `labels`, at any depth.
- **Any other body that holds a macro**, such as a ternary or a comparison over one, and every
  such body of `exists_one` and of a counted `filter()`, is written once as a column of a derived
  table, and aggregates read that column:
  `(SELECT CASE WHEN count(CASE WHEN element THEN 1 END) > 0 THEN TRUE WHEN count(*) >
  count(element) THEN NULL ELSE FALSE END FROM (SELECT <body> AS element FROM tags WHERE ...) AS
  cerbos_elements_1)`.
- **Int arithmetic over an operand that is itself guarded arithmetic, a cast or a count** reads
  that operand as a column of a derived table too, because the overflow guard and the arithmetic
  each need it.

A derived table there refers to the row of the query around it, which MySQL accepts from 8.0.14.

On MySQL a condition of one of those subqueries that itself holds a subquery is written as
`CASE WHEN <condition> THEN TRUE ELSE FALSE END`. MySQL would otherwise turn the nested `EXISTS`
into semi joins and materialise the product of every level's table, which took 77 s at six
levels over an 18-row table; as a value it stays a subquery that stops at the first match.
- **A negation is an explicit `NOT`.** The adapter builds its nodes with their constructors and
  never with Sequel's `~`, which rewrites `NOT (a = b)` into `a != b` and pushes `NOT` through De
  Morgan. Both rewrites are sound, but the explicit form keeps the SQL in the shape of the plan.

## Development

Everything runs in Docker; you do not need Ruby locally, and no suite needs a PDP.

```bash
./scripts/test.sh                                   # all suites
./scripts/test.sh spec/conformance_spec.rb          # the conformance harness alone
ADAPTER_TEST_DB=postgres ./scripts/test.sh spec/conformance_spec.rb   # on PostgreSQL (or mysql)
RUBY_VERSION=3.3 SEQUEL_VERSION="= 5.69.0" ./scripts/test.sh
./scripts/lint.sh                                   # standardrb
```

The `tests` service mounts the repository root, because the suites read `../conformance/`.
`ADAPTER_TEST_DB` picks the store: `sqlite` (the default, in memory), `postgres` or `mysql`, which
`scripts/test.sh` starts from `docker-compose.yaml` with the images pinned in
[`POSTGRES_IMAGE`](POSTGRES_IMAGE) and [`MYSQL_IMAGE`](MYSQL_IMAGE). Any other value fails.

| Suite | What it covers |
| --- | --- |
| `spec/conformance_spec.rb` | The conformance harness: every golden plan of both pinned PDPs, against the corpus rows, on the store `ADAPTER_TEST_DB` names. |
| `spec/adapter_contract_spec.rb` | What a **caller** supplies and the corpus therefore cannot vary: the mapper forms, a `many_to_many`, operator overrides, the per-call NULL convention, the four transports a plan can arrive over, and the association shapes the adapter refuses to guess at. SQLite only. |

The translator is the ActiveRecord one ported onto Sequel's expression constructors. The
collection mapping is `Cerbos::Sequel.association` (Sequel's word), and a `many_to_many` is opened
into its join table and its target in one correlated subquery, a model shape the corpus has no
spelling for, so `spec/adapter_contract_spec.rb` proves it. Inside `module Cerbos`, `Sequel` is the
adapter; the library is `::Sequel`. The MySQL driver is `trilogy`: set the collation with
`collation_connection`, never `SET NAMES ... COLLATE`, which crashes that driver. CI runs the corpus
on all three stores under Sequel 5.69 and the newest 5.x.

The example application in [`example/`](example/) runs the shared demo domain. Start it with
`../demo/scripts/run-example.sh sequel` — see [example/README.md](example/README.md).
