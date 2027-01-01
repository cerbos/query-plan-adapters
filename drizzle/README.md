# Cerbos + Drizzle ORM Adapter

Translates a [Cerbos](https://cerbos.dev) query plan ([PlanResources API](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan))
into a [Drizzle ORM](https://orm.drizzle.team/) `SQL` expression you can pass to `.where()`.

## Install

```bash
npm install @cerbos/orm-drizzle @cerbos/core
npm install @cerbos/grpc   # or @cerbos/http — any Cerbos client that can call planResources
```

- Node 22+
- Peer dependencies: `drizzle-orm` `^0.44.0 || ^0.45.0 || ^1.0.0-rc.5`, `@cerbos/core` `^0.33.0`.
  Install `@cerbos/core` yourself so your Cerbos client and the adapter share one copy of the plan
  types (npm 7+ does this automatically; pnpm and Yarn need it declared).
- CI runs drizzle-orm 0.44.0, the locked 0.45.x, 1.0.0-rc.5 and the newest 1.x prerelease. From
  1.0.0-rc.6 drizzle-orm is ESM-only, which this CommonJS package loads through `require(esm)`:
  Node 22.12 or later.
- The adapter depends on no Cerbos client, so an HTTP application does not pull in gRPC.
- Stores executed in CI: SQLite, PostgreSQL, MySQL 8.0.17+. PlanetScale emits the same SQL as MySQL
  but is **not executed anywhere**, so the conformance contract does not cover it.
- String comparisons run byte-exact whatever the column's collation — see
  [Collations](#collations).

## Quick start

Pass the plan, the resource's table and your drizzle relations. Nothing else is needed while your
Cerbos attribute names are the table's column and relation keys:

```ts
import { GRPC } from "@cerbos/grpc";
import { PlanKind, queryPlanToDrizzle } from "@cerbos/orm-drizzle";
import { and, eq } from "drizzle-orm";
import { db } from "./db";
import { relations } from "./relations"; // defineRelations(...), or your tables + relations()
import { resources } from "./schema";

const cerbos = new GRPC("localhost:3593", { tls: false });

const queryPlan = await cerbos.planResources({
  principal: { id: "user1", roles: ["user"] },
  resource: { kind: "resource" },
  action: "view",
});

const result = queryPlanToDrizzle({ queryPlan, table: resources, schema: relations });

let rows;
switch (result.kind) {
  case PlanKind.ALWAYS_DENIED:
    rows = []; // never run the query
    break;
  case PlanKind.ALWAYS_ALLOWED:
    rows = await db.select().from(resources).where(eq(resources.deleted, false));
    break;
  case PlanKind.CONDITIONAL:
    rows = await db
      .select()
      .from(resources)
      .where(and(eq(resources.deleted, false), result.filter));
    break;
}
```

With `table` and `schema`:

- `request.resource.attr.status` reads `resources.status`, the column keyed `status`.
- `request.resource.attr.owner.email` reads `email` through the relation keyed `owner`: one-or-many,
  the target table and the join columns all come from `relations()` (drizzle 0.44/0.45) or
  `defineRelations()` (drizzle 1.0). A `defineRelations()` relation's `where` narrows the subquery
  exactly as it narrows your own reads.
- `request.resource.id` reads the table's primary key.

`queryPlanToDrizzle` returns `{ kind }`, plus a `filter` (a Drizzle `SQL`) when the kind is
`CONDITIONAL`. Compose `filter` with your own predicates using `and()`. Handle `ALWAYS_DENIED` by
returning nothing: if you turn it into `undefined` and pass it to `and()`, Drizzle drops it and your
query returns rows the PDP denied. Any attribute the plan references that resolves to neither a
mapper entry nor a column or relation of `table` throws.

Add a [`mapper`](#overrides-the-mapper) only for what the schema cannot say: an attribute named
differently from its column, how you send NULL columns to Cerbos, list columns, list order, a
relation's default field, a custom SQL rendering.

## Overrides: the mapper

The mapper maps Cerbos attribute references (`request.resource.attr.*`, `request.principal.attr.*`,
including nested paths such as `request.resource.attr.owner.email`) to Drizzle columns. It is either
an object keyed by reference, or a function `(reference) => MapperEntry | undefined`. An entry wins
over what `table` and `schema` would infer; without `table`, the mapper is the whole mapping.

Each entry is one of:

| Entry | Use |
| --- | --- |
| A Drizzle column | The common case |
| `{ column, ...options }` | A column plus options: `valueType`, `indexable`, `nullAttributeRepresentation` |
| `{ transform }` or a bare function | You build the SQL for each comparison yourself |
| `{ relation: { ... } }` | The attribute lives on a related table |

### Custom transforms

A transform receives `{ operator, value }` (`operator` is one of `eq`, `ne`, `lt`, `le`, `gt`, `ge`,
`in`, `contains`, `startsWith`, `endsWith`) and returns `SQL`:

```ts
import { eq, sql } from "drizzle-orm";

const mapper: Mapper = {
  "request.resource.attr.title": {
    transform: ({ operator, value }) => {
      if (operator !== "eq") throw new Error(`Unsupported operator ${operator}`);
      return eq(sql`lower(${resources.title})`, String(value).toLowerCase());
    },
  },
};
```

A transform mapping cannot be used as a value expression (for example, the other side of a
field-to-field comparison) or with index access; those throw.

### Relations

A relation reached through `table` and `schema` needs no entry. Declare one to add what the schema
cannot say (`field`, `fields`, `position`, `subqueryFilter`, a NULL convention on a field), naming the
relation and leaving the rest to the schema:

- `name` reads the relation of that name on the source table: `one` or `many`, the target table
  and the join columns. A `defineRelations()` relation's `where` becomes its `subqueryFilter`,
  unless you declare one.
- `table` alone reads the single foreign key between the source table and `table`. A foreign key
  on the source is to-one; one on the target is to-one when its column is unique, else to-many.

```ts
queryPlanToDrizzle({
  queryPlan,
  table: resources,
  schema: relations,
  mapper: {
    "request.resource.attr.owner": { relation: { name: "owner", fields: { mail: owners.email } } },
    "request.resource.attr.tagNames": { relation: { table: resourceTags, field: resourceTags.name } },
  },
});
```

A nested relation's source is its parent's table, and a path segment not in `fields` reads the
related table's column, or relation, of that name. A field of a to-many relation is read only inside the
`exists()` or `all()` that iterates it: outside one, CEL reads it from a list, which is an error, and
the adapter throws. An inferred to-one whose target column carries no
unique constraint, a composite key, an unknown name, several candidate foreign keys, a
`defineRelations()` relation `through` a junction table and one filtered on its source side each
throw: declare those in full.

#### Declaring a relation in full

`type` (`"one"` or `"many"`), `table`, `sourceColumn` and `targetColumn` together need no schema and
override anything inferred:

```ts
const mapper: Mapper = {
  "request.resource.attr.tags": {
    relation: {
      type: "many",
      table: resourceTags,
      sourceColumn: resources.id,
      targetColumn: resourceTags.resourceId,
      fields: {
        name: {
          relation: {
            type: "one",
            table: tags,
            sourceColumn: resourceTags.tagId,
            targetColumn: tags.id,
            field: tags.name,
          },
        },
      },
    },
  },
};
```

The subquery reads the table **bare**. If your own reads of that table filter it (soft delete,
tenant, subtype), declare the same predicate as [`subqueryFilter`](#declaring-the-applications-own-predicate).
See [Mapping hazards](#mapping-hazards).

A relation has no order. To translate a read that needs one — a constant positional access
(`R.attr.tags[0].name == "public"`) or an ordered list equality (`R.attr.tags.map(t, t.id) ==
["a", "b"]`, `R.attr.tagNames.except(["x"]) == ["y"]`) — declare the column that holds each row's
zero-based index in the list you send to Cerbos, unique per source row and contiguous from 0:

```ts
relation: {
  type: "many",
  table: resourceTags,
  sourceColumn: resources.id,
  targetColumn: resourceTags.resourceId,
  position: resourceTags.position,
  fields: { id: resourceTags.id, name: resourceTags.name },
}
```

A positional read becomes a scalar subquery over the row at that position, NULL — an error, denied
under both polarities — when no row holds it, and compared with a string, number or boolean constant
through the column's own encoder; a constant of another type equals no field. An ordered equality
counts the rows and matches each rank (`row_number()` over `position`, among the rows `except()`
keeps) against the literal's element at that rank. A NULL field is a missing element attribute, so
the row stays excluded under both polarities; one declared `nullAttributeRepresentation:
"explicit"` compares as CEL's null value. Only a column of the relation's own table can be read
this way, not a transform or a further hop, and a scalar list with a declared `indexable` column
still reads that column by position.

### Collections

- `hasIntersection(map(R.attr.tags, t, t.name), ["a"])` becomes `column IN (...)` over the mapped
  field. Either operand order works; a pair with no literal list throws.
- `exists`, `exists_one` and `all` over a relation-mapped attribute become correlated subqueries.
  Over a literal list (a principal attribute the planner folded) each element is substituted into
  the lambda: `exists` and `all` become an `OR` / `AND` of the results, and `exists_one` a count of
  the TRUE ones that is NULL if any element's condition is UNKNOWN, since CEL's `exists_one`
  absorbs no error. `size(filter(...))` over a literal list counts the same way, and `map()` over a
  literal list is unrolled into the list of its substituted bodies.
- A relation macro looks for an element whose body is UNKNOWN (CEL's error) with a second
  subquery, which no index serves. It is left out when the body cannot be NULL: comparisons and
  `in` between `.notNull()` columns and constants, joined by `&&`, `||` and `!`. The macro is then
  one `EXISTS` the store plans as a join, so declare `.notNull()` on the columns a body reads
  wherever the database enforces it.
- `size(a.except(b))` is `size(a.filter(t, !(t in b)))`, as Cerbos keeps each element `b` does not
  contain. `b` must be constant unless `a` is a non-empty literal list, because an erroring `b` makes
  `except()` raise even when `a` is empty.
- `x in [e1, e2]` with elements built at evaluation is CEL's equality against each, and an error if
  any element is a missing attribute. `exists` and `all` over such a list are unrolled the same way,
  into an `OR` / `AND` of the body over each element.
- `"x" in L.map(t, f(t))` and `"x" in L.filter(t, p(t))` become an `exists` finding a matching
  element, UNKNOWN wherever the projection or predicate is UNKNOWN on any element, since CEL builds
  the whole list first. `x in L + ["a"]` is `x in L || x in ["a"]`, UNKNOWN where `L` is missing.
- `L.except(K) == []` and `L.isSubset(K)` are `L.all(t, t in K)`, and `intersect(L, K) == []` is
  `L.all(t, !(t in K))`, for a literal `K`. Over a list held in one `indexable` column, the first
  two (and so `hasOnly` and `hasExactly`) search the column for an element outside `K`.
  `size(intersect(...))` throws: Cerbos keeps the duplicates of whichever list is shorter.
- `e in [c1, c2]` with a computed needle (a comparison, a connective, arithmetic, `size()`, a macro
  or a ternary) is `e == c1 || e == c2`, and a null element is dropped where `e` cannot be null. An
  empty list, or one holding a list or a map, still throws.
- `(a && b) == true` and `(a || b) == false` are the connective itself and its negation, as
  `pred == true` is for every other predicate.
- `size(x) / 2` and `size(x) % 3` are CEL int arithmetic, as `int(<integer column>)` is: the
  division truncates, over a string or a list held in one column and a non-zero whole constant.
- Arithmetic, string `+` and the ASCII case folds over a field read through a to-one relation
  (`R.attr.parent.aNumber - 0.5 != 2.5`, `R.attr.parent.aString + R.attr.peer.aString == "ab"`) are
  compared inside that relation's subquery, over one or two relations. An absent hop, or a NULL
  column on it, is UNKNOWN under both polarities.
- `double(x)` over a number column is `x`: an attribute reaches CEL from JSON, where every number
  is already a double. `double()` of a string still throws.
- A two-variable macro (`L.exists(i, v, ...)`) throws: an element's index or a map's key is not a
  column the adapter reads.
- `filter()` is supported inside `size(filter(...))`. On its own — like `map()`, or `except()` with
  a list argument — it returns a list, not a boolean, which CEL evaluates to an error: it becomes
  an UNKNOWN condition, denied under both polarities and absorbed by `||` / `&&` as CEL absorbs
  the error.
- For a relation that stores scalar values, set `collectionValueType: "scalar"` and the relation's
  `field`. This enables membership such as `R.attr.owner in R.attr.tagNames`, including explicit
  `null` elements.

## Timestamps

Attributes compared through CEL's `timestamp()` must opt in:

```ts
"request.resource.attr.createdAt": { column: resources.createdAt, valueType: "timestamp" },
```

The column must be one the adapter can compare as an instant, and any other column type throws
`UnsupportedQueryPlanError`:

| Column | How a `timestamp()` comparison runs |
| --- | --- |
| PostgreSQL `timestamp` (with or without time zone), MySQL `datetime` / `timestamp` | The database parses the bound constant and compares instants |
| SQLite `text` | Both sides are rewritten to one fixed-width UTC string, `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`, and compared as strings |
| Anything else: SQLite `integer` in `timestamp` or `timestamp_ms` mode, a PostgreSQL `text` or `date`, a custom type | Refused. SQLite ranks every integer below every string, and a text column compares two spellings of one instant as different strings |

Constants must be strict RFC 3339 and within years 0001–9999. They are normalized to UTC.

On a native column, a constant exactly representable at millisecond precision is compared as it
is; your column and database must keep at least that precision. A finer constant — in practice
`now()`, which the planner folds at nanosecond precision — is compared with the nearest point of the
column's own precision grid on the correct side (`c < T` becomes `c < ceil(T)`, `c <= T` becomes
`c <= floor(T)`, and so on; `==` is false for every present row). That is exact because the column
holds no value between two grid points. The grid is read from the Drizzle declaration: a PostgreSQL
`timestamp`'s `precision` (default 6), or a MySQL `datetime` or `timestamp`'s `fsp` (default 0).

On a SQLite text column, every RFC-3339 spelling of an instant compares equal: `…00Z`, JavaScript's
`toISOString()` output `…00.000Z`, an offset such as `+02:00`, and a fraction of up to nine digits.
The rewrite keeps the stored fraction digit for digit, so a constant of any precision is compared
exactly. A stored value CEL's `timestamp()` cannot parse is NULL after the rewrite, so the row is
excluded under both polarities, as CEL's error denies it. That covers a value with no offset, a
space or a lower-case `t` in place of `T`, a day or hour that does not exist, more than nine
fractional digits, or an instant before year 1. SQLite rejects an offset beyond ±14:00, which CEL
accepts, so such a row is excluded too. On SQLite a timestamp can be compared only with a
`timestamp()` constant or another SQLite text timestamp; anywhere else it throws.

`timestamp()` over an untyped string throws. On a PostgreSQL or MySQL column, an attribute compared
without `timestamp()` throws: CEL compares it as a string, and the column holds only the instant.

A constant shift moves to the constant side: `timestamp(x) + duration("24h") < timestamp(T)` is
`timestamp(x) < timestamp(T - 24h)`, and `timestamp(x).timeSince() > duration("24h")` is
`timestamp(x) < timestamp(now - 24h)`, with `now` read when the plan is translated. An attribute
ordered against a `timestamp()` without the conversion (`R.attr.createdAt < now()`) is CEL's
no-overload error, since an attribute is never a CEL timestamp, and translates to an UNKNOWN
condition.

## Indexed collection columns

To translate `R.attr.tags[0] == "public"`, declare ordered column storage:

```ts
const mapper = {
  "request.resource.attr.tags": {
    column: resources.tags,
    indexable: "json", // or "pgArray" for a PostgreSQL array column
  },
} satisfies Mapper;
```

| `indexable` | Supported columns |
| --- | --- |
| `"json"` | PostgreSQL JSON/JSONB, SQLite JSON text, MySQL JSON |
| `"pgArray"` | PostgreSQL arrays of `text`, `varchar`, `boolean`, `integer`, `smallint` |

- Supported: `==` / `!=` against a scalar literal (string, finite number, boolean, null), in either
  operand order, under any logical operator. The whole list compared with a list literal
  (`R.attr.tags == ["a", "b"]`) is CEL's ordered equality — the same length and each position
  equal — and reads the declared column even when the mapping also has a relation, which has no
  order. The index must be a constant non-negative 32-bit
  integer. Positions are zero-based, including PostgreSQL arrays with a nonstandard lower bound.
  Values and paths are bound parameters. A negative or fractional position is an error in CEL and
  becomes an UNKNOWN condition.
- Throws: dynamic indexes, object-field projection (`get-field`), ordered comparisons,
  indexes nested inside other value expressions, a mapping with a `transform`, and undeclared
  storage (a related table defines no list order unless its relation declares
  [`position`](#relations)).
- Refused array types: numeric, bigint, temporal and custom decoders (their application values can
  differ from SQL), and floating-point arrays (PostgreSQL serializes NaN/infinity elements as JSON
  strings).
- An absent element, NULL collection or non-array JSON value is SQL UNKNOWN, so the row stays
  excluded under negation. A null **element** is a value: `[null][0] == null` and
  `[null][0] != "public"` are both true. `nullAttributeRepresentation` does not affect elements.
- The element's JSON type is checked before comparing, because CEL equality is heterogeneous
  (`[true][0] == 1` is false) while SQLite and MySQL read a JSON `true` back as `1`.
- Membership: without a `relation`, the column is also the collection that `x in R.attr.list`
  and `hasIntersection(R.attr.list, [...])` search. The adapter walks its elements (`json_each` on
  SQLite, `jsonb_array_elements` on PostgreSQL, `JSON_TABLE` on MySQL) with the same JSON-type
  check, so `"2" in [2]` matches nothing even where the store would equate the two. A NULL or
  non-array column is SQL UNKNOWN. Any other scalar comparison against such a column throws.
- An entry may carry both `column` + `indexable` and a `relation`: indexing reads the column,
  collection predicates read the relation. Both must hold exactly the list you send to Cerbos,
  including null elements; do not apply custom decoding that changes the values.

## NULL attribute representation

The planner emits the same `eq(x, null)` node whether your application sends a NULL column to
`check()` as an explicit `null` or omits the attribute, so you must tell the adapter which you do.

| attributes you send for a NULL column | `check()` on that row | null-matching filter |
| --- | --- | --- |
| `{"x": null}` — explicit null | allow | selects it — aligned |
| `{}` — attribute omitted | **deny** (CEL missing-attribute error) | selects it — **over-grants** |

The call-level `nullAttributeRepresentation` defaults to `"omitted"`, the convention that fails
closed when the guess is wrong. If you send NULL columns as explicit nulls, set it to `"explicit"`,
and `x == null` renders as `IS NULL`:

```ts
queryPlanToDrizzle({ queryPlan, mapper, nullAttributeRepresentation: "explicit" });
```

Under `"omitted"` a null operand is read the way CEL reads it on that
convention: a present value is never null, so `x == null` matches no row and `x != null` every
present one, while a NULL column — a missing attribute — is UNKNOWN, excluded under both polarities
as CEL's error denies it ([#302](https://github.com/cerbos/query-plan-adapters/issues/302)). A null
element of an `in` list can never match and is dropped. A mapping with a `transform`, a function
mapping or a relation still throws for a null operand, since the adapter does not own its
comparison.

The option is scoped to each call, including when a mapper starts another translation.

### Declare the convention per attribute

One policy suite can use both conventions (the same column sent as explicit null under one name,
omitted under another). Declare it on the mapper entry; the call-level option covers undeclared
entries:

```ts
const mapper = {
  // sent as an explicit null when the column is NULL
  "request.resource.attr.owner": {
    column: resources.ownerId,
    nullAttributeRepresentation: "explicit",
  },
  // omitted when the column is NULL — the call-level default applies
  "request.resource.attr.department": resources.department,
};
```

Declaring `"explicit"` asserts that the column can be NULL **and** that NULL reaches `check()` as an
explicit null. The equality family (`eq`, `ne`, `in`) is then rendered so it never yields SQL
UNKNOWN: CEL's `null != "x"` is true and the row must come back. Ordering and string operators are
unchanged, since CEL errors (and denies) on a null receiver. Declaring `"omitted"` on an entry
applies the omitted reading of a null operand to that attribute only.

- Undeclared attributes follow the call-level convention. If that is `"omitted"` and the caller in
  fact sends an explicit null, `!=` against a constant under-grants the NULL rows, which fails
  closed, until you declare them.
- A field-to-field `==` / `!=` between an attribute declared `"explicit"` and one that is not is
  read the way CEL reads it: UNKNOWN when the undeclared side is NULL (a missing attribute), and a
  definite answer otherwise, with the declared side's NULL a null value.

See [#308](https://github.com/cerbos/query-plan-adapters/issues/308) and
[ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md).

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

CEL compares strings byte for byte, so the adapter does not trust the column's collation:

- **MySQL / PlanetScale:** every comparison over a `varchar`, `char`, `text` or `enum` column runs
  under `COLLATE utf8mb4_0900_bin`, which is byte-exact and NO PAD. The default
  `utf8mb4_0900_ai_ci` would otherwise return `"Finance"` for a policy that allowed only
  `"finance"`. String columns must use the `utf8mb4` character set (MySQL 8's default), and a
  comparison over a column whose own collation differs cannot use that column's index.
- **PostgreSQL:** equality is exact under any deterministic collation, so it is left alone. Every
  ordering (`<`, `<=`, `>`, `>=`) over a `text`, `varchar` or `char` column runs under
  `COLLATE "C"`, since a linguistic collation such as `en_US.UTF-8` sorts `"One"` after `"a"`.
  Avoid nondeterministic ICU collations and `citext` for mapped attributes.
- **SQLite:** the default `BINARY` collation is exact. Do not declare `COLLATE NOCASE` on a mapped
  column.

A datetime column in string mode keeps its own collation. The conformance MySQL leg runs under the server default `utf8mb4_0900_ai_ci`, and the
PostgreSQL leg under ICU's `en-US`, so the corpus proves this on every run.

On MySQL, `sql_mode` must not include `NO_BACKSLASH_ESCAPES` when the driver interpolates
parameters on the client, as `mysql2`'s `query` does: it escapes a value with backslashes, which
that mode reads as literal backslashes, so a bound constant is no longer the one in the policy. The
conformance harness's `mysql-no-backslash-escapes`
[store variant](../conformance/README.md#store-variants) cannot seed its store through it.

`contains` is lowered to `REPLACE`, so a column-valued needle is never read as `LIKE` pattern
syntax, which also avoids SQLite's case-insensitive `LIKE`.

### `matches()`

No store's regex dialect is RE2, CEL's engine — MySQL's ICU engine lets `$` match before a
trailing newline, PostgreSQL's and MySQL's syntaxes differ from RE2's in classes and flags, and
SQLite has no regex operator — so a pattern is never handed to the store. It is parsed by the adapter and lowered only when what it matches can be said
with the exact string predicates above:

- a finite set of literals under its anchors — `^ab$` is `=`, `^(ab|b)$` and `(?i)^one$` are
  `IN (…)`, `^h` is `startsWith`, `e$` is `endsWith`, `\d` is `contains` any digit; a repetition at an
  unanchored end needs only its minimum (`a+b` is `contains "ab"`);
- every character from a small set: `^[ab@#]+$`;
- a prefix and a suffix around a run of `.`, which excludes a newline: `^a.*b$`.

A top-level alternation (`^o|e$`) is the OR of its branches, and so is a pattern that is one group
holding anchors (`(^o|e$)`). A repeated anchor is the anchor, or nothing when it is optional (`^*a$`
is `a$`), and a branch with text after `$` or before `^` (`a$b`) matches nothing. `(?i)` folds case as RE2 does, including
`k` to KELVIN SIGN and `s` to LONG S, and refuses a non-ASCII letter. A pattern RE2 rejects — a
lookahead, `a**`, a backreference `(a)\1` — is an error in CEL, so it becomes an UNKNOWN condition. Anything else throws:
negated classes, `\b`, flags other than a leading `(?i)`, a pattern whose literal expansion passes 256
strings, or a receiver that is not a mapped string column.


## Column types

A column is read as the value the driver hands your application, which is what `check()` receives.
The adapter refuses, with `UnsupportedQueryPlanError`, a plan that reads a column of any type not
listed here, unless the attribute has a `transform`.

| Column | Read as |
|---|---|
| `text`, `varchar`, MySQL `char` | The string, compared byte for byte (see [Collations](#collations)) |
| PostgreSQL `char(n)` | The string padded to `n`, as the driver returns it: `"ab"` does not equal a stored `"ab   "` |
| PostgreSQL `uuid` | Its lower-case text: an upper-case constant matches nothing, and a principal id that is not a UUID compares unequal instead of failing the query |
| PostgreSQL and MySQL `enum` | The label's text, ordered as a string, not by declaration order |
| Integers, `double precision`, MySQL `double` and `real`, SQLite `real` | The number |
| PostgreSQL `real`, MySQL `float` | The shortest decimal that round-trips the stored single-precision value, as the driver reads it, so a stored `0.1` is not `> 0.1` |
| `date` in `{ mode: "string" }` | Its `YYYY-MM-DD` text, compared as a string: `"2024-1-5"` does not match `2024-01-05` |
| `numeric` / `decimal` in `{ mode: "number" }` | The double the driver's string parses to |
| `boolean` | The boolean |
| Timestamps | See [Timestamps](#timestamps) |
| `json`, `jsonb`, PostgreSQL arrays, SQLite `text` in `json` mode | Lists, see [Collections](#collections) and [Indexed collection columns](#indexed-collection-columns) |

Refused: `date` in `{ mode: "date" }` (the application chooses how to send a JavaScript `Date`),
`numeric` / `decimal` and `bigint` in string or `bigint` mode (the application chooses whether
`check()` receives the digits or a number, and the store compares a numeric string with the number),
and every other type, including `time`, `interval`, binary, network, geometric and vector columns
and `customType`.

## Supported operators

| Kind | Operators |
| --- | --- |
| Logical | `and`, `or`, `not` |
| Comparison | `eq`, `ne`, `lt`, `gt`, `le`, `ge`, `in` |
| String | `contains`, `startsWith`, `endsWith` (via `REPLACE`), `size()` over a string, `+` (concatenation), `upperAscii()` and `lowerAscii()` (26 `REPLACE`s, so only ASCII letters fold), `matches()` (see below) |
| Null | `eq` / `ne` against null become `IS NULL` / `IS NOT NULL` (the planner has no existence operator) |
| Collections | `hasIntersection` (and its deprecated spelling `has_intersection`), `hasAny`, `hasAll`, `hasOnly`, `hasExactly` (against a literal list), `exists`, `exists_one`, `all`, `size`, `size(filter(...))`, `except`, `isSubset`, `except` / `intersect` compared with `[]`, membership (including in `map()`, `filter()` and `L + [...]`) |
| Other | arithmetic, ternaries (including a list ternary compared with or searched for a constant), hierarchy operations, typed timestamps and constant `duration()` shifts, `timeSince()`, index access (including a constant map indexed by an attribute, and `R.attr.m["key"]`), `string()` over a boolean (a column, a predicate, a ternary, or a boolean read through a to-one relation) or text column compared with a string, `string()` of a number, an `int()` or a `size()` compared for equality with a string, a field of a positioned relation's row read by constant index (`R.attr.tags[0].name`) compared with a constant, and `map()` or `except()` over a positioned relation compared for equality with a list literal |

Shapes the adapter cannot express throw `UnsupportedQueryPlanError` rather than emit a broader
filter. It is exported and extends `Error`, so existing `catch` blocks keep working:

```ts
import { queryPlanToDrizzle, UnsupportedQueryPlanError } from "@cerbos/orm-drizzle";

try {
  const result = queryPlanToDrizzle({ queryPlan, mapper });
} catch (error) {
  if (error instanceof UnsupportedQueryPlanError) {
    // The policy uses a shape this adapter cannot translate faithfully: deny, or fall back to
    // per-row check() calls.
  }
  throw error;
}
```

A mapper misconfiguration, such as a reference with no mapping or a column of the wrong type for
its declaration, stays a plain `Error`. The shapes this adapter refuses are listed, with reasons, in
[`conformance-ledger.json`](conformance-ledger.json).

## Conformance contract

The adapter is replayed against the shared [conformance corpus](../conformance/README.md): the plans
and `check()` decisions recorded from Cerbos PDP 0.58.0 (and 0.57.0), executed as real Drizzle
queries over the corpus's 44 seed rows on SQLite, PostgreSQL and MySQL, each under its default collation.
Passed cases on the current PDP, 0.58.0, identical on all three stores. The total is every golden
case in the tier; planner-divergence cases are skipped, not run, and count as not passed:

| Tier | Passed / total |
| --- | --- |
| core | 45 / 45 |
| extended | 117 / 124 |
| adversarial | 619 / 755 |

Every case that runs and does not pass is refused with `UnsupportedQueryPlanError`; none returns
wrong rows on 0.58.0. [`conformance-ledger.json`](conformance-ledger.json) lists each one with its
reason. On 0.58.0, three extended cases and four adversarial cases are declared planner divergences and are
skipped:

-
- `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated`: the planner drops the int type of the literal in `R.attr.x + 1`, so the plan is the double spelling's, while `check()` has no double + int overload and denies every row; write `1.0`.
- `composition/allow-and-deny/conditional-deny`,
  `composition/allow-and-deny/unconditional-allow-conditional-deny` and
  `composition/variable/allow-and-deny-through-variables`: the DENY condition reads `aNumber`,
  which j2 lacks: the plan's `not(...)` of it denies j2, while `check()` receives `aNumber` as
  absent and treats the erroring DENY as not matching
  ([#530](https://github.com/cerbos/query-plan-adapters/issues/530)).
- `type-mismatch/in/number-field-in-scalar-principal` and
  `type-mismatch/in/string-field-in-dyn-string`: the planner rewrites an `in` over a scalar
  container to `==`, which `check()` has no overload for and denies
  ([#596](https://github.com/cerbos/query-plan-adapters/issues/596)).

## Mapping hazards

The conformance contract proves the *plan* side. The *mapping* side is on you: **the rows the
subquery reads must be the rows your application put into the resource attributes.** The shared
corpus catalogues six ways that can break.

This adapter builds a **bare-table subquery**: a relation mapping is a table plus two columns, and
Drizzle's `relations()` carry no filter, so nothing your own reads apply reaches the `EXISTS`. Declare
that narrowing as [`subqueryFilter`](#declaring-the-applications-own-predicate). The adapter cannot
detect a missing one.

| Hazard | Position | Mechanism to check |
|---|---|---|
| Filtered association | **Caller-owned**, reproducible with `subqueryFilter` | The `where` you pass to Drizzle's relational query builder (`db.query.<table>.findMany({ with: { rel: { where } } })`), and any repository helper that appends one. The adapter reads `table` bare |
| Default scope on the target model | **Caller-owned**, reproducible with `subqueryFilter` | A soft-delete column (`deletedAt IS NULL`), a tenant column, a `published` flag — anything every read of that table filters on. Drizzle has no `default_scope`, so only you can see it |
| Subtype discrimination | **Caller-owned**, reproducible with `subqueryFilter` | A `type`/`kind` discriminator column where one table holds several row kinds. Declare `eq(table.type, "…")` |
| To-one relation used as a collection | **Caller-owned** | A `type: "one"` relation whose target column has no unique index. `type` is declarative and emits the same `EXISTS` either way, so add the unique constraint, or accept that the subquery examines every matching row |
| Composite association key | **Rejected by the type system** | `sourceColumn`/`targetColumn` are each a single `AnyColumn`, so a two-column key is a compile error, not a wrong join |
| Absent to-one parent | **Reproduced**, and proved by the corpus (`relation/all/to-one-chain`, `relation/bare-attribute/negated-one-hop-boolean` and the rest of the `relation/*` cases) | None — every operator reached through a relation requires each to-one hop, so a missing parent, or a NULL leaf column on it, is UNKNOWN under both polarities ([#309](https://github.com/cerbos/query-plan-adapters/issues/309), [#315](https://github.com/cerbos/query-plan-adapters/issues/315), [#375](https://github.com/cerbos/query-plan-adapters/issues/375), [#430](https://github.com/cerbos/query-plan-adapters/issues/430), [#553](https://github.com/cerbos/query-plan-adapters/issues/553)) |

### Declaring the application's own predicate

```ts
import { and, eq, isNull } from "drizzle-orm";

const result = queryPlanToDrizzle({
  queryPlan,
  mapper: {
    "request.resource.attr.tags": {
      relation: {
        type: "many",
        table: tags,
        sourceColumn: resources.id,
        targetColumn: tags.resourceId,
        field: tags.name,
        // Exactly the predicate your own reads of `tags` apply.
        subqueryFilter: and(isNull(tags.deletedAt), eq(tags.kind, "label")),
      },
    },
  },
});
```

`subqueryFilter` is ANDed into the correlated subquery next to the join, so it narrows the rows the
subquery examines. That keeps negation correct (`all()` becomes "every *visible* row matches"). It
applies to every operator reached through the relation — `exists`, `all`, `except`, membership,
`hasIntersection`, `size` — and to the hop-existence guard.

## Behaviour changes

- Fixed over-grants on MySQL with `HIGH_NOT_PRECEDENCE` in `sql_mode`: a negated comparison, `LIKE`
  or `IN` was emitted as `not x < ?`, which that mode parses as `(not x) < ?`. Every `not` now wraps
  its operand in parentheses.
- Supports drizzle 1.0 (from `1.0.0-rc.5`) as well as 0.44 and 0.45.
- Fixed over-grants: every relation subquery now ranges under its own alias, named by its path
  (`cerbos_<relation>`). Two relations into one table (`origin.country == destination.country`)
  used to compare the inner row with itself, and a relation from a table to itself
  (`manager.id == "e02"`) was not correlated with the outer row, so both returned rows the PDP
  denies. A `subqueryFilter` or `transform` is rebound to the alias through its drizzle columns; one
  that names the table in raw SQL no longer reaches the related row. A drizzle `alias()` table
  declared as a relation's `table` now works.
- `table` and `schema` options: with them, an attribute the mapper leaves out reads the resource
  table's column or relation of the same name and `request.resource.id` its primary key, and a
  relation entry may give only a `name` (from `relations()` or `defineRelations()`) or a `table`
  (from the foreign key). `mapper` is optional. A call without `table` behaves as before.
- Fixed over-grants: a string, number, date or array column read where CEL needs a boolean (`!R.attr.aString`) is CEL's type error, which denies under both polarities, where it was compared with `true`; and arithmetic over a ternary whose arms are an `int()` and a double (`(c ? R.attr.d : int(x)) + int(x)`) now throws `UnsupportedQueryPlanError` (**breaking**), where it was computed as a sum on every row.
- A relation may declare [`position`](#relations), the column holding each row's zero-based
  index in the list sent to Cerbos. With it, `R.attr.tags[0].name == "public"` (a `get-field` over
  a constant index, which used to throw), `R.attr.tags.map(t, t.id) == ["a", "b"]` and
  `R.attr.tagNames.except(["x"]) == ["y"]` translate: the first as a scalar subquery over the row
  at that position, the others as CEL's ordered list equality over the rows ranked by `position`.
  A relation without the declaration throws as before.
- `string()` of a boolean-valued expression (`string(R.attr.aNumber > 3) == "true"`,
  `string(R.attr.parent.aBool) != "true"`, a ternary with boolean arms) and `string()` of an
  `int()` or `size()` (`string(int(R.attr.aDouble)) == "1000000"`) compared with `==` / `!=`
  against a string now translate instead of throwing. Neither renders the value: a boolean is
  translated in condition position, in the polarity the literal and the comparison call for, so a
  missing attribute, an absent parent or an erroring arm stays denied under both polarities; an int
  compares with the int the literal spells, so `"1000000"` matches `int()` of `1e6` where the
  double's own rendering is `"1e+06"`. A literal no int spells still throws.
- **Breaking:** `nullAttributeRepresentation` defaults to `"omitted"`, where it defaulted to
  `"explicit"`. A caller that sends explicit nulls and set nothing now gets `x == null` matching no
  row where it rendered `IS NULL`, and a refusal for a null operand over a `transform`, function
  mapping or relation; pass `nullAttributeRepresentation: "explicit"` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499),
  [ADR 0011](../docs/adr/0011-denial-fails-closed-in-the-result.md)).
- **Fix ([#597](https://github.com/cerbos/query-plan-adapters/issues/597)):** `matches()` reads a
  repetition count as RE2 does. A count with a leading zero opens no repetition, so `^one{01}$` is
  the literal `one{01}`; it used to be read as `{1}` and returned the row `"one"`. Nested counts
  whose copies multiply past 1000 (`(a{2}){600}`) are a pattern RE2 rejects, so the condition is a
  CEL error on every row; the pattern used to be expanded into one long literal, so its negation
  returned every row (over-grant fixes).
- **Breaking:** an attribute ordered against a `timestamp()` value without the `timestamp()`
  conversion (`R.attr.createdAt < now() - duration("24h")`) now translates to an UNKNOWN condition.
  CEL has no ordering between a timestamp and the string an attribute holds, so `check()` errors and
  denies; a `valueType: "timestamp"` column used to be compared as an instant, which returned the
  rows the PDP denies. Write `timestamp(R.attr.createdAt) < ...`.
- **Breaking:** `!hasIntersection(L.map(t, t.f), [...])` no longer returns rows where an element's
  projected field is missing. The guard was ANDed with the intersection, so the negation turned a
  CEL error into TRUE.
- These now translate instead of throwing: a list ternary folded against a constant
  (`["a"] + (c ? ["b"] : []) == [...]`, the shape `runtime.effectiveDerivedRoles` plans to), which
  used to emit SQL the store rejected; a constant map indexed by an attribute; `R.attr.m["key"]`
  where `R.attr.m.key` is mapped; `exists` / `all` over a list built from attributes; membership in
  `map()`, `filter()` and `L + [...]`; `except` / `intersect` compared with `[]`; `isSubset`;
  `upperAscii()`; and a constant `duration()` shift or `timeSince()` against a timestamp.
- **Breaking:** a `timestamp()` comparison on a SQLite text column compares instants, not strings
  ([#497](https://github.com/cerbos/query-plan-adapters/issues/497)). The constant used to be bound
  as `…00Z` and compared with the stored text as a string. So a row storing `toISOString()` output
  (`…00.000Z`) or an offset was over-granted by `<` and `!=` and dropped by `==` and `>=`. A stored
  value CEL cannot parse as a timestamp now excludes the row, and a SQLite timestamp compared with
  anything other than a `timestamp()` constant or another SQLite text timestamp throws. A constant
  finer than a millisecond is compared exactly, not with a millisecond grid point. See
  [Timestamps](#timestamps).
- **Breaking:** a `valueType: "timestamp"` comparison against a column the adapter cannot compare as
  an instant throws `UnsupportedQueryPlanError` instead of binding a text constant. That covers a
  SQLite `integer` in `timestamp` or `timestamp_ms` mode, which SQLite ranked below every text
  constant so `<` matched every row, and a PostgreSQL or MySQL text column.
- **Breaking:** `in` over a to-one relation (`"k" in R.attr.parent`) now throws
  `UnsupportedQueryPlanError`. CEL tests the related row's attribute names; it used to compare the
  relation's columns against the literal and returned the wrong rows under both polarities.
  Arithmetic between a certain int (`int()`, `size()`) and a double (an attribute, a fractional
  constant, `double()`) is CEL's no-such-overload error and now translates to a NULL, so
  `!(int(x) + R.attr.d > 0.0)` no longer returns rows the PDP denies
  ([#554](https://github.com/cerbos/query-plan-adapters/issues/554)).
- **Breaking:** `/` over a CEL int (`int()`, `size()`, or int arithmetic over them) is CEL's
  truncating int division. `int(<integer column>) / <non-zero whole constant>` now translates to
  the store's integer division (`/` on SQLite and PostgreSQL, `DIV` on MySQL), so `int(3) / 2` is
  1; it used to be a double division giving 1.5, whose negation returned rows the PDP denies. Any
  other division with an int operand now throws.
- **Breaking:** a macro (`exists`, `all`, `exists_one`, `filter`, `map`) over a to-one relation
  now throws `UnsupportedQueryPlanError`. CEL ranges it over the related row's attribute names;
  it used to fail with a plain `Error` about the relation mapping.
- A null operand under the `"omitted"` convention now translates instead of throwing: `== null` is
  false for a present value and UNKNOWN for a NULL column, `!= null` true and UNKNOWN, and a null
  `in` element is dropped. A field-to-field equality mixing the two conventions translates too,
  UNKNOWN when the omitted side is NULL. Neither selects a NULL row, which is what the refusal was
  guarding against.
- `matches()` now translates for the patterns described under [`matches()`](#matches), instead of
  always throwing, and a boolean-valued call compared with `true` / `false`
  (`R.attr.s.matches("^h") == true`) is that call or its negation.
- `list(...)` and map (`{"a": 1}`) constructors whose leaves are all constants are folded into the
  literal they build before translation. A map or list literal compared with a string, number or
  boolean attribute is CEL's heterogeneous equality — `==` false and `!=` true for a present value —
  and against any other column throws. `x in {"a": 1}` tests the map's keys. A list or map element
  is never a member of a collection of scalars (`["a"] in R.attr.tagNames` is false).
- An `in` list or `hasIntersection` list now also drops list and map elements against a string,
  number or boolean column, as it already dropped scalars of another type: `aString in [["one"]]`
  used to bind the nested list, which the driver expanded into `'one'` and matched.
- A shape CEL always evaluates to an error now translates to an UNKNOWN condition instead of
  throwing: a list-valued `filter()`, `map()` or `except()` where a boolean belongs, and a negative
  or fractional index position (`R.attr.tags[-1]`). UNKNOWN is excluded under both polarities, and
  `err || x` is `x` in both CEL and SQL.
- A timestamp constant finer than a millisecond — the planner's `now()` — now translates against a
  PostgreSQL, MySQL or SQLite-text timestamp column, compared with a grid point of the column's
  declared precision (see [Timestamps](#timestamps)), instead of throwing.
- A hierarchy built from segments — `hierarchy(["projects", R.id])` — now translates against a
  constant hierarchy or another built one: its length is known, so `ancestorOf`, `descendentOf` and
  `overlaps` become equalities between the segments of the shared prefix. A NULL column segment is
  an error in CEL, so it leaves the result UNKNOWN. A built path against a column-backed hierarchy
  still throws.
- `int()` over an integer column (`integer`, `smallint`, `int`, `serial`, `bigint` in `number`
  mode, …) now translates, as the column itself (`CAST(… AS INTEGER)` on SQLite, whose INTEGER
  affinity can keep a fraction).
- `int()` over a double or string column now translates when compared directly with a number
  constant below 2^53 in magnitude. Over a double it truncates toward zero and is NULL (CEL's error)
  at ±2^63 or beyond; over a string it accepts exactly what Go's `strconv.ParseInt(s, 10, 64)` does —
  an optional sign and ASCII digits, within int64 — and is NULL otherwise, where SQL's CAST would read
  a numeric prefix. A larger constant, or the result inside arithmetic, throws: PostgreSQL and MySQL
  compare a bigint with a double inexactly there, and a bigint can overflow.
- **Breaking:** `%` translates only with `int(<integer column>)` as its dividend, by a non-zero
  whole constant or by `int(<integer column>)` plus or minus a whole constant, and throws otherwise.
  It used to be emitted for any operands, but CEL's `%` has no double overload, and a zero constant
  divisor raises on PostgreSQL. A column divisor's zero is CEL's error, so it becomes NULL
  (`nullif`) and the row is excluded under both polarities.
- `%` straight over an attribute (`R.attr.aNumber % 2`) now translates to an UNKNOWN condition
  instead of throwing: CEL reads every attribute number as a double, so it is always a no-overload
  error, which denies the row under both polarities.
- **Breaking:** a comparison over a division by a column that is not an integer column now throws
  when a zero divisor's sign would decide it (`R.attr.aNumber / R.attr.aDouble > 0.0`). CEL divides
  by -0.0 to the opposite infinity from 0.0; SQLite stores -0.0 as 0 and no dialect reads the sign
  of a zero portably, so the old filter, which assumed a positive zero, allowed a row the PDP denies.
- A string, number or boolean attribute compared with a list literal (`R.attr.aString == ["same"]`)
  now translates as CEL's heterogeneous equality — `==` false and `!=` true for a present value —
  instead of throwing.
- `matches()` with an escape RE2 rejects (`\1` to `\7` not followed by an octal digit, `\8`, `\9`)
  is now an RE2 error, an UNKNOWN condition, instead of throwing.
- String `+` now translates instead of throwing: `||` on SQLite and PostgreSQL, `CONCAT()` on
  MySQL, where `||` is logical OR. As for `size()` and indexed storage, the dialect is read off the
  Drizzle class of a column among the operands, so a concatenation reaching no Drizzle column
  (only callback mappings, or columns of two dialects) still throws. A NULL operand makes the
  concatenation NULL on all three stores, so a missing attribute stays excluded under both
  polarities. A `+` nested inside another (`(a + b) + (c + d)`) is recognized as concatenation too.
- A shape the adapter refuses now throws `UnsupportedQueryPlanError`, an exported subclass of
  `Error`. What it translates is unchanged, and existing `catch` blocks keep working; mapper
  misconfiguration stays a plain `Error`.
- [#509](https://github.com/cerbos/query-plan-adapters/issues/509): a collection macro nested over
  the relation an enclosing macro iterates — `tags.exists(t, tags.exists(u, u.name != t.name))` —
  now gives the inner subquery its own alias, so the lambda compares its
  element with the enclosing one. Both subqueries used to range over the bare table name, SQL
  resolved `t.name` to the inner row, and the body compared each element with itself: an
  under-grant, and an over-grant under negation. An inner element read that cannot be rebound to
  the alias — a transform, a further relation hop, or a relation carrying a `subqueryFilter` —
  now throws, as does testing an enclosing element's column for membership in a collection stored
  in the same table.
- An `in` list or `hasIntersection` list against a string, number or boolean column now drops the
  constants of another type before binding them, because CEL's `5 in ["5", 2]` never matches the
  `"5"`. The store used to convert it: SQLite and PostgreSQL read `'5'` as 5, and MySQL reads a
  non-numeric string as 0, so `aNumber in ["5", 2]` returned rows with `aNumber` 5, and
  `hasIntersection(tags.map(t, t.name), ["public", 0])` returned every tag on MySQL. Both were
  over-grants (`type-mismatch/in/number-field-in-mixed-literal-list`, `type-mismatch/has-intersection/mapped-names-against-mixed-literal-list`). A list left with no
  constant of the column's type is false.
- **Breaking:** membership in an `indexable` column without a `relation` used to compare the whole
  column with the literal as one scalar, so `2 in R.attr.list` matched no row and its negation
  matched every row. It now searches the list's elements, and any other scalar comparison against
  such a column throws.
- **Breaking** (Cerbos 0.55): ordered comparisons involving NaN evaluate to false, so their negation
  can allow a row. Cerbos 0.54 denied it. Use Cerbos 0.55 if policies can produce NaN in a negated
  comparison.
- **Breaking:** `string()` over a number or text column no longer emits `CAST(… AS TEXT)`, a syntax
  error on MySQL ([#340](https://github.com/cerbos/query-plan-adapters/issues/340)). It translates
  without a cast where it can: over a text column it is the column itself, and over a number column
  compared with `==` / `!=` against a string (`string(R.attr.aDouble) == "-0.6"`) it becomes a
  numeric comparison against the one double CEL spells that way — so `"1e+06"` matches `1000000`,
  and `"2.0"`, which CEL never produces, matches no row. Any other `string()` of a number (an
  ordering, `"0"`, `"NaN"`, a column-valued other side) throws.
- `string()` over a **boolean** column now translates instead of throwing, as a `CASE` whose
  `IS NULL` arm keeps NULL rows excluded under both polarities
  ([#418](https://github.com/cerbos/query-plan-adapters/issues/418)).
- **Breaking:** `hasIntersection` normalizes operand order, so the value-first spelling translates
  instead of becoming `FALSE`; an operand pair with no literal list now throws
  ([#387](https://github.com/cerbos/query-plan-adapters/issues/387)).
- **Breaking:** a hierarchy with an empty delimiter (`hierarchy(R.attr.scope, "")`) no longer emits
  its old filter, which matched the path itself (`hierarchy/descendent-of/empty-delimiter` returned
  a denied row). A column split that way against a constant whose segments are single characters
  now translates as string-prefix logic over characters, as Cerbos splits per character; any other
  empty-delimiter shape throws.
- **Breaking:** bare temporal field comparisons, whole-list equality, list-valued membership
  needles, and nested division where an inner zero divisor could be evaluated before the outer
  guard now throw before returning SQL. They previously emitted incorrect filters or failed in the
  database.
- On MySQL columns, string lengths use `CHAR_LENGTH` instead of `LENGTH` (`size()` over a string,
  and the `SUBSTR` bounds for `startsWith`/`endsWith` and hierarchy prefixes). `LENGTH` counts
  bytes; this fixed an over-grant in `string/starts-with/negated-field-to-field`
  ([#473](https://github.com/cerbos/query-plan-adapters/issues/473),
  [#474](https://github.com/cerbos/query-plan-adapters/issues/474)). A non-column mapping keeps
  `length()`.
- Negated scalar comparisons, string matches and hierarchy predicates through a to-one relation now
  exclude rows whose parent is absent — an over-grant fix
  ([#430](https://github.com/cerbos/query-plan-adapters/issues/430)).
- The absent-parent guard now applies over a **single** to-one hop, including a bare boolean read
  through it; a negation over one hop used to return every row with no parent — an over-grant fix
  ([#375](https://github.com/cerbos/query-plan-adapters/issues/375)).
- A predicate read through a chain of to-one relations now keeps its UNKNOWN: it is TRUE when the
  related row satisfies it, FALSE when the row refutes it, and NULL otherwise, rather than one
  `EXISTS` that turned an UNKNOWN leaf into FALSE. `!(R.attr.parent.aOptionalString == null)` used
  to return every row whose parent holds a NULL `aOptionalString` on the omitted convention, which
  CEL denies as a missing attribute — an over-grant fix
  ([#553](https://github.com/cerbos/query-plan-adapters/issues/553)).
- Indexed scalar equality (and its negated, null, number and boolean variants) is now executed
  against the corpus oracle on SQLite, PostgreSQL (JSON, JSONB and zero-based native arrays) and
  MySQL. Each query still runs entirely in the database.

## Example application

[`example/`](example/) installs the packed adapter and runs the shared
[demo domain](../demo/README.md) against a live PDP, including pagination and the adapter's filter
composed with an application filter:

```bash
# from the repository root
demo/scripts/run-example.sh drizzle
```

## Development

Edit `src/`. `npm run build` (`tsc --build`) emits the published surface to `lib/`, which is
gitignored and leaves the tests out; `npm run typecheck` is the check that covers `src/` and every
`*.test.ts`.

| Command | What it proves | What it needs |
| --- | --- | --- |
| `npm test` | Caller-supplied options the corpus cannot vary (mapper forms, `transform`, `subqueryFilter`, declared index storage, `nullAttributeRepresentation`), the refusal type, the timestamp literal contract and malformed input | Node only — no Cerbos, database or Docker |
| `npm run typecheck` | Type-checks `src/` and the tests | Node only |
| `npm run test:adversarial` | The rows each recorded plan returns on real SQLite equal the recorded `check()` decisions, for both pinned PDPs | Node only |
| `npm run test:adversarial:postgres` | The same corpus on real PostgreSQL, plus the list cases under `pgArray` and plain `json` storage | Docker |
| `npm run test:adversarial:mysql` | The same corpus on real MySQL under its default `utf8mb4_0900_ai_ci`; `ADAPTER_TEST_MYSQL_COLLATION` overrides it | Docker |

No suite starts a PDP. The harness reads the golden files under `../conformance/golden/` and applies
[`conformance-ledger.json`](conformance-ledger.json): a case with no entry must return exactly the
recorded allowed ids, and an `unsupported` case must throw `UnsupportedQueryPlanError`. See
"The harness contract" in [conformance/README.md](../conformance/README.md).
