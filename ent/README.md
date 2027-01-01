# Cerbos query plan adapter for Ent

Translates a [Cerbos](https://cerbos.dev) query plan
([PlanResources API](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan))
into an [Ent](https://entgo.io) predicate you can apply to any generated query.

## Install

```bash
go get github.com/cerbos/query-plan-adapters/ent
```

- Go 1.26.4 or later (the module's `go` directive).
- `entgo.io/ent` v0.14 and `github.com/cerbos/cerbos-sdk-go` v0.4 (the versions `go.mod` requires).
- SQLite, PostgreSQL or MySQL 8.0.17+. See [Dialects](#dialects).
- The module is standalone: it vendors its own translator and depends on nothing else in this
  repository. Release notes are in [CHANGELOG.md](CHANGELOG.md).

## Quick start

Register the `entcerbos` extension where you run entc. It writes `cerbos_schema.go` next to the
generated client, declaring `CerbosSchema`: every type's table, fields and edges as ent resolved
them.

```go
// ent/entc.go
entc.Generate("./schema", &gen.Config{}, entc.Extensions(entcerbos.Extension{}))
```

Then pass that schema and the resource's type. Nothing else needs declaring: attributes named
after ent fields and edges map themselves, relations included.

```go
import (
    "context"
    "fmt"

    "entgo.io/ent/dialect"
    entsql "entgo.io/ent/dialect/sql"
    "github.com/cerbos/cerbos-sdk-go/cerbos"
    cerbosent "github.com/cerbos/query-plan-adapters/ent"

    "example.com/app/ent"
    "example.com/app/ent/contact"
)

func listContacts(ctx context.Context, c *cerbos.GRPCClient, db *ent.Client, principal *cerbos.Principal) ([]*ent.Contact, error) {
    mapper, err := ent.CerbosSchema.Mapper("Contact", nil)
    if err != nil {
        return nil, err
    }

    plan, err := c.PlanResources(ctx, principal, cerbos.NewResource("contact", ""), "read")
    if err != nil {
        return nil, err
    }

    result, err := cerbosent.Translate(plan.PlanResourcesResponse, contact.Table, mapper,
        cerbosent.WithDialect(dialect.Postgres)) // must match the ent client's dialect
    if err != nil {
        return nil, err // wraps cerbosent.ErrUnsupported for a shape SQL cannot express
    }

    switch result.Kind {
    case cerbosent.KindAlwaysDenied:
        return nil, nil // no row is accessible: skip the query
    case cerbosent.KindAlwaysAllowed:
        return db.Contact.Query().All(ctx)
    case cerbosent.KindConditional:
        return db.Contact.Query().
            Where(func(s *entsql.Selector) { s.Where(result.Predicate) }).
            All(ctx)
    }
    return nil, fmt.Errorf("unexpected plan kind %d", result.Kind) // fail closed
}
```

`Translate` takes the resource's table name (ent's generated `<entity>.Table`) and a mapper.
Build the mapper once and reuse it.
`Result.Predicate` is never nil: it renders `FALSE` for `KindAlwaysDenied` and `TRUE` for
`KindAlwaysAllowed`, so a caller that applies it without switching on `Kind` still gets exactly the
rows the PDP allows. The switch above only skips a query that cannot return a row. It is an
ordinary `*sql.Predicate`, so it composes with ent's own predicates, `Limit` and `Offset`. The
predicate is rendered through ent's `sql.Builder`, so quoting and placeholders follow the dialect,
and every value from the plan is a bound parameter.

Every shape the adapter refuses returns an error wrapping `cerbosent.ErrUnsupported` — never a broader
predicate. Use `errors.Is(err, cerbosent.ErrUnsupported)` to tell "the policy asks for something SQL
cannot express" from a mapping or configuration error. The corpus cases it refuses are listed in
[`conformance-ledger.json`](conformance-ledger.json) (see [Conformance contract](#conformance-contract)).

## Mapping attributes

### What is inferred

`Schema.Mapper` resolves each plan reference against the ent schema:

- `request.resource.id` is the id column.
- Each segment of `request.resource.attr.a.b.c` names an edge to follow or, last, a field. A name
  matches by its ent spelling (`owner_id`, `sub_categories`) or in lower camel case (`ownerId`,
  `subCategories`).
- A path ending on a field reads that column. If the path crosses edges, they must all be unique
  (O2O or M2O), and the column is read through them as a correlated scalar subquery.
- A path ending on a unique edge reads the joined row itself. A path ending on any other edge is
  a collection, whose elements expose their own fields and to-many edges the same way (`t.name`,
  `t.labels`), to three to-many edges below the collection. A deeper collection needs an override.
- A spelling that names two things on a type, such as fields `owner_id` and `ownerId`, or a field
  and an edge, is left unmapped wherever it appears.
- An M2M edge joins through its join table, and a chain of edges joins through each table on the
  way.
- Each column's value type comes from its ent field (see [Column types](#column-types)): `bool`,
  `time.Time`, `string`, enum, UUID, `float32` and the other numeric types. A `SchemaType` is read
  too: a string stored as `char(n)` is `ValueChar`, and a float stored as `numeric` or `decimal` is
  `ValueNumber`.
- A column the adapter cannot compare exactly is not inferred: bytes, JSON, `field.Other`, and a
  `SchemaType` that changes what the column holds, such as a `time.Time` stored as `date`. The
  attribute is refused unless an override declares its `ValueType`, such as
  `{Column: "due", ValueType: cerbosent.ValueDate}`.

Resolution stays fail-closed. A name the schema does not have, or one that matches two things, is
left unmapped, and the translator refuses it with `ErrUnsupported`. Nothing is guessed: every
column and join comes from ent.

### Overrides

Add configuration only where your attributes differ from your ent schema, or where the schema
cannot say what the adapter needs. An override replaces inference for its reference, and is
checked against the schema when the mapper is built:

```go
mapper, err := ent.CerbosSchema.Mapper("Contact", cerbosent.SchemaMap{
    // an attribute named differently from its field
    "request.resource.attr.owner": {Column: contact.FieldOwnerID},
    // an ordered list of scalars: its position column and its element column
    "request.resource.attr.tagNames": {
        Edge: "tags", Position: tag.FieldPosition,
        Element: &cerbosent.SchemaEntry{Column: tag.FieldName},
    },
    // a predicate your own reads apply, such as soft-delete
    "request.resource.attr.notes": {
        Edge:           "notes",
        SubqueryFilter: []cerbosent.Restriction{{Column: note.FieldDeletedAt, Op: cerbosent.RestrictIsNull}},
    },
    // a null convention for one attribute
    "request.resource.attr.manager": {Column: contact.FieldManagerID, NullConvention: cerbosent.NullConventionExplicit},
    // a hand-written entry, used as is
    "request.resource.attr.legacy": {Declared: &cerbosent.Entry{Column: "legacy_flag", ValueType: cerbosent.ValueBool}},
}, cerbosent.WithInferredNullConvention(cerbosent.NullConventionOmitted))
```

| Override | Why the schema cannot supply it |
| --- | --- |
| `Column`, `Edge` | The attribute is named differently from its field, or flattens a chain (`mainCategory.subCategories` over `categories.sub_categories`). |
| `Position` | ent has no ordered edges. `list[k]` and ordered list equality need it. |
| `Element` | A list of scalars stored one per row: the column holding each value. |
| `SubqueryFilter` | Privacy rules, interceptors, soft-delete and tenant scopes live in Go code, not the schema graph. See [Mapping hazards](#mapping-hazards). |
| `NullConvention`, `WithInferredNullConvention` | Whether your application omits a NULL attribute or sends `null` (see [NULL representation](#null-representation)). The option sets it for every inferred column on the resource row or behind a unique edge. |
| `ValueType` | The ent field type is not what the column holds, such as a `string` field with a `uuid` `SchemaType`. |
| `Declared` | Anything else: a raw `Entry`, used without reading the schema. |

To build the schema at runtime instead of at code generation, use
`entcerbos.Load(schema.Contact{}, schema.Tag{}, ...)`, passing every type an edge reaches. This
links ent's code generator into your binary. Composite ids (edge schemas with `field.ID`) are not
read; map those edges with `Declared`.

### Mapping without an ent schema

The fully declared form, with no `Schema`, is what `Schema.Mapper` produces internally. Use it
when you have no `CerbosSchema`, or when the tables you read are not ent's.

A `Mapper` resolves each attribute reference in the plan to storage. Use `MapperMap` for a static
table or `MapperFunc` for a function. Resolution is **fail-closed**: an unmapped reference is an
error, never a guessed column name.

`Entry` fields:

| Field | Use |
| --- | --- |
| `Column` | Column on the row being read (the resource row, or the element row inside a collection). |
| `ValueType` | `ValueTimestamp`, `ValueBool`, `ValueString`, `ValueNumber`, `ValueUUID`, `ValueEnum`, `ValueChar`, `ValueDate`, `ValueFloat`, or `ValueDefault`. The plan carries no types; declare them where storage needs it (see [Declaring value types](#declaring-value-types)). |
| `NullConvention` | Per-attribute NULL convention. See [NULL representation](#null-representation). |
| `NotNull` | The column is `NOT NULL`. A macro whose body compares only such columns of the element with constants is a plain `EXISTS`, `NOT EXISTS` or count, with no subquery looking for an erroring element. `entcerbos` fills it from the ent schema. |
| `Relation` | A collection- or object-valued attribute stored in another table. |
| `ScalarRelation` | A scalar read through a **to-one** relation (`R.attr.parent.name`), rendered as a correlated scalar subquery. Declaring it asserts your schema makes the match unique. |
| `Qualifier` | Table or alias to read `Column` from. Normally left empty; the translator fills it in. |

```go
tags := &cerbosent.Relation{
    Table:        "contact_tag",
    SourceColumn: "id",         // column on the parent row
    TargetColumn: "contact_id", // matching column on contact_tag
    Position:     "position",   // optional: each element's zero-based position, for tags[0]
    Field:        &cerbosent.Entry{Column: "name"},                     // scalar elements
    Fields:       map[string]cerbosent.Entry{"name": {Column: "name"}}, // object elements (t.name)
}

mapper := cerbosent.MapperMap{
    "request.resource.attr.tags":      {Relation: tags},
    "request.resource.attr.createdAt": {Column: "created_at", ValueType: cerbosent.ValueTimestamp},
    "request.resource.attr.company": {
        Column:         "name",
        ScalarRelation: &cerbosent.Relation{Table: "company", SourceColumn: "company_id", TargetColumn: "id"},
    },
}
```

Collection attributes lower into correlated subqueries. A relation can reach through intermediate
tables with `Via []Hop` (innermost first; each `Hop` has `Table`, `ChildColumn`, `JoinColumn`), so a
flattened chain such as `R.attr.mainCategory.subCategories` joins its intermediate table inside the
subquery while only the resource row correlates outwards. Those subqueries read the mapped table
bare; if your own reads apply a predicate, declare it as `SubqueryFilter` (see
[Mapping hazards](#mapping-hazards)).

A related table has no row order, so `R.attr.tags[0]` and an ordered list equality
(`R.attr.tagNames == ["a", "b"]`) need `Position`: the column holding each element's zero-based
position for its parent, `0, 1, 2, …` with no gaps. `list[k]` then reads the element row at `k`,
and a position past the end, negative or fractional is CEL's error: UNKNOWN, so the row is
excluded under both polarities. Without `Position` those shapes are refused.

### Column types

| Column | `ValueType` | Compared as |
| --- | --- | --- |
| text | `ValueString` | text, byte for byte |
| integer, double, decimal | `ValueNumber` | a double |
| boolean | `ValueBool` | a boolean |
| timestamp | `ValueTimestamp` | an instant |
| `uuid` (PostgreSQL), `char(36)` | `ValueUUID` | its lower-case text. On PostgreSQL a constant that is not a canonical UUID, such as a service account's principal id, matches nothing instead of failing the query |
| enum (PostgreSQL native, MySQL `ENUM`, or text) | `ValueEnum` | its label, ordered by code point, not declaration order |
| `char(n)` | `ValueChar` | its padded text on PostgreSQL, where the type's own comparison ignores trailing spaces. MySQL strips the padding on read |
| `date` | `ValueDate` | `YYYY-MM-DD` text. On SQLite, the stored text's first ten characters |
| single-precision float | `ValueFloat` | only against a constant a float holds exactly (`0.5`, not `0.1`) or another `ValueFloat` column. The store widens `0.1f` to `0.10000000149011612`, where the application sends `0.1`, so anything else is refused |

On PostgreSQL, equality and `in` against canonical UUID or date constants read the column's own
type, so they can use its index.

### Declaring value types

- `ValueTimestamp` on every timestamp column.
- `ValueString` on text columns used in `+`: between two columns, `R.attr.a + R.attr.b` is refused
  unless one side is declared `ValueString`
  ([#391](https://github.com/cerbos/query-plan-adapters/issues/391)).
- `ValueNumber`, `ValueString` and `ValueBool` prevent database coercion in heterogeneous
  comparisons and string operations. Two shapes over an undeclared column are refused, since the
  store would coerce it: `string()` of it (CEL spells the number 2147483647 `2.147483647e+09`,
  which no `CAST` prints), and a comparison between it and a column declared `ValueBool` or
  `ValueNumber` (MySQL reads `"a2"` as 0, equal to a stored `false`). Declare every column,
  including those read through a `ScalarRelation`.
- `ValueNumber` lets `double()` and `int()` translate when compared or tested for membership.
  Cerbos sends every attribute number as a double, so `double(R.attr.n)` reads the column and
  `int(R.attr.n)` truncates it toward zero, UNKNOWN outside int64 as CEL's range error is. Over
  any other operand both are refused: SQL `CAST` reads a numeric prefix of a string where CEL
  requires the whole string. Arithmetic and `string()` over `int()` are refused too: CEL's int
  arithmetic raises past int64 and divides by truncation.
- `ValueBool` lets `string(R.attr.flag)` translate to CEL's `"true"`/`"false"`. The same spelling
  covers a `ValueBool` column read through a to-one `ScalarRelation` (`string(R.attr.parent.flag)`),
  a boolean-valued expression (`string(R.attr.n > 3)`) and a ternary whose arms are all boolean
  (`string(R.attr.n > 3 ? R.attr.flag : false)`). `string()` over an undeclared column, through a hop
  or not, is refused: the plan carries no types, so declaring `ValueBool` is what tells the adapter
  the column holds a boolean.

### Timestamps on SQLite

SQLite compares timestamp text lexicographically, which matches chronological order only if every
value is fixed width and in one zone. The adapter binds times in `cerbosent.SQLiteTimestampLayout`
(`2006-01-02T15:04:05.000000000Z`); store yours in the same layout. `time.RFC3339Nano` trims
trailing zeros and would sort `…:05.5Z` after `…:05.12Z`.

## NULL representation

The planner emits the same `eq(attr, null)` node whether a NULL column is sent to `check()` as an
explicit `null` or omitted, so you have to tell the adapter which you do
([#302](https://github.com/cerbos/query-plan-adapters/issues/302)).

| Call option | When a column is NULL, your attributes… | Effect |
| --- | --- | --- |
| `NullOmitted` (default) | omit the attribute | Null operands are rejected: CEL raises a missing-attribute error (a deny), so an `IS NULL` filter would over-grant. |
| `NullExplicit` | send an explicit `null` | `== null` translates to `IS NULL`. |

`NullOmitted` is the default because it fails closed when the guess is wrong. If you send explicit
nulls, say so:

```go
cerbosent.Translate(plan.PlanResourcesResponse, contact.Table, mapper,
    cerbosent.WithNullRepresentation(cerbosent.NullExplicit))
```

### Declare the convention per attribute

One policy can use both conventions, so you can declare it per attribute on the `Entry`; the call
option then covers only undeclared attributes
([#308](https://github.com/cerbos/query-plan-adapters/issues/308),
[ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md)):

```go
mapper := cerbosent.MapperMap{
    // NULL is sent as an explicit null
    "request.resource.attr.owner": {Column: "owner_id", NullConvention: cerbosent.NullConventionExplicit},
    // NULL is omitted, whatever the call option says
    "request.resource.attr.team": {Column: "team", NullConvention: cerbosent.NullConventionOmitted},
    // undeclared (NullConventionUnset): treated as NOT NULL; the call option governs null operands
    "request.resource.attr.department": {Column: "department"},
}
```

- `NullConventionExplicit` asserts the column can be NULL **and** a NULL reaches `check()` as
  `null`. The equality family (`eq`, `ne`, `in`) then never renders SQL UNKNOWN, so
  `null != "x"` includes the row as CEL does. Ordering and string operators are unchanged (a null
  receiver is a CEL error, which denies like UNKNOWN).
- `NullConventionOmitted` renders `== null` as `CASE WHEN col IS NULL THEN NULL ELSE FALSE END`
  and `!= null` with `ELSE TRUE`: a NULL column is CEL's missing-attribute error, so it stays
  UNKNOWN under any `NOT`, and a true sibling in an `||` still absorbs it. A column read through
  a to-one hop is NULL for an absent parent too, and renders the same way. Every other null
  operand against it (a null in an `in` list, say) is rejected.
- Undeclared attributes follow the call-level option. If that is the default omitted convention and the caller
  in fact sends an explicit null, `!=` against a constant under-grants the NULL rows, which fails
  closed.
- **Declare both sides of a field-to-field equality, or neither.** Mixing conventions on operands
  of the same or undeclared scalar type is rejected.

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

## Dialects

`WithDialect` accepts only `dialect.SQLite` (the default), `dialect.Postgres` and `dialect.MySQL`,
and must match the ent client the predicate is handed to. Any other value, including `""` and
aliases such as `postgresql`, is a configuration error, even for a constant plan.

| Dialect | Status |
| --- | --- |
| SQLite | Proved — full corpus, text timestamps compared lexicographically |
| PostgreSQL | Proved — full corpus, native `boolean` and `timestamptz` columns |
| MySQL | Proved — full corpus, `DATETIME(6)` columns, the server's default `utf8mb4_0900_ai_ci` collation |

The dialect changes more than quoting: MySQL needs `CONCAT` (its `||` is logical OR) and
`CHAR_LENGTH`; each engine has its own null-safe equality (`IS`, `IS NOT DISTINCT FROM`, `<=>`) and
cast spellings. On MySQL, `string()` results are cast with `COLLATE utf8mb4_0900_bin` so the
connection collation cannot make `string(x) == "set"` match `"Set"`.

## Collation

CEL compares strings byte for byte and orders them by code point. The adapter does not trust the
column's collation for that:

- **MySQL:** every string literal is bound as `CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin`,
  and every column declared `ValueString` is read under the same collation, so `=`, `in`, `LIKE`
  and ordering are byte-exact and NO PAD even under the default `utf8mb4_0900_ai_ci`. A comparison
  between two attributes neither of which declares a `ValueType` would follow the columns'
  collation, so it is refused: declare string columns. A comparison under a collation the column's
  index does not use cannot use that index.
- **PostgreSQL:** equality is exact under any deterministic collation and is left alone. Every
  ordering over a string literal or a `ValueString` column runs under `COLLATE "C"`, since a
  linguistic collation such as `en_US.UTF-8` sorts `"One"` after `"a"`
  ([#489](https://github.com/cerbos/query-plan-adapters/issues/489)). An ordering between two
  attributes neither of which declares a `ValueType` is refused. Nondeterministic ICU
  collations and `citext` are not safe.
- **SQLite:** set `PRAGMA case_sensitive_like = ON`. The default `BINARY` collation orders by code
  point.
- A `_CI_` SQL Server collation is not handled.

The conformance MySQL leg runs under the server default and the PostgreSQL leg under ICU's
`en-US`, so the corpus proves this on every run.

## Identifier quoting

Table, column and qualifier names go through ent's `sql.Builder.Ident`, which treats a name already
containing the dialect's quote character (a backtick on SQLite/MySQL, `"` on PostgreSQL) as
pre-quoted and writes it unchanged. **Name your columns with ordinary identifiers.** No plan data
ever reaches an identifier, so this is a naming constraint on your own `Mapper`, not an injection
surface. The [pgx adapter](../pgx) quotes defensively instead.

## Conformance contract

The adapter is proved against the shared [conformance corpus](../conformance/README.md): the plans
Cerbos PDP 0.58.0 recorded for each case are translated, run against the corpus dataset in real
Ent-built queries on **SQLite, PostgreSQL and MySQL**, and the returned ids are compared with the
recorded `check()` decisions. Every store is replayed twice: once through a mapper inferred from ent schema
types with only the overrides the corpus needs, and once through a fully declared mapper. Both
must give the same result, and each writes its own fuzz results (`<store>` for the declared
mapper, `<store>+schema` for the inferred one). The previous PDP's goldens (0.57.0) are replayed too. The counts are
the same on all three databases. The total is every golden case in the tier; a case whose golden
records a planner divergence (the plan and `check()` disagree, so no adapter can pass) is skipped
and counts toward the total but not toward passed — on 0.58.0 that is three extended cases and four
adversarial cases.

| Tier | Passed / total (PDP 0.58.0) |
| --- | --- |
| core | 45 / 45 |
| extended | 113 / 124 |
| adversarial | 618 / 755 |

Every case that does not pass is either refused with `ErrUnsupported` or a recorded divergence;
[`conformance-ledger.json`](conformance-ledger.json) lists each one with its reason, and one ledger
holds for every dialect. Two of the skipped cases, `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated`, are the
planner dropping the int type of the literal in `R.attr.x + 1`: the plan is the double spelling's,
while `check()` has no double + int overload and denies every row, so write `1.0`.
Two more, `type-mismatch/in/number-field-in-scalar-principal` and
`type-mismatch/in/string-field-in-dyn-string`, are the planner rewriting `in` over a scalar container
to `eq`, which `check()` has no overload for
([#596](https://github.com/cerbos/query-plan-adapters/issues/596)).

### Known gaps

Real but unfixed; each needs a corpus case first. Treat them as constraints on your policies.

| Gap | Effect |
| --- | --- |
| A NaN stored in a floating-point column | Ordered comparisons follow the database's NaN ordering, not CEL's IEEE semantics. Only NaNs the adapter folds itself are exact. |
| `!=` / `not in` against an explicit null, on an attribute not declared `NullConventionExplicit` | CEL says `null != "x"` is true; SQL leaves it UNKNOWN and excludes the row. Under-grants (fails closed). See cerbos/query-plan-adapters#308. |

## Mapping hazards

The conformance contract proves the *plan* side. The *mapping* side is yours: **the rows a subquery
reads must be the rows your application put into the resource attributes.** The shared corpus
catalogues six ways that breaks.

A `Relation` is a table name and two columns, with no association metadata, so the adapter builds
a **bare-table subquery**: nothing your application applies to its own reads reaches it, and the
adapter cannot detect the omission. Where your reads narrow a table, declare the same predicate as
`SubqueryFilter` on the `Relation` (or on a `Hop`).

| Hazard | Position | Mechanism to check |
|---|---|---|
| Filtered association | **Caller-owned**, reproducible with `SubqueryFilter` | Ent interceptors (`client.Intercept(intercept.TraverseFunc(…))` calling `q.WhereP`), privacy filter rules (`privacy.FilterFunc`), and `.Where(...)` predicates a repository helper always applies. They rewrite the ent query they are attached to, not the raw correlated subquery this adapter builds |
| Default scope on the target model | **Caller-owned**, reproducible with `SubqueryFilter` | A soft-delete column (`deleted_at IS NULL`), a tenant column, a `published` flag — anything every read of that table filters on. Go has no default-scope construct, so it lives in your query code |
| Subtype discrimination | **Caller-owned**, reproducible with `SubqueryFilter` | A `type`/`kind` discriminator column. Declare `{Column: "kind", Value: "…"}`, or `RestrictIn` over the kinds the association admits |
| To-one relation used as a collection | **Caller-owned** | A relation whose `TargetColumn` has no unique index. An inferred mapping takes cardinality from ent, which creates the unique index for an O2O edge; a declared one carries none, so nothing enforces the single row the application saw. Add the unique constraint, or accept that the subquery examines every matching row |
| Composite association key | **Rejected by the type system** | `SourceColumn` and `TargetColumn` are each one `string`; a two-column key is a compile error, not a wrong join |
| Absent to-one parent | **Reproduced**, and proved by the corpus (`relation/all/to-one-chain`, `relation/bare-attribute/negated-one-hop-boolean` and siblings) | None — every operator reached through a `Via` chain requires its intermediate hops, so a missing parent is UNKNOWN under both polarities ([#309](https://github.com/cerbos/query-plan-adapters/issues/309), [#315](https://github.com/cerbos/query-plan-adapters/issues/315)). `SubqueryFilter` on a `Hop` extends that to a parent the application *hides*. A scalar read through a to-one hop is `Entry.ScalarRelation` ([#375](https://github.com/cerbos/query-plan-adapters/issues/375)), which is NULL when no row correlates and needs no hop guard |

### Declaring the application's own predicate

```go
tags := &cerbosent.Relation{
    Table:        "contact_tag",
    SourceColumn: "id",
    TargetColumn: "contact_id",
    Field:        &cerbosent.Entry{Column: "name"},
    // Exactly the predicate your own reads of contact_tag apply.
    SubqueryFilter: []cerbosent.Restriction{
        {Column: "deleted_at", Op: cerbosent.RestrictIsNull},
        {Column: "kind", Value: "label"}, // Op defaults to RestrictEq
    },
}
```

- Operators: `RestrictEq`, `RestrictNe`, `RestrictIsNull`, `RestrictIsNotNull`, `RestrictIn`,
  `RestrictNotIn` (with `Values`), each over one column. If your read does not fit, don't map that
  relation rather than declaring an approximation.
- Restrictions are ANDed into the correlation predicate, so they narrow the rows the subquery
  *examines*. That keeps negation right (`all` means "every visible row", not "every row in the
  table") and applies to every shape built on the relation, including counts and hop guards.
- Values are bound parameters. An empty `Values` reads as CEL does: `RestrictIn` hides every row,
  `RestrictNotIn` hides none.

## Behaviour changes

- Fixed: a column declared `ValueString`, `ValueNumber` or `ValueTimestamp` read where CEL needs a boolean (`!R.attr.aString`, `R.attr.aString && R.attr.aBool`) renders as one UNKNOWN, CEL's type error, which `AND` and `OR` absorb as `&&` and `||` absorb it. PostgreSQL rejected the query, and SQLite and MySQL over-granted by reading the text as a number.
- **Breaking:** `Result.Predicate` is never nil. It renders `FALSE` for `KindAlwaysDenied`, where it
  was nil and `s.Where(nil)` left the query unrestricted, and `TRUE` for `KindAlwaysAllowed`
  ([#494](https://github.com/cerbos/query-plan-adapters/issues/494),
  [ADR 0011](../docs/adr/0011-denial-fails-closed-in-the-result.md)). A caller that tested
  `Predicate == nil` must switch on `Kind` instead.
- **Breaking:** the default null representation is `NullOmitted`, where it was `NullExplicit`. A
  caller that sends explicit nulls and set nothing now gets `ErrUnsupported` on a null comparison;
  pass `WithNullRepresentation(NullExplicit)` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499)).
- **Membership across types:** a literal whose type differs from a relation element's declared
  `ValueType` no longer matches it. `"2" in R.attr.numbers` and `hasIntersection(R.attr.flags,
  ["true"])` are false, as CEL says, and a mixed literal list keeps only the members of the
  element's type; the same rule applies to `in` against a literal list over a declared scalar
  column. SQLite and MySQL used to coerce `'2'` onto a number column (and MySQL read `'true'` as
  `0`), an over-grant; PostgreSQL failed the query. An undeclared element keeps the old rendering.
- **Breaking:** `WithDialect` rejects anything but `dialect.SQLite`, `dialect.Postgres` and
  `dialect.MySQL` with a configuration error, including `""` and aliases. Previous versions accepted
  them and could render inconsistent SQL.
- **Breaking ([#391](https://github.com/cerbos/query-plan-adapters/issues/391)):** `R.attr.a + R.attr.b`
  between two columns returns an error unless one is declared `ValueString`. It used to emit a
  numeric `+`, which was wrong for non-numeric columns.
- **Breaking ([#414](https://github.com/cerbos/query-plan-adapters/issues/414)):** bare comparisons
  between declared temporal columns fail closed (storage loses the RFC 3339 spelling; wrap both
  operands in `timestamp()`), and two-list `except`, structured list operands and constructor
  expressions are refused. Membership now keeps the needle's per-attribute NULL convention even
  over an empty collection, and `ValueNumber`/`ValueString`/`ValueBool` declarations now prevent
  database coercion; undeclared columns behave as before.
- **Breaking:** `int()` and `double()` casts fail closed instead of lowering to SQL `CAST`, which
  reads a numeric prefix and rounds where CEL reads the whole string and truncates
  (`cast/int/malformed-string`, `cast/double/malformed-string`, `cast/int/negative-fraction`).
- [#387](https://github.com/cerbos/query-plan-adapters/issues/387): a `filter()`/`map()` result in a
  value position (`map(R.attr.tags, t.id) == [...]`) fails at translation with a named error instead
  of at execution in the driver.
- [#418](https://github.com/cerbos/query-plan-adapters/issues/418): `string()` over a `ValueBool`
  column translates (it used to fail closed), via
  `CASE WHEN col IS NULL THEN NULL WHEN col THEN 'true' ELSE 'false' END` cast to text, giving CEL's
  words on every dialect; a NULL column stays NULL and the row is excluded. On MySQL the cast
  carries `COLLATE utf8mb4_0900_bin`.
- [#470](https://github.com/cerbos/query-plan-adapters/issues/470): `string()` over a boolean-valued
  expression (`string(R.attr.n > 3)`), or over a `ValueBool` column read through a to-one
  `ScalarRelation`, is spelled through the same `CASE` as a plain `ValueBool` column, instead of a
  plain `CAST`. On SQLite and MySQL that `CAST` said `"1"`/`"0"`, so `!(string(x) == "true")`
  returned rows whose `x` is true (`cast/string/negated-from-boolean-expression`,
  `cast/string/negated-from-boolean-through-relation`).
- [#538](https://github.com/cerbos/query-plan-adapters/issues/538): `string()` over a ternary whose
  arms are all boolean (`string(R.attr.n > 3 ? R.attr.flag : false)`) is spelled through the same
  `CASE`. It used to get a plain `CAST` of the ternary's `CASE`, which SQLite and MySQL render as
  `"1"`/`"0"`, so `!(string(...) == "true")` returned rows the PDP denies
  (`cast/string/negated-from-boolean-ternary`).
- **Breaking:** three shapes that used to emit a filter now fail closed, because the filter
  disagreed with CEL. `%` over an attribute (`R.attr.n % 2`) is a CEL no-overload error — every
  attribute number is a double — so the PDP denies every row
  (`arithmetic/modulo/negated-double-operand`). A comparison decided by the sign of an infinity
  from a zero column denominator (`R.attr.a / R.attr.b > 0.0`) is refused, since CEL's `x / -0.0` is
  the opposite infinity from `x / 0.0` and the sign of a stored zero cannot be read
  (`arithmetic/divide/field-by-field`); a self-division, and a comparison both signs answer alike,
  still translate. `string()` over a `ValueNumber` column translates only as `==`/`!=` against a
  string constant, lowered to a numeric comparison with the double CEL spells that way (Go's `%g`:
  `"1e+06"`, `"2"`), and a zero spelling is refused (`cast/string/from-double-spellings`,
  `cast/string/from-negative-zero-double`).
- A list literal compared with a column declared `ValueString`, `ValueNumber` or `ValueBool` is
  unequal wherever the column is present (`type-mismatch/equals/string-field-against-list-literal`);
  against an undeclared column it fails closed. It used to bind the list as a parameter, which the
  driver rejected at execution.
- Cerbos 0.55: folded NaN ordered comparisons return false (so their negation returns true),
  matching the updated CEL evaluator; this differs from Cerbos 0.54. Missing attributes still
  propagate errors.
- **Breaking:** a bare attribute mapped `ValueTimestamp` compared with a `timestamp()` value
  (`R.attr.createdAt < now() - duration("24h")`) is answered as CEL answers it: CEL holds the bare
  attribute as its RFC 3339 string, so an ordering is a no-overload error (UNKNOWN, the row is
  excluded under both polarities), `==` is false and `!=` true. It used to compare the stored
  instants and returned rows the PDP denies (`type-mismatch/less-than/string-field-against-timestamp`).
  Wrap the attribute in `timestamp()` to compare instants.
- **Breaking:** a list or map literal that still reaches a plain value position fails closed. It
  used to be bound as one opaque parameter, which is how `"x" in (R.attr.flag ? ["x"] : [])` matched
  no row at all (`composition/derived-role/runtime-effective-derived-roles`); that shape now
  translates, with the ternary lifted above the membership.
- `!("x" in R.attr.list)` over a relation whose element is declared `NullConventionExplicit` keeps
  a row whose list holds a null and no `"x"`: CEL's `"x" == null` is false, where SQL's `=` was
  UNKNOWN and dropped the row (`membership/in/negated-literal-in-resource-list`).
- Newly translated, each proved by the corpus: `list[k]` and `list[k].field` over a relation
  declaring `Position`, as the element row at that position; `R.attr.list == [v1, …]` (and `!=`),
  also over `map(t, t.f)` and `except(list, [...])` compared with at most one element, as the size
  and the elements at each position; `exists_one()`, `filter()` inside `size()`, and `map()` over
  a literal list (the planner's spelling of a principal list past its unrolling threshold), as the
  strict count of their bodies; `size(except(a, b))` and `size(intersect(a, b))` for a stored list
  against a literal list; and a list in boolean position (`R.attr.tags.filter(t, …)` as a
  condition), which CEL rejects on every row and so is UNKNOWN.
- Newly translated, each proved by the corpus: a ternary yielding a list, lifted above the
  comparison or membership it feeds; `+` between list literals, and `x in R.attr.list + [...]`
  as a disjunction of memberships; `x in [e1, …]` and `exists()`/`all()` over a list of computed
  elements, UNKNOWN unless every element evaluates; constant map literals, and
  `{"k": v, …}[x] == c`; `m["key"]` as the mapped member `m.key`; `isSubset()` of a stored list
  against a literal list; `hasIntersection()` and `isSubset()` (and the `hasAny()`, `hasAll()`,
  `hasOnly()` and `hasExactly()` that lower to them) between two stored lists, a stored list's
  `map()` to one field, and a list of attributes such as `[R.attr.owner, "x"]`, as a macro over
  one list holding an `EXISTS` over the other; `except(a, b) == []` and `intersect(a, b) == []`; `c in` the result of
  `filter()` or `map()`; `upperAscii()` and `lowerAscii()`, as a `REPLACE` per ASCII letter so no
  collation's Unicode case folding applies; and `duration()`, `timestamp() ± duration` and `timeSince()`, folded into
  the constant side of the comparison. `timeSince()` reads the clock at translation, as `check()`
  reads it at evaluation.

## Example application

[`example/`](example/) runs the adapter against a live PDP over the shared
[demo domain](../demo/README.md), with a **generated** ent client:

```bash
# from the repository root
demo/scripts/run-example.sh ent
```

It is the only place in this repository where `Result.Predicate` is handed to a generated query's
`Where(func(*sql.Selector))` and combined with ent's `Limit`/`Offset` and generated predicates. It
proves usage shapes only, not packaging: it resolves this module through a `replace` directive
([ADR 0002](../docs/adr/0002-examples-install-the-packed-artifact.md)).

## Development

```bash
go test -skip TestAdversarialConformance ./...   # unit suite, no Docker
go test ./...                                    # adds the conformance suite (Docker)
golangci-lint run ./...
golangci-lint fmt ./...
```

- The conformance suite (`TestAdversarialConformance`) starts no PDP: it replays the recorded
  goldens in `conformance/golden/` against in-memory SQLite, then PostgreSQL and MySQL
  testcontainers. A case it cannot pass goes in [`conformance-ledger.json`](conformance-ledger.json):
  `unsupported` (translation must return `ErrUnsupported`) or `divergent` (the result must differ,
  with an issue).
- The unit suite needs nothing running. It covers what the corpus cannot: malformed and hostile
  plans no planner emits, and per-dialect spellings where a wrong choice is still valid SQL. CI runs
  it as a separate step before the Docker-backed one.
- The module is standalone: it depends on nothing else in this repository, so a consumer pulls in
  this one module alone. `internal/queryplan` is therefore vendored byte-for-byte into the
  [pgx module](../pgx); `conformance/scripts/validate-corpus.sh` fails on any difference, so a
  semantic fix lands in both copies. Per-engine code belongs in `render.go`, outside the shared
  tree. The unit suites (`translate_test.go`, `render_test.go`) mirror the pgx module's for the
  same reason.
- `./...` stops at a nested `go.mod`, so neither command reaches `example/`. It is its own module on
  purpose: a directory holding a `go.mod` is excluded from its parent's zip, which keeps the
  example's dependencies out of a consumer's build. Lint it from `example/` with
  `golangci-lint run --config=../.golangci.yaml ./...` (hence the `gomoddirectives` exclusion
  scoped to `^example/go\.mod$`), and run it with `demo/scripts/run-example.sh ent`.

See [conformance/README.md](../conformance/README.md) before changing how a shape is translated.

## License

Apache 2.0
