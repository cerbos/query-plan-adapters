# Cerbos + Mongoose ORM Adapter

Converts a [Cerbos](https://cerbos.dev) query plan ([PlanResources API](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan))
into a [Mongoose](https://mongoosejs.com/) filter, so authorization is pushed down to MongoDB.

## Install

```bash
npm install @cerbos/orm-mongoose @cerbos/core
npm install @cerbos/grpc   # or @cerbos/http — whichever client your deployment uses
```

- `@cerbos/core` (`^0.33.0`) is a peer dependency. Install it yourself so your Cerbos
  client and the adapter share one copy of the query plan types (npm 7+ adds it automatically;
  pnpm and Yarn need it declared).
- The adapter depends on no Cerbos client and does not import `mongoose`; it returns a plain filter
  object.
- Requirements: Node.js >= 22, Mongoose 9.x, MongoDB 7.0 or newer, Cerbos > v0.16.

## Quick start

Pass the Model. In a basic setup that is all the adapter needs: it reads the relations and field
types from the Model's schema.

```ts
import { GRPC as Cerbos } from "@cerbos/grpc";
import mongoose from "mongoose";
import { queryPlanToMongoose, PlanKind } from "@cerbos/orm-mongoose";

await mongoose.connect("mongodb://127.0.0.1:27017/test");
const cerbos = new Cerbos("localhost:3593", { tls: false });
const Document = mongoose.model("Document", /* ... schema ... */);

async function listDocuments(principalId: string) {
  const queryPlan = await cerbos.planResources({
    principal: { id: principalId, roles: ["USER"] },
    resource: { kind: "document" },
    action: "view",
  });

  const result = queryPlanToMongoose({ queryPlan, schema: Document });

  switch (result.kind) {
    case PlanKind.ALWAYS_DENIED:
      return [];
    case PlanKind.ALWAYS_ALLOWED:
      return Document.find({ archived: false });
    case PlanKind.CONDITIONAL:
      return Document.find({ $and: [result.filters, { archived: false }] });
  }
}
```

`queryPlanToMongoose` returns a union on `kind`: `{ kind: CONDITIONAL, filters }`, or `{ kind }` for
`ALWAYS_ALLOWED` and `ALWAYS_DENIED`, which carry no filter. TypeScript will not let you read
`filters` until you have narrowed on `kind`, so a denial cannot reach `Model.find()` as an absent
filter, which MongoDB reads as "every document". `PlanKind` is re-exported from `@cerbos/core`. Combine the adapter's filter with your own criteria
under `$and`, as above. Unsupported shapes throw rather than returning a weaker filter.

## Mapping attributes

The plan names attributes by path (`request.resource.attr.title`). With `schema`, the adapter
resolves each to the document path of the same name and reads the rest from the schema:

| Read from the schema | |
| --- | --- |
| Where an attribute lives | `request.resource.attr.x` resolves to the schema path `x`, through a to-one relation if a prefix of it is one. A name the schema does not hold is refused, so a typo cannot reach `$ne` as an absent path. |
| Relations | A single-nested subdocument or nested object is to-one (dotted paths); a document array is to-many (`$elemMatch`). |
| Element fields | Every path inside a relation, document arrays nested in its elements included. |
| `valueType` | `String`, `Number`, `Double`, `Int32`, `Boolean`, `Date` and `ObjectId` paths (and arrays of `ObjectId`), top-level and inside relations, so Mongoose cannot cast a mismatched CEL literal into a match. |
| Unrecognised types | A path stored as any other type (`Buffer`, `Decimal128`, `UUID`, `BigInt`, or an array of one) is refused with `UnsupportedQueryPlanError` when the plan reads it, unless its mapper entry declares a `valueType` or `valueParser`. A `Mixed` or `Map` path, and an array of scalars, stay untyped. |

Null handling needs nothing either under the default
[`nullAttributeRepresentation`](#null-attribute-representation), `"omitted"`: a stored null is a
missing attribute everywhere.

Add a `mapper` only where your setup differs from that. Its entries override what the schema says,
one attribute at a time:

```ts
const result = queryPlanToMongoose({
  queryPlan,
  schema: Document,
  mapper: {
    "request.resource.id": { field: "resourceId" },
    "request.resource.attr.owner": { field: "ownerId" },
  },
});
```

## Overrides

You need an entry for:

- **Renamed attributes.** An attribute stored under another name, the `request.resource.id` key
  included.
- **Null handling.** `nullable` under `"explicit"`, or `nullable: false` to drop a guard under
  `"omitted"`. The schema cannot say how `check()` attributes are built.
- **A to-one stored as an array.** `relation.requiresParent`.
- **A collection of scalars projected from objects.** `relation.field`.
- **Literal conversion.** `valueParser`, and the type of a `Mixed`, `Map` or scalar-array path.
- **ObjectIds without a schema.** `valueType: "objectId"`.

Without `schema`, the mapper is the whole mapping: every attribute needs an entry and every
relation its `type`.

```ts
type MapperConfig = {
  field?: string;
  nullable?: boolean;
  valueParser?: (value: any) => any;
  valueType?: "number" | "string" | "boolean" | "dateTime" | "objectId";
  relation?: {
    name: string;
    type?: "one" | "many";
    field?: string;
    requiresParent?: string;
    fields?: Record<string, MapperConfig>;
  };
};

type Mapper = Record<string, MapperConfig> | ((key: string) => MapperConfig);
```

| Option | What it does |
| --- | --- |
| `field` | Document path for this attribute. |
| `nullable` | A stored `null` means a *missing* Cerbos attribute. Comparisons add a non-null guard, so a CEL evaluation error is not turned into a match. Do not set it where `null` is an explicit Cerbos value. Left undeclared, it follows the call's [`nullAttributeRepresentation`](#null-attribute-representation): off under `"explicit"`, on under `"omitted"`. |
| `valueParser` | Converts plan literals before they reach the filter. Applied to `eq`, `ne`, `lt`, `le`, `gt`, `ge` and `in` values, and inside relation `fields`. An expression (a field compared with another field, a ternary) and a string function cannot apply it, so a plan that reads the field that way is refused, unless the field declares `valueType: "objectId"`. |
| `valueType` | The stored scalar type, read from the schema when you pass one. Without it, Mongoose casts a mismatched CEL literal into the field's type: `R.attr.flag == "true"` is sent as `true` and matches. Stored `Date` fields are `dateTime` (see [Timestamps](#timestamps-and-conversions)). `valueParser` still overrides. `objectId` is an `ObjectId`, or an array of them, that your application sends to `check()` as its lower-case hex string (`id.toString()`); see [ObjectIds](#objectids). |
| `relation` | An embedded document (`type: "one"`, dotted paths) or an array (`type: "many"`, `$elemMatch`). `relation.field` names the property compared inside it (e.g. `createdBy.id`). `type` is read from the schema when you pass one. |
| `relation.fields` | Mappings for properties inside the relation, as referenced by lambda variables (`tag.name`). Only the ones that override the schema. |
| `relation.requiresParent` | Document path of an optional to-one parent an array is reached through, so `size(chain)` on a document with no parent yields null instead of 0 ([#309](https://github.com/cerbos/query-plan-adapters/issues/309)). A `type: "one"` relation needs no declaration. |

**Every attribute a plan references needs a mapper entry or a schema path** — its own, or the
relation it is reached through — or translation throws `No mapper entry for <reference>`. Without a
schema, if your documents really are shaped like the plan paths, opt in per reference with an entry
that names no `field` (`{}` or `{ nullable: true }`), or a function mapper that returns one.

The examples below spell every entry out, as a mapper without `schema` must.

### Direct fields

```ts
const mapper: Mapper = {
  "request.resource.attr.aBool": { field: "aBool", valueType: "boolean" },
  "request.resource.attr.aString": { field: "title", valueType: "string" },
  "request.principal.attr.department": { field: "principalDepartment" },
};
```

### Relations and collections

```ts
const mapper: Mapper = {
  "request.resource.attr.createdBy": {
    relation: { name: "createdBy", type: "one", field: "id" },
  },
  "request.resource.attr.tags": {
    relation: {
      name: "tags",
      type: "many",
      fields: { id: { field: "id" }, name: { field: "name", nullable: true } },
    },
  },
};
```

Collection operators (`filter`, `exists`, `hasIntersection`, `map`, `all`) over a *resource*
collection need a `type: "many"` relation:

- `exists` and `filter` wrap the condition in `$elemMatch`.
- `hasIntersection` works on scalar arrays and arrays of objects; `map(lambda(tag.name))` projects to
  `tags` `$elemMatch` on `name`.
- `all` becomes a negated `$elemMatch`, and requires the stored field to be an array.
- A bare `map` checks that the nested path exists in each element.

Collection predicates cannot reference anything outside their lambda: `$elemMatch` cannot evaluate
the root document, so such references throw.

### Collection macros over known values

`exists`/`all` over a collection the PDP resolves at plan time (typically a principal attribute,
`P.attr.teams.exists(t, R.attr.team == t)`) needs no relation mapping. The planner unrolls it into
an `or`/`and` chain at 10 elements or fewer and ships a literal value-list above that
(cerbos/cerbos#2570, cerbos/cerbos#2817); the adapter folds both forms the same way, so the filter
does not depend on how many values the principal holds.

Each element is substituted into the lambda body (`t` → the element, `t.name` → its field) and the
results combine with `$or` (`exists`) or `$and` (`all`). An empty collection emits
`{ $expr: false }` for `exists` and `{ $expr: true }` for `all`. `exists_one` is "one element's body
holds and every other's does not", each body negated with its own guards, so duplicates count twice
and an element the body cannot evaluate denies the document. `filter`, `map` and `except` over a
literal list throw, as does a `t.path` the element does not carry.

A macro over a literal list whose body holds another one is not substituted, which would write the
inner body once per pair of elements: at the top level it is evaluated inside `$expr`, which ranges
over each list and writes every body once.

### Mapper functions

```ts
const mapper: Mapper = (path) => {
  if (path.startsWith("request.resource.attr.")) {
    return { field: path.replace("request.resource.attr.", "") };
  }
  if (path.startsWith("request.principal.attr.")) {
    return { field: `principal.${path.replace("request.principal.attr.", "")}` };
  }
  return { field: path };
};
```

### ObjectIds

Declare an `ObjectId` field, or an array of them, as `valueType: "objectId"`, or pass the model as
`schema`, which reads it. The adapter then assumes your application sends each id to `check()` as
its lower-case hex string, which is what `id.toString()` gives:

```ts
const mapper: Mapper = {
  "request.resource.id": { field: "_id", valueType: "objectId" },
  "request.resource.attr.members": { field: "memberIds", valueType: "objectId" },
  "request.resource.attr.createdBy": {
    relation: {
      name: "createdBy",
      type: "one",
      field: "id",
      fields: { id: { field: "id", valueType: "objectId" } },
    },
  },
};
```

- A constant that is not 24 lower-case hex digits, such as a service account's principal id or an
  upper-case spelling, equals no stored id, as in CEL. It is never handed to Mongoose's cast, which
  would throw a `CastError` for the whole query or match the upper-case spelling.
- A field compared with another field, inside a ternary, or with a string function is read as its
  hex string, so `R.attr.owner != R.attr.ownerName` compares what CEL compares.
- An ordering against a string that is not an ObjectId's hex is refused.

A `valueParser` such as `(value) => new Types.ObjectId(value)` without `valueType` still converts
constants for a plain comparison, but the adapter cannot tell what the field stores, so it refuses
the field inside an expression or a string function. A parser that turns an upper-case spelling into
an ObjectId is treated as unequal.

## NULL attribute representation

`R.attr.x == null` produces the same plan however your application sends a NULL field to
`check()`, so tell the adapter which convention you use:

| Attributes you send for a NULL field | `check()` on that document | Null-matching filter |
| --- | --- | --- |
| `{"x": null}` — explicit null | allow | selects it — aligned |
| `{}` — attribute omitted | **deny** (missing-attribute error) | selects it — **over-grants** |

`nullAttributeRepresentation` defaults to `"omitted"`, the convention that fails closed when the
guess is wrong. If you send NULL attributes as explicit nulls, set `"explicit"`:

```ts
queryPlanToMongoose({ queryPlan, mapper, nullAttributeRepresentation: "explicit" });
```

The call-level option is the default for every mapper entry that does not declare `nullable`, so
under `"omitted"`, the default, the adapter:

- rejects every null comparison operand. The rejection is wider than the shapes that actually
  over-grant, because a leaf cannot tell whether an enclosing `not` will flip it
  ([#302](https://github.com/cerbos/query-plan-adapters/issues/302));
- treats every entry that does not declare `nullable` as `nullable: true`, relation `fields`
  included. A comparison ANDs `{ field: { $ne: null } }` in front of it, so `R.attr.x != "a"` no
  longer returns the documents `x` is missing or null in, which `check()` denies. A `not` over such a
  field is handled as it is for a declared-nullable field: the guard is ANDed outside the `$nor`,
  and where some path through the negation can leave the field unread (one side of `&&`/`||`, a
  ternary branch) the adapter throws `UnsupportedQueryPlanError` instead
  ([#493](https://github.com/cerbos/query-plan-adapters/issues/493)).

`nullable: false` opts an entry out: it asserts the field is always stored and never null, and the
entry translates as it does under `"explicit"`. Declare it where you know that, because a nullable
guard is a `$ne: null`, which MongoDB applies per element to an array field: an array that holds a
`null` element is excluded too. Under `"explicit"`, `nullable: true` on one entry is the
per-attribute way to declare the omitted convention.

> [!WARNING]
> **On Cerbos 0.56.0 and earlier, do not guard with `has()`: write `R.attr.x != null`.** An
> attribute the plan request omits is unknown to those planners, which assume the data layer
> supplies it, so they fold `has(R.attr.x)` to true: alone it plans as `ALWAYS_ALLOWED`, and
> `has(R.attr.x) && R.attr.y > 0` plans as `R.attr.y > 0`, which never excludes a document missing
> `x`. From 0.57.0 the planner keeps `has(R.attr.x)` in the plan, and the adapter translates it from
> `x`'s null convention or refuses it: under `omitted` a document has `x` when its value is not
> null, and under `explicit` every document has it. The planner still drops a `has(R.attr.x)` that
> only guards an access to `x`, as in `has(R.attr.x) && R.attr.x == "a"`, because that access
> already denies a document without `x`.

## Timestamps and conversions

- **Timestamps** accept BSON dates or RFC 3339 strings with at most 3 fractional-second digits, in
  CEL's range `0001-01-01T00:00:00Z` to `9999-12-31T23:59:59.999Z`. An out-of-range value fails
  closed. A literal finer than a millisecond, which the planner folds `now() - duration("24h")`
  into, is compared as an ordering against the millisecond beside it that keeps the answer
  (`< t` is `< the next millisecond`); it equals no stored date, and anywhere else it fails closed.
- A bare comparison of two `dateTime` fields throws, because MongoDB no longer holds the original
  strings CEL compares. Use `timestamp(...)` on both operands when the policy compares instants.
- **Conversions** fail closed when the stored BSON type is not a CEL-compatible source or parsing
  fails, and stay denied under negation. `int` truncates a number toward zero within int64's range
  and reads a string the way Go's `strconv.ParseInt` does (an optional sign and decimal digits,
  nothing else); `double` reads a string as `strconv.ParseFloat` does, without its hexadecimal,
  `inf` and `nan` spellings, which deny. Neither accepts booleans or dates. `string` accepts
  strings, booleans and numbers, and renders an `int()` in plain decimal. Arithmetic over an
  `int()` is translated only beside an attribute number, where CEL has no overload and every
  document is denied; beside a constant the plan cannot say whether the constant was an int, so
  it throws.
- **`matches`** translates the subset Go's RE2 and MongoDB's PCRE2 read identically: literals and
  escaped metacharacters, `.`, `^` and `$` (`$` becomes PCRE2's absolute end anchor so MongoDB
  cannot match before a trailing newline, as RE2 would not), `\d` `\D` `\w` `\W`, bracket
  classes with ranges and POSIX names, groups, alternation, `*` `+` `?` and counted repetition as
  Go reads it (a brace that is not a count is a literal), the word boundaries `\b` `\B`, and a
  leading `(?i)`, `(?s)` or both. A quantified anchor (`^*`), which PCRE2 rejects, is written as
  what it asserts: nothing when it may repeat zero times, the anchor otherwise. Validity is
  decided by [re2js](https://github.com/le0pard/re2js), a port of RE2: a pattern it rejects (a
  backreference, lookaround, a count past 1000, a nested count past the shared budget, an inverted
  range) is a CEL error and matches nothing under either polarity, and only a pattern it accepts
  is translated; `\s` (PCRE2's includes a vertical tab) and everything else outside the subset
  fail closed.

## Supported operators

| Category | Operators | Behaviour |
| --- | --- | --- |
| Logical | `and`, `or`, `not` | `$and`, `$or`, `$nor`. |
| Comparisons | `eq`, `ne`, `lt`, `le`, `gt`, `ge` | `$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte` on the mapped field. |
| Membership | `in`, `hasIntersection` | `$in`, or `$elemMatch` on array relations. `hasIntersection` takes an array field or a `map` projection, in either operand order, and so does `needle in coll.map(e, e.field)`. Membership in a ternary between two constant lists is decided per branch, leaving the condition. |
| List functions | `isSubset`, `hasAll`, `hasAny`, `hasOnly`, `hasExactly`, `except(...) == []`, `intersect(...) == []` | The element-wise `all`/`exists` each reduces to, or `$expr` between two lists of the document; only the emptiness of an `except` or `intersect` is translated, not its size or contents. `has_intersection` is read as `hasIntersection`, and `dyn(x)` as `x`. |
| String helpers | `contains`, `startsWith`, `endsWith` | Escaped regular expressions. |
| Null checks | `eq`/`ne` against `null`, `exists` | `$eq: null`/`$ne: null` on scalars, `$elemMatch` on collections. |
| Collections | `filter`, `lambda`, `map`, `all` | Scoped `$elemMatch`; over a literal value list, or a list built from attributes and constants (`[R.attr.a, R.attr.b].exists(...)`), `$or`/`$and` of the substituted body. Single-variable lambdas only. |
| Arithmetic and values | `add`, `sub`, `mult`, `div`, `mod`, `if`, `size`, `index`, `get-field` | Document-level `$expr`. `+` is `$concat` when a string operand or a nested concatenation types it, and `$concatArrays` between list constants and ternaries over them. Division needs a non-zero constant denominator; `index` needs a non-negative integer constant and adds a bounds check. A map constant indexed by a field and compared with a constant becomes membership in the matching keys, and `obj["key"]` reads the mapped `obj.key`. |
| Conversions and matching | `string`, `double`, `int`, `timestamp`, `duration`, `timeSince`, `upperAscii`, `matches` | Guarded conversion and regex expressions (see above). A duration is milliseconds (a finer literal throws), `timeSince` reads the server's `$$NOW`, and `upperAscii` is `$toUpper`, which folds ASCII letters only. |
| Hierarchies | `hierarchy`, `ancestorOf`, `descendentOf`, `overlaps` | Literal prefix and ancestor-list filters on a mapped scalar path, including through to-one relations and under negation. |

Translations may use `$expr` but never need an aggregation pipeline.

### What throws

Shapes the adapter cannot express throw `UnsupportedQueryPlanError` rather than emit a broader
filter. It is exported and extends `Error`, so existing `catch` blocks keep working:

```ts
import { queryPlanToMongoose, UnsupportedQueryPlanError } from "@cerbos/orm-mongoose";

try {
  const result = queryPlanToMongoose({ queryPlan, mapper });
} catch (error) {
  if (error instanceof UnsupportedQueryPlanError) {
    // The policy uses a shape this adapter cannot translate faithfully: deny, or fall back to
    // per-document check() calls.
  }
  throw error;
}
```

A mapper misconfiguration — an unmapped reference, or a collection operator over a reference with
no relation mapping — stays a plain `Error`. A macro over a `type: "one"` relation is a refusal: CEL
reads that attribute as a map and ranges over its keys, which no filter can iterate. The messages:

- `Invalid query plan.` — the plan kind is not a `PlanKind`.
- `Invalid Cerbos expression structure` — a conditional plan lacks `operator`/`operands`.
- `Unsupported operator: <name>` — anything not in the table above.
- `No mapper entry for <reference>` — an unmapped attribute.
- Collection operators over a reference with no relation mapping (e.g. `map operator requires a relation mapping`).
- Malformed lambdas (`Lambda variable must have a name`) and mistyped operands (e.g. a non-array
  `hasIntersection` value).
- Shapes `$elemMatch` or `$expr` cannot express faithfully: a macro over a to-one relation or a
  two-variable macro over a map (both iterate the keys the application sent, which no stored
  document carries), `string()` of an untyped integral constant of 1e6 or more, and a bare
  comparison of two `dateTime` fields
  ([`conformance-ledger.json`](conformance-ledger.json) lists every refused corpus case with its
  reason).

A condition the filter path refuses at the top level is evaluated instead as one `$expr` in CEL's
three-valued logic: each subexpression is true, false or null (CEL's error), and the document is
kept where the whole condition is true, so an error denies under either polarity. A refusal inside
a collection predicate, or one about a null operand under `"omitted"`, stands.

## Conformance contract

The adapter is replayed against the shared [conformance corpus](../conformance/README.md): the plans
and `check()` decisions recorded from Cerbos PDP 0.58.0 (and 0.57.0), executed as real MongoDB
queries over the corpus's 44 seed documents on MongoDB 7 and 9. Passed cases on the current PDP,
0.58.0, identical on both servers, where the total is every golden case in that tier:

| Tier | Passed / total |
| --- | --- |
| core | 45 / 45 |
| extended | 119 / 124 |
| adversarial | 736 / 790 |

Cases marked as a planner divergence in their golden file are skipped, not compared: no adapter can
pass them. On 0.58.0 that is three extended cases and four adversarial cases.
`type-mismatch/in/number-field-in-scalar-principal` and `type-mismatch/in/string-field-in-dyn-string`:
the planner rewrites an `in` over a scalar container to `eq`, while `check()` has no such overload
and denies ([#596](https://github.com/cerbos/query-plan-adapters/issues/596)).
 `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated`: the planner drops the int type of the literal in `R.attr.x + 1`, so the plan is the double spelling's, while `check()` has no double + int overload and denies every row; write `1.0`. Three `composition/*` cases whose DENY condition reads `aNumber`, which j2
lacks: the plan's `not(...)` of it denies j2, while `checkResource` receives `aNumber` as absent,
treats the erroring deny rule as not matching and allows the document
([#530](https://github.com/cerbos/query-plan-adapters/issues/530)). Every other case that does not pass is refused with `UnsupportedQueryPlanError`;
none returns wrong documents. [`conformance-ledger.json`](conformance-ledger.json) lists each one
with its reason.

Three behaviours the corpus relies on that a caller's mapping has to provide:

- **A field the policy reads as a scalar is stored as a scalar.** MongoDB's query operators match
  an array when any element matches, so `R.attr.status == "x"` matches a document storing
  `status: ["x", "y"]`, where CEL compares a list with a string and denies. Store a list attribute
  as an array, map it as a `type: "many"` relation or a field the policy only reads as a list, and
  keep every other mapped field scalar.

- **Declared `valueType`.** Mongoose casts a query literal to the schema type (`"5"` is sent as
  `5`), so `R.attr.aNumber == "5"` would match `5`. Declaring the field's `valueType` lets the
  adapter answer a literal of another type as CEL does — `==` and membership false, `!=` true where
  the field is present, and an ordering (`<`, `<=`, `>`, `>=`) false under either polarity —
  including over a typed subdocument field. The same declaration types a computed operand inside
  `$expr`: `aString < aNumber + 1.0` and `aNumber < (aBool ? "a" : "b")` are false under either
  polarity, where `$expr` would order them by BSON type, and an ordering against a ternary whose
  branches have different types is refused. Membership in a native array
  field is answered inside `$expr` with `$literal` needles for the same reason, and a constant
  the pipeline would read as a field path or a variable (`"$aOptionalString"`, `"$$ROOT"`) is
  wrapped in `$literal` wherever it reaches an aggregation expression.
- **`nullable: true`** declares that a stored null is a *missing* attribute (the caller omits it
  from `check()`), so `== null` against it selects nothing, as CEL's missing-attribute error
  demands. Under a negation its non-null guard is ANDed outside the `$nor`, so `!(x > 3)` denies
  a document with no `x` as CEL does, where a bare `$nor` would match it. A negated ordering
  against a constant is translated as its complement (`!(x > 3)` as `x <= 3`), whose MongoDB
  comparison only matches values of the constant's own type, so a stored null or a value of
  another type is denied under both polarities. A field that does not declare it takes the call's
  `nullAttributeRepresentation`: under `"explicit"` it compares a stored null as a null *value*;
  under `"omitted"` it is nullable, and every null operand is refused
  ([NULL attribute representation](#null-attribute-representation)).

A document whose number field holds NaN is outside this contract, since the PDP cannot receive one
([conformance mapping hazards](../conformance/README.md#mapping-hazards)). Mongoose's `Number` schema
type already refuses NaN on save, so it only arrives through the raw driver or another writer: a
negated ordering such as `!(x >= 1)` denies it, and a comparison inside `$expr` may match it.

## Mapping hazards

The contract above proves the plan side. The other half is the mapping: **the documents the filter
reads must be the documents the application put into the resource attributes.** The shared corpus
catalogues six ways that can break.

This adapter **builds no subquery**: a relation is a path inside the same document, and it never
emits `$lookup`/`$graphLookup` or calls `populate()`/`aggregate()`. `src/translator.test.ts`
asserts that, since five of the rows below depend on it.

| Hazard | Position | Mechanism to check |
|---|---|---|
| Filtered association | Not applicable — no subquery | — |
| Default scope on the target model | Not applicable — no second collection is read | — |
| Subtype discrimination | **Caller-owned** | `Model.discriminator(...)`. Run the filter on the same model the application read the attributes from. Discriminated models share one collection, so a filter run against the *base* model matches other subtypes' documents — the `__t` criterion Mongoose adds for a discriminator model is not in the adapter's filter, and cannot be: the plan does not say which model you will use |
| To-one relation used as a collection | Not applicable — a document path holds exactly what the application stored | — |
| Composite association key | Not applicable — no join, so no key to compose | — |
| Absent to-one parent | **Reproduced**, and proved by the corpus (`relation/all/to-one-chain`, `relation/bare-attribute/negated-one-hop-boolean` and siblings) | `relation.requiresParent` for a flattened array parent, so `size(chain)` comparisons yield null rather than 0 ([#309](https://github.com/cerbos/query-plan-adapters/issues/309)). A `type: "one"` relation needs no declaration: it ANDs `{ <path>: { $ne: null } }` outside any `$nor`, so a negation never matches a document whose subdocument is absent ([#375](https://github.com/cerbos/query-plan-adapters/issues/375)) |

## Behaviour changes

- The translation is a port of the MongoDB Ruby adapter's
  ([#576](https://github.com/cerbos/query-plan-adapters/issues/576)): its refused corpus cases fall
  from 114 to 8. Negated collection macros, `exists_one`, whole-list and map-literal equality,
  comparisons between two expressions, ternaries in boolean position and `\s` in `matches` now
  translate, and a top-level refusal falls back to the three-valued `$expr` above. Every non-boolean
  `$expr` the adapter emits is wrapped in `$let`, so Mongoose's `$expr` caster leaves its literals
  alone.
- Shapes that threw `UnsupportedQueryPlanError` now translate, each proved by the corpus: `matches`
  over the wider RE2/PCRE2 subset above, with a pattern Go's regexp rejects matching nothing;
  `int()` and `double()`; `string()` of an `int()`; a timestamp literal finer than a millisecond
  under an ordering; `exists_one` over a literal list; a macro whose body the planner folded to a
  constant; and `+` between two field paths. Arithmetic between an `int()` and an attribute number
  translates as CEL's missing overload, which denies every document.
- **Breaking:** `QueryPlanToMongooseResult` is a union on `kind`, and `ALWAYS_ALLOWED` and
  `ALWAYS_DENIED` carry no `filters` field. A caller that passed `result.filters` to `find()`
  without switching on `kind` got every document on a denial, because `find(undefined)` matches
  everything; reading `filters` now needs a narrowed `CONDITIONAL` result
  ([#494](https://github.com/cerbos/query-plan-adapters/issues/494),
  [ADR 0011](../docs/adr/0011-denial-fails-closed-in-the-result.md)).
- **Breaking:** `nullAttributeRepresentation` defaults to `"omitted"`, where it defaulted to
  `"explicit"`. A caller that sends explicit nulls and set nothing now gets
  `UnsupportedQueryPlanError` on a null comparison, and a comparison over an undeclared entry gains
  a `$ne: null` guard; pass `nullAttributeRepresentation: "explicit"` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499)).
- A negated `hasIntersection` over a `map` projection (`!hasIntersection(R.attr.tags.map(t, t.name),
  ["public"])`) requires the relation to be an array and no element to lack the projected field,
  outside the negation. The `$nor` over the positive filter flipped its no-null-projection guard
  too, and returned the documents whose `map()` raises, which `check()` denies (over-grant fix).
- **Breaking:** a two-variable `exists`/`all` (`list.exists(i, v, ...)`, `map.exists(k, v, ...)`)
  throws `UnsupportedQueryPlanError`. The adapter read its first variable, the index or key, as the
  element, so `tagNames.exists(i, v, i != 0)` matched any element other than `0`; `$elemMatch`
  exposes neither an element's position nor a subdocument's keys. A nested string concatenation
  (`a + "_" + b`) and a `+` between list constants translate, where `$add` failed the query on the
  server, and `upperAscii`, `duration`, `timeSince`, `isSubset`, the emptiness of `except` and
  `intersect`, membership in a `map` projection or a conditional constant list, and a map constant
  indexed by a field translate where they threw. An ordering between a `timestamp(...)` or a
  duration and an operand of another declared type is `false` under either polarity, as CEL's
  missing overload is, rather than BSON's cross-type order.
- **Breaking** — under `nullAttributeRepresentation: "omitted"`, a mapper entry that does not
  declare `nullable` is treated as `nullable: true`. Comparisons on it gain a
  `{ field: { $ne: null } }` guard, and a `not` over it carries that guard outside the `$nor`, or
  throws `UnsupportedQueryPlanError` where some path through it can leave the field unread. The old
  filter's `$ne` and `$nor` returned documents the field was missing or null in, which `check()`
  denies. Declare `nullable: false` on an entry that is always stored and never null to keep its old
  translation. `"explicit"` output is unchanged
  ([#493](https://github.com/cerbos/query-plan-adapters/issues/493)).
- **Breaking:** `string()` over an integral constant of 1e6 or more, bare or as a ternary branch
  (`string(R.attr.flag ? 1000000 : 0)`), throws `UnsupportedQueryPlanError`. CEL renders the int
  as `"1000000"` and the double as `"1e+06"`, and the plan ships both as the same number; the old
  filter rendered the double and denied what the PDP allowed, or allowed it under negation. A
  literal `in` over a `type: "one"` relation (`"k" in R.attr.parent`), which CEL answers from the
  subdocument's keys, throws `UnsupportedQueryPlanError` instead of reaching Mongoose, which failed
  the query with a `CastError` ([#554](https://github.com/cerbos/query-plan-adapters/issues/554)).
- A macro (`exists`, `all`, `filter`, `map`, …) over a `type: "one"` relation throws
  `UnsupportedQueryPlanError` instead of a plain `Error` ("requires a collection relation"). CEL
  ranges a macro over a map's keys, and a filter has no form that iterates a subdocument's field
  names ([#545](https://github.com/cerbos/query-plan-adapters/issues/545)). It threw before too;
  only the error type changes.
- A shape the adapter refuses now throws `UnsupportedQueryPlanError`, an exported subclass of
  `Error`. What it translates is unchanged, and existing `catch` blocks keep working; mapper
  misconfiguration stays a plain `Error`.
- An ordering against a constant of another type than the field's declared `valueType`, or
  against null, is `false` under either polarity instead of being cast by Mongoose (`aNumber < "5"`
  compared `5`). A negated ordering against a constant is translated as its complement rather than
  a `$nor`, which matched a stored null or a value of another type
  ([#516](https://github.com/cerbos/query-plan-adapters/issues/516)). Nothing that translated now
  throws.
- A negated membership or `hasIntersection` over a list (a native array field, or a to-many
  relation's array) requires `{ <list>: { $type: "array" } }` outside the `$nor`. CEL raises on a
  null or absent list (`2 in null` has no overload) and denies the document, where the bare `$nor`
  matched it (over-grant fix,
  [#534](https://github.com/cerbos/query-plan-adapters/issues/534)). **Breaking:** the same
  negation throws when its list sits under `&&`, `||` or a ternary that CEL may short-circuit, or
  inside a collection predicate, where the guard has no faithful position.
- **Breaking:** value-first membership and `hasIntersection` over a native array field (a mapper
  entry with no `relation`) emit an `$expr` instead of `{ list: x }` / `{ list: { $in: [...] } }`.
  The old filter over-granted whenever the literal's type differed from the schema's element type,
  since Mongoose cast it first. The new filter is an aggregation expression, so MongoDB cannot
  answer it from a multikey index on that field. Relation-mapped collections are unchanged.
- **Breaking** — an unmapped reference throws `No mapper entry for <reference>` instead of being
  used verbatim as a document path, which made `$ne`/`$nor` match every document. Callers relying
  on the fallback (including passing no mapper) must add entries
  ([#492](https://github.com/cerbos/query-plan-adapters/issues/492)).
- **Breaking** — collection predicates reject references outside their lambda scope for every leaf
  comparison operator; MongoDB's `$elemMatch` cannot evaluate them against the root document.
- **Breaking** — whole-list equality and list-valued membership needles throw; they previously
  produced invalid or incorrect filters.
- **Breaking** — `+` between two field paths throws instead of reaching the server as `$add`
  ([#391](https://github.com/cerbos/query-plan-adapters/issues/391)).
- **Breaking** — a bare comparison of two `dateTime` fields throws.
- **Breaking** — `%` throws unless its dividend is `size()` and its divisor a non-zero integer
  constant. CEL's `%` has no double overload and every attribute number reaches CEL as a double, so
  `R.attr.n % 2` is an error that denies every row; the old `$mod` computed a floating remainder,
  which a negation turned into an over-grant.
- `string()` of a number follows CEL's (Go's shortest `%g`) spelling: `1e+06`, `1.234567e+06`,
  `+Inf` and `-Inf` where `$convert` wrote `1000000`, `1234567` and `Infinity` (under-grant fix).
- `size()` of a `requiresParent` chain counts the children of the parent, not the parent elements:
  `$parent.children` is one array per stored parent element, so a parent holding two children
  counted 1.
- A negated `&&`/`||` is pushed down to its operands (De Morgan), so each carries its own
  absent-parent and evaluation guards: `!(!aBool && parent.x == "one")` now allows a parentless
  document whose `aBool` is true, as CEL does (under-grant fix).
- A `type: "one"` relation ANDs a non-null guard outside any negation, so a negation over it no
  longer matches documents where the subdocument is absent (over-grant fix); a bare boolean read
  through a to-one hop now translates instead of throwing "Bare collection variables are
  unsupported" ([#375](https://github.com/cerbos/query-plan-adapters/issues/375)).
- A literal of another type than a field's declared `valueType` is kept away from Mongoose's cast
  in every position, not only in `==`/`!=` at the top level: it is dropped from a field-in-list
  `$in` and from `hasIntersection` values, answers value-first membership over a relation false,
  and answers `==`/`!=` inside `$elemMatch` as `{ $in: [] }` / `{ $exists: true }` (MongoDB
  refuses `$expr` there). Previously `R.attr.n in ["5", 2]` matched `n == 5` and
  `tags.exists(t, t.name == 0)` matched a tag named `"0"` (over-grant fix). Nothing newly throws.
- `hasIntersection` accepts the value-first operand order (`hasIntersection(["a","b"], R.attr.list)`)
  instead of throwing "Invalid operands". Widening only
  ([#387](https://github.com/cerbos/query-plan-adapters/issues/387)).

## Example application

[`example/`](example/) installs the packed adapter and runs it against a live PDP and MongoDB over
the shared [demo domain](../demo/README.md), including pagination and composition with an
application filter:

```bash
# from the repository root
demo/scripts/run-example.sh mongoose
```

## Development

Edit `src/`. `npm run build` (`tsc --build`) emits the published surface to `lib/`, which is
gitignored and leaves the tests out; `npm run typecheck` is the check that covers `src/` and every
`*.test.ts`.

| Command | What it does | Needs |
| --- | --- | --- |
| `npm test` | Caller-supplied options the corpus cannot vary (`valueParser` incl. `ObjectId` coercion, function mappers, the `nullAttributeRepresentation` boundary), the refusal type, the timestamp literal contract, the no-`$lookup` source scan and malformed input | Node only |
| `npm run typecheck` | Type-checks `src/` and the tests | Node only |
| `npm run mongo` | Starts the pinned MongoDB ([`MONGO_IMAGE`](MONGO_IMAGE)) on port 27017 | Docker |
| `npm run test:adversarial` | The documents each recorded golden plan returns on real MongoDB equal the recorded `check()` decisions, for both pinned PDPs | `npm run mongo` in another shell |

No suite starts a PDP. The harness reads the golden files under `../conformance/golden/` and applies
[`conformance-ledger.json`](conformance-ledger.json): a case with no entry must return exactly the
recorded allowed ids, and an `unsupported` case must throw `UnsupportedQueryPlanError`. See
"The harness contract" in [conformance/README.md](../conformance/README.md). CI also runs the
harness against [`MONGO_NEXT_IMAGE`](MONGO_NEXT_IMAGE).
