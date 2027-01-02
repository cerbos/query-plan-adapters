# Cerbos + MongoDB Ruby driver adapter

> [!WARNING]
> **Work-in-progress prototype.** This gem has not been released, has not been used in
> production, and its interface can still change without a deprecation. Do not depend on it to
> enforce access control in a live system yet.

`cerbos-mongodb` takes a [Cerbos](https://cerbos.dev) query plan
([PlanResources API](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan))
and turns it into a MongoDB query filter for the official
[Ruby driver](https://www.mongodb.com/docs/ruby-driver/current/), so the authorization rules in
your Cerbos policies are enforced by MongoDB instead of by application code.

The filter is a plain `Hash` with `String` keys whose values are Strings, numbers, booleans, `nil`,
Arrays, Hashes and `Time` — nothing a BSON encoder does not take — so it works with whichever
version of the `mongo` gem your application already uses. The gem has **no runtime dependency**.

## Requirements

- Ruby 3.3 or newer
- MongoDB 7.0 or newer (CI runs the conformance suite against real 7.0 and 9.0 servers)
- The official `mongo` driver (2.x) in your application, and a Cerbos client to obtain a plan —
  the [Cerbos Ruby SDK](https://github.com/cerbos/cerbos-sdk-ruby) (`cerbos` gem)

## Usage

```ruby
require "cerbos"
require "cerbos/mongodb"
require "mongo"

cerbos = Cerbos::Client.new("localhost:3593", tls: false)
documents = Mongo::Client.new("mongodb://localhost:27017/app")[:documents]

plan = cerbos.plan_resources(
  principal: {id: "alice", roles: ["user"]},
  resource: {kind: "document"},
  action: "view"
)

result = Cerbos::MongoDB.query_plan_to_filter(
  plan: plan,
  mapper: {
    "request.resource.attr.ownerId" => {field: "owner_id", value_type: :object_id},
    "request.resource.attr.public" => {field: "is_public", value_type: :boolean}
  }
)

visible = result.always_denied? ? [] : documents.find(result.filter).to_a
```

`result.kind` is `"KIND_ALWAYS_ALLOWED"`, `"KIND_ALWAYS_DENIED"` or `"KIND_CONDITIONAL"`
(`always_allowed?`, `always_denied?`, `conditional?`). `result.filter` is always safe to run as-is:
`{}` for an unconditional allow, `{"$expr" => false}` for an unconditional deny, and the
translated filter otherwise. Skipping the query on a denial is an optimisation, never required.

Combine it with your own predicate under `$and`, and page, sort or count as usual:

```ruby
documents.find("$and" => [result.filter, {"archived" => false}]).sort(_id: 1).skip(20).limit(10)
documents.count_documents(result.filter)
documents.aggregate([{"$match" => result.filter}, ...])
```

### Mongoid

For a [Mongoid](https://www.mongodb.com/docs/mongoid/current/) model, use the optional helper, which
returns an ordinary chainable criteria:

```ruby
require "cerbos/mongodb/mongoid"

result = Cerbos::MongoDB.query_plan_to_filter(plan: plan, mapper: mapper)
Cerbos::MongoDB::Mongoid.criteria(Document, result).where(archived: false).order(title: 1).skip(20).limit(10)
```

It returns `Document.none` for an unconditional deny and the scope unchanged for an unconditional
allow, and accepts a criteria as well as a model (`criteria(current_user.documents, result)`).

**Do not pass the filter to `Model.where` yourself.** Mongoid converts every constant in a query
to the declared type of the field it is compared with, before the query is sent; CEL never does.
Measured against a real MongoDB with typed fields:

| policy | bare `Model.where(filter)` sends | result |
| --- | --- | --- |
| `R.attr.flag == 1` (`Boolean` field) | `flag == true` | returns documents the PDP denies |
| `R.attr.n < "3"` (`Integer` field) | `n < 3` | returns documents the PDP denies |
| `R.attr.flag != 0` (`Boolean` field) | `flag != false` | drops documents the PDP allows |
| `R.attr.x > -1e19` (`Float` field) | an Integer too large for BSON | raises |

The helper wraps each condition in `Mongoid::RawValue`, Mongoid's own opt-out from that
conversion, once for each `$and`/`$or`/`$nor` around it, since Mongoid converts it again at each
level. The criteria's selector is then the adapter's filter verbatim (Mongoid still drops a
repeated clause from `$and`/`$or`/`$nor`, which changes nothing). Both are asserted for every
corpus case. Mongoid is not a dependency of the gem: only `cerbos/mongodb/mongoid` loads it, and
it is tested against Mongoid 9. Mongoid treats `id` as an alias of `_id`, so map a plan variable to
`"_id"` rather than to `"id"`.

`plan:` accepts a `Cerbos::Output::PlanResources` from the Ruby SDK, the parsed JSON of a
`PlanResources` response (with the plan at the top level or under `filter`), or any object with
`kind` and `condition`.

### Mapper

A mapper tells the adapter where each plan variable lives in your documents. It is a Hash keyed
by the variable name, or anything responding to `call(name)` that returns the same config (or
`nil`). Keys may be Symbols or Strings; **an unknown key raises**, because a misspelt `nullable`
silently ignored would drop a guard.

```ruby
{
  "request.resource.id" => {field: "_id", value_type: :object_id},
  "request.resource.attr.title" => {field: "title", value_type: :string},
  "request.resource.attr.deletedAt" => {field: "deleted_at", value_type: :date_time, nullable: true},
  "request.resource.attr.owner" => {relation: {name: "owner", type: :one, fields: {"id" => {field: "_id"}}}},
  "request.resource.attr.tags" => {relation: {name: "tags", type: :many, field: "name"}}
}
```

| Key | Meaning |
| --- | --- |
| `field` | The document path; dotted for a subdocument. |
| `nullable` | A stored `null` is a **missing** Cerbos attribute (the application omits it from `check()`). Comparisons then keep null documents out, and a `not` CEL is certain to evaluate keeps the guard outside its `$nor`; a `not` that may skip the field (a ternary branch, a lambda body) or reads it through a to-many relation is refused. Do not set it where `null` is an explicit Cerbos value. Left undeclared, it follows the call's [`null_attribute_representation:`](#null-attribute-representation): off under `:explicit`, on under `:omitted`. |
| `value_parser` | Rewrites each constant compared with the field. An expression (a field compared with another field, a ternary) and a string function cannot apply it, so a plan that reads the field that way is refused, unless the field declares `value_type: :object_id`. |
| `value_type` | `:number`, `:string`, `:boolean`, `:date_time` or `:object_id` (see [ObjectIds](#objectids)). Unknown values raise `MapperError`. Declares the field a scalar: a field with neither `value_type` nor `value_parser` may hold an array, which a query matches by any element where CEL compares the list whole, so each comparison with a constant also checks the field is not an array. Settles an equality or an ordering against a constant of another type without a query, and refuses shapes a stored `Date` cannot answer (a bare comparison of two date fields: MongoDB has discarded the strings CEL compares). |
| `relation` | `type: :one` for an embedded subdocument (a to-one hop, required to be present outside any negation), `type: :many` for an array of subdocuments (`$elemMatch`). `field` names the element field the relation stands for, `fields` maps element fields, `requires_parent` names an optional to-one parent array the path is reached through. |

### ObjectIds

**Declare every `BSON::ObjectId` field, or array of them, as `value_type: :object_id`.** The driver
sends a constant as it is, and a string never equals an ObjectId, so an undeclared `owner_id`
answers `R.attr.ownerId != P.id` and `!(P.id in R.attr.members)` with every document. The adapter
assumes your application sends each id to `check()` as its lower-case hex string (`id.to_s`):

- A constant that is 24 lower-case hex digits is sent as a `BSON::ObjectId` (the `bson` gem, which
  the `mongo` driver depends on). Any other constant, such as a service account's principal id or an
  upper-case spelling, stays a string, which equals no stored id, as in CEL.
- A field compared with another field, inside a ternary, or with a string function is read as its
  hex string, so `R.attr.ownerId != R.attr.ownerName` compares what CEL compares.
- An ordering against a string that is not an ObjectId's hex is refused.

A `value_parser` such as `->(id) { BSON::ObjectId.from_string(id) }` without the type still
converts constants for a plain comparison, but the adapter cannot tell what the field stores, so it
refuses the field inside an expression or a string function, and does not apply a parser that turns
an upper-case spelling into an ObjectId.

**An unmapped reference raises `Cerbos::MongoDB::MapperError`** rather than being used verbatim as
a document path. No real document stores `request.resource.attr.status`, and MongoDB's `$ne` and
`$nor` match every document a path is absent from, so a missing entry used to turn
`R.attr.status != "x"` into a filter returning the whole collection
([#492](https://github.com/cerbos/query-plan-adapters/issues/492)). If your documents really do use
Cerbos's attribute paths as field names, declare each one with an entry that names no field (`{}`,
or `{nullable: true}`), or return one from a callable mapper.

**A field the policy reads as a scalar must be stored as a scalar.** MongoDB's query operators
match an array when any element matches, so `R.attr.status == "x"` matches a document storing
`status: ["x", "y"]`, where CEL compares a list with a string and denies. Store a list attribute as
an array, map it as a `type: :many` relation or a field the policy only reads as a list, and keep
every other mapped field scalar.

### NULL attribute representation

`R.attr.x == null` reaches the adapter as the same plan node however your application sends a NULL
field to `check()`, so it has to be told:

| attributes you send for a NULL field | `check()` on that document | null-matching filter |
| --- | --- | --- |
| `{"x" => nil}` — explicit null | allow | selects it — aligned |
| `{}` — attribute omitted | **deny** (missing attribute) | selects it — **over-grants** |

`null_attribute_representation:` defaults to `:omitted`, the convention that fails closed when the
guess is wrong. If you send NULL fields as explicit nulls, pass `:explicit`:

```ruby
Cerbos::MongoDB.query_plan_to_filter(plan: plan, mapper: mapper, null_attribute_representation: :explicit)
```

The call-level option is the default for every mapper entry that does not declare `nullable`, so
under `:omitted`, the default, the adapter:

- refuses every null comparison operand instead of translating it. The refusal is wider than the
  shapes that actually over-grant, because a leaf cannot tell whether an enclosing `not` will flip
  it ([#302](https://github.com/cerbos/query-plan-adapters/issues/302));
- treats every entry that does not declare `nullable` as `nullable: true`, relation `fields` and
  the element fields of a collection macro included. A comparison ANDs `{field => {"$ne" => nil}}`
  in front of it, so `R.attr.x != "a"` no longer returns the documents `x` is missing or null in,
  which `check()` denies. A `not` over such a field is handled as it is for a declared-nullable
  field: the guard is ANDed outside the `$nor`, and where CEL may leave the field unread (a ternary
  branch, a lambda body) the adapter raises `Cerbos::MongoDB::UnsupportedError` instead
  ([#493](https://github.com/cerbos/query-plan-adapters/issues/493)).

`nullable: false` opts an entry out: it asserts the field is always stored and never null, and the
entry translates as it does under `:explicit`. Declare it where you know that, because a nullable
guard is a `$ne: null`, which MongoDB applies per element to an array field: an array that holds a
`null` element is excluded too. Under `:explicit`, `nullable: true` on one entry is the
per-attribute way to declare the omitted convention, and is what lets one mapping mix the two.

## Supported operators

| Category | Operators | MongoDB |
| --- | --- | --- |
| Logical | `and`, `or`, `not` | `$and`, `$or`, `$nor` — with every evaluation guard ANDed *outside* the `$nor` |
| Comparisons | `eq`, `ne`, `lt`, `le`, `gt`, `ge` | query operators against a constant (value-first spellings are mirrored); `$expr` between two fields or around an expression |
| Membership | `in`, `hasIntersection`, `hasAll`, `hasAny`, `hasOnly`, `hasExactly` | `$in`, or `$elemMatch` over a `type: :many` relation; `hasIntersection(map(...), [...])` over one; the set functions as `hasIntersection` and `isSubset`, between a list and a literal or between two lists |
| Strings | `contains`, `startsWith`, `endsWith`, `matches` | an escaped, `\z`-anchored `$regex`; `matches` accepts the RE2/PCRE2 common subset (literals, `.`, `*`, `+`, `?`, leading `^`, trailing `$`) |
| Collections | `exists`, `all`, `lambda` | `$elemMatch` scoped to the element; over a literal list above the planner's unroll limit, folded to `$or`/`$and`, or evaluated inside `$expr` where one such macro holds another, so the filter does not multiply per level |
| Expressions | `add`, `sub`, `mult`, `div`, `mod`, `if`, `size`, `index`, `get-field`, `string`, `timestamp`, `upperAscii`, `lowerAscii`, `getFullYear` | aggregation operators inside `$expr`, each with the guard that keeps out documents on which CEL raises |
| Hierarchies | `hierarchy`, `ancestorOf`, `descendentOf`, `overlaps` | a literal prefix `$regex` and an ancestor `$in` |
| Presence | `has` | `$exists`, or `$ne: null` for a `nullable` field and a `type: :one` relation; a negation also requires the to-one parent the selection reads through. A presence test over a `type: :many` relation is refused |

Anything else raises `Cerbos::MongoDB::UnsupportedError`. Every error is a `Cerbos::MongoDB::Error`.

From Cerbos 0.57.0 the planner keeps `has(R.attr.x)` in the plan (0.56.0 and earlier fold it to
true on an attribute the plan request omits, so there write `R.attr.x != null` instead). Presence
follows `x`'s null convention: a document has `x` when its path is stored, and, where `x` is
`nullable` (a stored null is a missing attribute), when its value is not null. A `type: :one`
relation is present when its subdocument is stored and not null. `has()` raises only when it
selects through a missing to-one parent (`has(R.attr.parent.x)` on a parentless document), which
denies under both polarities, so `!has(...)` requires the parent outside its `$nor`, and the
three-valued evaluation answers that document with an error. The planner still drops a
`has(R.attr.x)` that only guards an access to `x`, as in `has(R.attr.x) && R.attr.x == "a"`,
because that access already denies a document without `x`.

## Conformance contract

The adapter is replayed against the shared [conformance corpus](../conformance/README.md): the plans
and `check()` decisions recorded from Cerbos PDP 0.58.0 (and 0.57.0), executed as real MongoDB
queries over the corpus's 44 seed documents on MongoDB 7.0 and 9.0, once through the Ruby driver
and once through `Cerbos::MongoDB::Mongoid.criteria` on typed Mongoid models. Passed cases on the
current PDP, 0.58.0, identical on both servers and through both, where the total is every golden
case in that tier:

| Tier | Passed / total |
| --- | --- |
| core | 45 / 45 |
| extended | 119 / 124 |
| adversarial | 739 / 790 |

Cases marked as a planner divergence in their golden file are skipped, not compared: no adapter can
pass them. On 0.58.0 that is three extended cases and four adversarial cases. `arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated`: the planner
drops the int type of the literal in `R.attr.x + 1`, while `check()` has no double + int overload
and denies every row; write `1.0`. `type-mismatch/in/number-field-in-scalar-principal` and
`type-mismatch/in/string-field-in-dyn-string`: the planner rewrites `in` over a scalar container to
`==`, where `check()` has no such overload and denies
([#596](https://github.com/cerbos/query-plan-adapters/issues/596)). Three `composition/*` cases whose DENY condition reads
`aNumber`, which j2 lacks: the plan's `not(...)` of it denies j2, while `checkResource` treats the
erroring deny rule as not matching and allows the document
([#530](https://github.com/cerbos/query-plan-adapters/issues/530)). Every other case that does not pass is refused with a `Cerbos::MongoDB::Error`;
none returns wrong documents. [`conformance-ledger.json`](conformance-ledger.json) lists each one
with its reason.

The refused set is macros and `in` over a to-one relation, `has()` over a to-many relation, and a two-variable macro over a map (CEL
iterates a map's keys), `string()`
over a ternary of integral constants of 1e6 or more whose int or double type the plan does not
carry, a bare comparison of a
date field with a string or another field (a stored date has lost the string CEL compares), a regular expression using a case-insensitive non-ASCII character, a
group flag or named group, `\p`/`\Q` and other escapes RE2 has and PCRE2 reads otherwise, or a counted
repetition nested in another, and a comparison with
a map constant or with a list holding a list, a map or NaN (MongoDB compares embedded documents in
stored field order and NaN equal to NaN).

What a query filter cannot say is evaluated in CEL's three-valued logic inside `$expr`: every
condition is true, false, or null for a CEL error, `&&`, `||`, `exists()`, `all()` and
`exists_one()` fold errors as CEL does, and a condition is kept where it is true (a negated one
where it is false), so an error denies under both polarities. That covers a macro whose body
reads the enclosing document, holds arithmetic or a ternary, or nests a macro over the same
collection, and a negation over a macro or over a nullable field CEL may not read. A ternary
evaluates, and guards, only the branch its condition selects. `int()` truncates a number toward
zero inside (-2^63, 2^63) and reads a string only as a whole signed base-10 int64; `double()` reads
a number, or a string that is a decimal floating-point literal (Go also reads `Inf`, `NaN` and
hexadecimal forms, which are denied here rather than guessed at). Arithmetic over a CEL int
(`int()`, `size()`, `%`) is int64 arithmetic: overflow, division and `%` by zero are errors, and
division truncates toward zero; an attribute beside an int has no overload and is denied. `+` with no constant
to settle its overload follows the operands' runtime types, as CEL does: two strings concatenate,
two numbers add, two lists concatenate. Other arithmetic is CEL's double arithmetic: each operand is converted with `$toDouble`, a division by
zero gives IEEE 754's NaN or signed infinity where `$divide` would abort the query, and every
comparison inside `$expr` answers NaN as CEL does (false, but true for `!=`) where MongoDB orders
NaN below every number and equal to itself; an ordering between two types CEL cannot order is an
error. A list constant is compared whole inside `$expr` with a field, a to-many relation's
projection or a `map()` over one, element by element and in order, as CEL does; `filter()` keeps
the elements whose condition is true and raises if any raises; `except()` keeps the elements of
the first list the second does not contain, repeats included (null where either holds a list or a
map); a hierarchy the filter cannot compare with a literal prefix (a field on both sides, a path
built with `list()`, an empty separator, which splits into code points as Go's `strings.Split` does)
is compared as an array of segments; `map()` projects each element and raises if any projection does, and
`hasIntersection` against a list holding a one-key map constant compares it as a value; `intersect()`
walks the shorter list as Cerbos does, keeping its repeats, and `isSubset()` tests every element; `+`
with a list operand concatenates; a map literal indexed by an attribute reads the value under that
key (a missing key is an error), and `x["key"]` takes the mapping of `x.key`; `exists()`, `all()`
and `exists_one()` range over a list built from attributes, and over a mapped list by position with
two variables; `upperAscii()` and `lowerAscii()` are `$toUpper` and `$toLower` on a string, and
`getFullYear()` of a timestamp is `$year`, in UTC; `dyn()` around a list is read as the list, and a
list where CEL needs a boolean is an error under either polarity, as `hasIntersection` against a
map is; a duration is its milliseconds, `timeSince()`
reads the server's `$$NOW`, and a timestamp ± a duration outside CEL's range is an error; a timestamp
or a duration against a value of another type is false under `==` and an error under an ordering;
and exists_one()
over a literal list of up to 32 elements expands to "this one and no other". A `matches()`
pattern is parsed as RE2 and written as the PCRE2 pattern that matches the same strings: `$` as
`\z`, `.` as `[^\n]`, `\s` as RE2's `[\t\n\f\r ]` (PCRE2's also holds the vertical tab), a POSIX
class as its ASCII set, a class member as a code point, and a brace that is not a repetition as a
literal; a pattern that is not valid RE2 (a lookahead, a backreference, a nested or oversized
repetition, a reversed range) raises in CEL and is denied under either polarity.

It started from the [Mongoose adapter](../mongoose/)'s MongoDB semantics, and its ledger is now a
strict subset of Mongoose's: the three-valued evaluation, IEEE 754 division, CEL int arithmetic,
`int()`/`double()`, whole-list comparisons, `exists_one()` and the RE2-to-PCRE2 translation above have no Mongoose counterpart
yet.

The harness uses the `nullable: true` mapper flag for the attributes whose NULL the corpus sends
as a *missing* attribute (`aString`, `aNumber` and `aBool` among them, which seeds j1, j2 and j3
leave NULL), so `== null` against them selects nothing, as CEL's missing-attribute error demands.
Under a negation the non-null guard is ANDed outside the `$nor`, and a negated ordering against a
constant is translated as its complement (`!(x > 3)` as `x <= 3`), so a missing field is denied
under both polarities. A declared `value_type` answers an ordering against a constant of another
type as CEL does: false under either polarity. The call-wide `null_attribute_representation: :omitted` has no case spelling, since
the harness uses one mapping, so the contract suite covers it.

### How it is tested

```bash
./scripts/test.sh                                                        # everything (needs Docker)
./scripts/test.sh spec/adapter_contract_spec.rb spec/mongoid_spec.rb     # offline
ADAPTER_TEST_MONGO_IMAGE_FILE=MONGO_NEXT_IMAGE ./scripts/test.sh spec/conformance_spec.rb
```

No suite starts a PDP.

- `spec/conformance_spec.rb` is the conformance harness. It replays every golden plan for both
  pinned PDPs against a real MongoDB server (`MONGO_IMAGE`, or `MONGO_NEXT_IMAGE`), through the
  driver and through Mongoid, and compares the ids with the recorded `check()` decisions. Each
  plan is fetched through the Cerbos Ruby SDK's client from an in-process stub PDP
  (`spec/support/stub_pdp.rb`) that answers with the recorded plan, so the adapter reads the SDK's
  output types.
  `scripts/test.sh` starts the server in Docker, pinned by tag, on a port Docker chooses.
- `spec/mongoid_spec.rb` asserts, offline, that the Mongoid criteria's selector is the emitted
  filter for every corpus case, and that a bare `where` is not.
- `spec/adapter_contract_spec.rb` covers what the corpus cannot vary: `value_parser`, callable
  mappers, unmapped references, mapper validation, the per-call null representation, the plan
  shapes accepted, the line between a refusal and a mapping mistake, and that no source file
  reaches a second collection.

A document whose number field holds NaN is outside this contract, since the PDP cannot receive one
([conformance mapping hazards](../conformance/README.md#mapping-hazards),
[#573](https://github.com/cerbos/query-plan-adapters/issues/573)). Comparisons inside `$expr` answer
NaN as CEL would, but a negated ordering against a constant, such as `!(x >= 1)`, is translated as
its complement and denies a NaN document.

## Mapping hazards

This adapter **builds no subquery**: a relation is a path inside the same document, so the filter
reads exactly the document the application stored. It emits no `$lookup`, `$graphLookup` or
`$unionWith`, and the contract suite asserts that against the source.

| Hazard | Position |
| --- | --- |
| Filtered association | Not applicable — no subquery |
| Default scope on the target model | Not applicable — no second collection is read |
| Subtype discrimination | **Caller-owned.** If several types share a collection, AND your own type predicate with the filter |
| To-one relation used as a collection | Not applicable — a document path holds exactly what the application stored |
| Composite association key | Not applicable — no join |
| Absent to-one parent | **Reproduced**, and proved by the corpus: a `type: :one` relation is required present outside any `$nor`, and `requires_parent` makes a count over a flattened parent UNKNOWN rather than 0 |

## Example

[`example/`](example/) installs the packed gem and runs the shared demo domain's five usage shapes
against a real MongoDB: `../demo/scripts/run-example.sh mongodb-ruby`.
