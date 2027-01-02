# cerbos-jpa

> **Alpha release — `0.1.0-alpha.1`.** Operator coverage is stable; the API and the field/relation
> mapping shapes may still change before `1.0`. Feedback welcome.

[Cerbos](https://cerbos.dev) query plan adapter for [Jakarta Persistence](https://jakarta.ee/specifications/persistence/)
(JPA). Converts a Cerbos `PlanResources` response into a criteria API `Predicate` for a
`CriteriaQuery`, with no framework beyond a JPA provider: plain Hibernate ORM, Quarkus, Jakarta EE,
Micronaut Data JPA, or anything else that hands you an `EntityManager`.

On Spring Data JPA, use [`spring-data`](../spring-data/), which wraps this adapter and returns a
`Specification`.

## Install

The adapter is **not published to Maven Central yet**. Build it and install it into your local
Maven repository first, from a checkout of this repository:

```bash
cd jpa
./gradlew publishToMavenLocal   # needs JDK 17+
```

Then depend on it, with `mavenLocal()` among your Gradle repositories.

Gradle:

```kotlin
repositories {
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("dev.cerbos:cerbos-jpa:0.1.0-alpha.1")
    implementation("dev.cerbos:cerbos-sdk-java:0.20.1") // to call the PDP
}
```

Maven:

```xml
<dependency>
    <groupId>dev.cerbos</groupId>
    <artifactId>cerbos-jpa</artifactId>
    <version>0.1.0-alpha.1</version>
</dependency>
```

Requirements:

- JDK 17+.
- Jakarta Persistence 3.1 or 3.2 (`jakarta.persistence:jakarta.persistence-api`), supplied by
  your application, with Hibernate ORM 6.6 or 7. CI runs every suite on Hibernate 6.6.0, the
  latest 6.6 and the latest 7.x release (see [Building](#building)); earlier 7.x minors are untested. Other providers (EclipseLink, OpenJPA) are untested.
- The adapter collates strings itself on MySQL and PostgreSQL; on SQL Server and MariaDB, string
  columns the mapping references need a byte-exact collation — see
  [Database collation requirements](#database-collation-requirements).

## Quick start

```java
import dev.cerbos.queryplan.jpa.AttributeMapping;
import dev.cerbos.queryplan.jpa.JpaQueryPlanAdapter;
import dev.cerbos.queryplan.jpa.QueryPlanFilter;
import dev.cerbos.sdk.CerbosBlockingClient;
import dev.cerbos.sdk.PlanResourcesResult;
import dev.cerbos.sdk.builders.Principal;
import dev.cerbos.sdk.builders.Resource;

import jakarta.persistence.EntityManager;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.Root;

import java.util.List;
import java.util.Map;

// Cerbos resource attributes -> JPA paths / relations on your entity
static final Map<String, AttributeMapping> MAPPING = Map.of(
    "request.resource.attr.ownerId",    AttributeMapping.field("owner.id"),
    "request.resource.attr.isPublic",   AttributeMapping.field("isPublic"),
    "request.resource.attr.department", AttributeMapping.field("department"),
    "request.resource.attr.tags",       AttributeMapping.relation("tags", Map.of(
        "name", AttributeMapping.field("name"))));

List<Contact> viewableContacts(CerbosBlockingClient cerbos, EntityManager em) {
    PlanResourcesResult plan = cerbos.plan(
        Principal.newInstance("alice", "USER"),
        Resource.newInstance("contact"),
        List.of("view"));

    // Optional: skip the database round trip when nothing is allowed.
    if (plan.isAlwaysDenied()) {
        return List.of();
    }

    QueryPlanFilter allowed = JpaQueryPlanAdapter.toFilter(plan, MAPPING);

    CriteriaBuilder cb = em.getCriteriaBuilder();
    CriteriaQuery<Contact> query = cb.createQuery(Contact.class);
    Root<Contact> root = query.from(Contact.class);
    query.select(root).where(allowed.toPredicate(root, query, cb));
    return em.createQuery(query).getResultList();
}
```

The filter covers every plan kind, so you never switch on it:

| Plan kind | Predicate |
|---|---|
| `KIND_ALWAYS_ALLOWED` | always true (`cb.conjunction()`); `isAlwaysAllowed()` says so if you would rather omit the `WHERE` |
| `KIND_ALWAYS_DENIED` | always false (`cb.disjunction()`, `1=0`) |
| `KIND_CONDITIONAL` | the translated predicate tree |

`toFilter` also accepts the raw `PlanResourcesResponse` protobuf.

**Build a predicate per query.** A `QueryPlanFilter` is immutable and can be shared, but each
`toPredicate` call returns a `Predicate` bound to the `Root` it was given, and Hibernate rejects it
under another root. A pager that runs a `COUNT` beside its select calls `toPredicate` once for each.
Compose the predicate with your own like any other:

```java
query.where(cb.and(
    allowed.toPredicate(root, query, cb),
    cb.like(root.get("name"), "Smith%")));
```

> [!WARNING]
> **The filter is SELECT-only.** Never use its predicate in a `CriteriaDelete`, a `CriteriaUpdate`
> or any other bulk operation. Hibernate's multi-table bulk delete first clears
> `@ElementCollection` / join tables using the same predicate, which removes the rows the correlated
> subquery reads — the delete removes 0 entities while destroying their collection rows, and under a
> blocklist policy the now-ownerless rows become visible to everyone. When `root` is not one of
> `query`'s roots, a relation throws `UnsupportedOperationException` before anything is deleted.
> Select ids, then delete by id.

### Frameworks

Anything that exposes a `CriteriaBuilder` takes the predicate directly:

| Framework | Where the predicate goes |
|---|---|
| Plain Hibernate ORM, Jakarta EE | `CriteriaQuery.where(...)` on the injected or created `EntityManager`, as above |
| Quarkus (Hibernate ORM, Panache) | `CriteriaQuery.where(...)` on the injected `EntityManager` / `Session` |
| Micronaut Data JPA | a `QuerySpecification` (it receives the query, which relations correlate to): `allowed::toPredicate` |
| Spring Data JPA | [`spring-data`](../spring-data/) |

## Field mapping

Map each `request.resource.attr.<name>` to a JPA path or an association:

| Helper | Use for |
|---|---|
| `AttributeMapping.field("aPath")` | A column, an `@Embedded` dotted path (`"details.width"`), or a to-one path (`"owner.id"`) |
| `AttributeMapping.field("aPath", NullAttributeRepresentation.EXPLICIT)` | Same, declaring the attribute's NULL convention (see [below](#declare-the-convention-per-attribute)) |
| `AttributeMapping.relation("tags")` | `@ElementCollection<String>` — the elements are the values |
| `AttributeMapping.relation("tags", "name")` | `@OneToMany<Tag>` where `name` stands in for the element in `in` / `hasIntersection` |
| `AttributeMapping.relation("tags", Map.of("name", field("name")))` | `@OneToMany<Tag>` with member fields for lambda bodies (`t.name`); nested values may be `relation(...)` for multi-hop chains |
| `AttributeMapping.relation("tags", "name", Map.of(...))` | Both a default member field and nested member fields |
| `AttributeMapping.relation(...).withPositionField("position")` | Any relation, declaring the member field that holds each element's zero-based index in the list sent to `check()`, so positional reads (`R.attr.tags[0]`) translate |

`relation(...)` names a JPA association, so the correlated subquery is a criteria association join
and Hibernate applies that association's own `@SQLRestriction` and discriminator (see
[Mapping hazards](#mapping-hazards)). A dotted `field` path through a to-one association is a LEFT
join.

A plan variable the mapping does not name, or names the wrong way round for its operator (a
`relation` compared as a scalar, a `field` walked by a macro), throws `UnmappedAttributeException`
rather than guessing a column.

### Column types

A mapped column must be a `String`, `Boolean`, `Byte`, `Short`, `Integer`, `Long`, `Double`,
`BigDecimal` or date-time attribute (primitives included). The plan does not say how the
application turned an enum, `UUID` or `Character` into the attribute the PDP saw (`name()`,
`toString()`, upper case), nor whether a `Float` was widened or rounded, so a plan reading a
column of any other type throws `UnmappedAttributeException`. Comparing such a column with a guess
returned rows the PDP denies: `status != "DRAFT"` on an `@Enumerated` field matched drafts.

To filter on an `@Enumerated(EnumType.STRING)` column, map a read-only `String` view of the same
column and point the attribute at it, sending the enum's `name()` to the PDP:

```java
@Enumerated(EnumType.STRING)
private Status status;

@Column(name = "status", insertable = false, updatable = false)
private String statusName;
```

A `String` attribute declared as a fixed-width `char(n)` column, through
`@Column(columnDefinition = "char(5)")` or `@JdbcTypeCode(SqlTypes.CHAR)`, also throws
`UnmappedAttributeException`: the database compares and measures the value without its padding,
while the PDP received it padded, so `code == "ab"` matched `"ab   "`. The adapter cannot see a
column that only the schema makes `char(n)`; map `varchar` columns, or trim the attribute the
application sends to match what your database compares.

A date-time column compared with a string, bare, inside `in`, or matched with `startsWith`,
`endsWith` or `contains`, throws `UnsupportedPlanShapeException`: CEL compares the string the PDP
received, the database compares dates. Use `timestamp()`.

### Map-valued attributes

An attribute that is a map in the policy (`R.attr.parent`, a to-one relation or an embedded
object) is mapped per field: `request.resource.attr.parent.aBool` to `"parent.aBool"`, and so on.
The operators CEL applies to the map as a whole then read that mapping:

- Its **key set** is the mapped field names, so send `check()` exactly those keys, each absent
  when its own mapping says so (`OMITTED`). `"k" in R.attr.parent` is whether the caller sent
  `k`; `R.attr.parent.exists(k, body)` / `.all(k, body)` fold the body over each mapped key as a
  string constant, and the two-variable form binds the key's own attribute to the value variable,
  so `R.attr.obj.exists(k, v, k == "inner" && v.startsWith("x"))` reads `obj.inner`. A key the
  mapping does not name throws `UnmappedAttributeException`, and a key mapped as a `relation`
  refuses the macro, since its rows cannot say whether the caller sent the key.
- It is **present** (`has(R.attr.parent)`) exactly when the to-one hop its fields are read
  through is present; a map whose fields sit on the row itself (`R.attr.obj` above) is present on
  every row. Fields read through different associations have no one hop and are refused.
- A missing map is a CEL error under every one of these, so the row is UNKNOWN under both
  polarities, as a missing to-one hop is elsewhere.

### Declaring the translation: `Options`

Every setting lives in one immutable record, `JpaQueryPlanAdapter.Options`. `toFilter(plan,
mapping)` is shorthand for `toFilter(plan, Options.of(mapping))`.

```java
import dev.cerbos.queryplan.jpa.JpaQueryPlanAdapter.Options;

Options options = Options.of(MAPPING)
    .withOperatorOverrides(overrides)                                      // Map<String, OperatorFunction>
    .withNullAttributeRepresentation(NullAttributeRepresentation.EXPLICIT) // default OMITTED
    .withMaxMacroDepth(8);                                                 // default 5

QueryPlanFilter allowed = JpaQueryPlanAdapter.toFilter(plan, options);
```

| Option | Default | See |
|---|---|---|
| mapping | — (required) | [Field mapping](#field-mapping) |
| `withOperatorOverrides` | none | [Operator overrides](#operator-overrides) |
| `withNullAttributeRepresentation` | `OMITTED` | [NULL attribute representation](#null-attribute-representation) |
| `withMaxMacroDepth` | 5 | [Nested collection macros](#nested-collection-macros-multiply-correlated-subqueries--depth-is-bounded) |

Collections are copied on construction and each `with…` returns a new instance, so build an
`Options` once and share it across threads.

### Handling refusals

A shape the adapter cannot translate throws instead of emitting a best-effort filter. There are
three exception types, all extending `IllegalArgumentException`:

| Exception | Meaning | What to do |
|---|---|---|
| `UnsupportedPlanShapeException` | Well-formed plan the Criteria API cannot express faithfully — a regex `LIKE` cannot spell, casts, list index without a declared position field, `int()` arithmetic that may overflow int64, `except()` outside `size()` and short list equality, macros nested past the depth bound | Rewrite the policy, register an `OperatorFunction` where [Not yet supported](#not-yet-supported) says one reaches, or use per-row `check()` |
| `UnmappedAttributeException` | The mapping doesn't cover the plan — unmapped variable, `Relation` where a scalar is needed (or vice versa), a column type the adapter cannot compare (see [Column types](#column-types)), a temporal column type that doesn't pin an instant | Change the mapping |
| `MalformedPlanException` | The plan breaks the planner's wire contract — wrong arity, lambda without a variable, conditional plan without a condition | Hand-built plan, or an upstream bug to report |

A conditional plan is translated when `toPredicate` builds its predicate, so that is where these
are raised — except the `NullAttributeRepresentation.OMITTED` check and a missing condition, which
`toFilter` raises. The bulk-delete guard is a separate `UnsupportedOperationException`.

### Operator overrides

An `OperatorFunction` replaces the translation of one operator:

```java
Map<String, OperatorFunction> overrides = Map.of(
    "matches", (cb, field, value) ->
        cb.isTrue(cb.function("regexp_like", Boolean.class, field, cb.literal(value.toString()))));

QueryPlanFilter allowed = JpaQueryPlanAdapter.toFilter(plan,
    Options.of(MAPPING).withOperatorOverrides(overrides));
```

An override replaces the adapter's semantics with yours. Database regex dialects are not RE2, so
this one is only correct if every pattern your policies use means the same thing in both. The
conformance corpus does not test overrides.

The signature is `Predicate apply(CriteriaBuilder cb, Expression<?> field, Object value)`. An override
is consulted only where the adapter has resolved a `(field, value)` pair for a top-level operator:

- **Reached:** `eq`/`ne`/`lt`/`gt`/`le`/`ge` (value-first forms under the mirrored name; `add`-folded,
  null-RHS and arithmetic-vs-constant forms included, the constant a `Double`, or a `Long` under
  `int()`), `string()` over a boolean column (receives the
  column and a `Boolean`) or a string column (the column and the `String`), `contains`/`startsWith`/`endsWith` with a **column** receiver, scalar
  `in`, a bare boolean attribute (as `eq`), unknown leaf operators such as `matches`, and timestamp
  comparisons (value is the parsed `java.time.Instant`, including for column types the default
  rejects). `not` wraps the built predicate, so an override applies under both polarities.
- **Not reached:** operand-level refusals (`mod`, casts, list indexing), every correlated-subquery
  shape (macros, `size(...)`, `in`/`hasIntersection` over a `Relation`, `in(R.attr.x, R.attr.coll)`),
  field-to-field comparisons, constant-receiver string matches (`"a,b".contains(R.attr.x)`), and
  `hasIntersection` over a plain `Field` (built as `path IN (values)` directly).

The `OperatorFunction` Javadoc is the authoritative list.

## NULL attribute representation

`R.attr.x == null` plans the same way however your application represents a NULL column in the
attributes it sends to `check()`, so tell the adapter which convention you use:

| Attributes you send for a NULL column | `check()` on that row | `IS NULL` filter |
|---|---|---|
| `{"x": null}` — explicit null | allow | selects it — aligned |
| `{}` — attribute omitted | **deny** (missing attribute) | selects it — **over-grants** |

The default is `OMITTED`, the convention that fails closed when the guess is wrong: every null
comparison operand against an undeclared attribute throws
`UnsupportedPlanShapeException` instead of emitting a filter that returns denied rows. This check is
eager (in `toFilter`), and it rejects every such null operand, including aligned ones like
`x != null`, because a leaf can't tell whether an enclosing `not` will flip it
([#302](https://github.com/cerbos/query-plan-adapters/issues/302)). Declare `OMITTED` on the
attribute itself (below) and `eq`/`ne` against a bare null translate instead. If you send NULL
columns as explicit nulls, pass `EXPLICIT`, which translates `== null` to `IS NULL`:

```java
JpaQueryPlanAdapter.toFilter(plan,
    Options.of(mapping).withNullAttributeRepresentation(NullAttributeRepresentation.EXPLICIT));
```

### Declare the convention per attribute

One policy suite can use both conventions, so you can declare it per attribute; the call-level
option covers only undeclared attributes:

```java
Map<String, AttributeMapping> mapping = Map.of(
    // sent as an explicit null when the column is NULL
    "request.resource.attr.owner",
    AttributeMapping.field("ownerId", NullAttributeRepresentation.EXPLICIT),
    // undeclared: the call-level default applies
    "request.resource.attr.department", AttributeMapping.field("department"));
```

Declaring `EXPLICIT` asserts the column can be NULL **and** a NULL reaches `check()` as an explicit
null. The equality family (`eq`, `ne`, `in`) over it then never renders as SQL UNKNOWN, so
`null != "x"` includes the row as CEL does. Ordering and string operators are unchanged (a null
receiver is a CEL error, which denies like UNKNOWN). Undeclared attributes follow the call-level
option.

Declaring `OMITTED` asserts a NULL reaches `check()` as a missing attribute. `x == null` and
`x != null` against it then translate three-valued: a NULL column is UNKNOWN under both polarities,
as CEL's missing-attribute error denies under both, so `x == null` selects no row and `x != null`
selects exactly the non-NULL ones. Other null operands (a null in an `in` list, say) still throw, as
does a registered override for `eq`/`ne`, which would receive the null.

A field-to-field `==`/`!=` between an `EXPLICIT` attribute and an undeclared or `OMITTED` one is
definite for a NULL on the explicit side and UNKNOWN for a NULL on the other. See [#308](https://github.com/cerbos/query-plan-adapters/issues/308)
and [ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md).

## Database collation requirements

CEL compares strings byte for byte and orders them by code point:
`R.attr.department == "finance"` denies a row holding `"Finance"`. Under Hibernate the adapter
does not trust the column's collation for that. `ExactStringFunctionContributor`, discovered
through `META-INF/services`, registers the collations below, and every string `==`, `!=`, `in`,
`contains`/`startsWith`/`endsWith`, `hasIntersection`, `hierarchy(...)`, `matches(...)`,
`int()` of a string, `string()` and `+` comparison reads its string side through them:

- **MySQL:** `(convert(x using utf8mb4) collate utf8mb4_0900_bin)`, byte-exact and NO PAD,
  so the default `utf8mb4_0900_ai_ci` no longer matches `'Finance'` for `'finance'`, and
  `utf8mb4_0900_as_cs` no longer ignores a soft hyphen
  ([#474](https://github.com/cerbos/query-plan-adapters/issues/474)). A comparison over a column
  whose own collation differs cannot use that column's index. It is
  registered whatever server version Hibernate reports, so it holds with JDBC metadata access
  off; MySQL before 8.0.17 rejects the query. MariaDB gets no collation: give its string columns
  a byte-exact NO PAD collation yourself, such as `utf8mb4_nopad_bin`.
- **PostgreSQL:** equality is exact under any deterministic collation and is left alone. Every
  string ordering (`<`, `<=`, `>`, `>=`) runs under `collate "C"`, since a linguistic collation
  such as `en_US.utf8` sorts `'One'` after `'a'`
  ([#489](https://github.com/cerbos/query-plan-adapters/issues/489)). Avoid nondeterministic ICU
  collations and `citext`.
- **SQL Server:** nothing is registered. Use a `*_CS_AS` collation (e.g.
  `Latin1_General_100_CS_AS`) on every string column the mapping references; the CI defaults are
  case- and accent-insensitive, so `WHERE department = 'finance'` returns the `'Finance'` row the
  PDP denied, a silent over-grant.
- **H2, Oracle:** safe by default, unless you opt into case-insensitive behaviour. H2 orders strings
  by UTF-16 code unit (Java's `String.compareTo`), not by code point as CEL does, so on every
  store the adapter refuses an ordering against a literal holding a character at or above
  U+D800 (an astral character, or U+E000–U+FFFF): only such a literal can be ordered
  differently by the two.

An `OperatorFunction` override builds its own predicate, so it compares under the column's
collation unless it collates itself.

CI runs the conformance suite on PostgreSQL initialised under ICU's `en-US` and on MySQL under its
default `utf8mb4_0900_ai_ci`, with mixed-case and soft-hyphen (`h6`) seeds. Reproduce locally:

```bash
ADAPTER_TEST_DB=postgres ./gradlew test --tests AdversarialConformanceTest
ADAPTER_TEST_DB=mysql    ./gradlew test --tests AdversarialConformanceTest
# Another server collation, e.g. case-sensitive but not byte-exact
ADAPTER_TEST_DB=mysql ADAPTER_TEST_MYSQL_COLLATION=utf8mb4_0900_as_cs \
  ./gradlew test --tests AdversarialConformanceTest
```

## Supported operators

| Cerbos operator | JPA Criteria translation |
|---|---|
| `and` / `or` / `not` | `cb.and` / `cb.or` / `cb.not` |
| `eq` / `ne` | `cb.equal` / `cb.notEqual`; `null` RHS becomes `isNull` / `isNotNull` (`R.attr.x != null` arrives as `ne` against null) |
| `lt` / `gt` / `le` / `ge` | `cb.lessThan` / `greaterThan` / `lessThanOrEqualTo` / `greaterThanOrEqualTo` |
| Value-first (`5 < R.attr.x`) | Normalized field-first with the operator mirrored |
| `in` | `path.in(values)`, or correlated `EXISTS` over a relation |
| `R.attr.x in coll.map(t, body)` over a literal list or a relation | `size(coll.filter(t, R.attr.x == body)) > 0` as a strict count, UNKNOWN when any element's body errors, as CEL's `map` does |
| `R.attr.x in coll.filter(t, p)` over a literal list or a relation | `size(coll.filter(t, p ? R.attr.x == t : false)) > 0`, UNKNOWN when any element's `p` errors, as CEL's `filter` does |
| `R.attr.x in a + b`, each part a literal list or a direct relation | `R.attr.x in a OR R.attr.x in b`; neither part can error, so the disjunction errors only where the needle does |
| `R.attr.x in [R.attr.a, "c"]`, `[R.attr.a, R.attr.b].exists(s, ...)` / `.all(s, ...)` | Each element folded into an `OR` (`AND` for `all`) of per-element predicates, under a guard that is UNKNOWN when any computed element errors: CEL builds the list first, so one erroring element denies even where another decides the result |
| `rel.exists(i, v, body)` / `rel.all(i, v, body)` over a relation with `withPositionField` | The one-variable macro over `v`, with `i` read from the position field |
| `has(R.attr.m)`, `"k" in R.attr.m`, `R.attr.m.exists(k, body)` / `.all(k, body)` and their two-variable forms over a map-valued attribute mapped per field | The map's hop `IS NOT NULL`; the key's own presence test; the body folded over each mapped key as a string constant (`OR` for `exists`, `AND` for `all`), each term guarded by the key's presence, with the value variable renamed to the key's attribute. UNKNOWN when the map is missing (see [Map-valued attributes](#map-valued-attributes)) |
| A list where CEL needs a boolean: `filter(...)`, `map(...)`, `except(...)` or `intersect(...)` as the condition or a conjunct | UNKNOWN: a list has no boolean overload, so CEL errors on every row and the PDP denies it |
| `rel.isSubset([...])` | `rel.all(e, e in [...])` |
| `intersect(a, b) == []` / `!= []` | `!hasIntersection(a, b)` / `hasIntersection(a, b)` |
| `L.hasAny(S)`, `L.hasAll(S)`, `L.hasOnly(S)`, `L.hasExactly(S)`, `S` a literal list | `hasIntersection(L, S)`, one `hasIntersection(L, [s])` per element, `L.isSubset(S)`, and both |
| `{"k": v, ...}[R.attr.x] == c` / `!=` | `R.attr.x IN (keys whose value equals c)` when `R.attr.x` is one of the map's keys, UNKNOWN otherwise, as CEL errors on a missing key |
| `R.attr.m["k"]` with `R.attr.m.k` mapped | Read as the mapped attribute `R.attr.m.k` |
| Ternary inside list or string `+` (`["a"] + (c ? ["b"] : []) == [...]`), and under `in` (`"r" in (c ? ["r"] : [])`) | Each branch substituted in place and walked again, so constants fold |
| `in(R.attr.x, R.attr.coll)` | Correlated `EXISTS` comparing member to scalar; a `NULL` scalar matches a `NULL` member (CEL `null in [..., null]` is true) |
| `contains` / `startsWith` / `endsWith` | `cb.like` with `\`, `%`, `_`, `[` escaped; also the constant-receiver form (`"a,b".contains(R.attr.x)`) |
| Field-to-field `contains` / `startsWith` / `endsWith` | `LIKE` over a `REPLACE`-escaped column pattern with a NULL-needle guard |
| Field-to-field comparisons | `cb.equal(pathA, pathB)` and friends, including inside lambdas |
| `R.attr.coll == ["x"]`, `== []`, and `!=`, over a relation or its `map(t, t.f)` projection | `size(coll) == 1 && coll.exists(e, e == "x")` (`size(coll) == 0`): a list of at most one element has no order to compare. Longer lists need `withPositionField`, and are `size(coll) == n && coll[0] == v0 && ...` |
| `size(a.except(b))`, `a.except(b) == []` / `== [v]` | `size(a.filter(x, !(x in b)))`, as Cerbos keeps each element of `a` that `b` does not contain; equality with `[v]` is a difference of one element that equals `v` |
| `R.attr.list[i] <op> v`, `R.attr.list[i].f <op> v` (relation with `withPositionField`) | `list.exists(e, e.position = i && e <op> v)` as a three-valued score subquery; UNKNOWN when no element sits at `i` or `i` is not a non-negative integer, as CEL errors |
| `hasIntersection(coll, [...])`, `hasIntersection(coll.map(x, x.f), [...])` | Correlated `EXISTS` with `IN` (projected for `map`) |
| `size(coll) > 0` / `>= 1`; `== 0` / `<= 0` / `< 1`; `<op> N` | `EXISTS`; `NOT EXISTS`; correlated `COUNT` |
| `size(coll.filter(x, pred)) <op> N` | Correlated strict count, NULL-poisoned when any element body is undetermined; over a literal list, the same per-element `CASE` sum as `exists_one` |
| `size(string)` | `cb.length(column)` (see [Gotchas](#sizestring-counts-differently-for-astral-characters)) |
| `exists` / `all` / `filter` | One correlated aggregate scoring subquery with CEL's three-valued truth table |
| `exists_one` | Correlated strict count `= 1`, NULL-poisoned; over a literal list (a principal attribute the planner cannot unroll), a sum of per-element `CASE` terms, NULL when any element's body is UNKNOWN |
| Multi-hop relation chains (`R.attr.categories.subCategories`) | Correlated subquery through every hop; the chain is the flattened union of tail elements |
| Ternary (`cond ? a : b`) | `(cond AND cmp(a, v)) OR (NOT cond AND cmp(b, v))`, UNKNOWN when `cond` is NULL |
| `int(R.attr.d) <op> c` (`d` a `Double` or `Integer` column) | Solved for the column, since CEL truncates toward zero where SQL `CAST` rounds: `int(d) == 0` is `-1 < d < 1`; UNKNOWN for a NULL or out-of-int64-range column, as CEL errors |
| `int(R.attr.s) <op> c` (`s` a `String` column) | No `CAST`: `s` must be Go's base-10 integer (`[+-]?[0-9]+`, checked by `REPLACE`-ing the digits away), and its value is compared by sign, then by the length and lexical order of its digits with leading zeros trimmed; UNKNOWN for a malformed, out-of-int64-range or NULL string, as CEL errors |
| `int(R.attr.n) % k` (`n` an `Integer` column) | `MOD(n, k)`, which truncates toward zero as CEL does (`-5 % 2` is `-1`); a zero divisor is UNKNOWN |
| Arithmetic (`add`/`sub`/`mult`/`div`) in comparisons | `cb.sum`/`diff`/`prod`/`quot` in double space; a zero column divisor split out and compared as CEL's NaN / ±Infinity (see [Gotchas](#division-by-a-column-zero-divisors-compare-as-cels-nan-and-infinities)) |
| `eq(field, add(c1, c2))`, `eq(value, add(c, field))` | Constant fold; solve for `field` (string prefix/suffix strip, numeric subtract), unsolvable → `1=0` / `1=1` |
| String `+` in comparisons (`R.attr.a == "p:" + R.id`, `R.attr.a + R.attr.b == "x"`) | `cb.concat` when a string constant or `String` column sits under the `add`, any other leaf refused; UNKNOWN when a concatenated column is NULL |
| `timestamp(R.attr.t) <op> now() - duration(...)` | Temporal comparison for all six operators, both operand orders; column must be `Instant` or `OffsetDateTime`; NULL excluded (see [Gotchas](#timestamp-comparisons-plan-time-now-and-only-unambiguous-column-types)) |
| `timestamp(R.attr.t) + duration(d) <op> timestamp(c)` (also `- duration`) | Solved for the column, `t <op> c - d`; UNKNOWN where `t + d` would leave CEL's year 1 to 9999 range, as CEL errors |
| `timestamp(R.attr.t).timeSince() <op> duration(d)` | `t <op'> now - d`, with `now` read when the filter builds its predicate (see [Gotchas](#timestamp-comparisons-plan-time-now-and-only-unambiguous-column-types)) |
| `R.attr.x <op> timestamp(c)`, `<op>` an ordering | UNKNOWN: an attribute is never a CEL timestamp, so the ordering has no overload |
| `R.attr.s.upperAscii() <op> "text"` | 26 nested `REPLACE`s of each lowercase ASCII letter by its capital, compared byte for byte; SQL `UPPER` would fold non-ASCII letters too (`é`), which CEL's `upperAscii()` leaves alone |
| `string(R.attr.x) == "text"` / `!=` | By column type: a `String` column is compared as it stands; a `Boolean` column is `col = true`, `col = false`, or no row for any other constant; a `Double`/`Integer`/`Long` column is compared with the one double CEL renders as `text` (Go's shortest `%g`: `"-0.6"`, `"1e+06"`), or no row when none does. NULL excluded under both polarities |
| `hierarchy(...).overlaps / ancestorOf / descendentOf` | `IN` over ancestor prefixes; `LIKE 'a:b:%'` for descendants. With an empty delimiter (one segment per character) between a column and a constant: `IN` over character prefixes, `''` included, and `LIKE 'ab_%'` for strict descendants |
| A scalar against a list or map literal (`R.attr.s == {"a": 1}`, `R.attr.s in [["x"]]`) | Decided: CEL equality across types is false, so `==` matches no row and `!=` every present one; the planner's `list(...)` / `struct(...)` literal expressions are folded to constants first |
| `R.attr.s.matches("re")` (and `== true` / `== false`) | Where the pattern's language is exact in `LIKE`: each top-level alternative a finite set of strings (literals, escapes, classes, `\d \w \s`, POSIX classes, groups, `|`, bounded repetition, a leading `(?i)` over ASCII) anchored or not, as `=` / `IN` / `LIKE 's%'` / `'%s'` / `'%s%'`, an unbounded repetition at an unanchored end cut to its minimum (`x*a+b` searches for `ab`); `^...$` with `.*` / `.+` between finite parts, as `LIKE` plus `NOT LIKE '%\n%'` (RE2's `.` excludes a newline); `^[set]*$` / `^[set]+$` as `REPLACE` of every member leaving `''`. A pattern RE2 rejects (lookaround, backreference) is UNKNOWN, as CEL errors. A registered `matches` override takes precedence |
| Bare boolean variable | `cb.equal(path, true)` |

## Not yet supported

These throw `UnsupportedPlanShapeException` naming the operator — except the ambiguous-column
timestamp row, which is `UnmappedAttributeException` because a different mapping fixes it.
**Overridable: no** means the refusal happens while resolving an operand, before any override is
consulted.

| Construct | Example CEL | Overridable | Notes |
|---|---|---|---|
| `int()` arithmetic whose result may overflow int64, or over a `String` column | `int(R.attr.a) * int(R.attr.b) > 1`, `int(R.attr.aString) + 1 > 1` | no | CEL errors on an int64 overflow; the adapter guards the overflow a constant operand can cause and refuses the rest. `int(R.attr.x) / 2`, `%` and `+ - *` over `Integer`, `Long` and `Double` columns translate, truncating toward zero as CEL does. `size()` of a `String` column or of a whole collection is an int operand too (`size(R.attr.aString) / 2 > 1`, `int(R.attr.n) + size(R.attr.tags) <= 16`); `size(filter(...))` inside arithmetic is refused. A bare `R.attr.x % 2` or `int(R.attr.x) + R.attr.d` is a CEL type error on every row, translated as UNKNOWN (denies), not refused |
| Regex match `LIKE` cannot spell exactly | `R.attr.aString.matches("^[^x]+")`, `matches("a.b")` | yes (`matches`) | No portable RE2 predicate; override per dialect (`regexp_like`, `~`, `REGEXP`) if its regex means the same as RE2 for your patterns |
| Ordering a string against a literal holding a character at or above U+D800 | `R.attr.s < "h\u00e9llo\uFFFD"` | yes | CEL orders strings by code point; H2 compares UTF-16 code units, which put a surrogate pair before U+E000–U+FFFF |
| `exists_one` over a map-valued attribute, or a macro over one with a key mapped as a `relation` | `R.attr.parent.exists_one(k, k == "inner")` | no | Only `exists` and `all` fold over the mapped keys ([Map-valued attributes](#map-valued-attributes)); a relation's rows cannot say whether the caller sent the key |
| List indexing without a declared order | `R.attr.tags[0] == "x"` | no | JPA collections are unordered; declare `withPositionField(...)` on the relation |
| Type casts (`double()` other than over a numeric column compared with a number, `timestamp()` over a string, `int()` other than over a `Double`/`Integer`/`String` column compared with a number or in arithmetic, `string()` other than `==`/`!=` a string constant over a string, boolean or numeric column, over `int(column)`, or over a boolean expression; `string()` of a bare whole-number literal, including a ternary branch no other branch types) | `double(R.attr.aString) > 0`, `string(R.attr.aBool ? 1000000 : 0) == "1000000"` | no | No portable `CAST` in Criteria; `string(x) == "0"`, `"-0"`, `"NaN"` and `"±Inf"` are refused too, since SQL cannot tell the value CEL renders that way from its neighbours, and the plan does not say whether a whole literal is the int `1000000` or the double `1e+06` |
| `eq(map(...), [...])` | `R.attr.tags.map(t, t.id) == ["a", "b"]` | no | Use `hasIntersection(map(...), [...])` |
| Timestamp on an ambiguous column type | `timestamp(R.attr.createdAt) < now() - duration("24h")`, `createdAt` a `LocalDateTime`/`Date`/`String` | yes (the comparison operator) | These types don't pin an absolute instant; the override receives the parsed `Instant` |
| Other timestamp shapes | `timestamp(R.attr.a) < timestamp(R.attr.b)`, `timestamp()` in other arithmetic | no | Only `timestamp(field)`, shifted by a constant duration or under `timeSince()`, vs a constant is translated |
| `size(intersect(...))` | `size(intersect(R.attr.tags, ["a", "b"])) == 1` | no | Cerbos's `intersect()` keeps duplicates from whichever list is shorter, so its size depends on the two lengths row by row; compare it with `[]` instead |
| Two-variable macros other than `exists`/`all`, or over a relation without `withPositionField` | `R.attr.tags.exists_one(i, t, ...)` | no | The index needs a declared position; over a map-valued attribute the first variable is a key, which folds over the mapped keys |
| `eq`/`ne` between a relation without a declared position field and a list constant of two or more elements | `R.attr.tags == ["a", "b"]` | no | CEL list equality is ordered and a JPA collection has none; declare `withPositionField(...)`, or use `in`/`hasIntersection` |
| `except` compared with a list of two or more elements, or removing a computed list of two or more | `R.attr.tags.except(["a"]) == ["b", "c"]` | no | A list difference in SQL has no order to compare; `size(...)` of one and equality with at most one element translate, and one in boolean position is UNKNOWN as CEL errors |

## Conformance contract

The adapter replays the shared [conformance corpus](../conformance/README.md): for each recorded
plan of Cerbos PDP 0.58.0 and 0.57.0, it translates the plan, runs the query against 43 of the
corpus's 44 seed rows on H2, PostgreSQL and MySQL, and compares the returned ids with the `check()`
decisions the PDP recorded. The ledger lacks `null-list`, so j4 is not loaded, and `nul-in-string` on PostgreSQL, so k3 is not loaded there. No PDP runs in the test. Results for the current PDP (0.58.0), where the total is every
golden case of that tier; a case marked as a planner divergence is skipped, and counts toward the
total but not as passed:

| Tier | Passed / total |
| --- | --- |
| core | 35 / 45 |
| extended | 115 / 124 |
| adversarial | 622 / 790 |

Every case that does not pass is listed with its reason in
[`conformance-ledger.json`](conformance-ledger.json): 21 are `unsupported`, where the adapter
throws one of its refusal types (`UnsupportedPlanShapeException`, or `UnmappedAttributeException`
when the plan reads an attribute the mapping does not declare) rather than emit a filter. On 0.58.0,
three extended cases and four adversarial cases are planner divergences the corpus skips:
`arithmetic/add/int-literal-plus-constant` and `arithmetic/add/int-literal-negated`, where the
planner drops the int type of the literal in `R.attr.x + 1` while `check()` has no double + int
overload and denies every row (write `1.0`),
`type-mismatch/in/number-field-in-scalar-principal` and `type-mismatch/in/string-field-in-dyn-string`,
whose `in` over a scalar the plan and `check()` answer differently, and
three `composition/*` cases whose DENY condition reads `aNumber`, which j2 lacks: the plan's
`not(...)` of it denies j2, while `check()` receives `aNumber` as absent and treats the erroring
DENY as not matching ([#530](https://github.com/cerbos/query-plan-adapters/issues/530)).

Other guarantees:

- CEL type errors and missing-attribute errors survive negation. Numeric fields are never coerced to
  strings, and NaN ordering stays unknown rather than becoming a negatable false.
- An int beside a double in arithmetic (`int(R.attr.a) + R.attr.d`), and `%` over a double, are CEL
  no-overload errors on every row: the comparison is UNKNOWN under both polarities, so the rows are
  denied rather than computed. Int-typed arithmetic truncates and errors as CEL's does (a zero
  divisor, an int64 overflow).
- Constant NaN ordering follows Cerbos 0.55: an unordered comparison is false, so its negation is
  true (in 0.54 it was an error and stayed denied under negation).
- Bare comparisons between temporal columns throw: the database compares instants while CEL compares
  the attribute strings. Use `timestamp()` for instant comparison.
- An `eq`/`ne` null comparison against an attribute declared
  `AttributeMapping.field(path, NullAttributeRepresentation.OMITTED)` is UNKNOWN for a NULL column
  under both polarities; declared `EXPLICIT`, `eq`, `ne` and `in` include NULL rows where CEL's null
  value says they should (cerbos/query-plan-adapters#302, #308).

## Mapping hazards

The conformance contract proves the *plan* side. The other half is the *mapping*: **the rows the
subquery reads must be the rows the application put into the resource attributes.** The shared
corpus catalogues six ways that breaks, and every adapter records a position on each.

This adapter builds an **ORM-association subquery**: `AttributeMapping.relation("tags")` is reached
with `correlate(root).join("tags")`, so everything Hibernate applies to that association applies
here too.

**There is no option to declare a store-side predicate on the mapping** (unlike drizzle, ent, pgx and
prisma). Hibernate already applies your association filters; declaring one again would silently
drop rows the PDP permits. **Do not re-declare them.**

| Hazard | Position | Mechanism to check |
|---|---|---|
| Filtered association | **Reproduced by Hibernate** | `@SQLRestriction` (`@Where` before 6.3) on the collection applies however it is reached, explicit join included. `@Filter` applies only while *enabled on the session* — enable it on the session that runs the query; note `EntityManager.find()` ignores filters |
| Default scope on the target model | **Reproduced by Hibernate** | `@SQLRestriction` on the target entity applies to this subquery too. A soft-delete done as a repository convention is not — move it to `@SQLRestriction` |
| Subtype discrimination | **Reproduced by Hibernate** | An association typed to a `@DiscriminatorValue` subclass is restricted to it; one typed to the base type sees siblings, as the application does |
| To-one relation used as a collection | **Caller-owned** | A `@OneToOne(mappedBy = …)` whose foreign key has no unique constraint. Add the constraint |
| Composite association key | **Reproduced by JPA** | The mapping names the association, never its columns; Hibernate resolves `@JoinColumns` |
| Absent to-one parent | **Reproduced**, and proved by the corpus (`relation/all/to-one-chain`, `relation/or/two-hops-or-collection-exists` and siblings) | None — a missing parent is UNKNOWN under both polarities ([#309](https://github.com/cerbos/query-plan-adapters/issues/309), [#375](https://github.com/cerbos/query-plan-adapters/issues/375)); a dotted to-one `jpaPath` is a LEFT join so a disjunction's other branch still holds |

One more is this adapter's own. `withPositionField` asserts that the member field holds exactly the
element's index in the list sent to `check()`: `0` first, no gaps or duplicates. A column that
drifts from that order silently reads the wrong element, so derive the attribute list and the column
from one ordering.

The "Reproduced by Hibernate" rows are claims about Hibernate — see the
[Hibernate user guide](https://docs.jboss.org/hibernate/orm/current/userguide/html_single/Hibernate_User_Guide.html#pc-where)
and Hibernate's `OneToManySQLRestrictionTests`, and verify against the version you run. The adapter
is only as correct as the mapping is honest: keep one definition of what an association contains
for both the query side and the code that builds resource attributes.

## Gotchas

### `size(string)` counts differently for astral characters

CEL counts code points; SQL `LENGTH()` counts UTF-16 units (H2), characters (PostgreSQL) or bytes
(some MySQL collations). They differ only outside the BMP: `size("héllo🚀")` is 6 in CEL but
`LENGTH` may say 7. Keep length thresholds away from such values, or avoid `size(string)` over
data with emoji.

### Attribute arithmetic is double arithmetic — use double literals in policies

Attribute numbers are doubles in CEL, and there is no int/double cross overload: `R.attr.n + 1` is
an error in `check()` (every row denied) while `R.attr.n + 1.0` works. Both plan identically, so the
adapter translates the double reading (`/` is true division). Write `1.0`, `2.0` in policy
arithmetic over attributes.

### MySQL: keeping arithmetic IEEE-faithful

Applies only to **arithmetic inside a comparison** (`R.attr.n * 0.1 == 0.3`). Two MySQL defaults
evaluate it as exact decimal, where `3 * 0.1 == 0.3` is TRUE but CEL says FALSE — an over-grant:

- Hibernate's `MySQLDialect` casts to `decimal(53,20)`.
- Connector/J's default client-side prepared statements inline doubles as `DECIMAL` literals.

The adapter ships `MySqlDoubleCastFunctionContributor` (auto-discovered via `META-INF/services`),
which on MySQL renders `cast(col as double)` for every arithmetic column. That keeps both
prepared-statement modes correct with **no JDBC settings**. H2 and PostgreSQL are unaffected.

Set `useServerPrepStmts=true` in the JDBC URL if any of these apply:

- MariaDB.
- A non-Hibernate JPA provider (the adapter falls back to `cast(col as float(53))`).

CI's MySQL leg runs client-side mode so `arithmetic/multiply/inexact-fraction-equals` catches a regression;
`ADAPTER_TEST_MYSQL_SERVER_PREP_STMTS=true` runs it server-side. Both must pass.

### Timestamp comparisons: plan-time `now()`, and only unambiguous column types

The planner folds `now() - duration("24h")` into a constant instant when it plans, so:

- The cutoff is frozen per plan. Re-plan per request if the window must track the clock; don't cache
  the filter.
- `timeSince()` is the exception: the planner leaves it unevaluated, so the adapter reads the JVM
  clock each time the filter builds its predicate and compares the column with
  `now - duration`.
- The column must be `java.time.Instant` or `java.time.OffsetDateTime` (Hibernate 6 stores both
  UTC-normalized). `LocalDateTime`, `java.util.Date` and `String` throw; if you know their zone
  semantics, register an `OperatorFunction` for the comparison operator (it receives an `Instant`).
- On MySQL these map to `TIMESTAMP`, which ends at 2038-01-19; use a `DATETIME(6)` column for later
  instants.

### Field-to-field string matching builds its pattern with `REPLACE`

`R.attr.a.contains(R.attr.b)` becomes `a LIKE CONCAT('%', <b escaped by nested REPLACE>, '%') ESCAPE '!'`
(`REPLACE` is portable across H2, PostgreSQL, MySQL, Oracle and SQL Server). A NULL needle excludes
the row under both polarities, matching CEL, and prevents `CONCAT` dialects that treat NULL as `''`
from matching everything.

### NULL columns follow CEL error semantics — even under negation

A CEL evaluation error denies, and the adapter reproduces this with SQL three-valued logic:

- Collection macros are tri-state: `items.all(t, t.qty > 0)` with a NULL `qty` is UNKNOWN under both
  `all` and `!all`; `exists` is still true if any element matches, `all` still false if any fails,
  `exists_one` errors on any unknown element. A macro over a direct relation whose body cannot be
  UNKNOWN skips the score and is a plain `EXISTS`, `NOT EXISTS` or count, which the store can
  answer without visiting the relation once per row: `==`, `!=` and `in` between a `String`
  attribute of the element that is the id or `@Basic(optional = false)` and string constants,
  joined by `&&`, `||` and `!`. `@Column(nullable = false)` alone is not read.
- A ternary with a NULL condition column is UNKNOWN, so `!(ternary)` can't include the row.
- `ne` against an unsolvable string concatenation reduces to `IS NOT NULL`, not `TRUE`.

### `has(...)` before PDP 0.57.0 does not filter a NULL column — write `!= null` instead

From Cerbos 0.57.0 the planner keeps `has(R.attr.x)` in the plan, and the adapter translates it from
the attribute's null convention: under `OMITTED` it is `x IS NOT NULL`, and under `EXPLICIT` it is
true for every row, since a NULL column reaches `check()` as a present null. The planner still drops a
`has(R.attr.x)` that only guards an access to `x`, as in `has(R.attr.x) && R.attr.x == "a"`, because
that access already denies a row without `x`.

On 0.56.0 and earlier, an attribute the plan request omits is unknown to the planner, which assumes
the data layer supplies it: for a mapped column, the column exists and only its value is open. So
the planner reads `has(R.attr.aOptionalString)` as the guard for the access beside it and folds it to
true by design. Alone it plans as `KIND_ALWAYS_ALLOWED`; composed, as in
`has(R.attr.aOptionalString) && R.attr.aNumber > 0`, only `R.attr.aNumber > 0` reaches the adapter,
so a row whose column is NULL is not excluded. The corpus's per-row `check()` calls send the same
omission as absent, where `has()` is false, so the two calls answer different questions: the corpus
declares both forms, `null/has/missing-attribute` and `null/has/composed-with-comparison`, as
planner divergences on 0.56.0.

**Workaround (PDP-verified):**

```
R.attr.aOptionalString != null
```

This plans as `ne(variable, null)` → `a_optional_string IS NOT NULL`, and `check()` agrees in every
case (missing → deny, explicit `null` → deny, present → allow). `has(R.attr.x) && R.attr.x != null`
produces the same plan, so it is a safe drop-in edit. The planner cannot make this rewrite for you:
`has()` is true for an attribute explicitly set to `null`, where `!= null` is false.

### Nested collection macros multiply correlated subqueries — depth is bounded

Each macro (`exists`/`exists_one`/`all`/`filter`/`size(filter(...))`) is one correlated subquery, but
its body is translated once per polarity, so a depth-`d` `exists` chain emits `2^d − 1` subqueries
(`3^d` for `exists_one` / `size(filter(...))`). Measured on H2 (`MacroNestingBenchmarkTest`, ~3 000
rows):

| depth | correlated subqueries | translate | execute |
|-------|-----------------------|-----------|---------|
| 1     | 1                     | ~0.2 ms   | ~1.7 ms |
| 2     | 3                     | ~0.3 ms   | ~2.2 ms |
| 3     | 7                     | ~0.6 ms   | ~2.8 ms |
| 4     | 15                    | ~1.3 ms   | ~5.9 ms |

Depth is capped at **5** by default; deeper plans throw `UnsupportedPlanShapeException`. Literal-list
folds count as levels too. The cap counts macro nesting, not expression size. To raise it:

```java
Options.of(MAPPING).withMaxMacroDepth(8)
```

A value below 1 throws a plain `IllegalArgumentException`.

### Division by a column: zero divisors compare as CEL's NaN and infinities

CEL `x / 0` is ±Infinity and `0 / 0` is NaN; SQL errors. A comparison against a division by a
column is split on the divisor: where it is zero, the NaN or infinity is compared in Java (so
`a / a != 2.0` allows a zero row, as CEL does), and elsewhere the division runs in SQL over
`NULLIF(divisor, 0)`. Arithmetic around the division is folded the same way when its other leaves
are constants (`a / a + 1.0 > 1.0`); arithmetic that also reads another column, or holds a second
such division, throws `UnsupportedPlanShapeException`, since SQL has no value that carries NaN
through it. Constant arithmetic (including `0/0 → NaN`) is folded in Java with IEEE semantics.

A non-zero dividend over `-0.0` is `-Infinity`, over `0.0` `+Infinity`, and SQL cannot read the
sign of a stored zero (`-0.0 = 0.0` holds). So when the divisor is a `Double` column or an
expression, and the two infinities decide the comparison differently (`a / d > 0.0`), it throws
`UnsupportedPlanShapeException`. An integral column divisor never holds `-0.0`, and `a / a` is NaN
at zero whatever the sign, so both still translate.

### Ternary with a `NULL` condition column excludes the row

The rewrite `(cond AND cmp(then, v)) OR (NOT cond AND cmp(else, v))` matches neither branch when
`cond` is NULL. That matches CEL (a null condition is an error, `check()` denies), unlike SQL
`CASE WHEN`, which would fall through to `ELSE`.

### Pin `protobuf-java` to the cerbos-sdk-java's gencode version

`cerbos-sdk-java` 0.20.1 is generated against `protobuf-java` 4.35.1. An **older** runtime on your
classpath (pinned, or pulled in transitively by gRPC) fails on first decode:

```text
com.google.protobuf.RuntimeVersion$ProtobufRuntimeVersionException:
  Detected incompatible Protobuf Gencode/Runtime versions when loading Principal:
  gencode 4.35.1, runtime 4.31.1. Runtime version cannot be older than the linked gencode version.
```

The adapter publishes a runtime-scope `protobuf-java` pin at the matching version. If your build
still resolves an older one, add it directly (BOMs such as Spring Boot's and Quarkus's don't
manage it):

```kotlin
implementation("com.google.protobuf:protobuf-java:4.35.1")
```

### `LIKE` escapes with `!`, not a backslash

Every `LIKE` the adapter emits declares `!` as its escape character and escapes `!`, `%`, `_` and
`[`. A backslash is spelled differently in SQL under MySQL's `NO_BACKSLASH_ESCAPES` and PostgreSQL's
`standard_conforming_strings = off`, and its query failed under either one.

### PostgreSQL: keep `standard_conforming_strings` on

Some string constants reach the SQL as literals rather than parameters, such as the constant in
`"literal".contains(R.attr.x)`. With `standard_conforming_strings = off` PostgreSQL reads a
backslash in a literal as an escape, so the constant is no longer the one in the policy, and the
filter can return rows Cerbos denies. The setting has been on by default since PostgreSQL 9.1. The
conformance harness's `pg-legacy-strings` [store variant](../conformance/README.md#store-variants)
shows `string/contains/value-first` returning the wrong rows with it off.

### MySQL `sql_mode`: not `ANSI`

Under the composite `ANSI` mode, MySQL aggregates a set function that reads an outer column in the
outer query. A nested `exists` or `all` over the same collection
(`R.attr.tags.exists(t, R.attr.tags.exists(u, u.id != t.id && u.name == t.name))`) then fails with
`Invalid use of group function`. The query errors rather than returning rows, so nothing is
over-granted, but the request fails.

### SQL Server `LIKE` `[` character classes

T-SQL treats `[...]` as a character class even with an `ESCAPE` clause, so `'[SEC]%'` would match
rows starting with S, E or C. The adapter escapes `[` as `![` in every pattern it generates
(constant LIKE, field-to-field `REPLACE`, hierarchy prefixes); elsewhere the escape is a no-op, which
the H2, PostgreSQL and MySQL legs verify. `]` is left alone — no class can open once `[` is escaped.

## Behaviour changes

- `LIKE` escapes with `!` instead of a backslash, so string matching works under MySQL's
  `NO_BACKSLASH_ESCAPES` and PostgreSQL's `standard_conforming_strings = off`, where the query used
  to fail.
- **Breaking:** the `dev.cerbos.queryplan.jpa.maxMacroDepth` system property and
  `JpaQueryPlanAdapter.MAX_MACRO_DEPTH_PROPERTY` are gone; set the bound with
  `Options.withMaxMacroDepth`. `Options.maxMacroDepth()` is an `int`.
- Fixed an over-grant: on MySQL the byte-exact string collation and the IEEE double cast were
  skipped when Hibernate built its dialect without JDBC metadata access (it then reports 8.0.0), so
  string comparisons ran under the column's case-insensitive collation.
- Fixed an over-grant: an attribute whose Java type is not `Boolean` read where CEL needs a boolean (`!R.attr.aString`) is CEL's type error, UNKNOWN under both polarities, where it was compared with `true`.
- New translations, where these used to throw: `has()`, `in` and `exists`/`all` (one- and
  two-variable) over a map-valued attribute mapped per field
  ([Map-valued attributes](#map-valued-attributes)); a `filter()`, `map()`, `except()` or
  `intersect()` where CEL needs a boolean, now UNKNOWN as the missing overload makes it; and a
  `matches()` pattern whose unbounded repetition sits at an unanchored end (`x*a+b`).
- **New adapter.** The translator moved here from `spring-data`, which now wraps it
  ([ADR 0013](../docs/adr/0013-spring-data-wraps-the-jpa-core.md)). Its types moved from
  `dev.cerbos.queryplan.springdata` to `dev.cerbos.queryplan.jpa`, `Options` from
  `SpringDataQueryPlanAdapter` to `JpaQueryPlanAdapter`, and the macro-depth system property is now
  `dev.cerbos.queryplan.jpa.maxMacroDepth`. The entries below are the translator's history under
  `spring-data`.
- **Breaking:** the call-level null representation defaults to `OMITTED`, in `Options.of` and in
  the overloads that take no `NullAttributeRepresentation`, where it defaulted to
  `EXPLICIT`. A caller that sends explicit nulls and set nothing now gets
  `UnsupportedPlanShapeException` on a null comparison; pass `EXPLICIT` to keep the old output
  ([#499](https://github.com/cerbos/query-plan-adapters/issues/499),
  [ADR 0011](../docs/adr/0011-denial-fails-closed-in-the-result.md)).
- **Fix ([#597](https://github.com/cerbos/query-plan-adapters/issues/597)):** `matches()` reads a
  repetition count as RE2 does. A count with a leading zero opens no repetition, so `^one{01}$` is
  the literal `one{01}`; it used to be read as `{1}` and matched the row `"one"` (over-grant fix).
  Nested counts whose copies multiply past 1000 (`(a{2}){600}`), and a count too long for an
  `int`, are a pattern RE2 rejects, so the condition is UNKNOWN. Nested counts of at most 16 each
  (`((a{10}){10}){11}`) used to be expanded into one long literal, whose negation matched every row
  (over-grant fix); larger ones were refused, and an over-long count threw
  `NumberFormatException`.
- New translations, where these used to throw: membership in a `map()` over a relation, in a
  `filter()`, in a list concatenation (`R.attr.x in R.attr.tags + ["a"]`) and in a list holding
  attributes (`R.attr.x in [R.attr.a]`); `exists`/`all` over a list holding attributes, and their
  two-variable form over a relation with `withPositionField`; `isSubset` of a relation;
  `intersect(...) == []`; a map literal indexed by an attribute; `R.attr.m["k"]` where `m.k` is
  mapped; a ternary inside list or string `+`, or as the collection of `in`; `upperAscii()`;
  `timestamp() ± duration()` and `timeSince()` compared with a constant.
- An attribute ordered against a `timestamp()` constant (`R.attr.s < now() - duration("1h")`) is
  now UNKNOWN, as the missing CEL overload makes it, instead of throwing.
- A two-variable lambda (`list.filter(i, v, ...)`) that does not translate now throws
  `UnsupportedPlanShapeException` instead of `MalformedPlanException`: the planner emits it.
- **Breaking:** a comparison against a division by a `Double` column or an expression that may be
  zero (`R.attr.a / R.attr.d > 0.0`) now throws `UnsupportedPlanShapeException` when the sign of
  that zero decides the result, instead of assuming a positive zero and over-granting rows holding
  `-0.0`. See [Division by a column](#division-by-a-column-zero-divisors-compare-as-cels-nan-and-infinities).
- `int(R.attr.x) <op> c` over a `Double`, `Integer` or `String` column now translates instead of
  throwing.
- `matches()` now translates without an override where `LIKE` spells the pattern's RE2 language
  exactly (see [Supported operators](#supported-operators)); a pattern RE2 rejects is UNKNOWN, as
  CEL errors. Other patterns still throw unless a `matches` override is registered, which still
  takes precedence.
- `size(...)` of an `except()` difference, and its equality with a list of at most one element,
  now translate instead of throwing, as does list equality of any length over a relation that
  declares `withPositionField` (and over its `map(t, t.f)` projection).
- The planner's `list(...)` and `struct(...)` literal expressions (lists of lists, maps, lists of
  maps) are folded to constants, and a scalar compared with a list or map literal is decided
  (false for `==`, true for `!=`) instead of throwing. Macros over a literal list of maps
  (`P.attr.items.exists(t, t.name == R.attr.x)`) now translate.
- `AttributeMapping.Relation#withPositionField` declares a relation's element order, and positional
  reads over such a relation (`R.attr.tags[0] == "x"`, `R.attr.tags[0].name == "x"`) now
  translate. `Relation` gains a `positionField` record component; the three-argument constructor
  is kept.
- `exists_one` and `size(filter(...))` over a literal list (a principal attribute longer than the
  planner unrolls), and membership in a `map()` over one, now translate instead of throwing.
- `==`/`!=` between a relation and a list constant of at most one element now translates instead of
  throwing.
- `int(R.attr.n) % k` over an `Integer` column now translates to `MOD` instead of throwing.
- Arithmetic composed on a division by a column (`a / a + 1.0 != 2.0`) now translates when its
  other leaves are constants, instead of throwing: a zero divisor gives CEL's NaN or infinity.
- String concatenation with a column (`R.attr.a == "p:" + R.id`, `R.attr.a + R.attr.b == "x"`,
  under any comparison operator) now translates to `CONCAT` instead of throwing.
- `string()` over a string or numeric column compared with a string constant (`==`/`!=`) now
  translates instead of throwing.
- A field-to-field `==`/`!=` between an `EXPLICIT` attribute and an undeclared or `OMITTED` one now
  translates instead of throwing `UnmappedAttributeException`.
- `==`/`!=` against a bare null on an attribute declared
  `AttributeMapping.field(path, NullAttributeRepresentation.OMITTED)` now translates instead of
  throwing: `x == null` selects no row and `x != null` exactly the non-NULL rows, and a NULL row
  stays out under negation. A call-level `OMITTED` still refuses them on undeclared attributes.
- [#509](https://github.com/cerbos/query-plan-adapters/issues/509): a collection macro nested over
  the relation an enclosing lambda iterates — `tags.exists(t, tags.exists(u, u.name != t.name))` —
  ranges its subquery over a fresh root pinned to the outer row by identity instead of joining off
  the correlated root. On Hibernate 7 the two `tags` joins got the same navigable path, the outer
  `t` rendered as the inner join, and the body compared each tag with itself: an under-grant, and
  an over-grant under negation. Hibernate 6.6 rendered it correctly and now emits one redundant
  self-join. **Breaking:** the same nesting over a relation owned by a collection element (rather
  than by the entity) now throws, since only an entity root can be given a fresh range variable.
- Membership in a **collection** mapping (`x in R.attr.list`, `hasIntersection(R.attr.list, [...])`,
  and `hasIntersection` over a `map()` projection) drops each constant whose type cannot equal the
  element column's before the SQL is built, since CEL's `"2" in [2]` is false. H2 used to coerce
  `'2'` onto a numeric element column and return rows the PDP denies, and Hibernate refused to
  build a Boolean-to-String comparison (`SemanticException`). Both now return what `check()`
  allows.
- Membership against a scalar **field** mapping (`R.attr.aNumber in ["5", 2]`) drops such a constant
  the same way; with none left it is false for a present value and still denied for a missing one.
  H2 used to coerce `'5'` onto the numeric column and return a row the PDP denies — an over-grant
  fix, fewer rows (`type-mismatch/in/number-field-in-mixed-literal-list`).
- **Breaking** — macro-depth bound now counts literal-list folds; a plan past the limit throws
  instead of emitting a filter. Default still 5
  ([#457](https://github.com/cerbos/query-plan-adapters/issues/457)).
- `hierarchy(R.attr.scope, "")` (empty delimiter) between a column and a constant is a
  per-character string prefix: `descendentOf` is `LIKE prefix || '_%'`, so the path itself no
  longer matches as the old `LIKE` did (`hierarchy/descendent-of/empty-delimiter` returned a row the
  PDP denies). Any other empty-delimiter shape throws.
- **Breaking** — bare comparisons between temporal columns throw; use `timestamp()`.
- A negated column-needle match (`!R.attr.a.contains(R.attr.b)`) no longer returns rows whose needle
  is NULL — an over-grant fix, fewer rows
  ([#387](https://github.com/cerbos/query-plan-adapters/issues/387)).
- A dotted `jpaPath` through a to-one association is a LEFT join rather than an implicit INNER
  join, so disjunctions whose other branch holds now return those rows — an under-grant fix, more
  rows ([#375](https://github.com/cerbos/query-plan-adapters/issues/375)).
- `string()` over a boolean column compared with a string constant now translates instead of
  throwing; `string()` over other types still throws.
- The `mod` refusal message no longer claims the condition "can never be satisfied by the PDP"; it
  names the unlowerable `int()` cast instead.
- Constant NaN ordering follows Cerbos 0.55 (unordered comparison is false, its negation true).

## Example application

[`example/`](example) is a plain Java program, Hibernate ORM with no framework, that resolves this
adapter from mavenLocal as a real Maven coordinate
([ADR 0002](../docs/adr/0002-examples-install-the-packed-artifact.md)) and runs the
[shared demo domain](../demo). Run it from the repository root with
`demo/scripts/run-example.sh jpa`. [`spring-data/example/`](../spring-data/example) shows the same
filter through Spring Data repositories.

## Development

### Building

JDK 17+. Gradle comes from the committed wrapper. The suites read `../conformance/`, so build in a
checkout of the **whole repository**; the conformance suite needs Docker on PostgreSQL and MySQL:

```bash
# From jpa/:
./gradlew build
```

| Variable | Values | Selects |
|---|---|---|
| `ADAPTER_TEST_DB` | `h2` (default), `postgres`, `mysql` | Database for the conformance suite |
| `ADAPTER_TEST_ORM` | `baseline` (default), `next`, `floor` | Hibernate 6.6 / Jakarta Persistence 3.1, Hibernate 7 / Jakarta Persistence 3.2, or Hibernate 6.6.0 / Jakarta Persistence 3.1 (declared in [`build.gradle.kts`](build.gradle.kts)); unknown values fail |
| `ADAPTER_TEST_MYSQL_COLLATION` | e.g. `utf8mb4_0900_as_cs` | Override the MySQL leg's server default `utf8mb4_0900_ai_ci` |
| `ADAPTER_TEST_MYSQL_SERVER_PREP_STMTS` | `true` | Run the MySQL leg with server-side prepared statements |

Hibernate 7 needs no translation change, and CI runs the conformance suite on H2, PostgreSQL and
MySQL under both ORM sets. `spring-data` builds against this directory through `includeBuild`, so a
change here runs its suites too.

### Testing

| Suite | Role | Needs |
|---|---|---|
| `JpaQueryPlanAdapterTest` | Call contract: malformed operands, overrides, mapping validation, macro depth, bulk-delete guard, plus corpus-gap shapes | H2 in-process |
| `RefusalTypesTest` | Which refusal type each refused corpus case and each malformed plan throws | nothing — no database |
| `AdversarialConformanceTest` | Conformance: every recorded golden plan of both PDPs replayed, rows compared with the recorded `check()` decisions; exceptions in [`conformance-ledger.json`](conformance-ledger.json) | H2 in-process, or Docker for PostgreSQL/MySQL |

```bash
./gradlew test                            # every suite
ADAPTER_TEST_DB=postgres ./gradlew test   # conformance suite on PostgreSQL
ADAPTER_TEST_DB=mysql ./gradlew test      # … on MySQL (see "Database collation requirements")
ADAPTER_TEST_ORM=next ./gradlew test      # every suite under Hibernate 7
ADAPTER_TEST_ORM=floor ./gradlew test     # every suite under Hibernate 6.6.0
```

The PostgreSQL and MySQL images are pinned by tag in [`POSTGRES_IMAGE`](POSTGRES_IMAGE)
and [`MYSQL_IMAGE`](MYSQL_IMAGE) (files, so Renovate's custom manager can bump them).
