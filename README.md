# Cerbos Query Plan Adapters

Turn a [Cerbos](https://cerbos.dev) query plan into a database filter, so a list query returns only
the records the current user is allowed to see.

You call Cerbos's [`PlanResources`](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan)
API with a principal, a resource kind and an action. Cerbos answers with one of three plan kinds:
**always allowed**, **always denied**, or **conditional** with an expression tree. An adapter turns
that tree into the native filter for your ORM or store (a Prisma `where`, a SQL fragment, a Mongo
query, an Elasticsearch query, and so on) using a mapping you provide from Cerbos attribute paths
(`request.resource.attr.status`) to your fields.

## Pick an adapter

| Store / ORM | Language | Install | Docs |
| --- | --- | --- | --- |
| Prisma | TypeScript | `npm install @cerbos/orm-prisma @cerbos/core` | [prisma](prisma/) |
| Drizzle ORM | TypeScript | `npm install @cerbos/orm-drizzle @cerbos/core` | [drizzle](drizzle/) |
| Mongoose | TypeScript | `npm install @cerbos/orm-mongoose @cerbos/core` | [mongoose](mongoose/) |
| Convex | TypeScript | `npm install @cerbos/orm-convex @cerbos/core` | [convex](convex/) |
| LangChain.js / ChromaDB | TypeScript | `npm install @cerbos/langchain-chromadb @cerbos/core` | [langchain-chromadb](langchain-chromadb/) |
| SQLAlchemy | Python | `pip install cerbos-sqlalchemy` | [sqlalchemy](sqlalchemy/) |
| DuckDB | Python | Not released yet (`cerbos-duckdb` on PyPI once tagged) | [duckdb](duckdb/) |
| Polars | Python | Not released yet (`cerbos-polars` on PyPI once tagged) | [polars](polars/) |
| Ent | Go | `go get github.com/cerbos/query-plan-adapters/ent` | [ent](ent/) |
| pgx / PostgreSQL | Go | `go get github.com/cerbos/query-plan-adapters/pgx` | [pgx](pgx/) |
| JPA (Hibernate, Quarkus, Jakarta EE, Micronaut) | Java | Build from source (not yet on Maven Central) | [jpa](jpa/) |
| Spring Data JPA | Java | Build from source (not yet on Maven Central) | [spring-data](spring-data/) |
| Elasticsearch | Java | Build from source (not yet on Maven Central) | [elasticsearch-java](elasticsearch-java/) |
| Exposed (alpha) | Kotlin | Build from source (not yet on Maven Central) | [exposed](exposed/) |
| ActiveRecord | Ruby | Not released yet | [activerecord](activerecord/) |
| Sequel | Ruby | Not released yet | [sequel](sequel/) |
| MongoDB driver / Mongoid | Ruby | Not released yet | [mongodb-ruby](mongodb-ruby/) |
| Entity Framework Core | C# / .NET | Not released yet (`Cerbos.QueryPlan.EntityFrameworkCore` on NuGet once tagged) | [efcore](efcore/) |

Each adapter's README starts with an install step and a quick-start snippet.

> [!WARNING]
> **The ActiveRecord, Sequel and MongoDB Ruby adapters are work-in-progress prototypes.** They
> are unreleased, have not been used in production, and their interfaces may change without
> deprecation. Do not rely on them to enforce access control in a live system yet.

## From a plan to a filtered query

Ask the policy decision point (PDP) for a plan with the principal, action and resource kind.
Cerbos evaluates what it knows and leaves conditions that depend on each record in the plan.
The adapter needs a mapping from those attributes to the fields, relations or expressions
that your application would send to Cerbos for that record.

| Plan | What to do with your existing query |
| --- | --- |
| Always allowed | Keep its tenant scope and application filters. Cerbos adds no restriction. |
| Always denied | Return no records. You can skip the query. |
| Conditional | Combine the authorization predicate with your existing filters using AND. |

Some adapters return the plan kind. Others give you a predicate or query you can use directly
for all three outcomes. For example, [Spring Data](spring-data/) returns a `Specification`
and [Polars](polars/) returns an expression. If translation fails, stop the query. Check the
adapter's `Conformance contract` for shapes it refuses.

### A literal prefix

Take the [case](conformance/cases/string.yaml) `string/starts-with/percent-in-needle`.
The condition `R.attr.aString.startsWith("100%")` becomes a `startsWith` expression with
two operands, `request.resource.attr.aString` and the literal `"100%"`. Map the first to
a text column. A SQL `LIKE '100%%'` would treat both percent signs as wildcards.

| [Seed](conformance/seeds.json) | Column value | Cerbos allows | Naive LIKE matches |
| --- | --- | --- | --- |
| a2 | `100%_done` | Yes | Yes |
| a3 | `100xdone` | No | Yes |

[Prisma](prisma/src/strings.ts) handles the literal prefix with a range under the
[required collation](prisma/README.md). The test checks which rows came back, so another
store can use its own exact prefix operation.

### Filtering before pagination

Apply the complete authorization condition before counting or paging. With
[Convex](convex/) and [LangChain.js / ChromaDB](langchain-chromadb/) you can opt into a
`postFilter`. A `prefilter` only narrows the candidates. Run the `postFilter` on every
candidate before returning any records. A top-k search that truncates candidates first can
return fewer than k authorized results.

## How the adapters are tested

- The [conformance corpus](conformance/) checks the rows. For each case, the generator
  records the plan and the seed IDs that Cerbos allowed on each applicable PDP release.
  Each harness queries its store and compares the IDs, or verifies the refusal recorded in
  its ledger. A planner divergence is tracked separately and skipped on the affected release.
- The [demo](demo/) checks how callers use the adapter. Each example application runs real
  queries against the same domain. The Go examples use a local `replace` directive. Other
  examples install the packaged adapter.

Contributors: start with [CLAUDE.md](CLAUDE.md), [conformance/README.md](conformance/README.md) and
[CODING_STANDARDS.md](CODING_STANDARDS.md).

## License

[Apache 2.0](LICENSE)
