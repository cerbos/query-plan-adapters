# Conformance corpus

Every adapter in this repository is proved against this corpus, end to end:

1. **One policy**, written as cases, one action per case.
2. **One dataset**: seed rows and a fixed principal.
3. **Golden files**, one per case and per PDP version: the plan the PDP returned, and which seed rows
   `check()` allowed.
4. **Per adapter**, a harness that loads the dataset into the adapter's real store, translates each
   recorded plan, runs the query, and asserts the returned ids are exactly the recorded allowed ids.
5. **Per adapter**, a ledger of the cases it cannot pass, and why.

The PDP is the oracle, and its answers are recorded. No adapter starts a PDP, and nobody writes
expected results by hand.

**The invariant: a shape an adapter cannot express must throw, never emit a filter.** A wrong filter
returns rows the PDP denies. A throw is a bug report.

```bash
go -C conformance/generator run .          # rebuild policy, dataset and goldens (Docker)
go -C conformance/generator run . -check   # CI: fail if anything committed is stale
conformance/scripts/validate-corpus.sh     # offline: ledgers, pins, vendored Go tree, README tables; every adapter's CI
conformance/scripts/run-harness.sh <adapter>   # one adapter's harness, its store started and torn down
```

## Layout

| Path | What it is | Edited by |
|---|---|---|
| `cases/<area>.yaml` | The cases: id, tier, intent, trap, and the Cerbos condition (or rules). **The source of truth.** | hand |
| `seeds.json`, `derived-fields.json` | The dataset as rows: seed resources and the fixed principal. | hand |
| `pdp-versions.json` | The two pinned PDPs: `current` (N) and `previous` (N-1), each as tag and digest. The only PDP pin in the repository. | `scripts/bump-pdp.sh` |
| `policies/conformance.yaml` | The resource policy built from the cases (resource kind `conformance`). | generator |
| `policies/derived_roles.yaml` | The one derived role the composition cases import. | hand |
| `resources.json` | The dataset as the PDP sees it: the principal, and each seed's `check()` resource. | generator |
| `golden/<tag>/<case id>.json` | For each PDP: the plan, the allowed ids, and the case's intent and trap. | generator |
| `golden/CHANGES.md` | What changed between the previous and current PDP. | generator |
| `../<adapter>/**/planner-operators.*`, `PlannerOperators.*`, `planner_operators.rb` | The operators the goldens hold, for the adapters that refuse any other before translating (see [the output paths](generator/plannerops.go)). | generator |
| `generator/` | The Go program that writes everything marked "generator". | hand |
| `domains/` | The domain stress kit: ten domain models with their own policies and goldens, and each adapter's harness for them, run by hand and outside CI ([domains/README.md](domains/README.md)). | hand, `domains/kit` |

A file marked "generator" changes only by editing the cases or the dataset and re-running the
generator. CI's `-check` fails on a hand-edited or stale one.

## Case ids

Every case is named `<area>/<operator>/<variant>`, and the id is also the Cerbos action name:

```
string/starts-with/percent-in-needle
comparison/less-or-equal/value-first
relation/equals/one-hop-string
collection/exists/negated
```

- **area** is the construct under test. The areas are:
  - `comparison`, `logic`, `conditional` (ternary)
  - `null`, `membership` (`in`)
  - `string`, `regex`, `size`, `arithmetic`
  - `cast`, `timestamp`, `hierarchy`
  - `collection` (macros over resource lists)
  - `relation` (the to-one `parent` and the `mainCategory` join chain)
  - `principal` (macros over `P.attr.*`), `identifier` (`R.id`)
  - `type-mismatch`, `composition` (several rules for one action)
  - `column` (an attribute stored in a typed column; see "Typed columns")
- **operator** is the defining CEL operator, spelled out: `equals`, `greater-or-equal`, `starts-with`,
  `exists-one`, `has-intersection`, and so on.
- **variant** describes the shape: `value-first`, `negated`, `field-to-field`, `null-element`,
  `empty-collection`. It never holds an issue number or a legacy abbreviation.

Every case also carries:

- **tier**, one of three:
  - `core`: the everyday shapes every adapter should support.
  - `extended`: less common features, such as hierarchy, regex, casts and composition.
  - `adversarial`: a shape that exists to catch one specific mistranslation.
- **intent**: one line saying what the shape is.
- **trap**: one line saying what a naive translation gets wrong.
- **since** (optional): the first PDP tag whose CEL environment compiles the condition, such as
  `0.58.0` for `hasAll`. The previous PDP's policy and goldens leave the case out, and
  `golden/CHANGES.md` lists it as new on the current PDP. Drop it once the previous pin reaches it.

To write a new adapter, work through the tree tier by tier.

## Golden files

Each golden file is self-contained:

```json
{
  "id": "string/starts-with/percent-in-needle",
  "pdp": "0.55.0",
  "tier": "adversarial",
  "intent": "startsWith with a needle containing a literal % (\"100%\").",
  "trap": "A LIKE translation that does not escape % turns it into a wildcard and matches rows the PDP denies.",
  "rules": [{"effect": "EFFECT_ALLOW", "roles": ["USER"], "condition": {"match": {"expr": "R.attr.aString.startsWith(\"100%\")"}}}],
  "request": {"action": "string/starts-with/percent-in-needle", "resourceKind": "conformance"},
  "plan": {"kind": "KIND_CONDITIONAL", "condition": {"expression": {"operator": "startsWith", "operands": [{"variable": "request.resource.attr.aString"}, {"value": "100%"}]}}},
  "planError": null,
  "allowed": ["a2"],
  "oracle": "discriminating",
  "degenerateReason": null,
  "plannerDivergence": null
}
```

The `plan` comes from the `filter` in `PlanResources`. The [recorder](generator/pdp.go) sorts
map literal fields and replaces the clock-dependent timestamp described below. It plans each
case [three times](generator/golden.go) to catch any remaining variation. For `allowed`, it
batches the resources in `resources.json` into checks with the same principal and action, then
records the IDs allowed by the PDP.

- **`oracle`** is `empty` or `total` when no seed, or every seed, is allowed. That is only legal when
  the case declares `degenerate` with the reason, for example a planner fold or a type error that
  denies every row. The generator fails on an undeclared degenerate oracle, which usually means a
  discriminating seed is missing. A declaration can be limited to some PDP tags with `pdp: [...]`.
- **`plannerDivergence`** marks a case where the plan and `check()` disagree, so no adapter can
  pass: either a planner bug, or the two calls answering different questions (an attribute the
  request omits is unknown to the planner but absent to `check()`). Harnesses skip the comparison
  for that PDP tag. It is declared once, on the case.
- **Time.** The literal a plan folds `now() - duration("24h")` into is recorded as
  `"__NOW_MINUS_24H__"`. A harness substitutes the real value before translating. Seed timestamps are
  absolute and far from today, so the recorded decisions stay valid.

## The harness contract

Each adapter implements this once, in its own language. It needs no PDP.

1. **Load the dataset.** Store every row of `seeds.json` and `derived-fields.json` in the adapter's
   real store. `parentSeedId` is a real to-one relation (below). Map the attributes so that each row,
   read back through the mapping, is the resource in `resources.json`. One mapping serves every case;
   there are no per-case options. Drizzle also replays list-reading cases under `indexMappers`, on top
   of the single-mapper pass. A seed that `requires` a store capability the adapter's ledger
   `lacks` on this store is a resource that store cannot hold: do not load it, and strike its id
   from every golden's `allowed` before comparing.
2. **For each PDP in `pdp-versions.json`** (current and previous), **for each golden file**:
   - If `plannerDivergence` is set, skip the case.
   - **Fitness checks**, whatever the ledger says (skipped in a fuzz run):
     - *Determinism.* Translate the plan twice and assert both renderings (the SQL and its
       arguments, or the filter document) are equal, so map or set iteration order never reaches a
       filter. A plan holding `timeSince` is exempt: its translation reads the clock. Python
       compares against a child process run under another `PYTHONHASHSEED`.
     - *Unknown operator.* For each operator node in the plan, rename that one node to
       `qpa-unknown-operator` and assert translating throws the refusal type. A dispatch that falls
       through, a fold or rewrite that decides a subtree without reading it, or a positional read
       that never checks the operator in that position fails here. Adapters whose rewrites skip
       subtrees refuse any operator outside the set a Cerbos plan holds before translating. That
       set is the operators the goldens hold, which the generator writes into each of those
       adapters, so a PDP pin that brings a new operator changes every copy in one regeneration.
     - *Plain macro.* The body of `collection/exists/object-field-in-literal-list` compares a NOT
       NULL column with constants, so it cannot error. A harness whose adapter translates a
       relation macro to SQL asserts the rendered filter for that case is one plain `EXISTS`
       subquery: no second subquery looking for an erroring element, and no aggregate scored per
       outer row. Either makes the store visit the related table for every row (#801).
   - Look the case up in the adapter's ledger. An entry applies unless its `pdp` list excludes this tag.
   - Where the adapter's language has a Cerbos SDK that reshapes the `PlanResources` response
     (JavaScript, Python's HTTP client, Ruby), hand the adapter what that SDK returns: serve the
     recorded plan from a stubbed PDP and fetch it with the SDK's own client, over every
     transport the SDK offers (`@cerbos/http` and `@cerbos/grpc`; Python's HTTP and gRPC
     clients), never a hand-built imitation of its types. The stub writes numbers as protojson
     does (`-0` keeps its sign). The Go and Java SDKs return the protobuf itself, which those
     harnesses decode directly.
   - **No entry:** translate the plan, run the query, and assert the returned ids equal `allowed`
     exactly.
   - **`unsupported`:** assert that translating throws the adapter's refusal error type.
   - **`divergent`:** translate and run. Assert the result differs from `allowed`, so a fixed bug
     fails until its entry is removed.
3. **Stale-ledger guard.** Fail if the ledger names a case id that has no golden file.

That is the whole contract. The harness asserts no counts and pins no messages. The dataset
projection is recorded, so a field the harness forgets to store shows up as a wrong result rather than
a vacuous pass.

Every service image a harness starts is pinned in one constant file that adapter's suites share,
`<adapter>/<SERVICE>_IMAGE`, as `repo:tag`, never under `conformance/`, since a change there re-runs
every adapter's workflow. Renovate bumps those files and the quoted pins in the adversarial suites.
The exception is `conformance/*_NEXT_IMAGE`: every PostgreSQL and MySQL harness also runs on that
newer major (`pg-next`, `mysql-next` in "Store variants"), so moving it should re-run them all.

### The ledger — `<adapter>/conformance-ledger.json`

```json
{
  "adapter": "prisma",
  "lacks": {
    "null-list": {"reason": "The harness stores aNumberList as AdversarialNumberListElement rows, …"},
    "nul-in-string": {"reason": "PostgreSQL text cannot hold a NUL character, …", "stores": ["postgres"]}
  },
  "cases": {
    "regex/matches/digit-class": {
      "status": "unsupported",
      "reason": "Prisma filters have no regular-expression operator."
    },
    "null/equals/null-literal-on-missing-attribute": {
      "status": "divergent",
      "reason": "…",
      "issue": "https://github.com/cerbos/query-plan-adapters/issues/…"
    }
  }
}
```

- The ledger lists exceptions only. A new case is expected to pass until the harness says otherwise.
- `lacks` (optional) maps a store capability to the reason the store lacks it. It names a property
  of the store, not of a case: the seeds that require the capability are not loaded, and every case
  still runs over the rest. Only a capability some seed in `seeds.json` requires may be named.
  `stores` limits an entry to some of the adapter's stores, for a capability one engine lacks and
  another has. A harness with several store legs names each leg by its engine: `sqlite`,
  `postgres`, `mysql`, `sqlserver`, `h2`, `mongo`, `elasticsearch`, `chroma`, `convex` or `duckdb`.
- `reason` names the real mechanism, in the store's own terms. `divergent` also requires `issue`.
- An optional `pdp: ["0.55.0"]` limits an entry to one PDP tag, for a case whose plan differs between
  the two.

## Running a harness

No harness starts a PDP: each replays the goldens. `scripts/run-harness.sh <adapter> [store...]`
runs one adapter's harness the way its workflow does, starting the store it needs and tearing it
down; `--list` names each adapter's store legs, and `--all` runs every adapter. Run one leg at a
time: several harnesses at once overload a laptop into timeouts that read as failures. The commands
behind each leg, and the adapter's other suites, are in its README's "Development" section.

## Fuzzing

The cases above are the shapes someone thought to write down. The fuzzer looks for the ones nobody
did: it composes conditions, records what the pinned PDPs answer, and replays them through every
harness. A fuzz run is never committed and never gates a pull request; what it finds becomes a case
([ADR 0014](../docs/adr/0014-fuzzing-finds-cases-the-corpus-keeps-them.md)).

```bash
conformance/scripts/fuzz.sh -s 7 -n 500 [adapter...]   # record, replay every store leg, report
conformance/scripts/fuzz.sh -s 7 -r 40 [adapter...]     # the same, with 40 generated rows
conformance/scripts/fuzz.sh -s 7 -e 120 [adapter...]    # the same, with up to 120 rows on the run's literals
go -C conformance/generator run . fuzz -seed 7 -count 500 [-rows 40] -out <dir>   # record only (Docker)
go -C conformance/generator run . fuzz-compose -seed 7 -count 500 [-from <dir>] -out <dir>   # no PDP
go -C conformance/generator run . fuzz-exhaustive -size 3 [-lits 1] [-rows 40] [-edges 120] -out <dir>   # every small shape
QPA_FUZZ_DIR=<dir> conformance/scripts/run-harness.sh <adapter> [store...]   # replay one adapter
go -C conformance/generator run . fuzz-report -dir <dir>   # <dir>/report.md; exit 1 on a failure
go -C conformance/generator run . fuzz-shrink -dir <dir> -case <id> -adapter <adapter> -store <store>
go -C conformance/generator run . fuzz -seed 8 -steer <dir> -steer-adapters exposed -out <dir2>   # steered by <dir>
```

`.github/workflows/fuzz.yaml` runs the same round when someone starts it by hand; it has no
schedule. The seed and the PDP pins fix the run: the same seed gives the same cases and goldens.

- **Cases.** Each is `fuzz/s<seed>/<index>`: an ALLOW rule over a tree of `&&`, `||`, `!` and
  ternaries, and sometimes a DENY rule. The leaves are expressions taken from the hand-written cases,
  or drawn from a typed grammar over the dataset, with literals drawn from the values the seeds hold.
  The grammar reads only attributes, macros and lambda variables some hand-written case already
  reads, so every harness's mapping covers them; the generator stops if a case it relies on goes.
- **Rows.** With `-rows N` the run adds N generated rows (`g000`, `g001`, ...) to the dataset before
  recording, from their own seeded stream, so the same seed gives the same rows. A generated row
  recombines values the hand-written seeds hold for each attribute, so every store that holds the
  seeds can hold it, with a few boundary values no seed holds (`rowExtras` in
  `generator/fuzzrows.go`). Its parent, peer and step-parent are earlier rows. A row whose values
  need a store capability declares it in `requires`, as a hand-written seed would. The run writes its
  `seeds.json`, `derived-fields.json` and `resources.json` into `<dir>`, and a harness replaying a
  directory that holds them loads them in place of the corpus's. The case literals are drawn from
  the extended dataset too.
- **Edge rows.** With `-edges N` the run adds up to N rows (`x000`, ...) built from the literals its
  own cases compare against, after drawing them: the literal itself; for a string, the strings one
  code point either side, its padded, case and truncated variants, `_` and `%` in place of its first
  or last character, and on `aString` a NUL after it; for an int, one either side; for a double, a
  step in its fifteenth significant digit either side, 0.5 either side, and its negation; for a
  timestamp, a millisecond and a second either side, inside years 1 to 9999. Row `i` takes value `i` of each attribute's
  list, so a value lands in a row when no attribute has more than N. Doubles stop at fifteen digits
  because Prisma writes no more (a finer value is stored rounded and reads as an over-grant), and
  timestamps at milliseconds for the reason in "Mapping hazards".
- **Exhaustive runs.** `fuzz-exhaustive` records every shape the grammar can draw instead of a
  sample: it walks each production's structural choices (attribute, operator, flag) depth first,
  and draws the literals of each shape from a seeded stream, `-lits` times. Size 1 is every atom;
  size 2 adds `!atom` and ALLOW over each production's first shape with DENY over every other's;
  size 3 adds `a && b` and `a || b` over every pair of those, and `!!a`. A clean replay says no
  shape that small fails on that dataset, which a sampled run cannot. Cases are
  `fuzz/x<size>/<index>`; the run replays and reports like a `fuzz` run.
- **Recording.** `cerbos compile` (from the current pinned image) checks the policy first, and a
  case that does not compile is bisected out. A case whose plan fails, or folds to always allowed or
  always denied while `check()` disagrees, is dropped. `<dir>/manifest.json` lists every drop and
  why.
- **Replay.** With `QPA_FUZZ_DIR` set, a harness reads `<dir>/<tag>/` instead of `golden/<tag>/`,
  ignores its ledger, and gives each case one verdict: `match`, `refused` (the adapter's refusal
  type), `over-grant`, `under-grant` or `error` (any other throw, a query the store rejects, or
  the right rows repeated). It writes them to `<dir>/results/<adapter>-<store>.json` and fails on
  the last three. An adapter that can also read its mapping from the ORM replays every case through
  both mappers and reports the declared mapping as `<store>` and the inferred one as its own leg,
  `<store>+schema`; `fuzz-shrink` takes that name and runs the `<store>` harness. A harness that
  compares the two mappings inside one case (exposed, drizzle) reports one leg.
- **Report.** `fuzz-report` requires exactly one verdict per recorded case and PDP tag in each
  result file. A missing, duplicate or unexpected verdict fails the run. In fuzz mode the
  PostgreSQL array leg of SQLAlchemy therefore replays every case. A suspected planner divergence
  is reported separately and does not fail the run when at least two independent translators
  agree on the same wrong rows and every other leg agrees or refuses. The same translator can
  serve several stores, mappings or adapters (ent and pgx, jpa and spring-data). Each leg has
  already removed seeds it cannot store, so differences on the remaining seeds all count.
  A rise in the refusal rate is worth investigating even when the run passes.
- **Steering.** Every leaf records its features in `cases.json`: the grammar production it came
  from (`string.lowerAscii`), the attributes it reads (`attr:R.attr.createdBy`), or the corpus case
  it was taken from (`corpus:<id>`); a case adds its tree operators (`tree.not`, `tree.deny`). The
  report's "Weak spots" table puts each adapter's refusals down to the feature in the case it
  translated least often, with the refusal message. `fuzz -steer <dir>[,<dir>]` reads those
  directories' verdicts (for `-steer-adapters`, default every leg) and draws each feature in inverse
  proportion to how many matched cases held it. `-steer-goal coverage`, the default, also weighs
  that by how often the adapter translated the feature, so the run goes to shapes it translates but
  was rarely checked on; `-steer-goal refusals` piles onto the shapes it refuses, the queue for a
  hill-climb. A boost is held between 0.25 and 8, and the manifest keeps them, so the seed and the
  steering directories fix the run.
- **Focus.** `fuzz -focus <prefix>=<factor>[,...]` multiplies the chance of every feature whose
  name starts with a prefix, such as `listFn=6,corpus:collection/has-=6` for the 0.58 list
  functions. The corpus atoms come from the current PDP's cases, so a case the previous PDP cannot
  compile is recorded on the current one alone, and `cases.json` names its `pdp` tags.
- **Composition.** `fuzz-compose` needs no PDP. CEL's `&&` allows a row exactly when both operands
  allow it, errors included, and `||` when either does, so `and` and `or` over recorded plans have an
  exact oracle: the intersection or union of the operands' allowed rows. It draws trees of two or
  three operands, up to two levels deep, over every recorded case that judges adapters on both
  PDPs (no plan error, no planner divergence, not folded to always allowed or denied), and writes a
  directory every harness replays like a `fuzz` run. Without `-from` it composes the corpus
  goldens; with `-from <fuzz dir>` it composes that run's cases over its dataset, leaving out any case a leg
  of that run already failed, so a composed failure is a new one. It catches a
  translation that is right for each operand and wrong in combination: parameter numbering,
  join or alias reuse, precedence, a NULL that one operand's guard hid. A composed case cannot be
  shrunk by `fuzz-shrink`; its intent names its operands, and a failure is reduced by hand to the
  smallest subtree that still fails.
- **Store variants.** Each PostgreSQL and MySQL leg runs on one non-default store configuration
  the seed picks for it (next section), and the report names it beside the leg, as
  `drizzle / mysql [mysql-ansi]`. `fuzz.sh -d`, or the workflow's `store_variants: false`, keeps
  every leg on its default.
- **Promotion.** `fuzz-shrink` replays one-step reductions of a failing case through that leg until
  none still fails, and writes the smallest as a YAML entry. Give it an id, intent and trap, add it
  to `cases/<area>.yaml`, and it reaches every adapter through the usual route (["Changing how a
  condition is translated"](#changing-how-a-condition-is-translated)).

## Store variants

#690, #700 and the trailing-space cases were bugs in the store's configuration, not in the condition:
a collation, a session time zone, a server one major behind. A harness pins one configuration per
leg, so the corpus proves that one. `scripts/store-variants.sh` names the others worth trying, one
setting each:

| Variant | Setting |
|---|---|
| `pg-next`, `mysql-next` | the newest supported major, pinned in `conformance/POSTGRES_NEXT_IMAGE` and `MYSQL_NEXT_IMAGE` (for MySQL, the newest LTS) |
| `pg-previous` | PostgreSQL N-1 |
| `pg-timezone-east`, `pg-timezone-west` | `timezone` Pacific/Chatham (+12:45/+13:45), America/St_Johns (-03:30/-02:30) |
| `pg-extra-float-digits` | `extra_float_digits = 0`, so a double prints 15 significant digits |
| `pg-datestyle` | `datestyle = 'SQL, DMY'`, `intervalstyle = 'postgres_verbose'` |
| `pg-legacy-strings` | `standard_conforming_strings = off`, so a backslash escapes in a string literal |
| `mysql-timezone` | `default-time-zone = '-09:30'` |
| `mysql-high-not-precedence` | `HIGH_NOT_PRECEDENCE` added to `sql_mode`, so `NOT a = b` is `(NOT a) = b` |
| `mysql-no-backslash-escapes` | `NO_BACKSLASH_ESCAPES` added to `sql_mode` |
| `mysql-ansi` | `sql_mode = 'ANSI,STRICT_TRANS_TABLES'`: `\|\|` concatenates, `"` quotes identifiers |
| `mysql-lax` | `sql_mode = ''` |
| `mysql-collation-general` | `collation-server = utf8mb4_general_ci` (PAD SPACE, case-folding) |

`QPA_STORE_VARIANT=<variant> scripts/run-harness.sh <adapter> [store...]` runs the legs that start
that engine on it, the corpus or a fuzz run alike; `--variants <adapter> <store>` lists what a leg
takes. No harness knows about variants: for the leg, the script tags a derived image (an
`ALTER SYSTEM` init script, a `conf.d` file, or another major) as the image name the harness
already starts, from `*/POSTGRES_IMAGE` and `*/MYSQL_IMAGE`, and tags the original back afterwards,
or on the next run if it was killed. A setting a harness passes itself, such as `--collation-server`
or an initdb locale, still wins over the variant's. A harness that checks its store, as the MySQL
harnesses check that columns fold case, accepts any variant that keeps what it checks. A fuzz leg's verdicts carry the variant, and `fuzz-shrink` replays a failure on it when
`QPA_STORE_VARIANT` is set the same way.

A corpus case that passes on the default configuration and fails on a variant is a finding like any
other: a fix, a refusal, or, where the store or driver rather than the adapter decides the SQL, a
line in the adapter README's configuration requirements. A leg that errors on every case, or cannot
seed its store, fails closed: name the setting in that README and move on.

## The dataset

- `seeds.json` holds the rows: scalars, a `tags` to-many relation, `subCategoryNames` for the
  `mainCategory` chain, and `parentSeedId`. A seed with `subCategoryNames` owns **one** category
  holding every name as a subcategory, so a category can be partly matched by a predicate (i9). `derived-fields.json` adds six more columns per seed.
- **Two NULL conventions, one per attribute.** A NULL column is a *missing attribute*, which CEL
  denies under both polarities. The exceptions are `owner` (which aliases `aOptionalString`),
  `coOwner` (which aliases `scope`), `tagNames`, `aNumberList` and `aBoolList`, which send an
  *explicit null value*. Under CEL, `null != "x"` is true. `resources.json` shows each attribute's
  convention per row. Where it omits an attribute on a row (a NULL column, or an absent `parent`
  hop), a harness whose adapter has a null convention declares that attribute *omitted* in its
  mapping. A `null` literal compared against it is then a missing-attribute error that CEL denies,
  so the adapter throws rather than emit `IS NULL`, unless its store can tell missing from null. See
  [ADR 0004](../docs/adr/0004-the-null-convention-is-a-property-of-the-attribute.md).
- **Every scalar a case reads can be missing.** Seeds `j1`, `j2` and `j3` each leave exactly one of
  `aString` (and `obj.inner`, its alias), `aNumber` and `aBool` NULL, with every other attribute
  present, so each negated case over those attributes meets a missing-attribute row, and a failure
  names the column. A harness maps all three as nullable, on the omitted convention.
- **A row some stores cannot hold.** Seed `j4` sends `aNumberList` as `null`, and `2 in null` has
  no overload, so CEL denies it under both polarities: a store NOT over a null or absent list (a
  `$nor`, a NOT EXISTS over no elements) over-grants it. A store that keeps a list as child rows
  holds null and `[]` as the same zero rows, so `j4` cannot be stored there at all. The seed declares
  `"requires": ["null-list"]`, and such an adapter's ledger declares the capability under `lacks`
  (see "The harness contract"). This is a property of the store, so it is neither `unsupported`
  nor `divergent`. The generator knows each capability (`storeCapabilities` in
  `generator/resources.go`), and refuses a requiring seed that another seed names as its parent
  ([#548](https://github.com/cerbos/query-plan-adapters/issues/548)).
- **A list of only nulls.** Seed `o4`'s `aNumberList` is `[null]`, size 1 in CEL. Elasticsearch
  indexes no null element, so it holds `[null]` as it holds `[]`; `o4` requires `null-element`,
  which the elasticsearch-java ledger lacks.
- **A NUL inside a string.** Seed `k3`'s `aString` is `"a"`, NUL, `"x"`. SQLite's `LENGTH` and
  `LIKE` read a string as C text and stop at the NUL, so a translation built on them sees `"a"`
  alone. PostgreSQL `text` cannot hold a NUL at all, so `k3` requires `nul-in-string` and every
  PostgreSQL leg lacks it with `"stores": ["postgres"]`, which keeps the seed on that adapter's
  other legs. Prisma and EF Core lack it on SQLite too: SQLite holds the row, but neither emits a
  SQLite string function that reads past a NUL
  ([#675](https://github.com/cerbos/query-plan-adapters/issues/675)).
- **The real to-one relation.** `parentSeedId` names the seed whose `aBool`, `aNumber`, `aString`
  and `aOptionalString` form this row's `parent`. That seed's own parent forms `parent.inner`, and the
  chain stops there.
  - Materialise a *separate* parent row per resource.
  - An absent level is a missing attribute, so it is UNKNOWN under negation, never false. See
    [ADR 0005](../docs/adr/0005-the-conformance-corpus-carries-a-real-to-one-relation.md).
- **Two more to-one relations, for joins that reach a table twice.**
  - `peerSeedId` names the seed whose own row is this resource's `peer`: a foreign key from the
    resource table to itself. c1 is its own peer, as the top of a hierarchy often is.
  - `stepParentSeedId` is a second relation into the parent table, materialised as a separate
    row there like `parent`.
  - Both carry `aBool`, `aNumber`, `aString` and `aOptionalString`, and no `inner`. A join
    must alias each occurrence of a table, and correlate a self-relation with the outer row.
- **The store's default collation is part of conformance.** CEL string comparison is byte-exact,
  and CEL orders strings by code point, so a SQL adapter collates its own strings rather than
  trusting the column's:
  - MySQL legs run under the server default `utf8mb4_0900_ai_ci`, which folds case and accents
    ([#474](https://github.com/cerbos/query-plan-adapters/issues/474)).
  - PostgreSQL legs initialise their database under ICU's linguistic `en-US`
    (`--locale-provider=icu --icu-locale=en-US`), as a managed service would
    ([#489](https://github.com/cerbos/query-plan-adapters/issues/489)).
  - SQLite needs `PRAGMA case_sensitive_like = ON`, or string matching lowered to something other than
    `LIKE`.
  - Prisma's filter API cannot spell a collation, so its legs keep `utf8mb4_0900_bin` and
    `--lc-collate=C`, the configuration its README requires.

  Where a harness reads them, `ADAPTER_TEST_MYSQL_COLLATION` and `ADAPTER_TEST_POSTGRES_INITDB_ARGS`
  override a leg's store. The `string/*/case-sensitive`, soft-hyphen and
  `comparison/*/string-code-point-order` cases witness this.

## Typed columns

CEL sees a string or a number. The store sees an enum, a uuid, an ObjectId, a float or a char, and
compares them by its own rules: a uuid column ignores case, a char column ignores trailing spaces,
an enum orders by declaration, a float column widens to a double. A translation that is right for
text and doubles can return rows the PDP denies on these, so eight attributes are stored in typed
columns and the `column/*` cases read them. Each is optional on a seed (an absent one is a NULL
column, a missing attribute) and none sits on the to-one relations.

| Attribute | Column | Values | A store without the type |
|---|---|---|---|
| `aStatus` | a native enum declared in the order `published`, `draft`, `archived` (PostgreSQL `CREATE TYPE`, MySQL `ENUM`, `@Enumerated(STRING)`, an ORM enum whose member names differ from the values where the language has one) | `published`, `draft`, `archived` | text |
| `aUuid` | `uuid` (SQL Server `uniqueidentifier`, H2 `UUID`, a language UUID type) | canonical lower-case | text, or `BINARY(16)` |
| `anObjectId` | MongoDB `ObjectId` | 24 lower-case hex digits | text |
| `aFloat` | single precision (`real`, MySQL `FLOAT`, Elasticsearch `float`, Java `Float`) | decimals of at most 7 digits | the nearest float type |
| `aChar` | `char(5)` | five characters; `t2` holds `"ab   "` | text |
| `aLetter` | `char(1)`, Java `Character`, .NET `char` | one character | text |
| `aDate` | `date` (Elasticsearch `date`) | `YYYY-MM-DD` | text |
| `aDecimal` | `numeric(12, 2)` (Java `BigDecimal`, .NET `decimal`, Decimal128) | at most two decimals | a double |

The attribute is the value an application reading the column through a text protocol sends the
PDP: a `real` holding `0.1f` is `0.1`, not `0.10000000149011612`, and a PostgreSQL `char(5)`
holding `ab` is `"ab   "`. A translation that cannot compare a type exactly refuses it, as a
translation refuses any other shape it cannot express: a float column compared with a constant
that is not exactly a float, or with one whose shortest float decimal is another number
(`0.10000000149011612` is exactly `0.1f`, which the application reads as `0.1`), say, or a char
column under a LIKE.

- **`padded-char`.** MySQL strips a `char` value's trailing spaces when it reads it, so it cannot
  hold `t2`. `t2` requires `padded-char`, and a MySQL leg lacks it with `"stores": ["mysql"]`.
- **`t1`** spells its `anObjectId` in `aString`, so the two compare equal in CEL and a store holding
  an `ObjectId` sees a string and an `ObjectId`.
- A fuzz run's generated rows draw these attributes from the seeds' values, but its grammar does not
  read them yet.

## Mapping hazards

A harness maps each attribute so that the row, read back, is the resource in `resources.json`. Some
mappings can only hold that if the store keeps what the attribute says, and no translation can repair
a value the store has already lost:

- **Precision finer than the column's.** a5's `createdAt` is `2020-03-15T10:30:00.123456Z`. A
  millisecond column (Prisma's `DateTime(3)`, MySQL `DATETIME(3)`) stores `.123`, so
  `timestamp(R.attr.createdAt) <= timestamp("2020-03-15T10:30:00.123Z")` over-grants a5 and `>`
  under-grants it, whatever the literal's precision. The attribute must be the value the store
  returns: map a column at least as precise as the values an application writes to it, or send the
  PDP the stored (truncated) value. The corpus carries no case for this, because the fault is in the
  mapping, not the translation, and every millisecond store would ledger it
  ([#519](https://github.com/cerbos/query-plan-adapters/issues/519)).
- **A value the PDP cannot receive.** `check()` rejects a NaN attribute
  (`google.protobuf.Value.number_value: invalid NaN value`), and a policy spelling `double("NaN")`
  fails to plan, so a row whose number column holds NaN can never be the resource the PDP decided.
  What any adapter returns for such a row is outside the contract: stores disagree on where NaN
  orders (MongoDB's `$expr` sorts it below every number, PostgreSQL above), and no golden can
  record a decision to hold them to. Normalise NaN before it is stored, or before the filter runs
  ([#573](https://github.com/cerbos/query-plan-adapters/issues/573)).

## Changing how a condition is translated

**A change to how an operator, condition or expression shape is translated starts here, in the
corpus, not in one adapter.** A fix proven only against the adapter in front of you leaves the
identical bug live in every other adapter.

1. **Add or edit a case** in `cases/<area>.yaml`. If it needs a new column or principal attribute,
   add it to `seeds.json` / `derived-fields.json` and teach `generator/resources.go` the projection.
2. **Run the generator** (`go -C conformance/generator run .`, Docker) and read the golden diff. A
   new case needs a discriminating oracle: add a seed that tells a right translation from the wrong
   one it targets. An unrelated golden changing means the edit perturbed an existing shape.

   Watch j1, j2 and j3 (each missing one of `aString`, `aNumber`, `aBool`) under a negation, a
   `match.none` or a DENY. The plan leaves the attribute unknown, so its comparison denies the row;
   `check()` sends it absent, the condition errors, and the error counts as not matching, so the
   row is allowed (#530). Unless the case is about that disagreement, let another member decide
   those rows (`logic/not/none-of-three` does), or the case is a `plannerDivergence` no adapter
   can pass.
3. **Run every adapter's harness** ("Running a harness") and triage each new failure into exactly
   one of:
   - a translation bug: fix it;
   - a shape the store genuinely cannot express: make it throw the adapter's refusal type, and add
     an `unsupported` ledger entry whose `reason` names the real mechanism;
   - a known wrong result tracked by an issue: add a `divergent` ledger entry.

   A plan/`check()` disagreement is `plannerDivergence` on the case, not a ledger entry.
4. **The ledger is an output of the run, not an input.** Add an `unsupported` entry only after
   watching the case fail: declaring it first is how a translatable shape gets permanently skipped.
5. **Run `scripts/validate-corpus.sh --write-tables`** to refresh the tier counts in each adapter's
   README from the current goldens and ledger. Review the diff. Without the flag the script reports
   stale counts and leaves the files alone, as it does in CI.

## Bumping the PDP

Run `scripts/bump-pdp.sh` locally, on a branch. With no argument it bumps to the latest Cerbos
release; `scripts/bump-pdp.sh 0.56.0` picks one. It resolves the new tag's digest, moves `current`
to `previous` in `pdp-versions.json`, updates every restatement of the pin (the Compose files, the Go
modules' `cerbos/api/genpb`), drops ledger entries scoped to the old `previous`, runs the generator
and `validate-corpus.sh`, which asserts every restatement agrees on **both** tag and digest
(`verify-cerbos-digest.sh` asserts each pinned digest is what its tag resolves to). The PR you open
from it:

1. Carries the regenerated golden directories and `CHANGES.md`, which is its body and the review
   surface: which plans, allowed sets and plan errors changed.
2. Runs every adapter against both versions. Anything that breaks is fixed or entered in that
   adapter's ledger (with `pdp` when it is specific to one version) before merge.

Entries scoped to the old `previous` tag are deleted in the same PR, since it has stopped being
tested. A `plannerDivergence` on a case is scoped the same way, but the script does not touch it: drop
the old `previous` from its `pdp` list (delete the declaration when nothing is left), and add the
new tag wherever the divergence still holds on it, which `CHANGES.md` shows when the plan and
allowed set did not move. Otherwise the new tag silently starts comparing a case no adapter can
pass.
