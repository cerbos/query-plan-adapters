# CI and releases

How the GitHub Actions workflows are laid out, and why. Read this before editing anything under
`.github/workflows/` or cutting a release.

Each adapter has its own GitHub Actions workflow triggered by changes in its directory or `/conformance/` — plus `/demo/` where that adapter has an example. Every one of those workflows, `conformance.yaml` included, ends its `paths` with `!conformance/domains/**` and `!**/*.md`: the domain stress kit is run by hand and never gates CI, and no script, harness or build reads Markdown, so a prose-only change runs no CI. Keep that negation last in any new workflow, since a later positive pattern re-includes what it excluded, and drop it for good if a script ever starts reading a Markdown file.

Every adapter workflow runs `validate-corpus.sh` and its conformance harness **inside the same job as the regular tests**, and no test or harness job starts a PDP. SQLAlchemy also runs newer server versions in separate jobs so each can retag its own Docker images. Convex's harness imports `convex/_generated`, which only exists once a live backend has been deployed to, so the corpus leg lives in the job that does the deploy and the codegen. On the TypeScript adapters the harness is gated to the baseline Node leg (`if: matrix.node-version == '22'`), because the corpus discriminates the translator and the datastore, not the Node runtime. The other matrix dimensions divide into two kinds:

- **The datastore is one.** Drizzle, Prisma, ActiveRecord and Sequel run the corpus once per `ADAPTER_TEST_DB` store (SQLite, PostgreSQL, MySQL), EF Core once per SQLite, PostgreSQL and SQL Server store under each of its version sets (`baseline`, `floor`, `next`), SQLAlchemy runs all three on 1.4 and 2.x, with parallel 2.x jobs that each replay only the server changed by `pg-next` or `mysql-next`, DuckDB's runs in-process under its default configuration and a hostile one (case-folding collation, a far-from-UTC time zone, naive timestamps), and Polars has no store: its harness filters an in-memory frame, eagerly and on the streaming engine. Collation, LIKE escaping, cast targets and parameter typing are translator behaviour, so a store the workflow does not execute is a store the adapter does not cover. MongoDB server version is the mongoose and mongodb-ruby equivalent, and it exists only on the baseline Node or Ruby leg.
- **The client engine is not, on its own.** Prisma's v6/v7 dimension crosses with the store dimension, giving six conformance runs per Prisma workflow, all on Node 22. jpa's ORM set (`baseline`, `next`), Exposed's (`baseline`, `floor`), DuckDB's version (the locked 2.x, 1.5 and the 1.4 LTS), ActiveRecord's version (8.0, 7.1) and Sequel's (5.69 and the newest 5.x) cross with their store dimensions the same way, since each renders the SQL the store executes.

**Versions.** A leg's engine is a version its vendor still supports: check [endoflife.date](https://endoflife.date) before adding one, and drop it, with a breaking changelog line, once it is past end of life. A new major of a framework, runtime or store is added beside the old one and never replaces it, because the old one is the compatibility claim. `renovate.json` disables those majors, each with its reason, so adding the leg is a deliberate edit. Every PostgreSQL and MySQL harness also runs on the newest supported major through the `pg-next` and `mysql-next` store variants, pinned in `conformance/*_NEXT_IMAGE`; the other stores pin theirs in `<adapter>/*_NEXT_IMAGE`. For MySQL and MariaDB that is the newest LTS, since their other releases lose support within months.

Adding a store leg buys coverage; adding a Node leg does not. The PDP is not a dimension of any adapter workflow: every harness replays both pinned PDPs' goldens in one run. Two kinds of job start a PDP: each adapter's example job, through `demo/scripts/run-example.sh` (the `current` pin), and `conformance.yaml`, which starts both pinned PDPs to replan every case. That workflow runs `validate-corpus.sh`, `verify-cerbos-digest.sh`, vets and `gofmt`-checks the generator and the mutation runner, and runs `go -C conformance/generator run . -check`.

`fuzz.yaml` is the one workflow that is neither PR-triggered nor scheduled: it runs only when someone starts it with `workflow_dispatch` ([ADR 0014](adr/0014-fuzzing-finds-cases-the-corpus-keeps-them.md)). Its record job starts both pinned PDPs, as `conformance.yaml` does, and records generated cases into an artifact; one replay job per store leg, listed by `run-harness.sh --list`, runs that adapter's harness with `QPA_FUZZ_DIR` set; the report job fails the run on any adapter failure and writes the report to the step summary. Give it no `pull_request` or `schedule` trigger: a run draws new cases every time, so it cannot gate a merge, and a scheduled run nobody reads only spends minutes. A new adapter needs no edit here, only its `run-harness.sh` leg and fuzz mode in its harness (conformance/README.md, "Fuzzing").

`typescript-lint.yaml` runs the vendored [anti-slop](../tools/oxlint/anti-slop/UPSTREAM.md) oxlint rules over the five TypeScript adapters, their tests and their examples, with `--deny-warnings`. It installs only `tools/oxlint`, so it caches nothing and has no `warm-caches.yaml` entry. Run it locally with `npm ci && npm run lint` in `tools/oxlint`; `npm run lint:fix` applies the spacing rule's autofix.

Each adapter's example job stays inside that adapter's own workflow. `renovate.json` automerges non-major bumps, so an ORM bump arrives as one PR touching both the adapter manifest and the example's committed lockfile, and the example job on that PR is what blocks the automerge when the new ORM breaks real usage. A nightly or standalone example workflow silently restores that gap.

Every PR-triggered workflow declares a `concurrency` group that cancels a pull request's superseded run; give a new workflow the same block. Adapter workflows never run on `main`, and a cache written from a pull request is visible to that pull request alone, so `warm-caches.yaml` writes the npm, Go and Gradle caches on `main` for every pull request to restore. It can only do that under the keys the jobs look up, so a job's `cache-dependency-path` (and, for Go, its `go-version-file`) must match the entry in `warm-caches.yaml` — the generator's included. Gradle jobs cache through `setup-java`'s `cache: gradle` with `setup-gradle`'s own cache disabled, because `setup-gradle` keys its entries by job id and writes them only on `main`.

Npm releases use `<package-name>@v<version>` tags (for example, `@cerbos/orm-prisma@v5.0.0`),
as declared in each `*-publish.yaml` workflow. The publish workflow calls the adapter's test
workflow at the tagged commit and publishes only after its full matrix, conformance suite and
packaged example succeed. Adapter test workflows run directly on pull requests and through
`workflow_call` for releases, so a release runs the checks once. Keep the publish workflow
filenames stable: npm trusted publishing is configured against them. Every publish job runs in a
GitHub environment (`npm`, `pypi`, `rubygems` or `nuget`), so its protection rules gate a release.

Other release tags: `sqla/v*`, `duckdb/v*` and `polars/v*` -> PyPI, `activerecord/v*` and `sequel/v*` -> RubyGems (each checks the tag against the gem's
version), `efcore/v*` -> NuGet (trusted publishing, configured against `efcore-publish.yaml`, which checks the tag against the
project's `<Version>`). Their publish workflows call the adapter's test workflow the same way and publish only after it
passes. Every publish workflow then calls `github-release.yaml`, which creates the tag's GitHub release with the tag's
section of the adapter's `CHANGELOG.md` as its notes, falling back to the commits that touched the adapter's directory since its
previous tag where that section is missing; it skips a tag that already has a release, and marks none as "Latest", since the
repository releases many packages. `ent/v*` and `pgx/v*` are Go
module tags resolved directly from the repository. `elasticsearch-java/v*`, `jpa/v*`, `spring-data/v*` and `exposed/v*` only run that adapter's CI
workflow: none of those builds configures a Maven Central release (all are `publishToMavenLocal` only, and their `publishing` blocks
say what wiring a release still needs), so no Maven Central publish is wired yet. `spring-data` depends on `cerbos-jpa` at the same
version, so a release publishes `jpa` first.

`spring-data` wraps `jpa` ([ADR 0013](adr/0013-spring-data-wraps-the-jpa-core.md)) and builds against it through `includeBuild("../jpa")`,
so `spring-data.yaml` also triggers on `jpa/**`. The store legs run in `jpa.yaml` only: the SQL is the core's, and spring-data's
harness runs on H2 to prove its `Specification` returns what the core's filter does.

## Cutting a release

Every adapter keeps a `CHANGELOG.md` whose first section is `## Unreleased`. A pull request that changes what an adapter
does, for a caller, adds its line there in the same pull request, written for that adapter's users: commit subjects cover the
whole repository, so they do not make release notes. `changelog.yaml` enforces it: `tools/release/check-changelog.sh` treats every
top-level directory with a `conformance-ledger.json` as an adapter, and fails a pull request that changes an adapter's source
(a source file outside its tests, examples and scripts) without touching that adapter's `CHANGELOG.md`, or that leaves an
adapter without one. Label the pull request `no-changelog` when a caller cannot observe the change, such as a
refactor; the label reruns the check. It is the one PR workflow without a path filter, since its subject is a Markdown file.

`tools/release/release.sh` does the steps that touch versions and tags. `<adapter>` is the adapter's directory name. It works
against the remote whose URL is `cerbos/query-plan-adapters`, whatever its name, or the one `REMOTE` names. A new adapter
needs a row in its `table`, naming its tag prefix and where its manifest keeps the version.

1. `tools/release/release.sh prepare` lists the adapters with `Unreleased` entries. `tools/release/release.sh prepare
   <adapter>=<major|minor|patch|version> ...` branches off `$REMOTE/main`, runs `bump` for each, commits, pushes and opens the
   release pull request with `gh`, its body the version table and each new changelog section. `bump <adapter>
   <major|minor|patch|version>` alone does one adapter in place. A keyword increments the adapter's newest tag (its manifest
   version before the first release); semver's 0.x rules are not applied, so a breaking change before 1.0 is `minor`. `bump`
   refuses an empty `Unreleased`, writes the version to the adapter's manifest (`package.json`, `version.rb`, the `.csproj` or
   `build.gradle.kts`; ent, pgx, sqlalchemy, duckdb and polars take theirs from the tag), and moves the `Unreleased` entries under
   `## v<version>`.
2. Once it is merged, check out the merge commit and run `tools/release/release.sh tag`. It finds every adapter whose newest `CHANGELOG.md` version has no tag on that
   remote, checks each against its manifest, asks before tagging, and pushes the tags three per push: a push carrying more
   than three tags creates no push events, so no publish workflow would start.
3. ent and pgx have no publish workflow, so create their GitHub releases by hand:
   `gh release create ent/v<version> --verify-tag --latest=false --title "ent v<version>" --notes "$(tools/release/release.sh notes ent <version>)"`.
