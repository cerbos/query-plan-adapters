import * as fs from "fs";
import * as path from "path";

import { afterAll, beforeAll, describe, expect, test } from "@jest/globals";
import {
  PlanExpression,
  PlanExpressionValue,
  PlanExpressionVariable,
} from "@cerbos/core";
import type { PlanExpressionOperand, PlanResourcesResponse } from "@cerbos/core";

import { queryPlanToPrisma, PlanKind, UnsupportedQueryPlanError } from ".";
import type { PrismaFilter } from ".";
import {
  assertFuzzVerdict,
  DECLARED_MAPPER,
  FUZZ_DIR,
  fuzzThrown,
  fuzzVerdict,
  INFERRED_MAPPER,
  MODEL,
  pdpTags,
  planOf,
  readCorpusJson,
  readGolden,
  readGoldens,
  readsClock,
  rendered,
  unrefusedMutants,
  UNTYPED_STORE_TYPES,
  writeFuzzResults,
} from "./corpus";
import type { FuzzVerdict, Golden } from "./corpus";
import { datamodel, prisma } from "./test-setup.adversarial";

/**
 * The conformance harness (conformance/README.md, "The harness contract"). It loads the corpus
 * dataset into a real store, translates every recorded golden plan for both pinned PDPs, runs the
 * query through a generated Prisma client, and compares the returned ids with the `allowed` ids the
 * PDP's check() recorded. No PDP runs here. Exceptions live in `conformance-ledger.json`.
 *
 * The store is chosen with `ADAPTER_TEST_DB` (`sqlite` by default, `postgres` and `mysql` via
 * testcontainers started in `jest.globalSetup.adversarial.js`), and the Prisma major with
 * `PRISMA_VERSION`. The two are independent dimensions: v6/v7 is an ENGINE matrix, and an engine
 * matrix says nothing about how a provider coerces a fractional threshold against an `Int` column,
 * escapes a LIKE metacharacter, compares a real `timestamp` (cerbos/query-plan-adapters#320), or
 * decides with its COLLATION whether `=` is case-sensitive at all (#340).
 */

// -- the dataset: conformance/seeds.json + derived-fields.json ----------------------------------

interface Tag {
  id: string;
  name: string | null;
}

interface Seed {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aOptionalString: string | null;
  aNumberList: (number | null)[];
  aBoolList: (boolean | null)[];
  tags: Tag[];
  subCategoryNames: string[];
  /** The seed whose scalars this row's to-one `parent` carries; null for no parent. */
  parentSeedId: string | null;
  /** The seed whose own resource row is this row's `peer`. */
  peerSeedId?: string | null;
  /** The seed whose scalars this row's `stepParent`, a second relation into the parent table, carries. */
  stepParentSeedId?: string | null;
  /** The store capabilities the row needs (conformance/README.md, "The harness contract"). */
  requires?: string[];
  // The typed columns (conformance/README.md, "Typed columns"): absent is a NULL column.
  aStatus?: "published" | "draft" | "archived";
  aUuid?: string;
  anObjectId?: string;
  aFloat?: number;
  aChar?: string;
  aLetter?: string;
  aDate?: string;
  aDecimal?: number;
}

interface DerivedEntry {
  createdBy: string;
  aDouble: number | null;
  createdAt: string | null;
  updatedAt: string | null;
  scope: string | null;
  labels: (string | null)[];
}

const STORE_NAMES = ["sqlite", "postgres", "mysql"] as const;

type StoreName = (typeof STORE_NAMES)[number];

function selectedStoreName(): StoreName {
  const requested = process.env["ADAPTER_TEST_DB"] ?? "sqlite";

  // A typo must fail rather than silently fall back to SQLite (jest.adversarial.config.js rejects
  // it first; the repeat keeps this file reading against a value it trusts).
  const store = STORE_NAMES.find((name) => name === requested);

  if (store === undefined) {
    throw new Error(
      `Unknown ADAPTER_TEST_DB "${requested}": expected one of ${STORE_NAMES.join(", ")}`
    );
  }

  return store;
}

const STORE_NAME = selectedStoreName();

// A seed requiring a capability the ledger's `lacks` names for this store is a resource it cannot
// hold: it is not loaded, and its id is struck from every allowed set.
const LACKS = Object.entries(
  (
    // SAFETY: validate-corpus.sh checks every conformance-ledger.json against its schema.
    JSON.parse(
      fs.readFileSync(path.join(__dirname, "..", "conformance-ledger.json"), "utf8")
    ) as { lacks?: Record<string, { reason: string; stores?: string[] }> }
  ).lacks ?? {}
)
  .filter(([, entry]) => entry.stores?.includes(STORE_NAME) ?? true)
  .map(([capability]) => capability);

const UNHELD = new Set(
  (readCorpusJson<{ seeds: Seed[] }>("seeds.json")).seeds
    .filter((seed) => seed.requires?.some((capability) => LACKS.includes(capability)))
    .map((seed) => seed.id)
);

const SEEDS = (readCorpusJson<{ seeds: Seed[] }>("seeds.json")).seeds.filter(
  (seed) => !UNHELD.has(seed.id)
);

function held(allowed: string[]): string[] {
  return allowed.filter((id) => !UNHELD.has(id));
}

const DERIVED = (
  readCorpusJson<{ derived: Record<string, DerivedEntry> }>("derived-fields.json")
).derived;

function derivedFor(seed: Seed): DerivedEntry {
  const entry = DERIVED[seed.id];

  if (entry === undefined) {
    throw new Error(`derived-fields.json has no entry for seed "${seed.id}"`);
  }

  return entry;
}

// The real to-one relation (conformance/README.md, "The dataset"): every resource owns a FRESH
// parent (and inner) row carrying the named seed's scalars, so no two resources share one.
const SEEDS_BY_ID = new Map(SEEDS.map((seed) => [seed.id, seed]));

function parentSeedOf(
  seed: Seed | undefined,
  field: "parentSeedId" | "peerSeedId" | "stepParentSeedId" = "parentSeedId"
): Seed | undefined {
  const id = seed?.[field];

  if (id === undefined || id === null) {
    return undefined;
  }

  const parent = SEEDS_BY_ID.get(id);

  if (parent === undefined) {
    throw new Error(`seeds.json: "${seed?.id}" names ${field} "${id}", which is not a seed id`);
  }

  return parent;
}

/** The four scalars one level of the chain stores, as columns. */
function relationColumns(seed: Seed) {
  return {
    aBool: seed.aBool,
    aString: seed.aString,
    aNumber: seed.aNumber,
    aOptionalString: seed.aOptionalString,
  };
}

async function seedStore(): Promise<void> {
  await prisma.adversarialInner.deleteMany();
  await prisma.adversarialParent.deleteMany();
  await prisma.adversarialLabel.deleteMany();
  await prisma.adversarialSubCategory.deleteMany();
  await prisma.adversarialCategory.deleteMany();
  await prisma.adversarialTag.deleteMany();
  await prisma.adversarialNumberListElement.deleteMany();
  await prisma.adversarialBoolListElement.deleteMany();
  await prisma.adversarialResource.deleteMany();

  // Distinct sub-category/category graphs per seed so no rows share relations by accident.
  for (const seed of SEEDS) {
    const derived = derivedFor(seed);
    const parentSeed = parentSeedOf(seed);
    const innerSeed = parentSeedOf(parentSeed);
    const stepParentSeed = parentSeedOf(seed, "stepParentSeedId");
    await prisma.adversarialResource.create({
      data: {
        id: seed.id,
        aBool: seed.aBool,
        aString: seed.aString,
        aNumber: seed.aNumber,
        aDouble: derived.aDouble,
        aOptionalString: seed.aOptionalString,
        aStatus: seed.aStatus,
        aUuid: seed.aUuid,
        anObjectId: seed.anObjectId,
        aFloat: seed.aFloat,
        aChar: seed.aChar,
        aLetter: seed.aLetter,
        aDate: seed.aDate === undefined ? undefined : new Date(`${seed.aDate}T00:00:00Z`),
        // The decimal's own spelling: a double is not what a numeric(12, 2) column is given.
        aDecimal: seed.aDecimal === undefined ? undefined : String(seed.aDecimal),
        createdBy: derived.createdBy,
        scope: derived.scope,
        createdAt: derived.createdAt,
        updatedAt: derived.updatedAt,
        // One row per element, null elements included: membership is all a filter asks of
        // either list, so the element's position is not stored.
        numberList: { create: seed.aNumberList.map((value) => ({ value })) },
        boolList: { create: seed.aBoolList.map((value) => ({ value })) },
        tags: { create: seed.tags.map((t) => ({ tagId: t.id, name: t.name })) },
        // The to-one chain, one owned row per level. A seed with no parent gets no row at all:
        // Prisma reads an undefined relation as no write.
        parent:
          parentSeed === undefined
            ? undefined
            : {
                create: {
                  ...relationColumns(parentSeed),
                  inner: innerSeed === undefined ? undefined : { create: relationColumns(innerSeed) },
                },
              },
        stepParent:
          stepParentSeed === undefined ? undefined : { create: relationColumns(stepParentSeed) },
        // One category holding every subcategory name (conformance/README.md, "The dataset").
        categories: {
          create:
            seed.subCategoryNames.length === 0
              ? []
              : [
                  {
                    name: "business",
                    subCategories: {
                      create: seed.subCategoryNames.map((subName) => ({
                        name: subName,
                        labels: { create: derived.labels.map((name) => ({ name })) },
                      })),
                    },
                  },
                ],
        },
      },
    });
  }

  // A resource's peer is another resource row, set once every row exists.
  for (const seed of SEEDS) {
    const peerSeed = parentSeedOf(seed, "peerSeedId");

    if (peerSeed !== undefined) {
      await prisma.adversarialResource.update({ where: { id: seed.id }, data: { peerId: peerSeed.id } });
    }
  }
}

// -- the store ------------------------------------------------------------------------------------

/**
 * How each leg asks its own connection which engine answered, and the first word of the answer.
 * Each spelling is a syntax error on the other two engines, so the anti-vacuity test fails in every
 * direction. MySQL's `version()` answers a bare `8.4.x`; `@@version_comment` names the engine.
 */
const STORE_BANNERS: Record<StoreName, { query: string; engine: string }> = {
  sqlite: { query: "select 'SQLite ' || sqlite_version() as banner", engine: "SQLite" },
  postgres: { query: "select version() as banner", engine: "PostgreSQL" },
  mysql: { query: "select @@version_comment as banner", engine: "MySQL" },
};

/**
 * The six adversarial schemas — (Prisma 6, Prisma 7) x (SQLite, PostgreSQL, MySQL) — must hold one
 * data model between them: a column that drifts in one would seed a different row shape on that leg
 * while every assertion here stayed identical. Only a typed column's `@db` store type differs, and
 * the Prisma 6 SQLite schema holds aStatus as a String (SQLite enums need Prisma 6.2).
 */
const ADVERSARIAL_SCHEMAS = [
  "schema.adversarial.prisma",
  "schema.adversarial.v6.prisma",
  "schema.adversarial.pg.prisma",
  "schema.adversarial.pg.v6.prisma",
  "schema.adversarial.mysql.prisma",
  "schema.adversarial.mysql.v6.prisma",
] as const;

/** A schema's `model` blocks, without comments, generator/datasource blocks or incidental space. */
function modelBlocks(schema: string): string {
  const withoutComments = schema
    .split("\n")
    .filter((line) => !line.trimStart().startsWith("//"))
    .join("\n");

  const models = withoutComments.match(/^model\s[\s\S]*$/m) ?? [];

  return models
    .join("\n")
    .replace(/^enum\s[^}]*\}/gm, "")
    .replace(/\bAdversarialStatus\b/g, "String")
    .replace(/@db\.\w+(\([^)]*\))?/g, "")
    .replace(/[ \t]+/g, " ")
    .replace(/ +\n/g, "\n")
    .replace(/\n\s*\n/g, "\n")
    .trim();
}

async function selectIds(where: PrismaFilter): Promise<string[]> {
  const rows = await prisma.adversarialResource.findMany({ where, select: { id: true } });

  return rows.map((row) => row.id).sort();
}

// The two ways a caller maps the corpus: completed from the Prisma schema's datamodel, and spelled
// out in full without it. Every case replays under both, against the same ledger.
type MappingMode = "inferred" | "declared";

const MODES: readonly MappingMode[] = ["inferred", "declared"];

const INFERRED_MAPPER_FOR_STORE =
  STORE_NAME === "postgres" ? INFERRED_MAPPER : { ...INFERRED_MAPPER, ...UNTYPED_STORE_TYPES[STORE_NAME] };

// Every attribute the dataset omits when NULL is declared `omitted` in the mapper. The call-level
// option covers what is left, the list and relation elements, which the dataset sends as values;
// the adapter's own default is pinned in translator.test.ts.
const translatePlan = (queryPlan: PlanResourcesResponse, mode: MappingMode) =>
  queryPlanToPrisma({
    queryPlan,
    model: MODEL,
    nullAttributeRepresentation: "explicit",
    ...(mode === "inferred" ? { mapper: INFERRED_MAPPER_FOR_STORE, datamodel } : { mapper: DECLARED_MAPPER }),
  });

async function selectAllowed(queryPlan: PlanResourcesResponse, mode: MappingMode): Promise<string[]> {
  const result = translatePlan(queryPlan, mode);

  if (result.kind === PlanKind.ALWAYS_DENIED) return [];

  return selectIds(result.kind === PlanKind.CONDITIONAL ? result.filters : {});
}

// Two properties "refuse, never best-effort" rests on, checked without running a query
// (conformance/README.md, "The harness contract").
function assertFitness(queryPlan: PlanResourcesResponse, mode: MappingMode): void {
  if (!readsClock(queryPlan)) {
    expect(rendered(() => translatePlan(queryPlan, mode))).toEqual(
      rendered(() => translatePlan(queryPlan, mode))
    );
  }

  expect(
    unrefusedMutants(queryPlan, (mutant) => translatePlan(mutant, mode), UnsupportedQueryPlanError)
  ).toEqual([]);
}

// -- the ledger -----------------------------------------------------------------------------------

interface LedgerEntry {
  status: "unsupported" | "divergent";
  reason: string;
  issue?: string;
  pdp?: string[];
}

const LEDGER = (
  // SAFETY: validate-corpus.sh checks every conformance-ledger.json against its schema.
  JSON.parse(
    fs.readFileSync(path.join(__dirname, "..", "conformance-ledger.json"), "utf8")
  ) as { cases: Record<string, LedgerEntry> }
).cases;

function ledgerEntry(golden: Golden, tag: string): LedgerEntry | undefined {
  const entry = LEDGER[golden.id];

  return entry && (entry.pdp === undefined || entry.pdp.includes(tag)) ? entry : undefined;
}

// -- the replay -----------------------------------------------------------------------------------

const TAGS = pdpTags();
const GOLDENS = new Map(TAGS.map((tag) => [tag, readGoldens(tag)]));
const passed: Record<string, Record<string, number>> = {};
const totals: Record<string, Record<string, number>> = {};
const fuzzResults: Record<MappingMode, FuzzVerdict[]> = { inferred: [], declared: [] };

/** A fuzz case judged on this store (conformance/README.md, "Fuzzing"). */
async function fuzzReplay(golden: Golden, mode: MappingMode): Promise<FuzzVerdict> {
  try {
    return fuzzVerdict(golden, held(golden.allowed).sort(), await selectAllowed(await planOf(golden), mode));
  } catch (error) {
    return fuzzThrown(golden, error, UnsupportedQueryPlanError);
  }
}

beforeAll(async () => {
  // CEL string matching is case-sensitive, and this adapter lowers contains/startsWith/endsWith to
  // LIKE. On SQLite, LIKE is case-INSENSITIVE for ASCII whatever the column collation; only this
  // pragma changes it (conformance/README.md, "Store configuration is part of conformance").
  if (STORE_NAME === "sqlite") {
    await prisma.$executeRawUnsafe("PRAGMA case_sensitive_like = ON");
  }

  await seedStore();
}, 120_000);

afterAll(async () => {
  await prisma.$disconnect();
  const leg = `${STORE_NAME}-v${process.env["PRISMA_VERSION"] ?? "7"}`;

  writeFuzzResults("prisma", leg, fuzzResults.declared);
  writeFuzzResults("prisma", `${leg}+schema`, fuzzResults.inferred);

  const lines = TAGS.flatMap((tag) => {
    const tiers = Object.keys(totals[tag] ?? {}).sort();
    const skipped = GOLDENS.get(tag)!.filter((golden) => golden.plannerDivergence !== null);

    return MODES.map((mode) => {
      const counts = passed[`${tag} ${mode}`];

      return `${tag} ${mode}: ${tiers.map((tier) => `${tier} ${counts?.[tier] ?? 0}/${totals[tag]?.[tier]}`).join(", ")} (planner divergences skipped: ${skipped.map((golden) => golden.id).join(", ") || "none"})`;
    });
  });

  console.log(`conformance (${STORE_NAME}) passed per tier\n${lines.join("\n")}`);
});

describe(`conformance (${STORE_NAME})`, () => {
  // Every assertion below is identical on every leg, so a PostgreSQL leg that silently fell back to
  // SQLite would pass while proving nothing about PostgreSQL. Ask the connection which engine it is.
  test("executes against the store ADAPTER_TEST_DB selects", async () => {
    const rows = await prisma.$queryRawUnsafe<{ banner: string }[]>(
      STORE_BANNERS[STORE_NAME].query
    );

    expect(rows[0]?.banner?.split(" ")[0]).toBe(STORE_BANNERS[STORE_NAME].engine);
  });

  // Store configuration is part of conformance. Prisma's MySQL migration engine hardcodes
  // `utf8mb4_unicode_ci`, so the tables are converted after `db push`
  // (jest.globalSetup.adversarial.js). Under that default these return the case variant, the
  // accent variant and the wrong-case prefix; asserted by name so a failure reads as "the store is
  // misconfigured" rather than as a translation bug.
  (STORE_NAME === "mysql" ? test : test.skip)(
    "the MySQL leg runs under a byte-exact NO PAD collation",
    async () => {
      expect({
        caseVariant: await selectIds({ aString: "one" }),
        accentFolded: await selectIds({ aString: "hello🚀" }),
        wrongCasePrefix: await selectIds({ aString: { startsWith: "ON" } }),
        trailingSpace: await selectIds({ aString: "one " }),
      }).toEqual({ caseVariant: ["a1"], accentFolded: [], wrongCasePrefix: [], trailingSpace: [] });
    }
  );

  // `PRAGMA case_sensitive_like` holds per CONNECTION, so it must reach every connection a query can
  // land on. Prisma 6 pooled SQLite connections until its schema pinned `connection_limit=1`;
  // concurrent queries are what spread onto the rest.
  (STORE_NAME === "sqlite" ? test : test.skip)(
    "the SQLite leg's LIKE is case-sensitive on every connection",
    async () => {
      const results = await Promise.all(
        Array.from({ length: 32 }, () => selectIds({ aString: { contains: "one" } }))
      );

      expect(results[0]?.length).toBeGreaterThan(0);
      expect(results.filter((ids) => ids.includes("c1"))).toEqual([]);
    }
  );

  test("every adversarial schema declares the same data model", () => {
    const [reference, ...rest] = ADVERSARIAL_SCHEMAS.map((name) => ({
      name,
      models: modelBlocks(
        fs.readFileSync(path.join(__dirname, "..", "prisma", name), "utf8")
      ),
    }));

    expect(reference?.models).toContain(`model ${MODEL}`);

    for (const schema of rest) {
      expect(schema).toEqual({ name: schema.name, models: reference?.models });
    }
  });

  (FUZZ_DIR ? test.skip : test)("the ledger names no case without a golden file", () => {
    const ids = new Set(TAGS.flatMap((tag) => GOLDENS.get(tag)!.map((golden) => golden.id)));
    expect(Object.keys(LEDGER).filter((id) => !ids.has(id))).toEqual([]);
  });

  // A golden that does not say which PDP recorded it, or whether that PDP diverged, cannot be
  // routed: fail on it rather than let the filter below read a missing field as "no divergence".
  test("every golden file is recorded for its tag and declares plannerDivergence", () => {
    const malformed = TAGS.flatMap((tag) =>
      GOLDENS.get(tag)!
        .filter((golden) => golden.pdp !== tag || golden.plannerDivergence === undefined)
        .map((golden) => `${tag}/${golden.id}`)
    );

    expect(malformed).toEqual([]);
  });

  for (const tag of TAGS) {
    // A plannerDivergence is a PDP bug no adapter can pass. The generator writes it only into the
    // golden files of the tags it applies to, so a non-null value is the whole skip condition.
    const cases = GOLDENS.get(tag)!.filter((golden) => golden.plannerDivergence === null);

    test.each(
      MODES.flatMap((mode) => cases.map((golden) => [mode, golden.id, golden] as const))
    )(
      `${tag} %s %s`,
      async (mode, _id, golden) => {
        if (FUZZ_DIR) {
          const verdict = await fuzzReplay(golden, mode);
          fuzzResults[mode].push(verdict);
          assertFuzzVerdict(verdict);

          return;
        }

        const entry = ledgerEntry(golden, tag);
        const queryPlan = await planOf(golden);

        assertFitness(queryPlan, mode);

        if (entry?.status === "unsupported") {
          expect(() => translatePlan(queryPlan, mode)).toThrow(UnsupportedQueryPlanError);

          return;
        }

        // Both sides sorted the same way, so a divergent entry cannot pass on ordering alone.
        const ids = await selectAllowed(queryPlan, mode);
        const allowed = held(golden.allowed).sort();

        if (entry?.status === "divergent") {
          expect(ids).not.toEqual(allowed);

          return;
        }

        expect(ids).toEqual(allowed);
        const counts = (passed[`${tag} ${mode}`] ??= {});

        counts[golden.tier] = (counts[golden.tier] ?? 0) + 1;
      }
    );

    // The denominator is every golden file in the tier, skipped planner divergences included.
    for (const golden of GOLDENS.get(tag)!) {
      (totals[tag] ??= {})[golden.tier] = (totals[tag]?.[golden.tier] ?? 0) + 1;
    }
  }
});

// -- shapes the corpus does not spell -------------------------------------------------------------
//
// Synthesised plans over the same seeded store, for guards that must be a property of the
// `mainCategory` chain rather than of the few spellings the corpus pins. Every expectation is a
// recorded check() decision from a golden file, never a hand-computed row list.

const allowedFor = (id: string) => held(readGolden(TAGS[0]!, id).allowed);

async function syntheticAllowed(condition: PlanExpressionOperand, mode: MappingMode): Promise<string[]> {
  const queryPlan: PlanResourcesResponse = {
    kind: PlanKind.CONDITIONAL,
    condition,
    cerbosCallId: "synthetic",
    requestId: "synthetic",
    validationErrors: [],
    metadata: undefined,
  };

  return selectAllowed(queryPlan, mode);
}

describe.each(MODES)(`the absent-parent guard over the chain (${STORE_NAME}, %s)`, (mode) => {
  const synthetic = (condition: PlanExpressionOperand) => syntheticAllowed(condition, mode);

  // Every count threshold, not only the two spellings the corpus pins (#316). Each is TRUE for a
  // row with no mainCategory only if the guard leaks: an absent to-one parent is a CEL
  // missing-path error, so the PDP denies it outright.
  test("every count threshold inherits the guard", async () => {
    const size = new PlanExpression("size", [
      new PlanExpressionVariable("request.resource.attr.mainCategory.subCategories"),
    ]);

    const compare = (operator: string, threshold: number) =>
      new PlanExpression(operator, [size, new PlanExpressionValue(threshold)]);

    const negate = (condition: PlanExpressionOperand) => new PlanExpression("not", [condition]);

    for (const [label, condition] of [
      ["size(chain) == 0", compare("eq", 0)],
      ["size(chain) <= 0", compare("le", 0)],
      ["size(chain) < 1", compare("lt", 1)],
      ["!(size(chain) >= 1)", negate(compare("ge", 1))],
      ["!(size(chain) > 0)", negate(compare("gt", 0))],
    ] as const) {
      expect([label, await synthetic(condition)]).toEqual([label, []]);
    }

    // The mirror image, so the loop above cannot pass by denying everything.
    const withParent = allowedFor("relation/size/non-negative-to-one-chain");
    expect(withParent.length).toBeGreaterThan(0);
    expect(await synthetic(negate(compare("eq", 0)))).toEqual(withParent);
    expect(await synthetic(negate(compare("lt", 1)))).toEqual(withParent);
  });

  // Every ternary condition position over the chain, not only the one the corpus pins (#334).
  test("every ternary condition inherits the guard", async () => {
    const chainIn = new PlanExpression("in", [
      new PlanExpressionValue("finance"),
      new PlanExpressionVariable("request.resource.attr.mainCategory.subNames"),
    ]);

    const TRUE = new PlanExpressionValue(true);
    const FALSE = new PlanExpressionValue(false);

    const ternary = (
      condition: PlanExpressionOperand,
      thenBranch: PlanExpressionOperand,
      elseBranch: PlanExpressionOperand
    ) => new PlanExpression("if", [condition, thenBranch, elseBranch]);

    // A row with no mainCategory is neither: the condition errors and selects neither branch.
    const conditionTrue = allowedFor("relation/in/to-one-chain");
    const conditionFalse = allowedFor("relation/in/negated-to-one-chain");
    expect(conditionTrue.length).toBeGreaterThan(0);
    expect(conditionFalse.length).toBeGreaterThan(0);
    expect(conditionTrue.length + conditionFalse.length).toBeLessThan(SEEDS.length);

    expect(await synthetic(ternary(chainIn, FALSE, TRUE))).toEqual(conditionFalse);
    expect(
      await synthetic(ternary(new PlanExpression("not", [chainIn]), TRUE, FALSE))
    ).toEqual(conditionFalse);
    expect(
      await synthetic(ternary(new PlanExpression("not", [chainIn]), FALSE, TRUE))
    ).toEqual(conditionTrue);

    // A conjunction condition needs De Morgan: CEL's `&&` absorbs an erroring operand when the
    // other is FALSE, so a parentless row with aBool=false DOES select the else-branch.
    const aBoolFalse = SEEDS.filter((seed) => seed.aBool === false).map((seed) => seed.id);
    expect(aBoolFalse.length).toBeGreaterThan(0);
    expect(
      await synthetic(
        ternary(
          new PlanExpression("and", [
            chainIn,
            new PlanExpressionVariable("request.resource.attr.aBool"),
          ]),
          FALSE,
          TRUE
        )
      )
    ).toEqual([...new Set([...conditionFalse, ...aBoolFalse])].sort());
  });
});

// A ternary whose condition is a ternary, to a depth the corpus does not reach (it stops at two
// levels). A where-object has no CASE, so a ternary's filter reads its condition once per guard;
// when the condition's own condition is read that many times again, the filter multiplies at every
// level, and at eight the store refuses its parameters. Each layer here is `c ? yes : no` or
// `c ? no : yes`, where `yes` holds on every row and `no` on none, so the whole is the recorded
// case, or the recorded case with its inner branches swapped back, errors included.
describe.each(MODES)(`a ternary nested as a ternary's condition (${STORE_NAME}, %s)`, (mode) => {
  const attr = (name: string) => new PlanExpressionVariable(`request.resource.attr.${name}`);

  const compare = (operator: string, left: PlanExpressionOperand, literal: string | number) =>
    new PlanExpression(operator, [left, new PlanExpressionValue(literal)]);

  const ternary = (...operands: PlanExpressionOperand[]) => new PlanExpression("if", operands);
  const id = new PlanExpressionVariable("request.resource.id");

  // The two ways a layer can be spelled: constants, which the translator may fold, and comparisons
  // of the primary key, which no resource holds empty and which it cannot.
  const LAYERS = {
    constant: [new PlanExpressionValue(true), new PlanExpressionValue(false)],
    column: [compare("ne", id, ""), compare("eq", id, "")],
  } as const;

  // conditional/ternary/nested-in-condition, with `negations` layers of `c ? no : yes` and the
  // rest `c ? yes : no` between its inner condition and the column that condition reads.
  function nested(layers: keyof typeof LAYERS, depth: number, negations: number): PlanExpressionOperand {
    const [yes, no] = LAYERS[layers];
    let condition: PlanExpressionOperand = attr("aBool");

    for (let layer = 0; layer < depth; layer++) {
      condition = layer < negations ? ternary(condition, no, yes) : ternary(condition, yes, no);
    }

    const whenTrue = compare("eq", attr("aString"), "one");
    const whenFalse = compare("lt", attr("aNumber"), 0);

    return ternary(
      negations % 2 === 0 ? ternary(condition, whenTrue, whenFalse) : ternary(condition, whenFalse, whenTrue),
      compare("gt", attr("aNumber"), 100),
      compare("gt", attr("aNumber"), 0)
    );
  }

  // The recorded rows are the corpus dataset's, which a fuzz run does not seed.
  (FUZZ_DIR ? test.skip : test).each(["constant", "column"] as const)(
    "eight %s layers deep, it returns the rows of the recorded two-level case",
    async (layers) => {
      const recorded = allowedFor("conditional/ternary/nested-in-condition");

      expect(recorded.length).toBeGreaterThan(0);
      expect(await syntheticAllowed(nested(layers, 0, 0), mode)).toEqual(recorded);
      expect(await syntheticAllowed(nested(layers, 8, 0), mode)).toEqual(recorded);
      expect(await syntheticAllowed(nested(layers, 8, 4), mode)).toEqual(recorded);
      expect(await syntheticAllowed(nested(layers, 8, 3), mode)).toEqual(recorded);
    }
  );
});
