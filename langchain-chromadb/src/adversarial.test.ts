import * as fs from "node:fs";
import * as path from "node:path";

import { afterAll, beforeAll, describe, expect, test } from "@jest/globals";
import type { PlanResourcesResponse, Value } from "@cerbos/core";
import {
  ChromaClient,
  ChromaNotFoundError,
  type Collection,
  type Metadata,
} from "chromadb";

import { PlanKind, queryPlanToChromaDB, UnsupportedOperatorError } from ".";
import {
  FIELD_NAME_MAPPER,
  pdpTags,
  planOf,
  readCorpusJson,
  readGoldens,
  assertFuzzVerdict,
  FUZZ_DIR,
  fuzzThrown,
  fuzzVerdict,
  readsClock,
  rendered,
  unrefusedMutants,
  writeFuzzResults,
} from "./corpus";
import type { FuzzVerdict, Golden } from "./corpus";
import { isString } from "./narrowing";

/**
 * The conformance harness (conformance/README.md, "The harness contract"). It loads the corpus
 * dataset into a real ChromaDB collection, translates every recorded golden plan for both pinned
 * PDPs, runs the query, and compares the returned ids with the `allowed` ids the PDP's check()
 * recorded. No PDP runs here. Exceptions live in `conformance-ledger.json`.
 *
 * The server is whatever answers on CHROMA_URL (default 127.0.0.1:8234) — `npm run chroma` starts
 * the one pinned in `CHROMA_IMAGE`.
 */

const chromaUrl = new URL(process.env["CHROMA_URL"] ?? "http://127.0.0.1:8234");

const chroma = new ChromaClient({
  host: chromaUrl.hostname,
  port: Number(chromaUrl.port) || 8000,
});

const COLLECTION_NAME = "adapter-conformance";
const BASE_EMBEDDING = [0.1, 0.2, 0.3, 0.4];

// -- the dataset: conformance/seeds.json + derived-fields.json ----------------------------------

interface Attributes {
  [key: string]: Value;
}

interface Seed {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aOptionalString: string | null;
  aNumberList: (number | null)[] | null;
  aBoolList: (boolean | null)[] | null;
  tags: { id: string; name: string | null }[];
  subCategoryNames: string[];
  /** The seed whose scalars this row's to-one `parent` carries; null for no parent. */
  parentSeedId: string | null;
  peerSeedId?: string;
  stepParentSeedId?: string;
  aStatus?: string;
  aUuid?: string;
  anObjectId?: string;
  aFloat?: number;
  aChar?: string;
  aLetter?: string;
  aDate?: string;
  aDecimal?: number;
}

interface DerivedEntry {
  aDouble: number | null;
  createdAt: string | null;
  updatedAt: string | null;
  createdBy: string | null;
  scope: string | null;
  labels: (string | null)[];
}

const SEEDS = (readCorpusJson<{ seeds: Seed[] }>("seeds.json")).seeds;

const DERIVED = (
  readCorpusJson<{
    derived: Record<string, DerivedEntry>;
  }>("derived-fields.json")
).derived;

const SEEDS_BY_ID = new Map(SEEDS.map((seed) => [seed.id, seed]));

function parentSeedOf(seed: Seed | undefined): Seed | undefined {
  const id = seed?.parentSeedId;

  if (id === undefined || id === null) return undefined;
  const parent = SEEDS_BY_ID.get(id);

  if (parent === undefined) {
    throw new Error(`seeds.json: "${seed?.id}" names unknown parent "${id}"`);
  }

  return parent;
}

// -- the store: one Chroma record per seed, scalars as metadata -----------------------------------
//
// Chroma metadata holds only finite numbers, strings and booleans. A NULL column therefore writes
// no key at all, which is the missing-attribute convention `resources.json` records for it. The
// attributes that convention cannot hold — the lists (empty, null-bearing, of objects, or null
// themselves, as j4's `aNumberList`), `categories`, `mainCategory`, and `owner` and `coOwner`,
// which `resources.json` sends as an explicit null on some rows — are stored as JSON text under
// keys the mapping declares `valueType: "json"`, built as `checkAttr` in the generator builds the
// resource (conformance/generator/resources.go), so the record read back is the resource.

function metadataFor(seed: Seed): Metadata {
  const derived = DERIVED[seed.id];

  if (derived === undefined) {
    throw new Error(`derived-fields.json has no entry for seed "${seed.id}"`);
  }

  const metadata: Metadata = {
    // Chroma's `where` filters metadata only, so the id is mirrored into a key for `R.id`.
    id: seed.id,
  };

  // `obj.inner` mirrors aString in the corpus resource. Every scalar can be NULL (seeds j1, j2 and
  // j3 each leave one of the first three out), and a NULL column writes no key.
  const scalars: [string, string | number | boolean | null][] = [
    ["aBool", seed.aBool],
    ["aString", seed.aString],
    ["aNumber", seed.aNumber],
    ["obj.inner", seed.aString],
    ["aOptionalString", seed.aOptionalString],
  ];

  for (const [key, value] of scalars) {
    if (value !== null) metadata[key] = value;
  }

  // Chroma metadata has no enum, uuid, single-precision, fixed-width, date or decimal type: each
  // typed attribute is the string or number the PDP reads.
  for (const key of [
    "aStatus",
    "aUuid",
    "anObjectId",
    "aFloat",
    "aChar",
    "aLetter",
    "aDate",
    "aDecimal",
  ] as const) {
    const value = seed[key];

    if (value !== undefined) metadata[key] = value;
  }

  for (const key of [
    "aDouble",
    "createdAt",
    "updatedAt",
    "createdBy",
    "scope",
  ] as const) {
    const value = derived[key];

    if (value !== null) metadata[key] = value;
  }

  // The real to-one chain (conformance/README.md, "The dataset"), flattened onto dotted keys. A
  // level that does not exist writes no key, which is the missing `parent` / `parent.inner` path.
  const parent = parentSeedOf(seed);

  const peer = seed.peerSeedId === undefined ? undefined : SEEDS_BY_ID.get(seed.peerSeedId);

  const stepParent =
    seed.stepParentSeedId === undefined ? undefined : SEEDS_BY_ID.get(seed.stepParentSeedId);

  const levels: [string, Seed | undefined][] = [
    ["parent", parent],
    ["parent.inner", parentSeedOf(parent)],
    ["peer", peer],
    ["stepParent", stepParent],
  ];

  for (const [prefix, level] of levels) {
    if (level === undefined) continue;

    for (const key of [
      "aBool",
      "aString",
      "aNumber",
      "aOptionalString",
    ] as const) {
      const value = level[key];

      if (value !== null) metadata[`${prefix}.${key}`] = value;
    }
  }

  // A NULL tag name or label name is a missing element attribute. A seed with subCategoryNames
  // owns one category holding every name as a subcategory.
  const tags = seed.tags.map(({ id, name }) => (name === null ? { id } : { id, name }));
  const labels = derived.labels.map((name) => (name === null ? {} : { name }));
  const subCategories = seed.subCategoryNames.map((name) => ({ name, labels }));

  const json: [string, unknown][] = [
    ["owner", seed.aOptionalString],
    ["coOwner", derived.scope],
    ["tagNames", seed.tags.map(({ name }) => name)],
    ["aNumberList", seed.aNumberList],
    ["aBoolList", seed.aBoolList],
    ["tags", tags],
    ["categories", subCategories.length === 0 ? [] : [{ name: "business", subCategories }]],
    ["obj", seed.aString === null ? {} : { inner: seed.aString }],
  ];

  if (seed.subCategoryNames.length > 0) {
    json.push([
      "mainCategory",
      {
        name: "business",
        subCategories: seed.subCategoryNames.map((name) => ({ name })),
        subNames: seed.subCategoryNames,
      },
    ]);
  }

  // The to-one chain whole, for the shapes that read `parent` itself (its keys, its presence).
  const relationAttr = (level: Seed): Attributes =>
    Object.fromEntries(
      (["aBool", "aString", "aNumber", "aOptionalString"] as const)
        .flatMap((key) => (level[key] === null ? [] : [[key, level[key]]])),
    );

  if (parent !== undefined) {
    const inner = parentSeedOf(parent);
    json.push([
      "parent",
      inner === undefined
        ? relationAttr(parent)
        : { ...relationAttr(parent), inner: relationAttr(inner) },
    ]);
  }

  if (peer !== undefined) json.push(["peer", relationAttr(peer)]);

  if (stepParent !== undefined) json.push(["stepParent", relationAttr(stepParent)]);

  for (const [key, value] of json) metadata[key] = JSON.stringify(value);

  const tagNames = seed.tags.flatMap(({ name }) => (name === null ? [] : [name]));
  const numbers = (seed.aNumberList ?? []).flatMap((n) => (n === null ? [] : [n]));

  if (tagNames.length > 0) metadata["tagNames.elements"] = tagNames;

  if (numbers.length > 0) metadata["aNumberList.elements"] = numbers;

  return metadata;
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
    fs.readFileSync(
      path.join(__dirname, "..", "conformance-ledger.json"),
      "utf8",
    ),
  ) as { cases: Record<string, LedgerEntry> }
).cases;

function ledgerEntry(golden: Golden, tag: string): LedgerEntry | undefined {
  const entry = LEDGER[golden.id];

  return entry && (entry.pdp === undefined || entry.pdp.includes(tag))
    ? entry
    : undefined;
}

// -- the replay -----------------------------------------------------------------------------------

let collection: Collection | undefined;

/**
 * Every case is translated with `allowPostFilter: true`, as the convex harness does: the harness
 * uses one call for every case, and the opted-in call is the one that can answer the most of them.
 * The default-off behaviour is a caller-supplied argument the corpus cannot vary, so it is pinned
 * in `translator.test.ts` instead.
 */
const translatePlan = (queryPlan: PlanResourcesResponse) =>
  queryPlanToChromaDB({ queryPlan, fieldNameMapper: FIELD_NAME_MAPPER, allowPostFilter: true });

async function translate(golden: Golden) {
  return translatePlan(await planOf(golden));
}

// Two properties "refuse, never best-effort" rests on, checked without running a query
// (conformance/README.md, "The harness contract").
function assertFitness(queryPlan: PlanResourcesResponse): void {
  if (!readsClock(queryPlan)) {
    expect(rendered(() => translatePlan(queryPlan))).toEqual(rendered(() => translatePlan(queryPlan)));
  }

  expect(unrefusedMutants(queryPlan, translatePlan, UnsupportedOperatorError)).toEqual([]);
}

type Execution = "db" | "split" | "post" | "unconditional";

async function selectAllowed(golden: Golden): Promise<{ ids: string[]; execution: Execution }> {
  const result = await translate(golden);

  if (result.kind !== PlanKind.CONDITIONAL) {
    const ids = result.kind === PlanKind.ALWAYS_DENIED ? [] : (await collection!.get()).ids.sort();

    return { ids, execution: "unconditional" };
  }

  if (!("postFilter" in result)) {
    const ids = (await collection!.get({ where: result.filters })).ids.sort();

    return { ids, execution: "db" };
  }

  const { postFilter } = result;

  // The post-filter is part of the authorization predicate: it is applied to every record the
  // prefilter returned, exactly as a caller must. Its prefilter only narrows, so the post-filter
  // alone over every record has to agree.
  const narrowed = await collection!.get({
    where: result.prefilter,
    include: ["metadatas"],
  });

  const ids = narrowed.ids
    .filter((_id, index) => postFilter(narrowed.metadatas[index]))
    .sort();

  if (result.prefilter !== undefined) {
    const every = await collection!.get({ include: ["metadatas"] });

    const alone = every.ids
      .filter((_id, index) => postFilter(every.metadatas[index]))
      .sort();

    expect(alone).toEqual(ids);
  }

  return { ids, execution: result.prefilter === undefined ? "post" : "split" };
}

const TAGS = pdpTags();
const GOLDENS = new Map(TAGS.map((tag) => [tag, readGoldens(tag)]));
const passed: Record<string, Record<string, number>> = {};
const totals: Record<string, Record<string, number>> = {};
const executions: Record<string, Record<Execution, number>> = {};
const fuzzResults: FuzzVerdict[] = [];

/** A fuzz case judged on this store (conformance/README.md, "Fuzzing"). */
async function fuzzReplay(golden: Golden): Promise<FuzzVerdict> {
  try {
    return fuzzVerdict(golden, golden.allowed, (await selectAllowed(golden)).ids);
  } catch (error) {
    return fuzzThrown(golden, error, UnsupportedOperatorError);
  }
}

const skipped: Record<string, Record<string, number>> = {};

beforeAll(async () => {
  await chroma.heartbeat();

  try {
    await chroma.deleteCollection({ name: COLLECTION_NAME });
  } catch (error: unknown) {
    if (!(error instanceof ChromaNotFoundError)) throw error;
  }

  collection = await chroma.createCollection({ name: COLLECTION_NAME });
  await collection.add({
    ids: SEEDS.map(({ id }) => id),
    embeddings: SEEDS.map(() => BASE_EMBEDDING),
    metadatas: SEEDS.map(metadataFor),
  });
}, 30_000);

afterAll(async () => {
  if (collection) await chroma.deleteCollection({ name: COLLECTION_NAME });
  writeFuzzResults("langchain-chromadb", "chroma", fuzzResults);

  const lines = TAGS.map((tag) => {
    const tiers = Object.keys(totals[tag] ?? {}).sort();

    const counts = Object.entries(executions[tag] ?? {})
      .map(([path, n]) => `${path} ${n}`)
      .join(", ");

    return `${tag}: ${tiers
      .map(
        (tier) =>
          `${tier} ${passed[tag]?.[tier] ?? 0}/${totals[tag]?.[tier]}` +
          (skipped[tag]?.[tier] ? ` (${skipped[tag]?.[tier]} skipped)` : ""),
      )
      .join(", ")} (decided by: ${counts})`;
  });

  console.log(`conformance (chromadb) passed per tier\n${lines.join("\n")}`);
});

describe("conformance (chromadb)", () => {
  (FUZZ_DIR ? test.skip : test)("the ledger names no case without a golden file", () => {
    const ids = new Set(
      TAGS.flatMap((tag) => GOLDENS.get(tag)!.map((golden) => golden.id)),
    );

    expect(Object.keys(LEDGER).filter((id) => !ids.has(id))).toEqual([]);
  });

  // The ledger is read by nothing else, so a malformed entry would otherwise be silently treated
  // as "no entry" (an unknown status) or scoped to a tag that never runs (a mistyped `pdp`).
  test("every ledger entry is well-formed", () => {
    const malformed = Object.entries(LEDGER).flatMap(([id, entry]) => {
      const problems: string[] = [];

      if (entry.status !== "unsupported" && entry.status !== "divergent") {
        problems.push(`unknown status ${JSON.stringify(entry.status)}`);
      }

      if (!isString(entry.reason) || entry.reason.trim() === "") {
        problems.push("no reason");
      }

      if (entry.status === "divergent" && !entry.issue) {
        problems.push("divergent without issue");
      }

      for (const pdp of entry.pdp ?? []) {
        if (!TAGS.includes(pdp)) problems.push(`unknown pdp tag ${pdp}`);
      }

      return problems.map((problem) => `${id}: ${problem}`);
    });

    expect(malformed).toEqual([]);
  });

  test("every golden file is recorded against the tag its directory names", () => {
    const misplaced = TAGS.flatMap((tag) =>
      GOLDENS.get(tag)!
        .filter((golden) => golden.pdp !== tag)
        .map((golden) => `${tag}/${golden.id}: pdp ${golden.pdp}`),
    );

    expect(misplaced).toEqual([]);

    for (const tag of TAGS) expect(GOLDENS.get(tag)!.length).toBeGreaterThan(0);
  });

  for (const tag of TAGS) {
    // A plannerDivergence is a PDP bug no adapter can pass. The generator records it only on the
    // golden files of the tags it applies to, so a non-null value is the whole skip condition.
    const cases = GOLDENS.get(tag)!.filter(
      (golden) =>
        golden.plannerDivergence === null ||
        golden.plannerDivergence === undefined,
    );

    test.each(cases.map((golden) => [golden.id, golden] as const))(
      `${tag} %s`,
      async (_id, golden) => {
        if (FUZZ_DIR) {
          const verdict = await fuzzReplay(golden);
          fuzzResults.push(verdict);
          assertFuzzVerdict(verdict);

          return;
        }

        const entry = ledgerEntry(golden, tag);

        assertFitness(await planOf(golden));

        if (entry?.status === "unsupported") {
          await expect(translate(golden)).rejects.toThrow(
            UnsupportedOperatorError,
          );

          return;
        }

        const { ids, execution } = await selectAllowed(golden);

        if (entry?.status === "divergent") {
          expect(ids).not.toEqual(golden.allowed);

          return;
        }

        expect(ids).toEqual(golden.allowed);
        const counts = (executions[tag] ??= { db: 0, split: 0, post: 0, unconditional: 0 });
        counts[execution]++;
        (passed[tag] ??= {})[golden.tier] =
          (passed[tag]?.[golden.tier] ?? 0) + 1;
      },
    );

    // The total is every golden file in the tier, skipped planner divergences included.
    for (const golden of GOLDENS.get(tag)!) {
      (totals[tag] ??= {})[golden.tier] = (totals[tag]?.[golden.tier] ?? 0) + 1;

      if (!cases.includes(golden)) {
        (skipped[tag] ??= {})[golden.tier] =
          (skipped[tag]?.[golden.tier] ?? 0) + 1;
      }
    }
  }
});
