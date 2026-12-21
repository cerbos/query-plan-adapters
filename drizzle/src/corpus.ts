import * as fs from "fs";
import * as path from "path";
import { inspect, isDeepStrictEqual } from "util";

import { fromBinary, fromJson, fromJsonString, toBinary } from "@bufbuild/protobuf";
import type { JsonObject, JsonValue } from "@bufbuild/protobuf";
import type { PlanResourcesRequest } from "@cerbos/api/cerbos/request/v1/request_pb";
import type { PlanResourcesResponse as PlanResourcesResponseMessage } from "@cerbos/api/cerbos/response/v1/response_pb";
import { CerbosService } from "@cerbos/api/cerbos/svc/v1/svc_pb";
import { PlanExpression } from "@cerbos/core";
import type { PlanExpressionOperand, PlanResourcesResponse } from "@cerbos/core";
import { GRPC } from "@cerbos/grpc";
import { HTTP } from "@cerbos/http";
import { Server, ServerCredentials } from "@grpc/grpc-js";
import type { sendUnaryData, ServerUnaryCall } from "@grpc/grpc-js";
import { afterAll } from "@jest/globals";
import type { AnyColumn, Table } from "drizzle-orm";
import {
  boolean,
  char as pgChar,
  date as pgDate,
  doublePrecision,
  integer as pgInteger,
  json as pgJson,
  jsonb,
  numeric,
  pgEnum,
  pgTable,
  real as pgReal,
  type AnyPgColumn,
  text as pgText,
  timestamp,
  uuid,
} from "drizzle-orm/pg-core";
import {
  boolean as mysqlBoolean,
  char as mysqlChar,
  date as mysqlDate,
  datetime,
  decimal,
  double,
  float as mysqlFloat,
  int as mysqlInt,
  json as mysqlJson,
  mysqlEnum,
  mysqlTable,
  type AnyMySqlColumn,
  varchar,
} from "drizzle-orm/mysql-core";
import { integer, real, sqliteTable, text, type AnySQLiteColumn } from "drizzle-orm/sqlite-core";

import type { DeclaredRelation, MapperEntry } from ".";
import { loadModule } from "./compat";
import type { LegacyRelationsDeclaration, RelationV2, RelationV2Column, RelationsSchema } from "./types";
import { isObject, isString } from "./narrowing";

/**
 * What both of this adapter's suites read from the shared `../conformance/` corpus: the recorded
 * golden plans, the schema each store is built with, and the one mapper every case is translated
 * through. `adversarial.test.ts` replays the goldens against a real store; `translator.test.ts`
 * uses the same mapper for the caller-option tests the corpus cannot vary.
 *
 * Duplicated across adapters on purpose — adapters share data, not code (ADR 0007).
 * Test-only: excluded from `tsc --build` by `tsconfig.json`, so nothing here reaches `lib/`.
 */

export const CONFORMANCE_DIR = path.join(__dirname, "..", "..", "conformance");

/** A file the conformance generator wrote: its shape is the generator's contract with these types. */
function readJson<T>(file: string): T {
  return JSON.parse(fs.readFileSync(file, "utf8"));
}

export function readCorpusJson<T>(file: string): T {
  return readJson(path.join(datasetDir(file), file));
}

const DATASET_FILES = new Set(["seeds.json", "derived-fields.json", "resources.json"]);

/** A fuzz run recorded with generated rows carries its own dataset, which replaces the corpus's. */
function datasetDir(file: string): string {
  const fuzzDir = process.env["QPA_FUZZ_DIR"];

  return fuzzDir && DATASET_FILES.has(file) && fs.existsSync(path.join(fuzzDir, file)) ? fuzzDir : CONFORMANCE_DIR;
}

// -- the golden files ----------------------------------------------------------------------------

export interface Golden {
  id: string;
  pdp: string;
  tier: "core" | "extended" | "adversarial";
  plan: JsonObject;
  allowed: string[];
  plannerDivergence: { pdp?: string[]; reason: string } | null;
}

/** The PDP tags the goldens were recorded against: current first, then previous. */
export function pdpTags(): string[] {
  const versions = readCorpusJson<Record<
    "current" | "previous",
    { tag: string }
  >>("pdp-versions.json");

  return [versions.current.tag, versions.previous.tag];
}

/** Every golden file recorded against `tag`, sorted by case id. */
export function readGoldens(tag: string): Golden[] {
  const root = FUZZ_DIR ? path.join(FUZZ_DIR, tag) : path.join(CONFORMANCE_DIR, "golden", tag);

  const files = fs.readdirSync(root, { recursive: true, encoding: "utf8" })
    .filter((file) => file.endsWith(".json"))
    .map((file) => readJson<Golden>(path.join(root, file)));

  return files.sort((a, b) => a.id.localeCompare(b.id));
}

export function readGolden(tag: string, id: string): Golden {
  return readJson(path.join(CONFORMANCE_DIR, "golden", tag, `${id}.json`));
}

// -- fuzz mode ------------------------------------------------------------------------------------

/**
 * The directory a fuzz run was recorded into (conformance/README.md, "Fuzzing"). When it is set,
 * `readGoldens` reads the generated cases from it instead of the corpus, and the harness judges
 * each case by `fuzzVerdict` instead of the ledger: a refusal is always acceptable, since the
 * ledger has no entry for a shape nobody has written down yet.
 */
export const FUZZ_DIR = process.env["QPA_FUZZ_DIR"] || undefined;

export interface FuzzVerdict {
  pdp: string;
  id: string;
  verdict: "match" | "refused" | "over-grant" | "under-grant" | "error";
  expected?: string[];
  returned?: string[];
  detail?: string;
}

/** Judges the ids a translated filter returned against the ids the PDP allowed. */
export function fuzzVerdict(golden: Golden, expected: string[], returned: string[]): FuzzVerdict {
  const base = { pdp: golden.pdp, id: golden.id };

  // Compared element by element: under jest the arrays come from different realms, which
  // isDeepStrictEqual tells apart.
  if (returned.length === expected.length && returned.every((id, i) => id === expected[i])) {
    return { ...base, verdict: "match" };
  }

  const allowed = new Set(expected);
  const got = new Set(returned);

  const verdict = returned.some((id) => !allowed.has(id))
    ? "over-grant"
    : expected.some((id) => !got.has(id))
      ? "under-grant"
      : "error";

  if (verdict === "error") {
    return { ...base, verdict, expected, returned, detail: "the right rows, but repeated or out of order" };
  }

  return { ...base, verdict, expected, returned };
}

/** A translation or query that threw, judged: the adapter's refusal type is the invariant working. */
export function fuzzThrown(golden: Golden, cause: unknown, refusal: abstract new (...args: never[]) => Error): FuzzVerdict {
  const base = { pdp: golden.pdp, id: golden.id };

  if (cause instanceof refusal) return { ...base, verdict: "refused" };

  return { ...base, verdict: "error", detail: cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause) };
}

/** Fails the case unless its verdict is a match or a refusal. */
export function assertFuzzVerdict(verdict: FuzzVerdict): void {
  if (verdict.verdict === "match" || verdict.verdict === "refused") return;
  throw new Error(
    `${verdict.verdict}: expected [${verdict.expected?.join(", ") ?? ""}], returned [${verdict.returned?.join(", ") ?? ""}]${verdict.detail ? `: ${verdict.detail}` : ""}`,
  );
}

/** Writes `<FUZZ_DIR>/results/<adapter>-<store>.json`, which `fuzz-report` reads. */
export function writeFuzzResults(adapter: string, store: string, results: FuzzVerdict[]): void {
  if (!FUZZ_DIR) return;
  const dir = path.join(FUZZ_DIR, "results");
  fs.mkdirSync(dir, { recursive: true });
  const sorted = [...results].sort((a, b) => a.id.localeCompare(b.id) || a.pdp.localeCompare(b.pdp));
  fs.writeFileSync(
    path.join(dir, `${adapter}-${store}.json`),
    `${JSON.stringify({ adapter, store, results: sorted }, null, 2)}\n`,
  );
}

/**
 * The instant substituted for `__NOW_MINUS_24H__`, the literal the planner folds
 * `now() - duration("24h")` into. The PDP folds its clock at nanosecond precision, so the
 * substitute carries sub-millisecond digits too: a tidy millisecond instant would translate here
 * while the same case refuses in production (`Timestamp value exceeds millisecond precision`).
 */
export function nowMinus24h(): string {
  const ms = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();

  return `${ms.slice(0, -1)}456789Z`;
}

// -- the plans, as the SDK returns them ----------------------------------------------------------

/*
 * A golden reaches the adapter through both official JS clients, `@cerbos/http` and
 * `@cerbos/grpc`, so it arrives as an application's `planResources` call returns it. Only the PDP
 * is replaced: each transport has a stub that answers PlanResources with the response registered
 * under the request's `requestId`, a token unique to one call. A plan the two clients decode
 * differently fails the case, so every case also proves the adapter is handed the same input
 * whichever transport the application uses.
 */

/**
 * The base URL of the stubbed HTTP PDP. `.invalid` never resolves, so a request that escapes the
 * stub fails rather than reaching a real server.
 */
const STUB_HTTP_PDP = "http://stub-pdp.invalid";

const planResources = CerbosService.method.planResources;

/** The response bodies waiting to be served, by the `requestId` of the call that will read them. */
const pendingResponses = new Map<string, JsonObject>();
let requestCount = 0;

function takeResponse(requestId: string): JsonObject {
  const body = pendingResponses.get(requestId);
  pendingResponses.delete(requestId);

  if (body === undefined) throw new Error(`stub PDP: no response for request ${requestId}`);

  return body;
}

function requestUrl(input: Parameters<typeof fetch>[0]): string {
  if (isString(input)) return input;

  return input instanceof URL ? input.href : input.url;
}

/**
 * An `@cerbos/http` client whose PlanResources call is answered here. Only requests to
 * `STUB_HTTP_PDP` are intercepted; every other `fetch` goes through untouched.
 */
function httpClient(): HTTP {
  const passthrough = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    if (!requestUrl(input).startsWith(STUB_HTTP_PDP)) return passthrough(input, init);
    const { requestId } = fromJsonString(planResources.input, String(init?.body), { ignoreUnknownFields: true });

    return new Response(toProtoJson(takeResponse(requestId)), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  };

  return new HTTP(STUB_HTTP_PDP);
}

/**
 * An `@cerbos/grpc` client connected to an in-process gRPC server on a loopback port, which
 * answers PlanResources with the registered response encoded as the protobuf a PDP sends.
 */
async function grpcClient(): Promise<{ client: GRPC; server: Server }> {
  const server = new Server();
  server.addService(
    {
      planResources: {
        path: `/${CerbosService.typeName}/${planResources.name}`,
        requestStream: false,
        responseStream: false,
        requestSerialize: (message: PlanResourcesRequest) =>
          Buffer.from(toBinary(planResources.input, message)),
        requestDeserialize: (bytes: Buffer) => fromBinary(planResources.input, bytes),
        responseSerialize: (message: PlanResourcesResponseMessage) =>
          Buffer.from(toBinary(planResources.output, message)),
        responseDeserialize: (bytes: Buffer) => fromBinary(planResources.output, bytes),
      },
    },
    {
      planResources: (
        call: ServerUnaryCall<PlanResourcesRequest, PlanResourcesResponseMessage>,
        respond: sendUnaryData<PlanResourcesResponseMessage>
      ) => {
        try {
          respond(null, fromJson(planResources.output, takeResponse(call.request.requestId)));
        } catch (error) {
          respond(error instanceof Error ? error : new Error(String(error)), null);
        }
      },
    }
  );

  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync("127.0.0.1:0", ServerCredentials.createInsecure(), (error, bound) =>
      error ? reject(error) : resolve(bound)
    )
  );

  // The stub is on loopback; never route it through an ambient proxy.
  const client = new GRPC(`127.0.0.1:${port}`, {
    tls: false,
    channelOptions: { "grpc.enable_http_proxy": 0 },
  });

  return { client, server };
}

let stubClients: Promise<{ http: HTTP; grpc: GRPC; server: Server }> | undefined;

function sdkClients(): Promise<{ http: HTTP; grpc: GRPC; server: Server }> {
  stubClients ??= grpcClient().then(({ client, server }) => ({
    http: httpClient(),
    grpc: client,
    server,
  }));

  return stubClients;
}

afterAll(async () => {
  if (!stubClients) return;
  const { grpc, server } = await stubClients;
  grpc.close();
  server.forceShutdown();
});

/**
 * JSON as the PDP writes it. `JSON.stringify` writes -0 as `0`, where protojson keeps the sign, so
 * a stub serialising with it would hand the SDK a different number from the one the PDP sends.
 */
function toProtoJson(node: JsonValue): string {
  if (Object.is(node, -0)) return "-0";

  if (Array.isArray(node)) return `[${node.map(toProtoJson).join(",")}]`;

  if (isObject(node)) {
    const members = Object.entries(node).map(
      ([key, child]) => `${JSON.stringify(key)}:${toProtoJson(child)}`
    );

    return `{${members.join(",")}}`;
  }

  return JSON.stringify(node);
}

function substituteNow(node: JsonValue, now: string): JsonValue {
  if (node === "__NOW_MINUS_24H__") return now;

  if (Array.isArray(node)) return node.map((child) => substituteNow(child, now));

  if (isObject(node)) {
    return Object.fromEntries(
      Object.entries(node).map(([key, child]) => [key, substituteNow(child, now)])
    );
  }

  return node;
}

/** One PlanResources call through `client`, answered with `response`. */
function fetchPlan(
  client: HTTP | GRPC,
  golden: Golden,
  response: JsonObject
): Promise<PlanResourcesResponse> {
  const requestId = `${golden.id}#${++requestCount}`;
  pendingResponses.set(requestId, response);

  return client.planResources({
    requestId,
    principal: { id: "stub", roles: ["USER"] },
    resource: { kind: "conformance" },
    action: golden.id,
  });
}

/**
 * A golden's plan as the SDK returns it: the recorded `filter` is served as the response to a
 * stubbed PlanResources call over each transport, so the SDK's own decoding produces what the
 * adapter receives.
 */
export async function planOf(
  golden: Golden,
  now: string = nowMinus24h()
): Promise<PlanResourcesResponse> {
  const response: JsonObject = {
    requestId: golden.id,
    action: golden.id,
    resourceKind: "conformance",
    policyVersion: "default",
    filter: substituteNow(golden.plan, now),
  };

  const { http, grpc } = await sdkClients();

  const [overHttp, overGrpc] = await Promise.all([
    fetchPlan(http, golden, response),
    fetchPlan(grpc, golden, response),
  ]);

  if (!isDeepStrictEqual(overHttp, overGrpc)) {
    throw new Error(`${golden.id}: @cerbos/http and @cerbos/grpc decode the plan differently`);
  }

  return overGrpc;
}

// -- the schema, as the mapper sees it -----------------------------------------------------------
//
// Structural `AnyColumn`/`Table` views so ONE mapper definition serves every dialect: the SQLite
// and PostgreSQL table objects differ in their column types, but the adapter only ever needs the
// table and the column. Two hand-written mappers could drift, and a drifted mapper reads different
// rows on one leg than the other — the same silent projection the corpus README warns about.

export interface AdversarialSchema {
  resources: Table & {
    id: AnyColumn;
    aBool: AnyColumn;
    aString: AnyColumn;
    aNumber: AnyColumn;
    aDouble: AnyColumn;
    aOptionalString: AnyColumn;
    objAString: AnyColumn;
    createdBy: AnyColumn;
    scope: AnyColumn;
    createdAt: AnyColumn;
    updatedAt: AnyColumn;
    tagNamesJson: AnyColumn;
    aNumberListJson: AnyColumn;
    aBoolListJson: AnyColumn;
    peerId: AnyColumn;
    stepParentId: AnyColumn;
    aStatus: AnyColumn;
    aUuid: AnyColumn;
    anObjectId: AnyColumn;
    aFloat: AnyColumn;
    aChar: AnyColumn;
    aLetter: AnyColumn;
    aDate: AnyColumn;
    aDecimal: AnyColumn;
  };
  parents: Table & {
    id: AnyColumn;
    aBool: AnyColumn;
    aString: AnyColumn;
    aNumber: AnyColumn;
    aOptionalString: AnyColumn;
    resourceId: AnyColumn;
  };
  inners: Table & {
    id: AnyColumn;
    aBool: AnyColumn;
    aString: AnyColumn;
    aNumber: AnyColumn;
    aOptionalString: AnyColumn;
    parentId: AnyColumn;
  };
  tags: Table & {
    tagId: AnyColumn;
    name: AnyColumn;
    position: AnyColumn;
    resourceId: AnyColumn;
  };
  categories: Table & { id: AnyColumn; name: AnyColumn; resourceId: AnyColumn };
  subCategories: Table & {
    id: AnyColumn;
    name: AnyColumn;
    categoryId: AnyColumn;
  };
  labels: Table & {
    id: AnyColumn;
    name: AnyColumn;
    subCategoryId: AnyColumn;
  };
}

interface LegacyRelationRef {
  readonly referencedTable: Table;
}

interface LegacyRelationHelpers {
  one(
    table: Table,
    config?: { fields: AnyColumn[]; references: AnyColumn[] },
  ): LegacyRelationRef;
  many(table: Table): LegacyRelationRef;
}

type LegacyRelations = (
  table: Table,
  config: (helpers: LegacyRelationHelpers) => Readonly<Record<string, LegacyRelationRef>>,
) => LegacyRelationsDeclaration;

type RelationFactoryV2 = (config: { from: RelationV2Column; to: RelationV2Column }) => RelationV2;

/** `defineRelations()`'s builder: `r.<table>.<column>`, `r.one.<table>(…)` and `r.many.<table>(…)`. */
type RelationsBuilderV2 = Readonly<Record<string, Readonly<Record<string, RelationV2Column | RelationFactoryV2>>>>;

type DefineRelations = (
  tables: Readonly<Record<string, Table>>,
  config: (r: RelationsBuilderV2) => Readonly<Record<string, Readonly<Record<string, RelationV2>>>>,
) => RelationsSchema;

interface RelationsModule {
  readonly relations?: LegacyRelations;
  readonly defineRelations?: DefineRelations;
}

const loadRelationsModule = (id: string): RelationsModule => loadModule<RelationsModule>(id) ?? {};

const isRelationFactory = (
  entry: RelationV2Column | RelationFactoryV2 | undefined,
): entry is RelationFactoryV2 => typeof entry === "function";

const isRelationColumn = (
  entry: RelationV2Column | RelationFactoryV2 | undefined,
): entry is RelationV2Column => entry !== undefined && !isRelationFactory(entry);

/** `r.one.parents({ from: r.resources.id, to: r.parents.resourceId })`, spelled out of a string-keyed builder. */
const relationV2 = (
  r: RelationsBuilderV2,
  kind: "one" | "many",
  target: string,
  from: [string, string],
  to: [string, string],
): RelationV2 => {
  const factory = r[kind]?.[target];
  const source = r[from[0]]?.[from[1]];
  const destination = r[to[0]]?.[to[1]];

  if (!isRelationFactory(factory) || !isRelationColumn(source) || !isRelationColumn(destination)) {
    throw new Error(`defineRelations() builder has no ${kind}.${target}`);
  }

  return factory({ from: source, to: destination });
};

/**
 * The relations an application on this drizzle would declare: `defineRelations()` on 1.0 (unless
 * QPA_DRIZZLE_RELATIONS=legacy), `relations()` before it. `relationsSchema` is what the
 * application passes as the adapter's `schema` option. The mapper names some relations and leaves
 * others to the tables' foreign keys, so the corpus proves both ways a relation is inferred.
 */
function withRelations<T extends AdversarialSchema>(tables: T) {
  const { resources, parents, inners, tags, categories, subCategories, labels } = tables;
  const { defineRelations } = loadRelationsModule("drizzle-orm");

  if (defineRelations !== undefined && process.env["QPA_DRIZZLE_RELATIONS"] !== "legacy") {
    const relationsSchema = defineRelations(
      { resources, parents, inners, tags, categories, subCategories, labels },
      (r) => ({
        resources: {
          parent: relationV2(r, "one", "parents", ["resources", "id"], ["parents", "resourceId"]),
          stepParent: relationV2(r, "one", "parents", ["resources", "stepParentId"], ["parents", "id"]),
          peer: relationV2(r, "one", "resources", ["resources", "peerId"], ["resources", "id"]),
          tags: relationV2(r, "many", "tags", ["resources", "id"], ["tags", "resourceId"]),
          categories: relationV2(r, "many", "categories", ["resources", "id"], ["categories", "resourceId"]),
        },
        parents: {
          inner: relationV2(r, "one", "inners", ["parents", "id"], ["inners", "parentId"]),
        },
        categories: {
          subCategories: relationV2(r, "many", "subCategories", ["categories", "id"], ["subCategories", "categoryId"]),
        },
        subCategories: {
          labels: relationV2(r, "many", "labels", ["subCategories", "id"], ["labels", "subCategoryId"]),
        },
      }),
    );

    return { ...tables, relationsSchema };
  }

  const relations =
    loadRelationsModule("drizzle-orm").relations ?? loadRelationsModule("drizzle-orm/_relations").relations;

  if (relations === undefined) throw new Error("this drizzle-orm exports no relations()");

  const relationsSchema: RelationsSchema = {
    resources,
    parents,
    inners,
    tags,
    categories,
    subCategories,
    labels,
    resourcesRelations: relations(resources, ({ one, many }) => ({
      parent: one(parents),
      stepParent: one(parents, {
        fields: [resources.stepParentId],
        references: [parents.id],
      }),
      peer: one(resources, { fields: [resources.peerId], references: [resources.id] }),
      tags: many(tags),
      categories: many(categories),
    })),
    parentsRelations: relations(parents, ({ one }) => ({
      resource: one(resources, { fields: [parents.resourceId], references: [resources.id] }),
      inner: one(inners),
    })),
    innersRelations: relations(inners, ({ one }) => ({
      parent: one(parents, { fields: [inners.parentId], references: [parents.id] }),
    })),
    tagsRelations: relations(tags, ({ one }) => ({
      resource: one(resources, { fields: [tags.resourceId], references: [resources.id] }),
    })),
    categoriesRelations: relations(categories, ({ one, many }) => ({
      resource: one(resources, { fields: [categories.resourceId], references: [resources.id] }),
      subCategories: many(subCategories),
    })),
    subCategoriesRelations: relations(subCategories, ({ one, many }) => ({
      category: one(categories, { fields: [subCategories.categoryId], references: [categories.id] }),
      labels: many(labels),
    })),
    labelsRelations: relations(labels, ({ one }) => ({
      subCategory: one(subCategories, { fields: [labels.subCategoryId], references: [subCategories.id] }),
    })),
  };

  return { ...tables, relationsSchema };
}

/** The SQLite tables the `sqlite` store seeds. */
export function sqliteSchema() {
  const resources = sqliteTable("adversarial_resources", {
    id: text("id").primaryKey(),
    aBool: integer("a_bool", { mode: "boolean" }),
    aString: text("a_string"),
    aNumber: integer("a_number"),
    aDouble: real("a_double"),
    aOptionalString: text("a_optional_string"),
    objAString: text("obj_a_string"),
    createdBy: text("created_by").notNull(),
    scope: text("scope"),
    createdAt: text("created_at"),
    updatedAt: text("updated_at"),
    tagNamesJson: text("tag_names_json", { mode: "json" }).$type<(string | null)[]>(),
    aNumberListJson: text("a_number_list_json", { mode: "json" }).$type<(number | null)[]>(),
    aBoolListJson: text("a_bool_list_json", { mode: "json" }).$type<(boolean | null)[]>(),
    peerId: text("peer_id").references((): AnySQLiteColumn => resources.id),
    stepParentId: text("step_parent_id").unique().references((): AnySQLiteColumn => parents.id),
    aStatus: text("a_status"),
    aUuid: text("a_uuid"),
    anObjectId: text("an_object_id"),
    aFloat: real("a_float"),
    aChar: text("a_char"),
    aLetter: text("a_letter"),
    aDate: text("a_date"),
    aDecimal: real("a_decimal"),
  });

  // The corpus's one real to-one chain, one owned row per level and per resource.
  const parents = sqliteTable("adversarial_parents", {
    id: text("id").primaryKey(),
    aBool: integer("a_bool", { mode: "boolean" }),
    aString: text("a_string"),
    aNumber: integer("a_number"),
    aOptionalString: text("a_optional_string"),
    resourceId: text("resource_id").unique().references(() => resources.id),
  });

  const inners = sqliteTable("adversarial_inners", {
    id: text("id").primaryKey(),
    aBool: integer("a_bool", { mode: "boolean" }),
    aString: text("a_string"),
    aNumber: integer("a_number"),
    aOptionalString: text("a_optional_string"),
    parentId: text("parent_id").notNull().unique().references(() => parents.id),
  });

  const tags = sqliteTable("adversarial_tags", {
    tagId: text("tag_id").primaryKey(),
    // NULLABLE on purpose: a NULL tag name is a missing element attribute on the check
    // side (a CEL error → deny) and must stay UNKNOWN — never FALSE — in SQL.
    name: text("name"),
    position: integer("position").notNull(),
    resourceId: text("resource_id").notNull().references(() => resources.id),
  });

  const categories = sqliteTable("adversarial_categories", {
    id: text("id").primaryKey(),
    name: text("name").notNull(),
    resourceId: text("resource_id").notNull().references(() => resources.id),
  });

  const subCategories = sqliteTable("adversarial_sub_categories", {
    id: text("id").primaryKey(),
    name: text("name").notNull(),
    categoryId: text("category_id").notNull().references(() => categories.id),
  });

  const labels = sqliteTable("adversarial_labels", {
    id: text("id").primaryKey(),
    name: text("name"),
    subCategoryId: text("sub_category_id").notNull().references(() => subCategories.id),
  });

  return withRelations({ resources, parents, inners, tags, categories, subCategories, labels });
}

/**
 * The PostgreSQL tables the `postgres` store seeds.
 *
 * The column types are the point: `boolean` and `timestamptz` exercise the typed paths SQLite
 * cannot reach — on SQLite a boolean is an integer and a timestamp is text the adapter rewrites into
 * its own string form, so a CASE arm yielding `1` instead of `true`, or a timestamp bound in a
 * layout PostgreSQL cannot parse, passes there and fails here.
 */
/** Declared in the corpus's order, so an ordering by declaration is not an ordering by label. */
const STATUSES = ["published", "draft", "archived"] as const;

export function postgresSchema() {
  const status = pgEnum("adversarial_status", STATUSES);

  const resources = pgTable("adversarial_resources", {
    id: pgText("id").primaryKey(),
    aBool: boolean("a_bool"),
    aString: pgText("a_string"),
    aNumber: pgInteger("a_number"),
    aDouble: doublePrecision("a_double"),
    aOptionalString: pgText("a_optional_string"),
    objAString: pgText("obj_a_string"),
    createdBy: pgText("created_by").notNull(),
    scope: pgText("scope"),
    createdAt: timestamp("created_at", {
      withTimezone: true,
      mode: "string",
    }),
    tagNamesJson: jsonb("tag_names_json").$type<(string | null)[]>(),
    tagNamesPlainJson: pgJson("tag_names_plain_json").$type<(string | null)[]>(),
    tagNamesArray: pgText("tag_names_array").array(),
    aNumberListJson: jsonb("a_number_list_json").$type<(number | null)[]>(),
    aNumberListPlainJson: pgJson("a_number_list_plain_json").$type<(number | null)[]>(),
    aNumberListArray: pgInteger("a_number_list_array").array(),
    aBoolListJson: jsonb("a_bool_list_json").$type<(boolean | null)[]>(),
    aBoolListPlainJson: pgJson("a_bool_list_plain_json").$type<(boolean | null)[]>(),
    aBoolListArray: boolean("a_bool_list_array").array(),
    updatedAt: timestamp("updated_at", {
      withTimezone: true,
      mode: "string",
    }),
    peerId: pgText("peer_id").references((): AnyPgColumn => resources.id),
    stepParentId: pgText("step_parent_id").unique().references((): AnyPgColumn => parents.id),
    aStatus: status("a_status"),
    aUuid: uuid("a_uuid"),
    anObjectId: pgText("an_object_id"),
    aFloat: pgReal("a_float"),
    aChar: pgChar("a_char", { length: 5 }),
    aLetter: pgChar("a_letter", { length: 1 }),
    aDate: pgDate("a_date", { mode: "string" }),
    aDecimal: numeric("a_decimal", { precision: 12, scale: 2, mode: "number" }),
  });

  // The corpus's one real to-one chain, one owned row per level and per resource.
  const parents = pgTable("adversarial_parents", {
    id: pgText("id").primaryKey(),
    aBool: boolean("a_bool"),
    aString: pgText("a_string"),
    aNumber: pgInteger("a_number"),
    aOptionalString: pgText("a_optional_string"),
    resourceId: pgText("resource_id").unique().references(() => resources.id),
  });

  const inners = pgTable("adversarial_inners", {
    id: pgText("id").primaryKey(),
    aBool: boolean("a_bool"),
    aString: pgText("a_string"),
    aNumber: pgInteger("a_number"),
    aOptionalString: pgText("a_optional_string"),
    parentId: pgText("parent_id").notNull().unique().references(() => parents.id),
  });

  const tags = pgTable("adversarial_tags", {
    tagId: pgText("tag_id").primaryKey(),
    // NULLABLE on purpose: a NULL tag name is a missing element attribute on the check
    // side (a CEL error → deny) and must stay UNKNOWN — never FALSE — in SQL.
    name: pgText("name"),
    position: pgInteger("position").notNull(),
    resourceId: pgText("resource_id").notNull().references(() => resources.id),
  });

  const categories = pgTable("adversarial_categories", {
    id: pgText("id").primaryKey(),
    name: pgText("name").notNull(),
    resourceId: pgText("resource_id").notNull().references(() => resources.id),
  });

  const subCategories = pgTable("adversarial_sub_categories", {
    id: pgText("id").primaryKey(),
    name: pgText("name").notNull(),
    categoryId: pgText("category_id").notNull().references(() => categories.id),
  });

  const labels = pgTable("adversarial_labels", {
    id: pgText("id").primaryKey(),
    name: pgText("name"),
    subCategoryId: pgText("sub_category_id").notNull().references(() => subCategories.id),
  });

  return withRelations({ resources, parents, inners, tags, categories, subCategories, labels });
}

/**
 * The MySQL tables the `mysql` store seeds (cerbos/query-plan-adapters#340).
 *
 * MySQL is not a third spelling of the PostgreSQL schema. Three column choices are load-bearing
 * and each is a hazard the other two stores cannot reach:
 *
 * - **`varchar`, not `text`.** MySQL cannot put a `TEXT` column in a primary key or a unique
 *   constraint without a prefix length, and a prefix-indexed key compares a *truncated* value.
 *   The corpus's `identifier/equals/literal` and `identifier/not-equals/field-to-field` filter on the primary key directly.
 * - **`int`, mirroring PostgreSQL's `integer`.** The width is what makes `size(aString) >
 *   4294967296` and `aNumber >= 1.5` interesting: a constant typed from the column rather than
 *   from the value overflows or truncates, which is the second of the two bugs the PostgreSQL leg
 *   found (#320). A `bigint` here would hide half of it.
 * - **`datetime(6)`, not `timestamp`.** MySQL's `TIMESTAMP` is converted between the session time
 *   zone and UTC on every read and write, so the instant a filter compares against would depend
 *   on a connection setting rather than on the stored row; `DATETIME` stores what it is given.
 *   The `(6)` is the corpus's own precision — the a5 seed carries microseconds.
 *
 * The COLLATION is deliberately absent from every string column, unlike `ent`'s hand-written MySQL
 * DDL: the harness starts the server with a byte-exact default and the tables
 * inherit it, which keeps the requirement in ONE place rather than repeated on nine columns. It is
 * a requirement either way — see `adversarial.test.ts`, `MYSQL_COLLATION`.
 */
export function mysqlSchema() {
  const resources = mysqlTable("adversarial_resources", {
    id: varchar("id", { length: 64 }).primaryKey(),
    aBool: mysqlBoolean("a_bool"),
    aString: varchar("a_string", { length: 255 }),
    aNumber: mysqlInt("a_number"),
    aDouble: double("a_double"),
    aOptionalString: varchar("a_optional_string", { length: 255 }),
    objAString: varchar("obj_a_string", { length: 255 }),
    createdBy: varchar("created_by", { length: 64 }).notNull(),
    scope: varchar("scope", { length: 255 }),
    createdAt: datetime("created_at", { mode: "string", fsp: 6 }),
    updatedAt: datetime("updated_at", { mode: "string", fsp: 6 }),
    tagNamesJson: mysqlJson("tag_names_json").$type<(string | null)[]>(),
    aNumberListJson: mysqlJson("a_number_list_json").$type<(number | null)[]>(),
    aBoolListJson: mysqlJson("a_bool_list_json").$type<(boolean | null)[]>(),
    peerId: varchar("peer_id", { length: 64 }).references((): AnyMySqlColumn => resources.id),
    stepParentId: varchar("step_parent_id", { length: 64 }).unique().references((): AnyMySqlColumn => parents.id),
    aStatus: mysqlEnum("a_status", STATUSES),
    aUuid: varchar("a_uuid", { length: 36 }),
    anObjectId: varchar("an_object_id", { length: 24 }),
    aFloat: mysqlFloat("a_float"),
    aChar: mysqlChar("a_char", { length: 5 }),
    aLetter: mysqlChar("a_letter", { length: 1 }),
    aDate: mysqlDate("a_date", { mode: "string" }),
    aDecimal: decimal("a_decimal", { precision: 12, scale: 2, mode: "number" }),
  });

  // The corpus's one real to-one chain, one owned row per level and per resource.
  const parents = mysqlTable("adversarial_parents", {
    id: varchar("id", { length: 64 }).primaryKey(),
    aBool: mysqlBoolean("a_bool"),
    aString: varchar("a_string", { length: 255 }),
    aNumber: mysqlInt("a_number"),
    aOptionalString: varchar("a_optional_string", { length: 255 }),
    resourceId: varchar("resource_id", { length: 64 }).unique().references(() => resources.id),
  });

  const inners = mysqlTable("adversarial_inners", {
    id: varchar("id", { length: 64 }).primaryKey(),
    aBool: mysqlBoolean("a_bool"),
    aString: varchar("a_string", { length: 255 }),
    aNumber: mysqlInt("a_number"),
    aOptionalString: varchar("a_optional_string", { length: 255 }),
    parentId: varchar("parent_id", { length: 64 }).notNull().unique().references(() => parents.id),
  });

  const tags = mysqlTable("adversarial_tags", {
    tagId: varchar("tag_id", { length: 64 }).primaryKey(),
    // NULLABLE on purpose: a NULL tag name is a missing element attribute on the check
    // side (a CEL error → deny) and must stay UNKNOWN — never FALSE — in SQL.
    name: varchar("name", { length: 255 }),
    position: mysqlInt("position").notNull(),
    resourceId: varchar("resource_id", { length: 64 }).notNull().references(() => resources.id),
  });

  const categories = mysqlTable("adversarial_categories", {
    id: varchar("id", { length: 64 }).primaryKey(),
    name: varchar("name", { length: 255 }).notNull(),
    resourceId: varchar("resource_id", { length: 64 }).notNull().references(() => resources.id),
  });

  const subCategories = mysqlTable("adversarial_sub_categories", {
    id: varchar("id", { length: 64 }).primaryKey(),
    name: varchar("name", { length: 255 }).notNull(),
    categoryId: varchar("category_id", { length: 64 }).notNull().references(() => categories.id),
  });

  const labels = mysqlTable("adversarial_labels", {
    id: varchar("id", { length: 64 }).primaryKey(),
    name: varchar("name", { length: 255 }),
    subCategoryId: varchar("sub_category_id", { length: 64 }).notNull().references(() => subCategories.id),
  });

  return withRelations({ resources, parents, inners, tags, categories, subCategories, labels });
}

export interface ConformanceMapper {
  [reference: string]: MapperEntry;
}

/**
 * How the corpus mapper declares its relations. `inferred` names each one, by `relations()` name or
 * by target table, and leaves cardinality and join columns to the schema; `declared` spells every
 * relation out in full and is translated with no `table` or `schema` option. Each harness replays
 * every case under both.
 */
export type MappingMode = "inferred" | "declared";

const SCHEMA_ONLY_REFERENCES = [
  "request.resource.id",
  "request.resource.attr.createdBy",
];

export function buildMapper(
  schema: AdversarialSchema,
  mode: MappingMode = "inferred",
): ConformanceMapper {
  const join = (
    inferred: { name: string } | { table: Table },
    type: "one" | "many",
    table: Table,
    sourceColumn: AnyColumn,
    targetColumn: AnyColumn,
  ): DeclaredRelation =>
    mode === "inferred" ? inferred : { type, table, sourceColumn, targetColumn };

  const labelsRelation: DeclaredRelation = {
    ...join({ name: "labels" }, "many", schema.labels, schema.subCategories.id, schema.labels.subCategoryId),
    field: schema.labels.name,
    fields: {
      name: schema.labels.name,
    },
  };

  const subCategoriesRelation: DeclaredRelation = {
    ...join({ table: schema.subCategories }, "many", schema.subCategories, schema.categories.id, schema.subCategories.categoryId),
    field: schema.subCategories.name,
    fields: {
      name: schema.subCategories.name,
      labels: { relation: labelsRelation },
    },
  };

  const mapper: ConformanceMapper = {
    // The primary key, reached as `request.resource.id` rather than through `attr` (the `identifier/*`
    // cases). It is a mapping like any other here, which is the point: an adapter that resolves
    // references by stripping a `request.resource.attr.` prefix never sees this name.
    "request.resource.id": schema.resources.id,
    // Every attribute resources.json omits when its column is NULL is declared on the omitted
    // convention: aBool, aString and aNumber (NULL on j3, j1, j2), aOptionalString, aDouble, scope,
    // createdAt, updatedAt, obj.inner and every `parent` field. A null literal against one is then a
    // missing-attribute error CEL denies, so it is refused rather than rendered as IS NULL (#528).
    "request.resource.attr.aBool": {
      column: schema.resources.aBool,
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.aString": {
      column: schema.resources.aString,
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.aNumber": {
      column: schema.resources.aNumber,
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.aDouble": {
      column: schema.resources.aDouble,
      nullAttributeRepresentation: "omitted",
    },
    // The corpus's default NULL convention: a NULL column sends no attribute (resources.json omits
    // it), so `== null` is a missing-attribute error in CEL, never true. Declaring it is what makes
    // the adapter read a NULL column here as UNKNOWN instead of emitting an over-granting IS NULL.
    "request.resource.attr.aOptionalString": {
      column: schema.resources.aOptionalString,
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.createdBy": schema.resources.createdBy,
    ...Object.fromEntries(
      (["aStatus", "aUuid", "anObjectId", "aFloat", "aChar", "aLetter", "aDate", "aDecimal"] as const).map(
        (attribute) => [
          `request.resource.attr.${attribute}`,
          { column: schema.resources[attribute], nullAttributeRepresentation: "omitted" as const },
        ],
      ),
    ),
    "request.resource.attr.scope": {
      column: schema.resources.scope,
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.createdAt": {
      column: schema.resources.createdAt,
      valueType: "timestamp",
      nullAttributeRepresentation: "omitted",
    },
    "request.resource.attr.updatedAt": {
      column: schema.resources.updatedAt,
      valueType: "timestamp",
      nullAttributeRepresentation: "omitted",
    },
    // `owner` and `coOwner` alias columns that `aOptionalString` and `scope` also map, under the
    // OTHER null convention: the oracle sends a real null attribute for them rather than omitting
    // it. Declaring that here is what makes the equality family definite for these two
    // attributes and leaves it untouched for every other mapping.
    "request.resource.attr.owner": {
      column: schema.resources.aOptionalString,
      nullAttributeRepresentation: "explicit",
    },
    "request.resource.attr.coOwner": {
      column: schema.resources.scope,
      nullAttributeRepresentation: "explicit",
    },
    // obj.inner is not a real nested column — mirrors aString, same trick the spring-data
    // and prisma reference harnesses use for the `comparison/equals/nested-map-member` probe. `parent.inner` below is the
    // opposite: a real two-level join. The two are kept side by side on purpose.
    "request.resource.attr.obj.inner": {
      column: schema.resources.aString,
      nullAttributeRepresentation: "omitted",
    },
    // A column no seed writes: obj never carries aString.
    "request.resource.attr.obj.aString": {
      column: schema.resources.objAString,
      nullAttributeRepresentation: "omitted",
    },
    // The corpus's one REAL to-one chain (the `relation/*` cases). `type: "one"` (inferred from
    // the unique `resourceId`) is what tells the adapter this hop can be ABSENT, which is what the negated shapes discriminate: an absent
    // parent sends no attribute, so CEL raises a missing-path error and the PDP denies, while an
    // unguarded `NOT EXISTS` over the join is TRUE for exactly those rows. `inner` nests the same
    // declaration one level further out.
    "request.resource.attr.parent": {
      relation: {
        ...join({ name: "parent" }, "one", schema.parents, schema.resources.id, schema.parents.resourceId),
        fields: {
          aBool: { column: schema.parents.aBool, nullAttributeRepresentation: "omitted" },
          aString: { column: schema.parents.aString, nullAttributeRepresentation: "omitted" },
          aNumber: { column: schema.parents.aNumber, nullAttributeRepresentation: "omitted" },
          aOptionalString: { column: schema.parents.aOptionalString, nullAttributeRepresentation: "omitted" },
          inner: {
            relation: {
              ...join({ name: "inner" }, "one", schema.inners, schema.parents.id, schema.inners.parentId),
              fields: {
                aBool: { column: schema.inners.aBool, nullAttributeRepresentation: "omitted" },
                aString: { column: schema.inners.aString, nullAttributeRepresentation: "omitted" },
                aNumber: { column: schema.inners.aNumber, nullAttributeRepresentation: "omitted" },
                aOptionalString: { column: schema.inners.aOptionalString, nullAttributeRepresentation: "omitted" },
              },
            },
          },
        },
      },
    },
    // Two more to-one relations for joins that reach a table twice: `peer` is a resource row (a
    // foreign key from the resource table to itself) and `stepParent` a second row in the parent table.
    "request.resource.attr.peer": {
      relation: {
        ...join({ name: "peer" }, "one", schema.resources, schema.resources.peerId, schema.resources.id),
        fields: {
          aBool: { column: schema.resources.aBool, nullAttributeRepresentation: "omitted" },
          aString: { column: schema.resources.aString, nullAttributeRepresentation: "omitted" },
          aNumber: { column: schema.resources.aNumber, nullAttributeRepresentation: "omitted" },
          aOptionalString: { column: schema.resources.aOptionalString, nullAttributeRepresentation: "omitted" },
        },
      },
    },
    "request.resource.attr.stepParent": {
      relation: {
        ...join({ name: "stepParent" }, "one", schema.parents, schema.resources.stepParentId, schema.parents.id),
        fields: {
          aBool: { column: schema.parents.aBool, nullAttributeRepresentation: "omitted" },
          aString: { column: schema.parents.aString, nullAttributeRepresentation: "omitted" },
          aNumber: { column: schema.parents.aNumber, nullAttributeRepresentation: "omitted" },
          aOptionalString: { column: schema.parents.aOptionalString, nullAttributeRepresentation: "omitted" },
        },
      },
    },
    "request.resource.attr.tags": {
      relation: {
        ...join({ name: "tags" }, "many", schema.tags, schema.resources.id, schema.tags.resourceId),
        position: schema.tags.position,
        field: schema.tags.name,
        fields: {
          id: schema.tags.tagId,
          name: schema.tags.name,
        },
      },
    },
    "request.resource.attr.tagNames": {
      column: schema.resources.tagNamesJson,
      indexable: "json",
      collectionValueType: "scalar",
      relation: {
        ...join({ table: schema.tags }, "many", schema.tags, schema.resources.id, schema.tags.resourceId),
        position: schema.tags.position,
        field: schema.tags.name,
      },
    },
    // Homogeneous number and boolean lists, read by position (`collection/index/first-element-of-number-list`,
    // `collection/index/first-element-of-boolean-list` and their negated and cross-type siblings)
    // and by membership (`membership/in/literal-in-resource-number-list`, the
    // `type-mismatch/has-intersection/resource-*-list-against-*` cases and their siblings). No relation: the ordered
    // column is the whole mapping, so membership searches its elements too. The cross-type probes
    // are why these exist — SQLite's `json_extract` reads a JSON `true` back as 1 and MySQL's
    // `TRUE` is the integer 1, so a comparison that drops the element's JSON type matches
    // `[true][0] == 1` or `[1][0] == true`, both false in CEL, and MySQL's string-to-number
    // conversion matches `"2" in [2]`.
    "request.resource.attr.aNumberList": {
      column: schema.resources.aNumberListJson,
      indexable: "json",
    },
    "request.resource.attr.aBoolList": {
      column: schema.resources.aBoolListJson,
      indexable: "json",
    },
    "request.resource.attr.categories": {
      relation: {
        ...join({ name: "categories" }, "many", schema.categories, schema.resources.id, schema.categories.resourceId),
        fields: {
          name: schema.categories.name,
          subCategories: { relation: subCategoriesRelation },
        },
      },
    },
    // Multi-hop chain probe (W1): mainCategory mirrors the SAME categories/subCategories
    // relation as a single-object dotted chain on the check side (every seed holds at most
    // one category), pinning that the adapter joins through every intermediate hop, never
    // off the root. subNames flattens the tail's name column for plain `in` membership.
    "request.resource.attr.mainCategory": {
      relation: {
        ...(mode === "inferred"
          ? { table: schema.categories, type: "one" as const }
          : join({ table: schema.categories }, "one", schema.categories, schema.resources.id, schema.categories.resourceId)),
        fields: {
          name: schema.categories.name,
          subCategories: { relation: subCategoriesRelation },
          subNames: { relation: subCategoriesRelation },
        },
      },
    },
  };

  // What the schema already says, left to the adapter in the inferred mode: the primary key and a
  // column read under the call's NULL convention. Every other entry overrides something the schema
  // cannot say: a NULL convention, a list column, an order, or a default field.
  if (mode === "inferred") {
    for (const reference of SCHEMA_ONLY_REFERENCES) delete mapper[reference];
  }

  return mapper;
}

// -- fitness functions for "refuse, never best-effort" ---------------------------------------------

/** An operator name no PDP emits. */
export const UNKNOWN_OPERATOR = "qpa-unknown-operator";

/**
 * One copy of the plan per operator node, each with that node's operator renamed to
 * UNKNOWN_OPERATOR. A translator that refuses every one of them has no dispatch that falls through
 * to a filter for an operator it does not know.
 */
export function operatorMutants(queryPlan: PlanResourcesResponse): PlanResourcesResponse[] {
  if (!("condition" in queryPlan)) return [];

  const mutants: PlanResourcesResponse[] = [];

  for (let target = 0; ; target++) {
    let seen = 0;

    const rename = (operand: PlanExpressionOperand): PlanExpressionOperand => {
      if (!("operator" in operand)) return operand;

      const operator = seen++ === target ? UNKNOWN_OPERATOR : operand.operator;

      return new PlanExpression(operator, operand.operands.map(rename));
    };

    const condition = rename(queryPlan.condition);

    if (seen <= target) return mutants;

    mutants.push({ ...queryPlan, condition });
  }
}

/** Whether the plan holds timeSince, which a translator resolves against the clock. */
export function readsClock(queryPlan: PlanResourcesResponse): boolean {
  const reads = (operand: PlanExpressionOperand): boolean =>
    "operator" in operand && (operand.operator === "timeSince" || operand.operands.some(reads));

  return "condition" in queryPlan && reads(queryPlan.condition);
}

/** What a translation gave, as text two translations of the same plan can be compared by. */
export function rendered<T>(translate: () => T): string {
  try {
    return inspect(translate(), { depth: null });
  } catch (error) {
    return error instanceof Error ? `${error.name}: ${error.message}` : `throws ${inspect(error)}`;
  }
}

/** Every operator mutant of the plan that translating does not refuse with the refusal type. */
export function unrefusedMutants<T>(
  queryPlan: PlanResourcesResponse,
  translate: (mutant: PlanResourcesResponse) => T,
  refusal: abstract new (...args: never[]) => Error
): string[] {
  return operatorMutants(queryPlan).flatMap((mutant) => {
    try {
      const result = translate(mutant);

      return [`${inspect(mutant, { depth: null })}\ntranslated to ${inspect(result, { depth: null })}`];
    } catch (error) {
      return error instanceof refusal ? [] : [`${inspect(mutant, { depth: null })}\nthrew ${inspect(error)}`];
    }
  });
}
