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

import type { MapperConfig } from ".";
import { isObject, isString } from "./narrowing";

/**
 * What both of this adapter's suites read from the shared `../conformance/` corpus: the recorded
 * golden plans and the one mapper every case is translated through. `adversarial.test.ts` replays
 * the goldens against a real store; `translator.test.ts` uses the same mapper for the caller-option
 * tests the corpus cannot vary.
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

/** The Prisma model the corpus's resource kind maps onto. */
export const MODEL = "AdversarialResource";

// -- the golden files ----------------------------------------------------------------------------

export interface Golden {
  id: string;
  pdp: string;
  tier: "core" | "extended" | "adversarial";
  plan: JsonObject;
  allowed: string[];
  plannerDivergence: { pdp?: string[]; issue: string; reason?: string } | null;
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

// -- the mapper ----------------------------------------------------------------------------------

interface ConformanceMapper {
  [reference: string]: MapperConfig;
}

// What only the application knows, which both mappers share.
//
// Every attribute resources.json OMITS when its column is NULL follows the omitted convention:
// aBool, aString and aNumber (NULL on j3, j1, j2), aOptionalString, aDouble, scope, createdAt,
// updatedAt, obj.inner and every `parent` field. A null literal against one is then a
// missing-attribute error the PDP denies, never an IS NULL match (#528).
//
// `owner` and `coOwner` alias columns that `aOptionalString` and `scope` also map, under the
// OTHER null convention: the oracle sends a real null attribute for them rather than omitting
// it. Declaring that here is what makes the equality family definite for these two attributes
// and leaves it untouched for every other mapping (cerbos/query-plan-adapters#308).
//
// obj.inner is not a real nested column — mirrors aString, same trick the spring-data reference
// harness uses for the comparison/equals/nested-map-member case. `parent.inner` below is the
// opposite: a real two-level join. The two are kept side by side on purpose.
const OMITTED = { nullAttributeRepresentation: "omitted" } as const;

// Each shared attribute: what the application knows, then what the schema says about its column,
// which only DECLARED_MAPPER spells out.
const SHARED_ATTRIBUTES: ReadonlyArray<readonly [string, MapperConfig, MapperConfig]> = [
  ["request.resource.attr.aBool", OMITTED, { field: "aBool", valueType: "boolean", nullable: true }],
  ["request.resource.attr.aString", OMITTED, { field: "aString", valueType: "string", nullable: true }],
  ["request.resource.attr.aNumber", OMITTED, { field: "aNumber", valueType: "number", int32: true, nullable: true }],
  ["request.resource.attr.aDouble", OMITTED, { field: "aDouble", valueType: "number" }],
  [
    "request.resource.attr.aOptionalString",
    OMITTED,
    { field: "aOptionalString", valueType: "string", nullable: true },
  ],
  ["request.resource.attr.scope", OMITTED, { field: "scope", valueType: "string", nullable: true }],
  ["request.resource.attr.createdAt", OMITTED, { field: "createdAt", valueType: "dateTime" }],
  ["request.resource.attr.updatedAt", OMITTED, { field: "updatedAt", valueType: "dateTime" }],
  [
    "request.resource.attr.owner",
    { field: "aOptionalString", nullAttributeRepresentation: "explicit" },
    { valueType: "string", nullable: true },
  ],
  [
    "request.resource.attr.coOwner",
    { field: "scope", nullAttributeRepresentation: "explicit" },
    { valueType: "string", nullable: true },
  ],
  ["request.resource.attr.obj.inner", { field: "aString", ...OMITTED }, { valueType: "string", nullable: true }],
  // The typed columns (conformance/README.md, "Typed columns"), with the store type each has on
  // PostgreSQL. aUuid is text on MySQL and SQLite, which holds the same lower-case spellings.
  [
    "request.resource.attr.aStatus",
    OMITTED,
    { field: "aStatus", valueType: "string", nullable: true, enumValues: ["published", "draft", "archived"] },
  ],
  ["request.resource.attr.aUuid", OMITTED, { field: "aUuid", valueType: "string", nullable: true, nativeType: ["Uuid", []] }],
  ["request.resource.attr.anObjectId", OMITTED, { field: "anObjectId", valueType: "string", nullable: true }],
  ["request.resource.attr.aFloat", OMITTED, { field: "aFloat", valueType: "number", nullable: true, nativeType: ["Real", []] }],
  ["request.resource.attr.aChar", OMITTED, { field: "aChar", valueType: "string", nullable: true, nativeType: ["Char", ["5"]] }],
  ["request.resource.attr.aLetter", OMITTED, { field: "aLetter", valueType: "string", nullable: true, nativeType: ["Char", ["1"]] }],
  ["request.resource.attr.aDate", OMITTED, { field: "aDate", valueType: "dateTime", nullable: true, nativeType: ["Date", []] }],
  [
    "request.resource.attr.aDecimal",
    OMITTED,
    { field: "aDecimal", valueType: "number", nullable: true, nativeType: ["Decimal", ["12", "2"]] },
  ],
];

/**
 * The store types the corpus gives attributes that a store's own schema cannot record: SQLite has
 * no uuid, single-precision, char or date type, and MySQL no uuid, so those columns are text, a
 * double or a timestamp there and the datamodel records no store type for them. The application
 * states the type the corpus gives each attribute, so every leg refuses the same cases.
 */
export const UNTYPED_STORE_TYPES: Record<"sqlite" | "mysql", ConformanceMapper> = {
  sqlite: {
    "request.resource.attr.aStatus": { ...OMITTED, enumValues: ["published", "draft", "archived"] },
    "request.resource.attr.aUuid": { ...OMITTED, nativeType: ["Uuid", []] },
    "request.resource.attr.aFloat": { ...OMITTED, nativeType: ["Real", []] },
    "request.resource.attr.aChar": { ...OMITTED, nativeType: ["Char", ["5"]] },
    "request.resource.attr.aLetter": { ...OMITTED, nativeType: ["Char", ["1"]] },
    "request.resource.attr.aDate": { ...OMITTED, nativeType: ["Date", []] },
  },
  mysql: {
    "request.resource.attr.aUuid": { ...OMITTED, nativeType: ["Uuid", []] },
  },
};

// Everything the Prisma schema already says is left to the `datamodel` option: an attribute named
// like its column (`request.resource.id` is the `@id` field, so `identifier/*` needs nothing),
// whether a relation is to-one or to-many, the model it reaches, segments named like their field,
// and each column's type and nullability. What is left is what only the application knows: the
// NULL convention, aliases, projections, a list's element type and a to-one relation's keys.
export const INFERRED_MAPPER: ConformanceMapper = {
  ...Object.fromEntries(SHARED_ATTRIBUTES.map(([reference, application]) => [reference, application])),
  // The corpus's one REAL to-one chain (the `relation/*` cases), `parent` and `parent.inner`, both
  // read from the schema. A column reached through a relation takes the relation entry's null
  // convention, so the one declaration here covers every `parent.*` and `parent.inner.*` field.
  // The keys listed under `fields` are the attributes the application sends for the related row,
  // which `"aString" in R.attr.parent` tests; the schema cannot say which columns those are.
  "request.resource.attr.parent": {
    nullAttributeRepresentation: "omitted",
    relation: {
      name: "parent",
      fields: { aBool: {}, aString: {}, aNumber: {}, aOptionalString: {}, inner: {} },
    },
  },
  // Two more to-one relations for joins that reach a table twice: `peer` is another resource row
  // (a relation from the resource model to itself), `stepParent` a second row in the parent table.
  "request.resource.attr.peer": {
    nullAttributeRepresentation: "omitted",
    relation: { name: "peer", fields: { aBool: {}, aString: {}, aNumber: {}, aOptionalString: {} } },
  },
  "request.resource.attr.stepParent": {
    nullAttributeRepresentation: "omitted",
    relation: { name: "stepParent", fields: { aBool: {}, aString: {}, aNumber: {}, aOptionalString: {} } },
  },
  "request.resource.attr.tags": {
    relation: { name: "tags", fields: { id: { field: "tagId" } } },
  },
  "request.resource.attr.tagNames": { relation: { name: "tags", field: "name" } },
  // The two homogeneous scalar lists, one owned row per element, projected the way `tagNames`
  // is. `valueType` sits on the list mapping itself because that is where a membership test reads
  // it: a literal of another type (`"2" in aNumberList`) is refused rather than bound, since CEL's
  // heterogeneous equality answers it false and a store that coerces would not. It is not read
  // from the projected column, because `size()` reads the same key as the type of the attribute.
  "request.resource.attr.aNumberList": {
    valueType: "number",
    relation: { name: "numberList", field: "value" },
  },
  "request.resource.attr.aBoolList": {
    valueType: "boolean",
    relation: { name: "boolList", field: "value" },
  },
  // The multi-hop chain (the `relation/*/*-to-one-chain` cases): mainCategory mirrors the SAME
  // categories/subCategories relation as a single-object dotted chain on the check side (every
  // seed holds at most one category), pinning that the adapter joins through every intermediate
  // hop, never off the root. subNames is the same 2-hop chain with a bare `field`, so plain `in`
  // membership compares the flattened tail's name column directly.
  "request.resource.attr.mainCategory": {
    relation: {
      name: "categories",
      fields: { subNames: { relation: { name: "subCategories", field: "name" } } },
    },
  },
};

// Every mapping spelled out, the way a caller without the `datamodel` option writes it. The harness
// replays the corpus under both mappers, so the two must agree on every case.
export const DECLARED_MAPPER: ConformanceMapper = {
  // The primary key, reached as `request.resource.id` rather than through `attr` (the
  // `identifier/*` cases). It is a mapping like any other here, which is the point: an adapter that resolves
  // references by stripping a `request.resource.attr.` prefix never sees this name.
  "request.resource.id": { field: "id", valueType: "string" },
  ...Object.fromEntries(
    SHARED_ATTRIBUTES.map(([reference, application, column]) => [reference, { ...column, ...application }])
  ),
  "request.resource.attr.createdBy": { field: "createdBy", valueType: "string" },
  // The corpus's one REAL to-one chain (the `relation/*` cases). `type: "one"` is what makes the
  // adapter emit `is:` rather than `some:`, and `is:` on an optional relation is what requires
  // the hop to exist — the absent-parent guard the negated shapes discriminate. `inner` nests
  // the same declaration one level further out; two levels is where alias scoping breaks.
  // A column reached through a relation takes the relation entry's null convention, so the one
  // declaration here covers every `parent.*` and `parent.inner.*` field.
  "request.resource.attr.parent": {
    nullAttributeRepresentation: "omitted",
    relation: {
      name: "parent",
      type: "one",
      model: "AdversarialParent",
      fields: {
        aBool: { field: "aBool", valueType: "boolean", nullable: true },
        aString: { field: "aString", valueType: "string", nullable: true },
        aNumber: { field: "aNumber", valueType: "number", int32: true, nullable: true },
        aOptionalString: { field: "aOptionalString", valueType: "string", nullable: true  },
        inner: {
          relation: {
            name: "inner",
            type: "one",
            model: "AdversarialInner",
            fields: {
              aBool: { field: "aBool", valueType: "boolean", nullable: true },
              aString: { field: "aString", valueType: "string", nullable: true },
              aNumber: { field: "aNumber", valueType: "number", int32: true, nullable: true },
              aOptionalString: { field: "aOptionalString", valueType: "string", nullable: true  },
            },
          },
        },
      },
    },
  },
  "request.resource.attr.peer": {
    nullAttributeRepresentation: "omitted",
    relation: {
      name: "peer",
      type: "one",
      model: "AdversarialResource",
      fields: {
        aBool: { field: "aBool", valueType: "boolean", nullable: true },
        aString: { field: "aString", valueType: "string", nullable: true },
        aNumber: { field: "aNumber", valueType: "number", int32: true, nullable: true },
        aOptionalString: { field: "aOptionalString", valueType: "string", nullable: true },
      },
    },
  },
  "request.resource.attr.stepParent": {
    nullAttributeRepresentation: "omitted",
    relation: {
      name: "stepParent",
      type: "one",
      model: "AdversarialParent",
      fields: {
        aBool: { field: "aBool", valueType: "boolean", nullable: true },
        aString: { field: "aString", valueType: "string", nullable: true },
        aNumber: { field: "aNumber", valueType: "number", int32: true, nullable: true },
        aOptionalString: { field: "aOptionalString", valueType: "string", nullable: true },
      },
    },
  },
  "request.resource.attr.tags": {
    relation: {
      name: "tags",
      type: "many",
      // Model name enables field-to-field comparisons between tag columns. `name` is NULLable
      // in the schema, so it keeps the adapter's three-valued-logic guards for collection
      // macros over elements whose name column is NULL (a missing attribute — a CEL error,
      // hence deny — on the check side). Those guards are the default; every REQUIRED element
      // column below says `nullable: false`, because Prisma rejects `{ name: null }` on one.
      model: "AdversarialTag",
      fields: {
        id: { field: "tagId", nullable: false },
        name: { field: "name", valueType: "string", nullable: true  },
      },
    },
  },
  "request.resource.attr.tagNames": {
    relation: {
      name: "tags",
      type: "many",
      field: "name",
      fields: { name: { field: "name", valueType: "string", nullable: true  } },
    },
  },
  // The two homogeneous scalar lists, one owned row per element, projected the way `tagNames`
  // is. `valueType` sits on the list mapping itself because that is where a membership test reads
  // it: a literal of another type (`"2" in aNumberList`) is refused rather than bound, since CEL's
  // heterogeneous equality answers it false and a store that coerces would not. The element column
  // is nullable because a6 and a4 hold a null element, which is a VALUE in CEL.
  "request.resource.attr.aNumberList": {
    valueType: "number",
    relation: {
      name: "numberList",
      type: "many",
      field: "value",
      fields: { value: { field: "value", valueType: "number", nullable: true } },
    },
  },
  "request.resource.attr.aBoolList": {
    valueType: "boolean",
    relation: {
      name: "boolList",
      type: "many",
      field: "value",
      fields: { value: { field: "value", valueType: "boolean", nullable: true } },
    },
  },
  "request.resource.attr.categories": {
    relation: {
      name: "categories",
      type: "many",
      fields: {
        name: { field: "name", valueType: "string", nullable: false },
        subCategories: {
          relation: {
            name: "subCategories",
            type: "many",
            fields: {
              name: { field: "name", valueType: "string", nullable: false },
              labels: {
                relation: {
                  name: "labels",
                  type: "many",
                  fields: {
                    name: { field: "name", valueType: "string", nullable: true  },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
  // The multi-hop chain (the `relation/*/*-to-one-chain` cases): mainCategory mirrors the SAME
  // categories/subCategories relation as a single-object dotted chain on the check side (every
  // seed holds at most one category), pinning that the adapter joins through every intermediate
  // hop, never off the root.
  "request.resource.attr.mainCategory": {
    relation: {
      name: "categories",
      type: "many",
      fields: {
        name: { field: "name", valueType: "string", nullable: false },
        subCategories: {
          relation: {
            name: "subCategories",
            type: "many",
            fields: { name: { field: "name", valueType: "string", nullable: false } },
          },
        },
        // subNames: the same 2-hop chain but with a bare `field`, so plain `in` membership
        // compares the flattened tail's name column directly.
        subNames: {
          relation: {
            name: "subCategories",
            type: "many",
            field: "name",
            fields: { name: { field: "name", valueType: "string", nullable: false } },
          },
        },
      },
    },
  },
};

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
