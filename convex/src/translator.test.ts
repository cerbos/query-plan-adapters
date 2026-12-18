import { beforeAll, describe, expect, test } from "@jest/globals";
import type { JsonValue } from "@bufbuild/protobuf";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";
import type {
  DataModelFromSchemaDefinition,
  Expression,
  FilterBuilder,
  GenericDocument,
  GenericTableInfo,
  NamedTableInfo,
  Query,
} from "convex/server";

// The mapper the Convex backend translates every conformance case with.
import { MAPPER } from "../convex/adversarialMapper";
import type { ConformanceMapper } from "../convex/adversarialMapper";
import { PlanKind, queryPlanToConvex, UnsupportedQueryPlanError } from ".";
import { evaluate } from "./evaluate";
import type {
  ConvexFilter,
  Mapper,
  MapperConfig,
  NullAttributeRepresentation,
  QueryPlanToConvexResult,
} from ".";
import {
  pdpTags,
  planOf,
  readCorpusJson,
  readGolden,
  readGoldens,
} from "./corpus";
import type { Value as ConvexValue } from "convex/values";
import { isBigint, isBoolean, isNumber, isObject, isString, lookup } from "./narrowing";

/** `response` with `field` replaced by a value its type rules out: a plan the SDK never decodes. */
const overwritten = (response: PlanResourcesResponse, field: string, value: Value): PlanResourcesResponse =>
  Object.defineProperty({ ...response }, field, { value, enumerable: true });

/**
 * Offline unit tests: what a caller can pass that the conformance corpus cannot vary (mapper forms,
 * `allowPostFilter`, `nullAttributeRepresentation`), the refusal type, invariants of the filter
 * handed to Convex's engine, and plans the planner cannot produce.
 *
 * Which documents a corpus case returns is the conformance harness's job (`adversarial.test.ts`);
 * nothing here pins the filter emitted for a corpus case. Plans come from the current PDP's golden
 * files, read by case id, rather than being typed by hand, and reach the adapter as `@cerbos/http`
 * decodes them (`planOf`).
 */

const CURRENT = pdpTags()[0]!;

const GOLDENS = readGoldens(CURRENT).filter(
  (golden) => !golden.plannerDivergence,
);

const golden = (id: string) => readGolden(CURRENT, id);

/**
 * Every current golden's plan, decoded by the SDK before any test runs. Decoding is asynchronous,
 * so the lookups below — and every list derived from a translation — are filled here rather than
 * at collection time.
 */
const PLANS = new Map<string, PlanResourcesResponse>();

function planFor(id: string): PlanResourcesResponse {
  const queryPlan = PLANS.get(id);

  if (!queryPlan) throw new Error(`${id}: no decoded plan`);

  return queryPlan;
}

// -- recording what the adapter asks Convex to do -------------------------------------------------

/**
 * A `FilterBuilder` that records rather than evaluates: the adapter's filter is a function of the
 * builder Convex hands it, so a recorder is the only way to see what it emits without a Convex
 * deployment. Membership is tracked in a `WeakSet`, so a plan literal can never be mistaken for a
 * recorded call.
 */
type Recorded = FilterNode | ConvexValue | undefined;

interface FilterNode {
  op: string;
  args: Recorded[];
}

const RECORDED_NODES = new WeakSet<object>();

const record = (op: string, args: Recorded[]): FilterNode => {
  const node: FilterNode = { op, args };
  RECORDED_NODES.add(node);

  return node;
};

const isRecordedNode = (value: Recorded | Expression<boolean>): value is FilterNode =>
  isObject(value) && RECORDED_NODES.has(value);

const RECORDER = {
  field: (name: string): FilterNode => record("field", [name]),
  eq: (a: Recorded, b: Recorded): FilterNode => record("eq", [a, b]),
  neq: (a: Recorded, b: Recorded): FilterNode => record("neq", [a, b]),
  lt: (a: Recorded, b: Recorded): FilterNode => record("lt", [a, b]),
  lte: (a: Recorded, b: Recorded): FilterNode => record("lte", [a, b]),
  gt: (a: Recorded, b: Recorded): FilterNode => record("gt", [a, b]),
  gte: (a: Recorded, b: Recorded): FilterNode => record("gte", [a, b]),
  and: (...args: Recorded[]): FilterNode => record("and", args),
  or: (...args: Recorded[]): FilterNode => record("or", args),
  not: (a: Recorded): FilterNode => record("not", [a]),
};

// SAFETY: Convex's `Expression` is nominal and its class is not exported, so a recorder can only
// stand in for the real builder by cast; every method the adapter calls is defined above.
// oxlint-disable-next-line anti-slop/no-chained-type-assertions
const RECORDING_BUILDER = RECORDER as unknown as FilterBuilder<GenericTableInfo>;

interface TranslateOptions {
  mapper?: Mapper;
  /** Defaults to `true`: most of the corpus is post-filtered. */
  allowPostFilter?: boolean;
  nullAttributeRepresentation?: NullAttributeRepresentation;
}

function translate(
  id: string,
  options: TranslateOptions = {},
): QueryPlanToConvexResult {
  return queryPlanToConvex({
    queryPlan: planFor(id),
    mapper: options.mapper ?? MAPPER,
    allowPostFilter: options.allowPostFilter ?? true,
    // The conformance mapping's convention, as the harness passes it; the adapter's own default is
    // pinned under "omitted: an undeclared entry is nullable".
    nullAttributeRepresentation:
      options.nullAttributeRepresentation ?? "explicit",
  });
}

/** Translates a case, or reports that the adapter refused it. */
function translated(
  id: string,
  options: TranslateOptions = {},
): QueryPlanToConvexResult | "refused" {
  try {
    return translate(id, options);
  } catch (error) {
    if (error instanceof UnsupportedQueryPlanError) return "refused";
    throw error;
  }
}

/** The calls the emitted filter makes against Convex's builder. */
function recordFilter(label: string, filter: ConvexFilter) {
  const emitted = filter(RECORDING_BUILDER);

  if (!isRecordedNode(emitted)) {
    throw new Error(
      `${label} returned something other than a builder call: ${JSON.stringify(emitted)}`,
    );
  }

  return emitted;
}

/** What Convex's own engine is handed for a conditional plan: its `filter` or its `prefilter`. */
function engineHalf(result: QueryPlanToConvexResult): ConvexFilter | undefined {
  if (result.kind !== PlanKind.CONDITIONAL) return undefined;

  if (result.path === "db") return result.filter;

  return result.path === "split" ? result.prefilter : undefined;
}

type Translated = {
  id: string;
  result: QueryPlanToConvexResult;
};

/** Each translatable golden, with the part Convex's own engine is handed, if any. */
let TRANSLATED: Translated[] = [];
let PUSHED: Translated[] = [];

beforeAll(async () => {
  const goldens = readGoldens(CURRENT);
  const plans = await Promise.all(goldens.map((g) => planOf(g)));
  goldens.forEach((g, index) => PLANS.set(g.id, plans[index]!));
  TRANSLATED = GOLDENS.flatMap((g) => {
    const result = translated(g.id);

    return result === "refused" ? [] : [{ id: g.id, result }];
  });
  PUSHED = TRANSLATED.filter(({ result }) => engineHalf(result) !== undefined);
});

// The documents as the PDP saw them (conformance/resources.json), which is also exactly what the
// conformance harness stores — so a post-filter can be run against them offline.
const DOCUMENTS = (
  readCorpusJson<{
    resources: { id: string; attr: GenericDocument }[];
  }>("resources.json")
).resources.map(({ id, attr }) => ({ id, ...attr }));

describe("the refusal type", () => {
  // Every shape this adapter cannot express raises `UnsupportedQueryPlanError`, which the
  // conformance harness asserts for every `unsupported` ledger entry. These pin the boundary on the
  // other side: a mapper mistake or a missing opt-in is NOT a refusal.
  test("an unmapped reference is a plain Error, not a refusal", () => {
    let thrown: unknown;

    try {
      queryPlanToConvex({
        queryPlan: planFor("string/equals/case-sensitive"),
      });
    } catch (error) {
      thrown = error;
    }

    expect(thrown).toBeInstanceOf(Error);
    expect(thrown).not.toBeInstanceOf(UnsupportedQueryPlanError);
  });

  test("a missing allowPostFilter opt-in is a plain Error, not a refusal", () => {
    let thrown: unknown;

    try {
      translate("regex/matches/anchored-prefix", { allowPostFilter: false });
    } catch (error) {
      thrown = error;
    }

    expect(thrown).toBeInstanceOf(Error);
    expect(thrown).not.toBeInstanceOf(UnsupportedQueryPlanError);
  });
});

// -- rules over every filter handed to Convex's engine ---------------------------------------------
//
// Rules rather than pinned filters: each holds for a corpus case nobody has added yet.

describe("what the adapter asks Convex to do", () => {
  const fieldsNamedBy = (node: FilterNode): string[] =>
    node.op === "field"
      ? [String(node.args[0])]
      : node.args.flatMap((arg) =>
          isRecordedNode(arg) ? fieldsNamedBy(arg) : [],
        );

  const configs = Object.values(MAPPER);

  const fieldsWhere = (keep: (config: MapperConfig) => boolean) =>
    new Set(
      configs
        .filter(keep)
        .map((config) => config.field)
        .filter((field): field is string => field !== undefined),
    );

  const declaredFields = fieldsWhere(() => true);
  const nullableFields = fieldsWhere((config) => config.nullable === true);

  test("each pushed case names only mapped, non-nullable fields", () => {
    // Anti-vacuity: the rule says nothing if no case reaches the engine.
    expect(PUSHED.length).toBeGreaterThan(0);

    // A `request.resource.attr.…` name would mean resolution missed a reference the caller DID
    // map — a path no document stores, which a negation reads as a match on every document.
    // A nullable field is CEL's missing-attribute case, which Convex's engine cannot tell from
    // a false one, so it has to stay with the post-filter (#375).
    const violations = PUSHED.flatMap(({ id, result }) => {
      const fields = fieldsNamedBy(recordFilter(id, engineHalf(result)!));
      const undeclared = fields.filter((field) => !declaredFields.has(field));
      const nullable = fields.filter((field) => nullableFields.has(field));

      return undeclared.length || nullable.length
        ? [{ id, undeclared, nullable }]
        : [];
    });

    expect(violations).toEqual([]);
  });
});

/**
 * `allowPostFilter` is a call-level opt-in, so no policy can reach it — but every corpus case
 * reaches one side of it. A post-filter is a promise the CALLER has to keep: unless it is applied
 * to every candidate before it is serialised, the untranslatable half of the policy does not run.
 */
describe("the allowPostFilter gate", () => {
  test.each(["principal/all/empty-list", "string/equals/case-sensitive"])(
    "rejects an invalid JavaScript option for %s",
    (id) => {
      const queryPlan = planFor(id);
      const options = Object.fromEntries(new URLSearchParams("allowPostFilter=false"));

      expect(() => queryPlanToConvex({ queryPlan, mapper: MAPPER, ...options })).toThrow(TypeError);
    },
  );

  test("each case needs the opt-in exactly when it carries a post-filter", () => {
    expect(TRANSLATED.length).toBeGreaterThan(0);

    const violations = TRANSLATED.flatMap(({ id, result }) => {
      let outcome: string;

      try {
        outcome = translate(id, { allowPostFilter: false }).kind;
      } catch (error) {
        if (!(error instanceof Error)) throw error;
        outcome = error.message.includes("allowPostFilter")
          ? "opt-in required"
          : `threw: ${error.message}`;
      }

      const expected = "postFilter" in result ? "opt-in required" : result.kind;

      return outcome === expected ? [] : [{ id, expected, outcome }];
    });

    expect(violations).toEqual([]);
  });
});

/**
 * A `split` arises only from a mapping that makes some root conjuncts pushable and others not, and
 * the conformance mapping declares every scalar `nullable`, so no corpus case reaches it. Declaring
 * `aBool` never null pushes `aBool == true` down beside a `contains` the engine cannot run.
 */
describe("a split result", () => {
  const SPLIT_CASE = "relation/and/one-hop-and-root-attribute";

  const mapper: Mapper = {
    ...MAPPER,
    "request.resource.attr.aBool": { field: "aBool", nullable: false },
  };

  test("its postFilter decides the whole condition, so the prefilter only narrows", () => {
    const result = translate(SPLIT_CASE, { mapper });

    if (result.path !== "split") throw new Error(`${SPLIT_CASE} did not split`);

    // Applied alone to every document, with no prefilter, it selects exactly what the PDP allowed.
    const alone = DOCUMENTS.filter((doc) => result.postFilter(doc))
      .map((doc) => doc.id)
      .sort();

    expect(alone).toEqual(golden(SPLIT_CASE).allowed);
  });
});

// -- the mapper contract, which no policy can reach ------------------------------------------------

describe("mapper forms", () => {
  // A deep relation shape, so the equivalence covers references resolved through several hops.
  const DEEP_CASE = "collection/exists/nested-three-levels";

  test("a function mapper resolves the same references as a record mapper", () => {
    const asFunction: Mapper = (reference) => lookup(MAPPER, reference) ?? {};

    const decisions = (mapper: Mapper) => {
      const result = translate(DEEP_CASE, { mapper });

      if (!("postFilter" in result))
        throw new Error(`${DEEP_CASE} emitted no postFilter`);

      return DOCUMENTS.map((doc) => result.postFilter(doc));
    };

    const byRecord = decisions(MAPPER);
    expect(byRecord).toContain(true);
    expect(decisions(asFunction)).toEqual(byRecord);
  });

  /**
   * A reference with no entry is refused rather than read verbatim as a document path. Read
   * verbatim, the path is absent from every document, Convex reads an absent field as `undefined`,
   * and `undefined != "x"` is true, so `R.attr.status != "x"` matched every document
   * (cerbos/query-plan-adapters#492).
   */
  const without = (reference: string): Mapper =>
    Object.fromEntries(
      Object.entries(MAPPER).filter(([key]) => key !== reference),
    );

  test.each([
    // pushed down, pushed down under `not`, and answered by the post-filter: the refusal is made
    // over the plan, before either half of the output exists.
    ["string/equals/case-sensitive", "request.resource.attr.aString"],
    ["logic/not/greater-than", "request.resource.attr.aNumber"],
    [
      "null/not-equals/missing-attribute-against-literal",
      "request.resource.attr.aOptionalString",
    ],
  ])("%s is refused when %s has no entry", (id, reference) => {
    expect(() => translate(id, { mapper: without(reference) })).toThrow(
      `No mapper entry for ${reference}: an unmapped reference is not used verbatim`,
    );
  });

  test("an unmapped reference is refused when a function mapper returns no entry", () => {
    // SAFETY: returns undefined, which Mapper rules out, as an untyped caller's mapper can.
    const mapper = ((reference: string) =>
      reference === "request.resource.attr.aNumber"
        ? undefined
        : lookup(MAPPER, reference)) as Mapper;

    expect(() => translate("logic/not/greater-than", { mapper })).toThrow(
      "No mapper entry for request.resource.attr.aNumber",
    );
  });

  // The opt-in: an entry that names no `field` keeps the plan path.
  test("an empty entry keeps the plan path verbatim", () => {
    const filter = engineHalf(
      translate("string/equals/case-sensitive", {
        mapper: { "request.resource.attr.aString": {} },
      }),
    );

    if (!filter)
      throw new Error("emitted no filter under an empty-entry mapper");
    expect(recordFilter("empty entry", filter)).toEqual({
      op: "eq",
      args: [{ op: "field", args: ["request.resource.attr.aString"] }, "one"],
    });
  });
});

describe("nullAttributeRepresentation", () => {
  test.each(["principal/all/empty-list", "string/equals/case-sensitive"])(
    "rejects an invalid JavaScript option for %s",
    (id) => {
      const queryPlan = planFor(id);
      const options = Object.fromEntries(new URLSearchParams("nullAttributeRepresentation=omited"));

      expect(() => queryPlanToConvex({ queryPlan, mapper: MAPPER, ...options })).toThrow(TypeError);
    },
  );

  // The corpus expresses the omitted convention through the mapping (`nullable: true`) and the
  // document shape, and the harness runs every case under the default. The option is for a caller
  // whose documents store a NULL field as an explicit null while omitting the attribute from
  // check(): the plan cannot reveal that, so the adapter has to be told.
  const MISSING = "null/equals/null-literal-on-missing-attribute";

  const carriesNullLiteral = (node: JsonValue | undefined): boolean => {
    if (Array.isArray(node)) return node.some(carriesNullLiteral);

    if (!isObject(node)) return false;

    if ("value" in node) {
      const { value } = node;

      return value === null || (Array.isArray(value) && value.includes(null));
    }

    return Object.values(node).some(carriesNullLiteral);
  };

  /**
   * The rejection is deliberately wider than the shapes that over-grant — negation is applied
   * around the built predicate, so a leaf cannot tell whether an enclosing `not` will flip it —
   * but it keys off the null OPERAND, never off an operator list, and a null-free plan must still
   * translate, or the option would be a way to turn the adapter off.
   */
  test("omitted rejects exactly the plans that carry a null literal", () => {
    const rejected = TRANSLATED.filter(
      ({ id }) =>
        translated(id, { nullAttributeRepresentation: "omitted" }) ===
        "refused",
    ).map(({ id }) => id);

    const carrying = TRANSLATED.filter(({ id }) =>
      carriesNullLiteral(golden(id).plan["condition"] ?? null),
    ).map(({ id }) => id);

    expect(rejected).toEqual(carrying);
    expect(rejected).toContain(MISSING);
    expect(rejected).toContain(
      "null/has-intersection/literal-list-with-null-element",
    );
    expect(rejected.length).toBeLessThan(TRANSLATED.length);
  });
});

/**
 * Under "omitted" a NULL field sends no attribute, so CEL denies every comparison against it, while
 * the pushed-down `q.neq(...)` and a negated comparison match a document the path is absent from.
 * An entry that declares no `nullable` therefore takes the call-level convention as its default,
 * exactly as if it declared `nullable: true`, and the post-filter reads a stored null as missing
 * (#493). A caller-supplied argument no corpus case can vary: the harness runs one mapping, under
 * "explicit".
 */
describe("omitted: an undeclared entry is nullable", () => {
  const omitted = (id: string, options: TranslateOptions = {}) =>
    translate(id, { ...options, nullAttributeRepresentation: "omitted" });

  // The corpus mapping declares `aString` and `aNumber` nullable, so each case strips the
  // declaration from the field it reads, leaving the entry for the call-level default to decide.
  const undeclared = (field: string): ConformanceMapper =>
    Object.fromEntries(
      Object.entries(MAPPER).map(([key, config]) => {
        if (key !== `request.resource.attr.${field}`) return [key, config];
        const { nullable: _nullable, ...rest } = config;

        return [key, rest];
      }),
    );

  // `ne`, a negated ordering, and a negated `in` over an undeclared entry, each of which Convex's
  // engine answers as a match on an absent path.
  const CASES = [
    ["string/equals/case-sensitive", "aString", "one", "two"],
    ["comparison/not-equals/value-first", "aString", "two", "one"],
    ["logic/not/greater-than", "aNumber", 0, 2],
    ["null/in/negated-explicit-null-in-literal-list", "owner", "y", "x"],
  ] as const;

  test.each(CASES)(
    "%s stays off Convex's engine and denies a document %s is missing or null in",
    (id, field, allowed, denied) => {
      const mapper = undeclared(field);
      // Anti-vacuity: under "explicit" the same entry is pushed down.
      expect(translate(id, { mapper }).path).toBe("db");
      const result = omitted(id, { mapper });
      const postFilter = "postFilter" in result ? result.postFilter : undefined;
      expect(postFilter!({ [field]: allowed })).toBe(true);
      expect(postFilter!({ [field]: denied })).toBe(false);
      expect(postFilter!({})).toBe(false);
      expect(postFilter!({ [field]: null })).toBe(false);
    },
  );

  test("unset: the call-level default is omitted", () => {
    // The default is the convention whose wrong guess fails closed (ADR 0011): a null operand is
    // refused, and an undeclared entry stays off Convex's engine.
    const call = (id: string, mapper: Mapper = MAPPER) =>
      queryPlanToConvex({
        queryPlan: planFor(id),
        mapper,
        allowPostFilter: true,
      });

    expect(() => call("null/equals/null-literal-on-missing-attribute")).toThrow(
      'the default is "omitted"',
    );
    expect(
      call("string/equals/case-sensitive", undeclared("aString")).path,
    ).toBe("post");
  });

  test("a function mapper takes the default too", () => {
    const mapper = undeclared("aString");
    const asFunction: Mapper = (reference) => mapper[reference]!;
    expect(
      omitted("string/equals/case-sensitive", { mapper: asFunction }).path,
    ).toBe("post");
  });

  // `nullable: false` is the per-entry opt-out: it asserts the field is always stored and never
  // null. With every entry declaring its own `nullable`, nothing is left for the default to decide,
  // so every null-free plan asks Convex's engine for exactly what it does under "explicit".
  test("declaring nullable: false keeps the explicit translation", () => {
    const declared: Mapper = Object.fromEntries(
      Object.entries(MAPPER).map(([key, config]) => [
        key,
        { ...config, nullable: config.nullable ?? false },
      ]),
    );

    const bigintAsString = (_key: string, value: ConvexValue) =>
      isBigint(value) ? `${value}n` : value;

    const pushedDown = (result: QueryPlanToConvexResult) => {
      const half = engineHalf(result);

      return half ? recordFilter("filter", half) : undefined;
    };

    const differing = TRANSLATED.filter(
      ({ id }) => !/\bnull\b/.test(JSON.stringify(golden(id).plan)),
    )
      .filter(({ id, result }) => {
        const declaredResult = omitted(id, { mapper: declared });

        return (
          declaredResult.path !== result.path ||
          JSON.stringify(pushedDown(declaredResult), bigintAsString) !==
            JSON.stringify(pushedDown(result), bigintAsString)
        );
      })
      .map(({ id }) => id);

    expect(differing).toEqual([]);
  });
});

// -- a non-nullable declaration puts orderings in Convex's engine ----------------------------------

/**
 * Convex orders values across types (null < number < boolean < string < …), so a bare
 * `q.lt(field, "5")` is true for every number, where CEL's `5 < "5"` is an error that denies. The
 * corpus cannot drive this: its mapping declares `aNumber`, `aBool` and `aString` nullable (seeds
 * j1–j3 omit them), which keeps every comparison over them on the post-filter. A caller whose
 * fields are always present declares them non-nullable, and then the ordering reaches Convex's
 * engine (cerbos/query-plan-adapters#516).
 *
 * The rule: the filter Convex is handed decides every document exactly as the adapter's own CEL
 * evaluator does, for a field holding a value of each type. `convexEvaluate` is Convex's
 * documented cross-type order, applied to the recorded builder calls.
 */
describe("an ordering against a value of another type, on a non-nullable field", () => {
  const NON_NULLABLE: Mapper = Object.fromEntries(
    Object.entries(MAPPER).map(([reference, config]) => [
      reference,
      [
        "request.resource.attr.aNumber",
        "request.resource.attr.aBool",
        "request.resource.attr.aString",
      ].includes(reference)
        ? { field: config.field }
        : config,
    ]),
  );

  const CONVEX_TYPE_ORDER = [
    "null",
    "bigint",
    "number",
    "boolean",
    "string",
    "bytes",
    "array",
    "object",
  ];

  const convexType = (value: Recorded): string => {
    if (value === null) return "null";

    if (value instanceof ArrayBuffer) return "bytes";

    if (Array.isArray(value)) return "array";

    if (isBigint(value)) return "bigint";

    if (isNumber(value)) return "number";

    if (isBoolean(value)) return "boolean";

    if (isString(value)) return "string";

    return value === undefined ? "undefined" : "object";
  };

  // Convex orders float64 by IEEE-754 totalOrder, so -0 sorts below 0 and NaN above Infinity.
  const totalOrder = (n: number): bigint => {
    const view = new DataView(new ArrayBuffer(8));
    view.setFloat64(0, n);
    const bits = view.getBigInt64(0);

    return bits < 0n ? bits ^ 0x7fffffffffffffffn : bits;
  };

  const convexCompare = (a: Recorded, b: Recorded): number => {
    const byType =
      CONVEX_TYPE_ORDER.indexOf(convexType(a)) -
      CONVEX_TYPE_ORDER.indexOf(convexType(b));

    if (byType !== 0) return byType;

    if (a instanceof ArrayBuffer && b instanceof ArrayBuffer) {
      return a.byteLength - b.byteLength;
    }

    if (isNumber(a) && isNumber(b)) return totalOrder(a) < totalOrder(b) ? -1 : totalOrder(a) > totalOrder(b) ? 1 : 0;

    if (isBigint(a) && isBigint(b)) return a < b ? -1 : a > b ? 1 : 0;

    if (Array.isArray(a) && Array.isArray(b)) {
      for (let i = 0; i < Math.min(a.length, b.length); i++) {
        const byElement = convexCompare(a[i], b[i]);

        if (byElement !== 0) return byElement;
      }

      return a.length - b.length;
    }

    if ((isString(a) && isString(b)) || (isBoolean(a) && isBoolean(b))) {
      return a < b ? -1 : a > b ? 1 : 0;
    }

    return 0;
  };

  const convexEvaluate = (
    node: Recorded,
    doc: GenericDocument,
  ): Recorded => {
    if (!isRecordedNode(node)) return node;
    const [a, b] = node.args.map((arg) => convexEvaluate(arg, doc));

    switch (node.op) {
      case "field":
        return doc[String(node.args[0])];
      case "eq":
        return convexCompare(a, b) === 0;
      case "neq":
        return convexCompare(a, b) !== 0;
      case "lt":
        return convexCompare(a, b) < 0;
      case "lte":
        return convexCompare(a, b) <= 0;
      case "gt":
        return convexCompare(a, b) > 0;
      case "gte":
        return convexCompare(a, b) >= 0;
      case "and":
        return node.args.every((arg) => convexEvaluate(arg, doc) === true);
      case "or":
        return node.args.some((arg) => convexEvaluate(arg, doc) === true);
      case "not":
        return convexEvaluate(node.args[0], doc) !== true;
      default:
        throw new Error(`the recorder has no ${node.op}`);
    }
  };

  const ORDERING = new Set(["lt", "le", "gt", "ge"]);

  const ordersSomething = (node: JsonValue | undefined): boolean => {
    if (Array.isArray(node)) return node.some(ordersSomething);

    if (!isObject(node)) return false;
    const operator = node["operator"];

    return (
      (isString(operator) && ORDERING.has(operator)) ||
      Object.values(node).some(ordersSomething)
    );
  };

  // Whether every attribute the condition reads is one of `fields`.
  const readsOnly = (node: JsonValue | undefined, fields: readonly string[]): boolean => {
    if (Array.isArray(node)) return node.every((child) => readsOnly(child, fields));

    if (!isObject(node)) return true;
    const name = node["variable"];

    if (isString(name) && name.startsWith("request.resource.attr.")) {
      return fields.some((field) => name === `request.resource.attr.${field}`);
    }

    return Object.values(node).every((child) => readsOnly(child, fields));
  };

  type PushedOrdering = {
    id: string;
    condition: PlanExpressionOperand;
    filter: ConvexFilter;
  };

  let PUSHED_ORDERINGS: PushedOrdering[] = [];

  beforeAll(() => {
    PUSHED_ORDERINGS = GOLDENS.filter((g) =>
      ordersSomething(g.plan["condition"] ?? null),
    ).flatMap((g) => {
      const result = translated(g.id, { mapper: NON_NULLABLE });
      const queryPlan = planFor(g.id);

      return result !== "refused" &&
        result.path === "db" &&
        queryPlan.kind === PlanKind.CONDITIONAL
        ? [
            {
              id: g.id,
              condition: queryPlan.condition,
              filter: engineHalf(result)!,
            },
          ]
        : [];
    });
  });

  // Every field value a document could hold for an attribute CEL reads as a scalar.
  const VALUES = [null, -1, 0, -0, 2, 5, true, false, "", "5", "m", "zzz"];
  const FIELDS = ["aNumber", "aBool", "aString", "owner"];

  test("each pushed ordering: Convex's answer is CEL's for a field of every type", () => {
    // Anti-vacuity: the cross-type orderings are among what reaches the engine.
    expect(PUSHED_ORDERINGS.map(({ id }) => id)).toEqual(
      expect.arrayContaining([
        "type-mismatch/less-than/number-field-against-string-literal",
        "type-mismatch/greater-or-equal/negated-number-field-against-string-literal",
        "type-mismatch/greater-than/boolean-field-against-number-literal",
        "type-mismatch/less-than/negated-string-field-against-number-literal",
      ]),
    );

    const disagreements = PUSHED_ORDERINGS.flatMap(
      ({ id, condition, filter }) => {
        const emitted = recordFilter(id, filter);

        return FIELDS.flatMap((field) =>
          VALUES.flatMap((value) => {
            const doc = {
              aNumber: 3,
              aBool: true,
              aString: "s",
              owner: "o",
              [field]: value,
            } satisfies GenericDocument;

            const cel =
              evaluate(condition, {
                doc,
                mapper: NON_NULLABLE,
                bindings: {},
                nullIsMissing: false,
              }) === true;

            const convex = convexEvaluate(emitted, doc) === true;

            return cel === convex ? [] : [{ id, field, value, cel, convex }];
          }),
        );
      },
    );

    expect(disagreements).toEqual([]);
  });

  // A bare field in condition position and an equality reach the engine the same way an ordering
  // does once the field is declared non-nullable: a non-boolean under `!` must not match
  // (cerbos/query-plan-adapters#685), and an int64 field must equal the number it holds
  // (cerbos/query-plan-adapters#688).
  test("every pushed condition: Convex never returns a document CEL denies, for a field of every type", () => {
    const pushed = GOLDENS.filter((g) => readsOnly(g.plan["condition"] ?? null, FIELDS)).flatMap((g) => {
      const result = translated(g.id, { mapper: NON_NULLABLE });
      const queryPlan = planFor(g.id);

      return result !== "refused" && result.path === "db" && queryPlan.kind === PlanKind.CONDITIONAL
        ? [{ id: g.id, condition: queryPlan.condition, filter: engineHalf(result)! }]
        : [];
    });

    // Anti-vacuity: a negated bare field and a negated equality are among what reaches the engine.
    expect(pushed.map(({ id }) => id)).toEqual(
      expect.arrayContaining(["logic/not/bare-string-attribute", "comparison/not-equals/value-first"]),
    );

    const disagreements = pushed.flatMap(({ id, condition, filter }) => {
      const emitted = recordFilter(id, filter);

      return FIELDS.flatMap((field) =>
        [...VALUES, NaN, 0n, 2n, 5n].flatMap((value) => {
          const doc = { aNumber: 3, aBool: true, aString: "s", owner: "o", [field]: value } satisfies GenericDocument;
          const cel = evaluate(condition, { doc, mapper: NON_NULLABLE, bindings: {}, nullIsMissing: false }) === true;
          const convex = convexEvaluate(emitted, doc) === true;

          // An int64 field ordered against a number literal stays an under-grant: the guard confines
          // the ordering to float64.
          return convex && !cel ? [{ id, field, value: `${isBigint(value) ? "int64" : "value"} ${String(value)}` }] : [];
        }),
      );
    });

    expect(disagreements).toEqual([]);
  });

  test("an integral literal beyond int64 reaches Convex as a float64 only", () => {
    const result = queryPlanToConvex({
      queryPlan: plan({
        operator: "in",
        operands: [{ name: "request.resource.attr.aNumber" }, { value: [-9.5e18, 2] }],
      }),
      mapper: NON_NULLABLE,
      allowPostFilter: true,
      nullAttributeRepresentation: "explicit",
    });

    const literals = (node: Recorded): Recorded[] =>
      isRecordedNode(node) ? node.args.flatMap(literals) : [node];

    const outOfRange = literals(recordFilter("in", engineHalf(result)!)).filter(
      (value) => isBigint(value) && (value < -(2n ** 63n) || value >= 2n ** 63n),
    );

    expect(outOfRange).toEqual([]);
  });

  // KIND 3. Corpus gap: `double(R.attr.aOptionalString) > 0.0` over seeds holding Go float spellings
  // JavaScript's Number() does not read. The allowed set is Cerbos 0.58.0's check(). Delete when
  // those seeds land.
  test("Corpus gap. double() reads a string as Go's strconv.ParseFloat does", () => {
    const allowed = ["1_000", "inf", "Infinity", "+Inf", "0x1p4", "0X1P-2", "0x1.8p1", "0x_1p0", ".5", "5.", "1E5", "1_0.5", "1.5_0", "1e1_0", "0_1", "infinity", "iNf", "00012", "0x1p4_0"];
    const denied = ["-INF", "nan", "NaN", "0x10", "1e400", "_1", "1__0", "1_", " 1", "+nan"];

    const result = queryPlanToConvex({
      queryPlan: plan({
        operator: "gt",
        operands: [
          { operator: "double", operands: [{ name: "request.resource.attr.aOptionalString" }] },
          { value: 0 },
        ],
      }),
      mapper: MAPPER,
      allowPostFilter: true,
      nullAttributeRepresentation: "explicit",
    });

    const granted = (s: string) =>
      result.kind === PlanKind.CONDITIONAL && result.path !== "db" && result.postFilter({ aOptionalString: s });

    expect([...allowed, ...denied].filter(granted)).toEqual(allowed);
  });

  // KIND 3. Corpus gap: the corpus covers `size() + 2^53` and `int() == 2^53 + 1`
  // (arithmetic/add/size-plus-int-past-2-53, cast/int/literal-past-double-precision); `%` and `in`
  // beside an int have no case.
  test("Corpus gap. An int literal at or past 2^53 beside a certain int is refused", () => {
    const size: Value = { operator: "size", operands: [{ name: "request.resource.attr.aString" }] };

    const conditions: Value[] = [
      { operator: "eq", operands: [{ operator: "add", operands: [size, { value: 2 ** 53 }] }, { value: 2 ** 53 + 2 }] },
      { operator: "eq", operands: [size, { value: -(2 ** 53) }] },
      { operator: "eq", operands: [{ operator: "mod", operands: [{ value: 2 ** 63 }, size] }, { value: 0 }] },
      { operator: "in", operands: [size, { value: [1, 2 ** 60] }] },
    ];

    const refused = conditions.filter((condition) => {
      try {
        queryPlanToConvex({ queryPlan: plan(condition), mapper: MAPPER, allowPostFilter: true, nullAttributeRepresentation: "explicit" });

        return false;
      } catch (error) {
        return error instanceof UnsupportedQueryPlanError;
      }
    });

    expect(refused).toHaveLength(conditions.length);
  });
});

// -- hand-built plans ------------------------------------------------------------------------------

/** A conditional plan around a hand-built condition, for the two sections below that need one. */
const plan = (condition: Value): PlanResourcesResponse =>
  overwritten(
    {
      kind: PlanKind.CONDITIONAL,
      condition: { value: true },
      cerbosCallId: "",
      requestId: "",
      validationErrors: [],
      metadata: undefined,
    },
    "condition",
    condition,
  );

// -- plans the planner cannot produce --------------------------------------------------------------

describe("plans the planner cannot produce", () => {
  // Input validation on a public function, not policy shapes. Every other assertion in this file
  // reads its plan from a golden file precisely because a typed plan is a belief about the planner —
  // but these are malformed by construction, so there is no golden file to read and nothing to
  // believe. They exist so a caller who hands the adapter a hand-rolled or half-decoded plan gets
  // an error rather than a filter.
  //
  // A shape CEL *can* express does not belong here, whatever its plan looks like: it belongs in
  // the corpus, where every adapter is asked about it.

  test("an unrecognised plan kind", () => {
    expect(() =>
      queryPlanToConvex({
        queryPlan: overwritten(
          { kind: PlanKind.ALWAYS_ALLOWED, cerbosCallId: "", requestId: "", validationErrors: [], metadata: undefined },
          "kind",
          "INVALID_KIND",
        ),
        mapper: MAPPER,
      }),
    ).toThrow("Invalid query plan.");
  });

  test("an operand that is neither an expression, a variable nor a value", () => {
    expect(() =>
      queryPlanToConvex({ queryPlan: plan({}), mapper: MAPPER }),
    ).toThrow("Invalid Cerbos expression structure");
  });

  test("isSet, which no policy can compile", () => {
    // `isSet` is not a registered CEL function, so a policy naming it fails to compile and the
    // operator never reaches the wire. The adapter carried a dedicated branch for it anyway; it
    // must fail closed like any unknown operator rather than guess at an existence filter
    // (cerbos/query-plan-adapters#261). It stands for every operator the adapter does not know.
    expect(() =>
      queryPlanToConvex({
        queryPlan: plan({
          operator: "isSet",
          operands: [
            { name: "request.resource.attr.aOptionalString" },
            { value: true },
          ],
        }),
        mapper: MAPPER,
      }),
    ).toThrow("Unsupported operator: isSet");
  });

  // The planner emits `set-field` only as a `struct` entry, and a two-variable lambda only under
  // `exists`, `all` and `exists_one` (CEL's two-variable `transformList` is its own operator).
  test.each<[string, Value]>([
    [
      "a set-field outside a map literal",
      {
        operator: "eq",
        operands: [
          {
            operator: "set-field",
            operands: [{ value: "k" }, { value: "v" }],
          },
          { value: "v" },
        ],
      },
    ],
    [
      "a map literal entry that is not a set-field",
      {
        operator: "eq",
        operands: [
          { operator: "struct", operands: [{ value: "k" }] },
          { value: "v" },
        ],
      },
    ],
    [
      "a two-variable lambda under map()",
      {
        operator: "in",
        operands: [
          { value: "x" },
          {
            operator: "map",
            operands: [
              { name: "request.resource.attr.tagNames" },
              {
                operator: "lambda",
                operands: [{ name: "v" }, { name: "i" }, { name: "v" }],
              },
            ],
          },
        ],
      },
    ],
  ])("%s", (_label, condition) => {
    expect(() =>
      queryPlanToConvex({
        queryPlan: plan(condition),
        mapper: MAPPER,
        allowPostFilter: true,
      }),
    ).toThrow(UnsupportedQueryPlanError);
  });
});

// -- a macro over an empty collection --------------------------------------------------------------

describe("a macro over an empty literal collection", () => {
  // The planner never ships this: 0.58.0 plans `P.attr.emptyTeams.exists(t, R.attr.aString == t)`
  // and `[].exists(t, R.attr.aString == t)` as KIND_ALWAYS_DENIED, and the `all` spelling as
  // KIND_ALWAYS_ALLOWED. A plan from another source still gets CEL's identity elements.
  const macroPostFilter = (
    macro: string,
    body: Value,
  ): ((doc: GenericDocument) => boolean) => {
    const result = queryPlanToConvex({
      queryPlan: plan({
        operator: macro,
        operands: [
          { value: [] },
          { operator: "lambda", operands: [body, { name: "t" }] },
        ],
      }),
      mapper: MAPPER,
      allowPostFilter: true,
    });

    if (!("postFilter" in result))
      throw new Error(`${macro} emitted no postFilter`);

    return result.postFilter;
  };

  const compare = (operator: string, right: Value) => ({
    operator,
    operands: [{ name: "request.resource.attr.aString" }, right],
  });

  test("keeps CEL's identity elements", () => {
    expect(
      macroPostFilter("exists", compare("eq", { name: "t" }))({
        aString: "alpha",
      }),
    ).toBe(false);
    expect(
      macroPostFilter("all", compare("ne", { name: "t" }))({
        aString: "alpha",
      }),
    ).toBe(true);
  });
});

// Type-only API contracts: these assignments stop compiling if an impossible result returns.
test("result types require the payload declared by each execution path", () => {
  type Result = QueryPlanToConvexResult;

  type Rejects<T> = T extends Result ? false : true;

  const bareConditional: Rejects<{ kind: PlanKind.CONDITIONAL }> = true;

  const missingDbFilter: Rejects<{ kind: PlanKind.CONDITIONAL; path: "db" }> =
    true;

  const missingPostFilter: Rejects<{
    kind: PlanKind.CONDITIONAL;
    path: "post";
  }> = true;

  const missingSplitPostFilter: Rejects<{
    kind: PlanKind.CONDITIONAL;
    path: "split";
    prefilter: ConvexFilter;
  }> = true;

  // The pushable half of a split is never named `filter`, which is only ever the whole condition.
  const splitHalfAsFilter: Rejects<{
    kind: PlanKind.CONDITIONAL;
    path: "split";
    filter: ConvexFilter;
    postFilter: (doc: GenericDocument) => boolean;
  }> = true;

  expect([
    bareConditional,
    missingDbFilter,
    missingPostFilter,
    missingSplitPostFilter,
    splitHalfAsFilter,
  ]).toEqual([true, true, true, true, true]);

  // The filter cannot be read without narrowing first: no field is common to every result but
  // `kind` and `path`, so an unconditional result has none to apply by mistake (ADR 0011).
  const noUnnarrowedFilter: [
    Extract<keyof Result, "filter" | "prefilter" | "postFilter">,
  ] extends [never]
    ? true
    : false = true;

  expect(noUnnarrowedFilter).toBe(true);
});

// Type-only API contracts: the filter's builder and result are Convex's own types, not caller
// choices, so a caller needs no type argument and cannot pick one the filter does not honour.
test("the filter is what a table's .filter() takes, and only that", () => {
  type Adversarial = NamedTableInfo<
    DataModelFromSchemaDefinition<typeof import("../convex/schema").default>,
    "adversarial"
  >;

  type Accepts<T> = [ConvexFilter] extends [T] ? true : false;

  const tableFilter: Accepts<Parameters<Query<Adversarial>["filter"]>[0]> =
    true;

  const anyTableFilter: Accepts<
    Parameters<Query<GenericTableInfo>["filter"]>[0]
  > = true;

  const tablePredicate: Accepts<
    (q: FilterBuilder<Adversarial>) => Expression<boolean>
  > = true;

  const otherBuilder: Accepts<(q: number) => Expression<boolean>> = false;
  const otherResult: Accepts<(q: FilterBuilder<Adversarial>) => string> = false;
  expect([
    tableFilter,
    anyTableFilter,
    tablePredicate,
    otherBuilder,
    otherResult,
  ]).toEqual([true, true, true, false, false]);

  const callerChosenTypes = () =>
    // @ts-expect-error the builder and result types are not the caller's to choose
    queryPlanToConvex<number, string>({
      queryPlan: { kind: PlanKind.ALWAYS_ALLOWED },
    });

  expect(callerChosenTypes).toBeInstanceOf(Function);
});
