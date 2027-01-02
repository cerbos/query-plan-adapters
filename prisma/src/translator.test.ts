import { describe, expect, test } from "@jest/globals";
import type { JsonValue } from "@bufbuild/protobuf";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";

import { queryPlanToPrisma, PlanKind, UnsupportedQueryPlanError } from ".";
import type {
  Mapper,
  MapperConfig,
  NullAttributeRepresentation,
  PrismaDatamodel,
  PrismaDatamodelField,
  PrismaFilter,
  QueryPlanToPrismaResult,
} from ".";
import { DECLARED_MAPPER as MAPPER, MODEL, pdpTags, planOf, readGolden, readGoldens } from "./corpus";
import { isObject } from "./narrowing";

type Relation = NonNullable<MapperConfig["relation"]>;

/** `response` with `field` replaced by a value its type rules out: a plan the SDK never decodes. */
const overwritten = (response: PlanResourcesResponse, field: string, value: Value): PlanResourcesResponse =>
  Object.defineProperty({ ...response }, field, { value, enumerable: true });

/**
 * Offline unit tests: what a caller can pass that the conformance corpus cannot vary (mapper forms,
 * `subqueryFilter`, element nullability, `nullAttributeRepresentation`), the refusal type, the
 * timestamp literal contract, and plans the planner cannot produce.
 *
 * Which rows a corpus case returns is the conformance harness's job (`adversarial.test.ts`); nothing
 * here pins the filter emitted for a corpus case. Plans come from the current PDP's golden files,
 * read by case id, rather than being typed by hand.
 */

const CURRENT = pdpTags()[0]!;

/** The current PDP's recorded plan for a corpus case, `__NOW_MINUS_24H__` filled as `now`. */
function planFor(id: string, now?: string): Promise<PlanResourcesResponse> {
  return planOf(readGolden(CURRENT, id), now);
}

async function translate(
  id: string,
  options: {
    mapper?: Mapper;
    nullAttributeRepresentation?: NullAttributeRepresentation;
  } = {}
): Promise<QueryPlanToPrismaResult> {
  return queryPlanToPrisma({
    queryPlan: await planFor(id),
    mapper: options.mapper ?? MAPPER,
    model: MODEL,
    // Varied explicitly below; the adapter's own default is pinned under "nullAttributeRepresentation".
    nullAttributeRepresentation: options.nullAttributeRepresentation ?? "explicit",
  });
}

describe("the refusal type", () => {
  test("an untranslatable shape raises UnsupportedQueryPlanError, which is an Error", async () => {
    let raised: unknown;

    try {
      await translate("collection/index/first-element-of-string-list");
    } catch (error) {
      raised = error;
    }

    expect(raised).toBeInstanceOf(UnsupportedQueryPlanError);
    expect(raised).toBeInstanceOf(Error);
    expect(raised).toMatchObject({ name: "UnsupportedQueryPlanError" });
  });

  test("mapper misconfiguration is a plain Error, not a refusal", async () => {
    const queryPlan = await planFor("comparison/equals/field-to-field");
    let raised: unknown;

    try {
      queryPlanToPrisma({ queryPlan, mapper: MAPPER });
    } catch (error) {
      raised = error;
    }

    expect(raised).toBeInstanceOf(Error);
    expect(raised).not.toBeInstanceOf(UnsupportedQueryPlanError);
    expect(raised).toHaveProperty("message", expect.stringContaining("requires the `model` option"));
  });
});

describe("declared scalar types", () => {
  test("an undeclared type preserves the legacy mapper contract", async () => {
    expect(
      await translate("type-mismatch/equals/string-field-against-number-principal", {
        mapper: { "request.resource.attr.aString": { field: "aString" } },
      }),
    ).toEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aString: { equals: 0 } },
    });
  });
});

/** The shared mapper with every per-attribute null declaration stripped. */
const UNDECLARED: Record<string, MapperConfig> = Object.fromEntries(
  Object.entries(MAPPER).map(([reference, config]) => {
    const { nullAttributeRepresentation: _stripped, ...rest } = config;

    return [reference, rest];
  })
);

/** Whether any operand anywhere in the wire plan is a literal null, or a list containing one. */
function carriesNullLiteral(node: JsonValue | undefined): boolean {
  if (Array.isArray(node)) return node.some(carriesNullLiteral);

  if (!isObject(node)) return false;
  const record = node;

  if ("value" in record) {
    const value = record["value"];

    return value === null || (Array.isArray(value) && value.includes(null));
  }

  return Object.values(record).some((child) =>
    Array.isArray(child) ? child.some(carriesNullLiteral) : carriesNullLiteral(child)
  );
}

describe("nullAttributeRepresentation", () => {
  test.each(["principal/all/empty-list", "string/equals/case-sensitive"])(
    "rejects an invalid JavaScript option for %s",
    async (id) => {
      const queryPlan = await planFor(id);
      const options = Object.fromEntries(new URLSearchParams("nullAttributeRepresentation=omited"));

      expect(() => queryPlanToPrisma({ queryPlan, mapper: MAPPER, model: MODEL, ...options })).toThrow(TypeError);
    },
  );

  // `== null` against an attribute the caller OMITS when the column is NULL. The two conventions
  // are indistinguishable on the wire — the planner emits the same `eq(attr, null)` either way — so
  // the adapter has to be told. The corpus mapping declares it per attribute; these vary the
  // call-level option and the declaration, which the corpus cannot.
  const MISSING = "null/equals/null-literal-on-missing-attribute";

  const NEVER = {
    kind: PlanKind.CONDITIONAL,
    filters: { NOT: { AND: [{ aOptionalString: { startsWith: "" } }, { aOptionalString: { startsWith: "" } }] } },
  };

  test("unset: the default is omitted, so == null selects no row", async () => {
    // The default is the convention whose wrong guess fails closed (ADR 0011).
    expect(
      queryPlanToPrisma({ queryPlan: await planFor(MISSING), mapper: UNDECLARED, model: MODEL })
    ).toEqual(NEVER);
  });

  test("explicit: == null is an IS NULL filter", async () => {
    expect(await translate(MISSING, { mapper: UNDECLARED })).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aOptionalString: { equals: null } },
    });
  });

  test("omitted: the same plan selects no row rather than the NULL ones", async () => {
    // A NULL column sends no attribute, so check() denies on a missing-attribute error while the
    // IS NULL filter would return exactly those rows (#302); a present value is never null, so
    // `== null` is FALSE for it — `NOT LIKE '%'`, which stays UNKNOWN on the NULL rows.
    expect(
      await translate(MISSING, { mapper: UNDECLARED, nullAttributeRepresentation: "omitted" })
    ).toEqual(NEVER);
  });

  test("a per-attribute declaration overrides the call-level option, in both directions", async () => {
    // Declared omitted, called explicit: no IS NULL filter (#308).
    expect(await translate(MISSING)).toEqual(NEVER);
    // Declared explicit (`owner`), called omitted: translated.
    expect(
      (await translate("null/equals/null-literal", { nullAttributeRepresentation: "omitted" })).kind
    ).toBe(PlanKind.CONDITIONAL);
    // Strip the declaration and the same call selects no row.
    expect(
      await translate("null/equals/null-literal", {
        mapper: UNDECLARED,
        nullAttributeRepresentation: "omitted",
      })
    ).toEqual(NEVER);
  });

  // The rejection must key off the null OPERAND, not a list of operators: `hasIntersection(tagNames,
  // ["public", null])` carries one in its value list. Enumerating the goldens rather than naming
  // shapes covers a newly added case carrying a null constant automatically.
  // A plan whose null comparison settles passes too: `x == null` is FALSE for a present value and
  // an error for a missing one, rendered with presence tests that are UNKNOWN on NULL. Any
  // NULL-selecting filter needs an IS NULL leaf, i.e. a null literal in the emitted where-input.
  test("no plan carrying a null literal emits an IS NULL filter under call-level omitted", async () => {
    const carrying = readGoldens(CURRENT).filter((golden) => carriesNullLiteral(golden.plan));
    const ids = carrying.map((golden) => golden.id);
    expect(ids).toContain(MISSING);
    expect(ids).toContain("null/has-intersection/literal-list-with-null-element");

    const plans = await Promise.all(carrying.map((golden) => planOf(golden)));

    const notRejected = carrying.flatMap((golden, index) => {
      try {
        const result = queryPlanToPrisma({
          queryPlan: plans[index]!,
          mapper: UNDECLARED,
          model: MODEL,
          nullAttributeRepresentation: "omitted",
        });

        return result.kind === PlanKind.CONDITIONAL && JSON.stringify(result.filters).includes("null")
          ? [golden.id]
          : [];
      } catch (error) {
        // A positional read of a list compares an element, not an optionally absent field; the
        // index operator has no Prisma filter form under either representation. A null inside a
        // whole-list literal is an element too, and comparing a list is refused under either, as
        // is an `in` over a computed member. A null arithmetic operand has no CEL overload, so its
        // fold is refused under either. A boolean expression's membership in a list holding a
        // null is the expression itself, whose lambda body reading a column of the row is refused
        // under either. Arithmetic over two columns has no filter form under either.
        const message = String(error);

        return message.includes("missing-attribute error") ||
          message.includes("Unsupported operator: index") ||
          message.includes("in requires a field member and literal list") ||
          message.includes("Prisma cannot compare list or map elements") ||
          message.includes("in over a scalar is a CEL error") ||
          message.includes("operator requires string or number operands") ||
          message.includes("operator requires exactly one field reference and one value") ||
          message.includes("a Prisma relation filter reads only the fields of the element it iterates")
          ? []
          : [`${golden.id} (${message})`];
      }
    });

    expect(notRejected).toEqual([]);
  });
});

describe("reentrant function mappers", () => {
  // Function mappers are caller-supplied, so the corpus cannot exercise nested adapter calls. The
  // nested call's "omitted" must not leak into the outer "explicit" translation of `== null`.
  test.each([
    "null/equals/null-literal-on-missing-attribute",
    "collection/all/empty-collection",
  ])("keeps %s isolated from a nested translation", async (action) => {
    const expected = await translate(action, { mapper: UNDECLARED });
    const nested = await planFor("arithmetic/add/field-plus-constant");
    let calls = 0;

    const mapper: Mapper = (key) => {
      calls++;
      queryPlanToPrisma({
        queryPlan: nested,
        mapper: MAPPER,
        model: "NestedModel",
        nullAttributeRepresentation: "omitted",
      });

      return UNDECLARED[key] ?? { field: key };
    };

    expect(await translate(action, { mapper })).toStrictEqual(expected);
    expect(calls).toBeGreaterThan(0);
  });
});

test("an unplannable nested map does not register nullable fields on the outer lambda", async () => {
  // CEL cannot reach this branch: Cerbos 0.54.0 rejects
  // R.attr.tags.all(t, R.attr.tags.map(x, x.name)) with
  // "expected type 'bool' but found 'list(dyn)'". This is a hand-crafted plan contract. A list
  // where a boolean is required is a CEL error, so the body settles to false (all() holds only
  // over no tags) before any lambda scope is entered.
  const condition: PlanExpressionOperand = {
    operator: "all",
    operands: [
      { name: "request.resource.attr.tags" },
      {
        operator: "lambda",
        operands: [
          {
            operator: "map",
            operands: [
              { name: "request.resource.attr.tags" },
              {
                operator: "lambda",
                operands: [{ name: "x.name" }, { name: "x" }],
              },
            ],
          },
          { name: "t" },
        ],
      },
    ],
  };

  const result = queryPlanToPrisma({
    queryPlan: { ...(await planFor("collection/all/empty-collection")), kind: PlanKind.CONDITIONAL, condition },
    mapper: MAPPER,
    model: MODEL,
  });

  expect(result).toStrictEqual({
    kind: PlanKind.CONDITIONAL,
    filters: { tags: { none: {} } },
  });
});

describe("timestamp literals", () => {
  // The golden records the folded `now() - duration("24h")` literal as `__NOW_MINUS_24H__`, because
  // it differs on every capture. That makes this the one plan whose value the reader chooses — so
  // it is also the one place the whole timestamp boundary can be walked, by substituting the
  // instant and asking what the adapter does with it.
  const at = async (plannedAt: string) =>
    queryPlanToPrisma({
      queryPlan: await planFor("timestamp/less-than/relative-window", plannedAt),
      mapper: MAPPER,
      model: MODEL,
    });

  test("a nanosecond instant — what the PDP actually folds — compares against the next millisecond", async () => {
    // A DateTime attribute is a whole millisecond, so `a < T` for a T between two milliseconds is
    // `a < ceil(T)`. The corpus loader substitutes a nanosecond instant for the same reason.
    expect(await at("2026-08-11T09:13:39.123456789Z")).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { createdAt: { lt: "2026-08-11T09:13:39.124Z" } },
    });
  });

  test("excess fractional digits are accepted only when they are zero", async () => {
    expect(await at("2026-08-11T09:13:39.123000Z")).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { createdAt: { lt: "2026-08-11T09:13:39.123Z" } },
    });
  });

  // Each of these is refused rather than coerced: a `Date` parsed from a lenient string would
  // compare against the column as some other instant, which is a filter that returns rows the PDP
  // denies rather than an error the caller can see.
  test.each([
    ["a date with no time part", "2024-01-01"],
    ["a year outside CEL's instant range", "0000-01-01T00:00:00Z"],
    ["a day that does not exist", "2024-02-30T00:00:00Z"],
    ["an offset that pushes past the maximum instant", "9999-12-31T23:00:00-02:00"],
  ])("%s fails closed", async (_label, value) => {
    await expect(at(value)).rejects.toThrow(/RFC 3339|millisecond|instant range/);
  });
});

describe("relation subqueryFilter", () => {
  /**
   * The one mapping hazard the corpus cannot express with a policy action, because the policy is
   * irrelevant to it: the rows the adapter's subquery sees must equal the rows the application
   * put into the resource attributes. Prisma has no schema-level filtered relation — a `where`
   * injected by a client extension rewrites the top-level query, never the nested
   * `some`/`every`/`none` this adapter generates — so a narrowing the application applies to its
   * own reads does not reach the subquery unless the caller declares it. See "Mapping hazards" in
   * conformance/README.md and cerbos/query-plan-adapters#314.
   */
  const VISIBLE_ONLY: PrismaFilter = { name: { not: "hidden" } };

  const mapperFor = (subqueryFilter?: PrismaFilter): Mapper => {
    const relation: Relation = {
      name: "tags",
      type: "many",
      // `nullable: false` keeps the element NULL guard (see "relation element nullability"
      // below) out of these filters, so they isolate what the declaration changes.
      fields: { name: { field: "name", nullable: false } },
    };

    if (subqueryFilter) relation.subqueryFilter = subqueryFilter;

    return { "request.resource.attr.tags": { relation } };
  };

  const filtersFor = async (action: string, subqueryFilter?: PrismaFilter) => {
    const result = await translate(action, { mapper: mapperFor(subqueryFilter) });

    if (result.kind !== PlanKind.CONDITIONAL) {
      throw new Error(`Expected CONDITIONAL result for ${action}`);
    }

    return result.filters;
  };

  test("declared: exists() examines only the records the application serialised", async () => {
    expect(await filtersFor("collection/exists/empty-collection", VISIBLE_ONLY)).toStrictEqual({
      tags: {
        some: { AND: [{ name: { not: "hidden" } }, { name: { equals: "public" } }] },
      },
    });
  });

  test("declared: all() narrows the records examined, not the records required", async () => {
    // `every: AND(visible, P)` would REQUIRE every record to be visible, dropping any row that
    // holds a hidden tag. The rewrite to `none: AND(visible, NOT P)` is what makes the
    // declaration mean "ignore what the application hides" — including the empty-collection case,
    // where CEL's all() is vacuously true and check() agrees because the application sent an
    // empty list for the same reason.
    expect(await filtersFor("collection/all/empty-collection", VISIBLE_ONLY)).toStrictEqual({
      tags: {
        none: {
          AND: [
            { name: { not: "hidden" } },
            { NOT: { AND: [{ name: { equals: "public" } }, { name: { equals: "public" } }] } },
          ],
        },
      },
    });
  });

  test("declared: an emptiness check counts only the visible records", async () => {
    expect(await filtersFor("size/equals/negated-collection-zero", VISIBLE_ONLY)).toStrictEqual({
      NOT: { tags: { none: { name: { not: "hidden" } } } },
    });
  });
});

describe("the mapper contract", () => {
  // A mapper is caller-supplied, so these are caller errors rather than policy shapes: no corpus
  // action can produce them, because the corpus fixes one mapper per adapter.

  test.each([undefined, true, false])(
    "hierarchy segment nullability %s is respected",
    async (nullable) => {
      const result = await translate("hierarchy/overlaps/path-built-from-list-value-first", {
        mapper: { "request.resource.attr.scope": { field: "scope", nullable } },
      });

      expect(result).toStrictEqual({
        kind: PlanKind.CONDITIONAL,
        filters:
          nullable === false
            ? {}
            : {
                AND: [
                  { OR: [{ scope: { equals: "" } }, { scope: { not: "" } }] },
                ],
              },
      });
    },
  );

  test("a function mapper resolves a scalar reference", async () => {
    expect(
      await translate("string/equals/case-sensitive", {
        mapper: (key: string) => ({
          field: key.replace("request.resource.attr.", ""),
        }),
      })
    ).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aString: { equals: "one" } },
    });
  });

  test("a key under a scalar-mapped prefix is refused, not resolved to the prefix's column", async () => {
    // cerbos/query-plan-adapters#689: the plan reads aString beneath a prefix mapped to one column.
    await expect(
      translate("string/equals/case-sensitive", {
        mapper: { "request.resource.attr": { field: "owner" } },
      }),
    ).rejects.toThrow(UnsupportedQueryPlanError);
  });

  test.each(["collection/exists/scalar-list-equals"])(
    "%s resolves a projection supplied through a prefix mapper",
    async (action) => {
      const direct = await translate(action);

      if (direct.kind !== PlanKind.CONDITIONAL) {
        throw new Error("Expected a conditional projection plan");
      }

      const mapper: Mapper = {
        "request.resource.attr": {
          relation: {
            name: "categories",
            type: "many",
            fields: {
              tagNames: {
                relation: { name: "tags", type: "many", field: "name" },
              },
            },
          },
        },
      };

      expect(await translate(action, { mapper })).toStrictEqual({
        kind: PlanKind.CONDITIONAL,
        filters: { categories: { some: direct.filters } },
      });
    },
  );

  test("negating an overlaps that folds to an unconditional filter is refused", async () => {
    // `nullable: false` on every segment lets `overlaps(hierarchy("dept"), hierarchy(["dept",
    // scope]))` fold to `{}` (asserted above). Prisma evaluates `{ NOT: {} }` as true, so the
    // negation would match every row where CEL's `!true` matches none; the adapter has no
    // field-free false condition to emit instead (cerbos/query-plan-adapters#495).
    const fixture = await planFor("hierarchy/overlaps/path-built-from-list-value-first");

    if (fixture.kind !== PlanKind.CONDITIONAL) {
      throw new Error("Expected a conditional hierarchy plan");
    }

    expect(() =>
      queryPlanToPrisma({
        queryPlan: {
          ...fixture,
          condition: { operator: "not", operands: [fixture.condition] },
        },
        mapper: { "request.resource.attr.scope": { field: "scope", nullable: false } },
      })
    ).toThrow("Cannot negate an unconditional filter");
  });

  describe("relation element nullability", () => {
    // Omitting the element NULL guard is what over-grants — a negated exists(), an all() or a
    // hasIntersection() over map() would admit rows holding a NULL element that check() denies
    // — so silence means nullable, and only `nullable: false` drops the guard
    // (cerbos/query-plan-adapters#495). The corpus maps one element column per nullability, so
    // it cannot vary the declaration itself.
    const every = { tags: { every: { AND: [{ name: { equals: "public" } }, { name: { equals: "public" } }] } } };

    const guarded = {
      AND: [
        every,
        { tags: { none: { name: null } } },
      ],
    };

    const unguarded = every;

    const allFor = (fields?: Relation["fields"]) => {
      const relation: Relation = { name: "tags", type: "many" };

      if (fields) relation.fields = fields;

      return translate("collection/all/empty-collection", {
        mapper: { "request.resource.attr.tags": { relation } },
      });
    };

    test.each<[string, Relation["fields"], PrismaFilter]>([
      ["undeclared", { name: { field: "name" } }, guarded],
      ["nullable: true", { name: { field: "name", nullable: true } }, guarded],
      ["nullable: false", { name: { field: "name", nullable: false } }, unguarded],
      ["an element with no field mapping at all", undefined, guarded],
    ])("%s", async (_label, fields, filters) => {
      expect(await allFor(fields)).toStrictEqual({
        kind: PlanKind.CONDITIONAL,
        filters,
      });
    });
  });

  test("size() against a scalar mapping is refused rather than guessed", async () => {
    await expect(
      translate("size/equals/negated-collection-zero", {
        mapper: { "request.resource.attr.tags": { field: "tags" } },
      })
    ).rejects.toThrow("size operator requires a relation mapping");
  });
});

describe("which patterns RE2 rejects", () => {
  // matches() raises an error on a pattern RE2 rejects, which denies every row, so the adapter
  // must agree with RE2 on exactly which patterns those are. The corpus pins the rejected shapes
  // it carries; this pins the one the previous hand-rolled check got wrong: a digit after a
  // backslash is a backreference to RE2 only on its own, and an octal escape when another octal
  // digit follows, so `\11` is a tab.
  const matches = (pattern: string, sibling = false): PlanResourcesResponse => {
    const test: PlanExpressionOperand = {
      operator: "matches",
      operands: [{ name: "request.resource.attr.aString" }, { value: pattern }],
    };

    const condition: PlanExpressionOperand = sibling
      ? {
          operator: "or",
          operands: [test, { operator: "eq", operands: [{ name: "request.resource.attr.aNumber" }, { value: 5 }] }],
        }
      : test;

    return {
      kind: PlanKind.CONDITIONAL,
      condition,
      cerbosCallId: "",
      requestId: "",
      validationErrors: [],
      metadata: undefined,
    };
  };

  test("an octal escape is the character it names, not a backreference", () => {
    const result = queryPlanToPrisma({ queryPlan: matches("^\\11"), mapper: MAPPER, model: MODEL });
    expect(result.kind).toBe(PlanKind.CONDITIONAL);
  });

  test("a backreference is an error on every row, so only its sibling decides", () => {
    const result = queryPlanToPrisma({
      queryPlan: matches("(a)\\1", true),
      mapper: MAPPER,
      model: MODEL,
    });

    expect(result).toEqual({ kind: PlanKind.CONDITIONAL, filters: { aNumber: { equals: 5 } } });
    expect(queryPlanToPrisma({ queryPlan: matches("\\8"), mapper: MAPPER, model: MODEL })).toEqual({
      kind: PlanKind.ALWAYS_DENIED,
    });
  });
});

describe("plans the planner cannot produce", () => {
  // Input validation on a public function, not policy shapes. Every other assertion in this file
  // reads its plan from a golden file precisely because a typed plan is a belief about the planner —
  // but these are malformed by construction, so there is no golden to read and nothing to
  // believe. They exist so a caller who hands the adapter a hand-rolled or half-decoded plan gets
  // an error rather than a filter.
  //
  // The test for a shape CEL *can* express does not belong here, whatever its plan looks like:
  // it belongs in the corpus, where every adapter is asked about it. Two such shapes were
  // pinned here by hand-built plan before #377 and are now
  // [#394](https://github.com/cerbos/query-plan-adapters/issues/394).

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

  test("an unrecognised plan kind", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: overwritten(
          { kind: PlanKind.ALWAYS_ALLOWED, cerbosCallId: "", requestId: "", validationErrors: [], metadata: undefined },
          "kind",
          "INVALID_KIND"
        ),
        mapper: {},
      })
    ).toThrow("Invalid query plan.");
  });

  test("a condition with neither operator nor operands", () => {
    expect(() => queryPlanToPrisma({ queryPlan: plan({}), mapper: {} })).toThrow(
      "Invalid Cerbos expression structure"
    );
  });

  test("an operator this adapter has never heard of", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({ operator: "unsupported", operands: [] }),
        mapper: {},
      })
    ).toThrow("Unsupported operator: unsupported");
  });

  test("an operand that is neither a variable nor a value", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({ operator: "eq", operands: [{}, { value: "test" }] }),
        mapper: {},
      })
    ).toThrow("No valid left operand found");
  });

  test("a ternary with the wrong arity", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({
          operator: "if",
          operands: [{ name: "request.resource.attr.aBool" }, { value: true }],
        }),
        mapper: MAPPER,
      })
    ).toThrow(
      "if (ternary) requires exactly 3 operands (condition, then, else), got 2"
    );
  });

  test("a ternary whose condition is not a boolean expression", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({
          operator: "if",
          operands: [{ value: null }, { value: true }, { value: false }],
        }),
        mapper: MAPPER,
      })
    ).toThrow("if (ternary) condition must be a boolean expression");
  });

  test("a comparison against a ternary with three operands", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({
          operator: "eq",
          operands: [
            {
              operator: "if",
              operands: [
                { name: "request.resource.attr.aBool" },
                { value: true },
                { value: false },
              ],
            },
            { value: true },
            { value: false },
          ],
        }),
        mapper: MAPPER,
      })
    ).toThrow("eq with a ternary requires exactly 2 operands, got 3");
  });

  test("a macro over a collection value that is not a list", () => {
    expect(() =>
      queryPlanToPrisma({
        queryPlan: plan({
          operator: "exists",
          operands: [
            { value: "not-a-list" },
            {
              operator: "lambda",
              operands: [
                {
                  operator: "eq",
                  operands: [
                    { name: "request.resource.attr.aString" },
                    { name: "t" },
                  ],
                },
                { name: "t" },
              ],
            },
          ],
        }),
        mapper: MAPPER,
      })
    ).toThrow("exists over a literal collection requires a list value");
  });

  // An empty conjunction is `{ AND: [] }` in Prisma, which matches every row, and the constant
  // folder would otherwise reduce it to `true` before the translator saw it
  // (cerbos/query-plan-adapters#495). The empty disjunction is refused alongside it: neither is
  // something the planner emits.
  test.each<[string, Value, string]>([
    ["an empty and", { operator: "and", operands: [] }, "and requires at least one operand"],
    ["an empty or", { operator: "or", operands: [] }, "or requires at least one operand"],
    [
      "an empty and under an or",
      {
        operator: "or",
        operands: [
          { name: "request.resource.attr.aBool" },
          { operator: "and", operands: [] },
        ],
      },
      "and requires at least one operand",
    ],
    [
      "an empty and under a not",
      { operator: "not", operands: [{ operator: "and", operands: [] }] },
      "and requires at least one operand",
    ],
  ])("%s", (_label, condition, message) => {
    expect(() =>
      queryPlanToPrisma({ queryPlan: plan(condition), mapper: MAPPER })
    ).toThrow(message);
  });
});

// KIND 2: the column types a caller's Prisma schema declares. The corpus fixes one schema per
// store, so it cannot vary a field's Prisma type or native type; each test below states what the
// adapter must do with one it is handed.
describe("column types read from the datamodel", () => {
  type Column = {
    kind?: string;
    type: string;
    nativeType?: [string, string[]] | null;
    isRequired?: boolean;
  };

  const datamodelWith = (column: Column, options: { enums?: boolean } = {}): PrismaDatamodel => {
    const aString: PrismaDatamodelField = {
      name: "aString",
      kind: column.kind ?? "scalar",
      type: column.type,
      isList: false,
      isRequired: column.isRequired ?? false,
    };

    // A field without the key is what a datamodel written before the adapter read it holds.
    const field = "nativeType" in column ? { ...aString, nativeType: column.nativeType } : aString;

    const models = [
      {
        name: MODEL,
        fields: [
          { name: "id", kind: "scalar", type: "String", isList: false, isRequired: true, isId: true, nativeType: null },
          { name: "aBool", kind: "scalar", type: "Boolean", isList: false, isRequired: false, nativeType: null },
          { name: "aNumber", kind: "scalar", type: "Int", isList: false, isRequired: false, nativeType: null },
          field,
        ],
      },
    ];

    if (options.enums === false) return { models };

    return { models, enums: [{ name: "Status", values: [{ name: "DRAFT" }, { name: "one" }] }] };
  };

  const ENUM: Column = { kind: "enum", type: "Status", nativeType: null };
  const UUID: Column = { type: "String", nativeType: ["Uuid", []] };

  const inferred = async (
    id: string,
    column: Column,
    options: { enums?: boolean; nullAttributeRepresentation?: NullAttributeRepresentation } = {}
  ) =>
    queryPlanToPrisma({
      queryPlan: await planFor(id),
      model: MODEL,
      datamodel: datamodelWith(column, options),
      nullAttributeRepresentation: options.nullAttributeRepresentation ?? "explicit",
    });

  test("an enum field is mapped to its column, not left as the attribute's path", async () => {
    expect(await inferred("string/equals/case-sensitive", ENUM)).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aString: { equals: "one" } },
    });
  });

  test("an enum compared with a string outside its members matches no row", async () => {
    const outside: Column = { ...ENUM, type: "Other", isRequired: true };
    const datamodel = datamodelWith(outside);

    expect(
      queryPlanToPrisma({
        queryPlan: await planFor("string/equals/case-sensitive"),
        model: MODEL,
        datamodel: { ...datamodel, enums: [{ name: "Other", values: [{ name: "DRAFT" }] }] },
      })
    ).toStrictEqual({ kind: PlanKind.ALWAYS_DENIED });
  });

  test("an enum's members outside a literal list are dropped, never bound", async () => {
    expect(await inferred("membership/in/single-element-list", ENUM)).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aString: { equals: "one" } },
    });
  });

  test("a NULL enum column outside the members stays out under negation without a string operator", async () => {
    const datamodel = datamodelWith({ ...ENUM, type: "Other" });

    const result = queryPlanToPrisma({
      queryPlan: await planFor("logic/and/three-conjuncts"),
      model: MODEL,
      datamodel: { ...datamodel, enums: [{ name: "Other", values: [{ name: "DRAFT" }, { name: "LIVE" }] }] },
      nullAttributeRepresentation: "omitted",
    });

    expect(JSON.stringify(result)).not.toMatch(/startsWith|"lt"|"gt"/);
    expect(JSON.stringify(result)).toContain('"aString"');
  });

  test.each([
    ["an enum", ENUM],
    ["a uuid", UUID],
  ])("%s column is refused in a string ordering", async (_name, column) => {
    await expect(inferred("comparison/greater-than/string-code-point-order", column)).rejects.toThrow(
      UnsupportedQueryPlanError
    );
  });

  test("a uuid column compared with a string that is not a lower-case uuid matches no row", async () => {
    expect(await inferred("string/equals/case-sensitive", { ...UUID, isRequired: true })).toStrictEqual({
      kind: PlanKind.ALWAYS_DENIED,
    });
  });

  test("an enum field in a datamodel without its enum's members is refused", async () => {
    await expect(inferred("string/equals/case-sensitive", ENUM, { enums: false })).rejects.toThrow(
      UnsupportedQueryPlanError
    );
  });

  test.each<[string, Column]>([
    ["Decimal", { type: "Decimal", nativeType: null }],
    ["BigInt", { type: "BigInt", nativeType: null }],
    ["Json", { type: "Json", nativeType: null }],
    ["Bytes", { type: "Bytes", nativeType: null }],
    ["String @db.Char(5)", { type: "String", nativeType: ["Char", ["5"]] }],
    ["String @db.Citext", { type: "String", nativeType: ["Citext", []] }],
    ["Float @db.Real", { type: "Float", nativeType: ["Real", []] }],
    ["DateTime @db.Date", { type: "DateTime", nativeType: ["Date", []] }],
    ["DateTime @db.Timestamptz(6)", { type: "DateTime", nativeType: ["Timestamptz", ["6"]] }],
    ["Int @db.SmallInt", { type: "Int", nativeType: ["SmallInt", []] }],
    ["String without a nativeType key (a stale generated datamodel)", { type: "String" }],
  ])("a %s column is refused", async (_name, column) => {
    await expect(inferred("string/equals/case-sensitive", column)).rejects.toThrow(
      UnsupportedQueryPlanError
    );
  });

  test.each<[string, Column]>([
    ["String @db.VarChar(20)", { type: "String", nativeType: ["VarChar", ["20"]] }],
    ["String @db.Text", { type: "String", nativeType: ["Text", []] }],
  ])("a %s column translates as a string", async (_name, column) => {
    expect(await inferred("string/equals/case-sensitive", column)).toStrictEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { aString: { equals: "one" } },
    });
  });

  test("a declared mapper states enum members and store types without the datamodel", async () => {
    const queryPlan = await planFor("string/equals/case-sensitive");

    expect(
      queryPlanToPrisma({
        queryPlan,
        mapper: {
          "request.resource.attr.aString": { field: "aString", nullable: false, enumValues: ["DRAFT"] },
        },
      })
    ).toStrictEqual({ kind: PlanKind.ALWAYS_DENIED });

    expect(
      queryPlanToPrisma({
        queryPlan,
        mapper: {
          "request.resource.attr.aString": { field: "aString", nullable: false, nativeType: ["Uuid", []] },
        },
      })
    ).toStrictEqual({ kind: PlanKind.ALWAYS_DENIED });

    expect(() =>
      queryPlanToPrisma({
        queryPlan,
        mapper: {
          "request.resource.attr.aString": { field: "aString", valueType: "string", nativeType: ["Char", ["5"]] },
        },
      })
    ).toThrow(UnsupportedQueryPlanError);
  });

  test("a store type the mapper declares overrides the datamodel's", async () => {
    const queryPlan = await planFor("string/equals/case-sensitive");

    expect(() =>
      queryPlanToPrisma({
        queryPlan,
        model: MODEL,
        datamodel: datamodelWith({ type: "String", nativeType: null }),
        mapper: { "request.resource.attr.aString": { nativeType: ["Char", ["5"]] } },
      })
    ).toThrow(UnsupportedQueryPlanError);
  });
});
