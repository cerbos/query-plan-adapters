import { beforeAll, describe, expect, test } from "@jest/globals";
import {
  PlanExpression,
  PlanExpressionValue,
  PlanExpressionVariable,
} from "@cerbos/core";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";
import type { Where } from "chromadb";

import { PlanKind, queryPlanToChromaDB, UnsupportedOperatorError } from ".";
import type {
  FieldMapper,
  FieldNameMapperConfig,
  PostFilter,
  QueryPlanToChromaDBResult,
} from ".";
import {
  FIELD_NAME_MAPPER,
  pdpTags,
  planOf,
  readGolden,
  readGoldens,
  requiredMetadataKeys,
} from "./corpus";
import type { Golden } from "./corpus";
import { isBoolean, isNumber, isObject, isString } from "./narrowing";

/** `response` with `field` replaced by a value its type rules out: a plan the SDK never decodes. */
const overwritten = (response: PlanResourcesResponse, field: string, value: Value): PlanResourcesResponse =>
  Object.defineProperty({ ...response }, field, { value, enumerable: true });

/**
 * Offline unit tests: the refusal type, the rules every emitted filter obeys, what a caller can
 * pass that the conformance corpus cannot vary (mapper forms, `required`, `numericType`), and plans
 * the planner cannot produce.
 *
 * Which documents a corpus case returns is the conformance harness's job (`adversarial.test.ts`);
 * nothing here pins the filter emitted for a corpus case. Plans come from the current PDP's golden
 * files, read by case id, rather than being typed by hand.
 */

const CURRENT = pdpTags()[0]!;

async function translate(
  id: string,
  options: { fieldNameMapper?: FieldMapper } = {},
): Promise<{ kind: PlanKind; filters?: Where }> {
  return queryPlanToChromaDB({
    queryPlan: await planOf(readGolden(CURRENT, id)),
    fieldNameMapper: options.fieldNameMapper ?? FIELD_NAME_MAPPER,
  });
}

/** An opted-in result's post-filter, which only a post-filtered conditional result carries. */
function postFilterOf(
  result: QueryPlanToChromaDBResult<boolean> | undefined,
): PostFilter | undefined {
  return result && "postFilter" in result ? result.postFilter : undefined;
}

/** Whatever `run` throws or rejects with, or `undefined` if it returns. */
async function thrownBy(run: () => void): Promise<Error | string | undefined> {
  try {
    await run();
  } catch (error) {
    return error instanceof Error ? error : String(error);
  }

  return undefined;
}

interface Translated {
  id: string;
  kind: PlanKind;
  filters?: Where;
}

/** Every current golden translated under `fieldNameMapper`, with the filter it emits. */
async function translatedUnder(
  fieldNameMapper?: FieldMapper,
): Promise<Translated[]> {
  const outcomes = await Promise.all(
    readGoldens(CURRENT).map(async ({ id }): Promise<Translated[]> => {
      try {
        const options = fieldNameMapper ? { fieldNameMapper } : {};

        return [{ id, ...(await translate(id, options)) }];
      } catch {
        return [];
      }
    }),
  );

  return outcomes.flat();
}

/** Every current golden this adapter translates, with the filter it emits. */
let TRANSLATED: Translated[] = [];
let CONDITIONAL: Translated[] = [];

/**
 * The corpus mapping with every key asserted present (`required: true`) — a caller-supplied
 * argument the corpus cannot vary. The corpus mapping itself can assert it for no scalar, since
 * every scalar attribute is missing on some seed, so this is the only mapping under which the
 * adapter's inequality path is reached at all. It is not a sound mapping for the corpus dataset
 * and is never used to select documents.
 */
const PRESENT_EVERYWHERE: Record<string, FieldNameMapperConfig> =
  Object.fromEntries(
    Object.entries(FIELD_NAME_MAPPER).map(([reference, entry]) => [
      reference,
      isString(entry)
        ? { field: entry, required: true }
        : { ...entry, required: true },
    ]),
  );

/** Every current golden this adapter translates under `PRESENT_EVERYWHERE`, as a conditional. */
let CONDITIONAL_IF_PRESENT: Translated[] = [];

beforeAll(async () => {
  TRANSLATED = await translatedUnder();
  CONDITIONAL = TRANSLATED.filter(({ kind }) => kind === PlanKind.CONDITIONAL);
  CONDITIONAL_IF_PRESENT = (await translatedUnder(PRESENT_EVERYWHERE)).filter(
    ({ kind }) => kind === PlanKind.CONDITIONAL,
  );
});

describe("the refusal type", () => {
  // Every shape this adapter cannot express raises `UnsupportedOperatorError`, which the
  // conformance harness asserts for every `unsupported` ledger entry. These pin the boundary on the
  // other side: it is still an `Error`, and it names the operator a caller can branch on (#228).
  test("a refused shape raises UnsupportedOperatorError, which is an Error", async () => {
    const raised = await thrownBy(() =>
      translate("regex/matches/lookahead-from-principal"),
    );

    expect(raised).toBeInstanceOf(UnsupportedOperatorError);
    expect(raised).toBeInstanceOf(Error);
    expect(raised).toMatchObject({ name: "UnsupportedOperatorError", operator: "matches" });
  });

  // A collection macro reports itself, never `lambda`, which names nothing a caller wrote.
  test("no refusal reports the lambda operator", async () => {
    const raised = await Promise.all(
      readGoldens(CURRENT).map((golden) =>
        thrownBy(() => translate(golden.id)),
      ),
    );

    const operators = raised.flatMap((error) =>
      error instanceof UnsupportedOperatorError ? [error.operator] : [],
    );

    expect(operators.length).toBeGreaterThan(0);
    expect(operators).not.toContain("lambda");
  });
});

// -- reading an emitted filter back ---------------------------------------------------------------

interface Comparison {
  field: string;
  operator: string;
  value: unknown;
}

/**
 * Every leaf comparison an emitted `Where` makes, so the rules below can be stated over the whole
 * corpus rather than over hand-picked shapes.
 *
 * Unknown structure is a failure rather than something skipped: a rule that silently ignores a node
 * it does not recognise is a rule a new emission shape walks straight past.
 */
function literalsOf(where: Where | undefined, path = "filters"): Comparison[] {
  if (where === undefined) {
    return [];
  }

  return Object.entries(where).flatMap(([key, value]): Comparison[] => {
    if (key.startsWith("$")) {
      if (!Array.isArray(value)) {
        throw Error(`${path}.${key} is a logical operator over a non-array`);
      }

      return value.flatMap((child, index) =>
        literalsOf(child, `${path}.${key}[${index}]`),
      );
    }

    if (!isObject(value) || Array.isArray(value)) {
      throw Error(`${path}.${key} is not a Chroma comparison object`);
    }

    return Object.entries(value).map(([operator, operand]) => ({
      field: key,
      operator,
      value: operand,
    }));
  });
}

/**
 * Rules every emitted filter obeys, stated over every golden plan this adapter translates rather
 * than pinned per case. Each carries an anti-vacuity assertion, because every one of them is
 * satisfied by an empty filter.
 */
describe("what an emitted filter may contain", () => {
  type ActionComparison = Comparison & { action: string };

  let ALL_COMPARISONS: ActionComparison[] = [];
  let COMPARISONS_IF_PRESENT: ActionComparison[] = [];

  beforeAll(() => {
    ALL_COMPARISONS = CONDITIONAL.flatMap(({ id, filters }) =>
      literalsOf(filters).map((comparison) => ({ action: id, ...comparison })),
    );
    COMPARISONS_IF_PRESENT = CONDITIONAL_IF_PRESENT.flatMap(({ id, filters }) =>
      literalsOf(filters).map((comparison) => ({ action: id, ...comparison })),
    );
  });

  /**
   * The adapter's central over-grant guard, stated as a rule over the whole corpus.
   *
   * Chroma's `$ne`/`$nin`/`$not_contains` MATCH a document that is missing the metadata key, where
   * CEL raises a missing-attribute error and the PDP denies. So an inequality is only sound over a
   * key the integrator has asserted is present on every document, and the adapter refuses it otherwise.
   * A translator change that quietly emitted an inequality over an optional key would be an
   * authorization bug.
   */
  /**
   * CEL allows `!x` only where `x` is false: over a string or a number it errors, and the PDP
   * denies. `$ne: true` matches every non-boolean value, so under `required` a negated bare variable
   * must be `$eq: false`. The corpus mapping leaves every key optional, so only this mapping reaches it.
   */
  test("a negated bare variable admits only false, whatever the key holds", () => {
    const negated = COMPARISONS_IF_PRESENT.filter(
      ({ action, value }) => action.startsWith("logic/not/bare-") && (value === true || value === false),
    );

    expect(negated.map(({ action }) => action)).toEqual(
      expect.arrayContaining(["logic/not/bare-boolean-attribute", "logic/not/bare-string-attribute"]),
    );
    expect(negated.filter(({ operator, value }) => !(operator === "$eq" && value === false))).toEqual([]);
  });

  test("an inequality is emitted only over a field declared required", () => {
    const required = new Set(requiredMetadataKeys());

    const unsafe = ALL_COMPARISONS.filter(
      ({ field, operator }) =>
        ["$ne", "$nin", "$not_contains"].includes(operator) && !required.has(field),
    ).map(({ action, field, operator }) => `${action}: ${field} ${operator}`);

    expect(unsafe).toEqual([]);
  });

  /**
   * The anti-vacuity half of the rule above, and the assertion that proves `required` is read at
   * all: starting from `PRESENT_EVERYWHERE`, stripping it from the mapper must move exactly the
   * actions whose filter uses an inequality out of the translated set, and nothing else.
   *
   * A rule about a flag nothing consults passes for every corpus. This is the mutation that says
   * otherwise — it is the same argument convex's `nullable` pin makes, applied to the flag this
   * adapter gates `$ne`/`$nin` on.
   */
  test("clearing required moves exactly the actions that emit an inequality", async () => {
    const optionalEverywhere: Record<string, FieldNameMapperConfig> =
      Object.fromEntries(
        Object.entries(FIELD_NAME_MAPPER).map(([reference, entry]) => [
          reference,
          isString(entry)
            ? { field: entry, required: false }
            : { ...entry, required: false },
        ]),
      );

    const ids = CONDITIONAL_IF_PRESENT.map(({ id }) => id);

    const raised = await Promise.all(
      ids.map((id) =>
        thrownBy(() => translate(id, { fieldNameMapper: optionalEverywhere })),
      ),
    );

    const nowRefused = ids.filter((_id, index) => raised[index]);

    const emitsInequality = [
      ...new Set(
        COMPARISONS_IF_PRESENT.filter(({ operator }) =>
          ["$ne", "$nin", "$not_contains"].includes(operator),
        ).map(({ action }) => action),
      ),
    ];

    expect(nowRefused).toEqual(emitsInequality);
    expect(emitsInequality.length).toBeGreaterThan(0);
  });

  /**
   * The mutation that proves the type declarations are read, as the test above does for
   * `required`: stripping `valueType` and `numericType` from the corpus mapping refuses only
   * actions the corpus mapping translates, each at its `ne`, and at least one of them.
   */
  test("clearing the type declarations refuses inequalities, and nothing else changes", async () => {
    const untyped: Record<string, FieldNameMapperConfig> = Object.fromEntries(
      Object.entries(FIELD_NAME_MAPPER).map(([reference, entry]) => {
        if (isString(entry)) return [reference, { field: entry }];
        const { valueType, numericType: _n, ...rest } = entry;

        return [reference, valueType === "json" ? { ...rest, valueType } : rest];
      }),
    );

    const translated = new Set(TRANSLATED.map(({ id }) => id));

    const goldens = readGoldens(CURRENT);

    const outcomes = await Promise.all(
      goldens.map(({ id }) =>
        thrownBy(() => translate(id, { fieldNameMapper: untyped })),
      ),
    );

    const changed = goldens.flatMap(({ id }, index) => {
      const raised = outcomes[index];

      return translated.has(id) === (raised === undefined)
        ? []
        : [
            {
              id,
              operator: raised instanceof UnsupportedOperatorError ? raised.operator : undefined,
              fractional: raised instanceof Error && /fractional threshold/.test(raised.message),
            },
          ];
    });

    expect(changed.length).toBeGreaterThan(0);
    expect(
      changed.filter(
        ({ id, operator, fractional }) =>
          !translated.has(id) ||
          !(operator === "ne" || (fractional && ["lt", "le", "gt", "ge"].includes(operator!))),
      ),
    ).toEqual([]);
  });

  /**
   * `listElements` is a caller-supplied declaration the corpus cannot vary: without it, every
   * action that reads a list through `$contains` or `$not_contains` is refused again, and nothing
   * else changes.
   */
  test("clearing listElements refuses exactly the actions that emit $contains", async () => {
    const withoutLists: Record<string, FieldNameMapperConfig> = Object.fromEntries(
      Object.entries(FIELD_NAME_MAPPER).map(([reference, entry]) => {
        if (isString(entry)) return [reference, { field: entry }];
        const { listElements: _l, ...rest } = entry;

        return [reference, rest];
      }),
    );

    const readsList = CONDITIONAL.filter(({ filters }) =>
      literalsOf(filters).some(({ operator }) =>
        ["$contains", "$not_contains"].includes(operator),
      ),
    ).map(({ id }) => id);

    const ids = TRANSLATED.map(({ id }) => id);

    const raised = await Promise.all(
      ids.map((id) => thrownBy(() => translate(id, { fieldNameMapper: withoutLists }))),
    );

    const nowRefused = ids.filter((_id, index) => raised[index]);

    expect(nowRefused).toEqual(readsList);
    expect(readsList.length).toBeGreaterThan(0);

    for (const error of raised.filter(Boolean)) {
      expect(error).toBeInstanceOf(UnsupportedOperatorError);
    }
  });

  /**
   * Chroma stores integer and floating-point metadata distinguishably, and an ordered comparison
   * against a fractional threshold over a field declared `integer` would compare values the store
   * never holds. The adapter refuses it unless the mapping declares `numericType: "float"`.
   */
  test("an ordered comparison binds a fractional threshold only where float is declared", () => {
    const floats = new Set(
      Object.values(FIELD_NAME_MAPPER).flatMap((entry) =>
        !isString(entry) && entry.numericType === "float" ? [entry.field] : [],
      ),
    );

    const fractional = ALL_COMPARISONS.filter(
      ({ operator, value, field }) =>
        ["$lt", "$lte", "$gt", "$gte"].includes(operator) &&
        isNumber(value) &&
        !Number.isInteger(value) &&
        !floats.has(field),
    ).map(({ action, field }) => `${action}: ${field}`);

    expect(fractional).toEqual([]);
    // Anti-vacuity: the rule is about ordered comparisons, so the corpus must still emit some.
    expect(
      ALL_COMPARISONS.filter(({ operator }) =>
        ["$lt", "$lte", "$gt", "$gte"].includes(operator),
      ).length,
    ).toBeGreaterThan(0);
  });
});

/**
 * The mapper contract, which no policy can reach.
 *
 * These are properties of the `fieldNameMapper` argument rather than of a plan shape: the corpus
 * drives one mapping, and a second mapping is not a hostile CEL shape but a different call. This is
 * where the coverage the retired shared-policy suite had that is genuinely not a corpus action
 * lives.
 */
describe("mapper forms", () => {
  /** A translated shape whose filter names two different metadata keys. */
  const RECORD_ACTION = "logic/or/at-root";

  test("a function mapper resolves the same references as a record mapper", async () => {
    const asFunction: FieldMapper = (reference) =>
      FIELD_NAME_MAPPER[reference] ?? reference;

    expect(
      await translate(RECORD_ACTION, { fieldNameMapper: asFunction }),
    ).toEqual(await translate(RECORD_ACTION));
  });

  /** An inequality over `aString`, which has no spelling without `$ne`. */
  const VF_NE = "comparison/not-equals/value-first";

  /**
   * The default is optional, in both spellings a mapper has. A bare string carries no presence
   * assertion and neither does an absent entry, so `$ne` is refused for both — the adapter never
   * infers presence from the mere existence of a mapping.
   */
  test.each([
    ["a plain-string mapping", { "request.resource.attr.aString": "aString" }],
    ["an unmapped reference", {}],
  ])(
    "%s is optional, so an inequality over it is refused",
    async (_label, mapper) => {
      await expect(
        translate(VF_NE, { fieldNameMapper: mapper }),
      ).rejects.toThrow(
        /ne is unsafe for optional Chroma metadata because missing fields match the filter/,
      );
    },
  );

  /**
   * An unmapped reference is used verbatim as the metadata key. It is documented behaviour rather
   * than a defect, but it is also the adapter's one silent failure mode — no collection holds a key
   * called `request.resource.attr.aString`, so the filter selects nothing and the caller sees a deny
   * rather than an error. The harness cannot catch it either: a filter that returns no document
   * agrees with an oracle that allows none. Pinning it here is what makes it visible, and it is why
   * the "every field a filter names is a metadata key the mapper declares" rule above exists.
   */
  test("an unmapped reference becomes a metadata key spelled as the Cerbos path", async () => {
    expect(
      await translate("string/equals/case-sensitive", { fieldNameMapper: {} }),
    ).toEqual({
      kind: PlanKind.CONDITIONAL,
      filters: { "request.resource.attr.aString": { $eq: "one" } },
    });
  });

  /**
   * The same shape the corpus refuses under the declared `integer` mapping translates once the
   * mapping says the metadata is floating point. Both directions matter: the refusal is the
   * adapter's, and it is a declaration the integrator can lift rather than a shape it cannot build.
   */
  test("numericType float admits the fractional threshold the integer declaration refuses", async () => {
    const action = "comparison/greater-or-equal/fractional-threshold";

    const asFloat = {
      ...FIELD_NAME_MAPPER,
      "request.resource.attr.aNumber": {
        field: "aNumber",
        numericType: "float" as const,
        required: true,
      },
    };

    await expect(translate(action)).rejects.toThrow(
      /cannot safely compare a fractional threshold/,
    );
    expect(await translate(action, { fieldNameMapper: asFloat })).toEqual({
      kind: PlanKind.CONDITIONAL,
      filters: {
        $or: [
          { aNumber: { $gte: 2 } },
          { $and: [{ aNumber: { $gt: 1 } }, { aNumber: { $lt: 2 } }, { aNumber: { $gte: 1.5 } }] },
        ],
      },
    });
  });
});

/**
 * `allowPostFilter` is a caller-supplied argument the corpus cannot vary: the harness translates
 * every case with it on, so what the default does, and what the option changes about a result, is
 * pinned here. Which records a post-filter admits is the harness's job, never this file's.
 */
describe("allowPostFilter", () => {
  test.each(["principal/all/empty-list", "string/equals/case-sensitive"])(
    "rejects an invalid JavaScript option for %s",
    async (id) => {
      const queryPlan = await planOf(readGolden(CURRENT, id));
      const options = Object.fromEntries(new URLSearchParams("allowPostFilter=false"));

      expect(() => queryPlanToChromaDB({ queryPlan, fieldNameMapper: FIELD_NAME_MAPPER, ...options })).toThrow(TypeError);
    },
  );

  type Attempt = { result?: QueryPlanToChromaDBResult<boolean>; error?: unknown };

  const attempt = async (
    run: () =>
      | QueryPlanToChromaDBResult<boolean>
      | Promise<QueryPlanToChromaDBResult<boolean>>,
  ): Promise<Attempt> => {
    try {
      return { result: await run() };
    } catch (error) {
      return { error };
    }
  };

  const allowing = async (
    id: string,
    fieldNameMapper: FieldMapper = FIELD_NAME_MAPPER,
  ): Promise<QueryPlanToChromaDBResult<boolean>> =>
    queryPlanToChromaDB({
      queryPlan: await planOf(readGolden(CURRENT, id)),
      fieldNameMapper,
      allowPostFilter: true,
    });

  interface Outcome {
    golden: Golden;
    omitted: Attempt;
    off: Attempt;
    on: Attempt;
  }

  let OUTCOMES: Outcome[] = [];
  let POST_FILTERED: Outcome[] = [];

  beforeAll(async () => {
    OUTCOMES = await Promise.all(
      readGoldens(CURRENT).map(async (golden) => {
        const queryPlan = await planOf(golden);

        return {
          golden,
          omitted: await attempt(() =>
            queryPlanToChromaDB({
              queryPlan,
              fieldNameMapper: FIELD_NAME_MAPPER,
            }),
          ),
          off: await attempt(() =>
            queryPlanToChromaDB({
              queryPlan,
              fieldNameMapper: FIELD_NAME_MAPPER,
              allowPostFilter: false,
            }),
          ),
          on: await attempt(() => allowing(golden.id)),
        };
      }),
    );
    POST_FILTERED = OUTCOMES.filter(({ on }) => postFilterOf(on.result));
  });

  const describeError = (cause: unknown): string =>
    cause instanceof UnsupportedOperatorError
      ? `UnsupportedOperatorError(${cause.operator}): ${cause.message}`
      : String(cause);

  test("left off, every plan that needs a post-filter still throws UnsupportedOperatorError", () => {
    expect(POST_FILTERED.length).toBeGreaterThan(0);

    for (const { omitted, off } of POST_FILTERED) {
      expect(omitted.error).toBeInstanceOf(UnsupportedOperatorError);
      expect(off.error).toBeInstanceOf(UnsupportedOperatorError);
    }
  });

  test("left off, no result carries a postFilter, and false is the same as omitting it", () => {
    for (const { omitted, off } of OUTCOMES) {
      expect(postFilterOf(omitted.result)).toBeUndefined();
      expect(off.result).toEqual(omitted.result);
      expect(describeError(off.error)).toBe(describeError(omitted.error));
    }
  });

  test("turned on, a plan Chroma can express whole is answered by filters alone, as without it", () => {
    const translated = OUTCOMES.filter(({ omitted }) => omitted.result);
    expect(translated.length).toBeGreaterThan(0);

    for (const { omitted, on } of translated) {
      expect(on.result).toEqual(omitted.result);
    }
  });

  // The predicate is compiled before it is returned, so every refusal happens at translation and
  // the predicate itself only ever answers. A caller applies it inside a `.filter()`; a throw there
  // would fail the whole search on one odd record.
  test("the predicate answers a boolean for any metadata a record can carry, and never throws", () => {
    const keys = [
      ...new Set(
        Object.values(FIELD_NAME_MAPPER).map((entry) =>
          isString(entry) ? entry : entry.field,
        ),
      ),
    ];

    const metadatas: Parameters<PostFilter>[0][] = [
      null,
      undefined,
      {},
      Object.fromEntries(keys.map((key) => [key, ["a", "list"]])),
      Object.fromEntries(keys.map((key) => [key, 0])),
      Object.fromEntries(keys.map((key) => [key, ""])),
      Object.fromEntries(keys.map((key) => [key, true])),
      Object.fromEntries(keys.map((key) => [key, { sparse: [1] }])),
    ];

    for (const { on } of POST_FILTERED) {
      for (const metadata of metadatas) {
        expect(isBoolean(postFilterOf(on.result)!(metadata))).toBe(true);
      }
    }
  });

  // The harness stores no list (#475), so what a stored list does is caller data no case can vary.
  // It reads as a missing attribute, which CEL denies under a negation as well: a list is never
  // compared as though it were whatever the PDP was sent.
  test("a key holding a list reads as missing, which denies under negation too", async () => {
    const postFilter = postFilterOf(
      await allowing("string/starts-with/negated-field-to-field"),
    );

    expect(postFilter?.({ aString: "one", aOptionalString: "x" })).toBe(true);
    expect(postFilter?.({ aString: ["one"], aOptionalString: "x" })).toBe(false);
    expect(postFilter?.({ aOptionalString: "x" })).toBe(false);
  });

  // The pushdown's fallback — an unmapped path used verbatim as a key — is not the post-filter's:
  // a key no record carries is a missing attribute, which would deny records the PDP allows rather
  // than refuse the shape. (A reference below a key declared `valueType: "json"` is declared by
  // that key, which is why `parent.aString` would not do here.)
  test.each([
    [
      "a record mapper without the entry",
      Object.fromEntries(
        Object.entries(FIELD_NAME_MAPPER).filter(
          ([reference]) => reference !== "request.resource.attr.aOptionalString",
        ),
      ),
    ],
    [
      "a function mapper that returns nothing for it",
      // SAFETY: returns undefined, which FieldMapper rules out, as an untyped caller's mapper can.
      ((reference: string) =>
        reference === "request.resource.attr.aOptionalString"
          ? undefined
          : FIELD_NAME_MAPPER[reference]) as FieldMapper,
    ],
  ])("the post-filter refuses a reference the mapping does not declare: %s", async (_label, mapper) => {
    const id = "string/contains/field-to-field";
    expect(postFilterOf(await allowing(id))).toBeDefined();
    const raised = await thrownBy(() => allowing(id, mapper));
    expect(raised).toBeInstanceOf(UnsupportedOperatorError);
    expect(raised).toMatchObject({ operator: "contains" });
  });

  // A stored -0.0 reads back as 0 (the client writes metadata as JSON), so `string()` over a stored
  // number is refused. A key declared boolean never holds a number, which is what lets the corpus
  // mapping's `valueType: "boolean"` admit it.
  test("valueType boolean is what lets string() read a boolean key", async () => {
    const id = "cast/string/from-boolean";
    expect(postFilterOf(await allowing(id))).toBeDefined();

    const undeclared = {
      ...FIELD_NAME_MAPPER,
      "request.resource.attr.aBool": "aBool",
    };

    const raised = await thrownBy(() => allowing(id, undeclared));
    expect(raised).toBeInstanceOf(UnsupportedOperatorError);
    expect(raised).toMatchObject({ operator: "string" });
  });
});

describe("type declarations a mapper cannot combine", () => {
  // A mapper misconfiguration, not a shape Chroma cannot hold, so a plain `Error` (#228).
  test.each([
    [
      "both valueType and numericType",
      { field: "aBool", valueType: "boolean", numericType: "integer" },
    ],
    ["an unknown valueType", { field: "aBool", valueType: "string" }],
    [
      "listElements without valueType json",
      { field: "aBool", listElements: { field: "aBool.elements", type: "string" } },
    ],
    [
      "an unknown listElements type",
      {
        field: "aBool",
        valueType: "json",
        listElements: { field: "aBool.elements", type: "float" },
      },
    ],
  ])("%s is a plain Error", async (_label, entry) => {
    const raised = await thrownBy(() =>
      translate("logic/not/bare-boolean-attribute", {
        fieldNameMapper: {
          ...FIELD_NAME_MAPPER,
          // SAFETY: each entry is malformed on purpose, as an untyped caller's mapping can be.
          "request.resource.attr.aBool": entry as FieldNameMapperConfig,
        },
      }),
    );

    expect(raised).toBeInstanceOf(Error);
    expect(raised).not.toBeInstanceOf(UnsupportedOperatorError);
  });
});

describe("plans the planner cannot produce", () => {
  // Input validation on a public function, not policy shapes. Every other assertion in this file
  // reads its plan from a fixture precisely because a typed plan is a belief about the planner —
  // but these are malformed by construction, so there is no fixture to read and nothing to
  // believe. They exist so a caller who hands the adapter a hand-rolled or half-decoded plan gets
  // an error rather than a filter.
  //
  // A shape CEL *can* express does not belong here, whatever its plan looks like: it belongs in
  // the corpus, where every adapter is asked about it.

  const plan = (condition: PlanExpressionOperand): PlanResourcesResponse => ({
    kind: PlanKind.CONDITIONAL,
    condition,
    cerbosCallId: "",
    requestId: "",
    validationErrors: [],
    metadata: undefined,
  });

  // A malformed plan is the caller's bug, not a policy shape Chroma cannot hold, so it stays a
  // plain `Error`: a caller that routes `UnsupportedOperatorError` to a fallback must not route a
  // half-decoded plan there with it (#228).
  const expectPlainError = async (run: () => void): Promise<void> => {
    const raised = await thrownBy(run);
    expect(raised).toBeInstanceOf(Error);
    expect(raised).not.toBeInstanceOf(UnsupportedOperatorError);
  };

  test("an unrecognised plan kind", async () => {
    const run = () =>
      queryPlanToChromaDB({
        queryPlan: overwritten(
          { kind: PlanKind.ALWAYS_ALLOWED, cerbosCallId: "", requestId: "", validationErrors: [], metadata: undefined },
          "kind",
          "INVALID_KIND",
        ),
        fieldNameMapper: FIELD_NAME_MAPPER,
      });

    expect(run).toThrow("Invalid query plan.");
    await expectPlainError(run);
  });

  // The same message as the corpus's ternary, which is typed: there the operator (`if`) is one
  // this adapter maps to no comparison at all, here it is `eq` short of an operand.
  test("a comparison with the wrong number of operands", async () => {
    const run = () =>
      queryPlanToChromaDB({
        queryPlan: plan(
          new PlanExpression("eq", [
            new PlanExpressionVariable("request.resource.attr.aString"),
          ]),
        ),
        fieldNameMapper: FIELD_NAME_MAPPER,
      });

    expect(run).toThrow("Expected exactly two operands");
    await expectPlainError(run);
  });

  // Typed, unlike its neighbours: two literals is not a structural defect in the plan but a shape
  // the `Where` grammar cannot hold, since it compares a metadata key to a literal.
  test("a comparison between two literals", async () => {
    const run = () =>
      queryPlanToChromaDB({
        queryPlan: plan(
          new PlanExpression("eq", [
            new PlanExpressionValue("one"),
            new PlanExpressionValue("two"),
          ]),
        ),
        fieldNameMapper: FIELD_NAME_MAPPER,
      });

    expect(run).toThrow(
      "Value-to-value comparisons are not supported by ChromaDB filters",
    );
    const raised = await thrownBy(run);
    expect(raised).toBeInstanceOf(UnsupportedOperatorError);
    expect(raised).toMatchObject({ operator: "eq" });
  });

  test("a condition that is not an expression at all", async () => {
    const run = () =>
      queryPlanToChromaDB({
        queryPlan: plan(new PlanExpressionValue(true)),
        fieldNameMapper: FIELD_NAME_MAPPER,
      });

    expect(run).toThrow("Query plan did not contain an expression for operand");
    await expectPlainError(run);
  });
});

// KIND 3: corpus gaps, each deleted when its case lands in the shared corpus.
describe("corpus gaps found by property-based fuzzing", () => {
  const plan = (condition: PlanExpressionOperand): PlanResourcesResponse => ({
    kind: PlanKind.CONDITIONAL,
    condition,
    cerbosCallId: "",
    requestId: "",
    validationErrors: [],
    metadata: undefined,
  });

  const variable = (attribute: string) =>
    new PlanExpressionVariable(`request.resource.attr.${attribute}`);

  const postFiltered = (condition: PlanExpressionOperand): PostFilter => {
    const filter = postFilterOf(
      queryPlanToChromaDB({ queryPlan: plan(condition), fieldNameMapper: FIELD_NAME_MAPPER, allowPostFilter: true }),
    );

    if (filter === undefined) throw new Error("expected a post-filter");

    return filter;
  };

  // Corpus gap. `!(double(R.attr.aString) > 0.0)` over aString "NaN", "Inf", "0x1p-2" and "1_000":
  // cel-go's double() is Go's strconv.ParseFloat, so the PDP allows "NaN" and denies the rest.
  test("double() of a string reads every spelling Go's ParseFloat accepts", () => {
    const filter = postFiltered(
      new PlanExpression("not", [
        new PlanExpression("gt", [
          new PlanExpression("double", [variable("aString")]),
          new PlanExpressionValue(0),
        ]),
      ]),
    );

    const allowed = ["NaN", "nan", "Inf", "-infinity", "0x1p-2", "0x1.8P1", "1_000", "1e1_0", "4e-400", "1e400", "1__0", "0x1p", "-nan", "_1"]
      .filter((aString) => filter({ id: "x", aString }));

    expect(allowed).toEqual(["NaN", "nan", "-infinity", "4e-400"]);
  });

  // Corpus gap. `!(timestamp(R.attr.updatedAt) + duration("2562047h") == timestamp(R.attr.createdBy))`
  // over updatedAt 9999-12-31T23:59:59Z: cel-go's sum past year 9999 is an overflow error, so the
  // PDP denies, and an unchecked sum compares unequal and grants.
  test("timestamp arithmetic past year 9999 or before year 1 is an error, not a timestamp", () => {
    const shifted = (operator: "add" | "sub", duration: string) =>
      postFiltered(
        new PlanExpression("not", [
          new PlanExpression("eq", [
            new PlanExpression(operator, [
              new PlanExpression("timestamp", [variable("updatedAt")]),
              new PlanExpression("duration", [new PlanExpressionValue(duration)]),
            ]),
            new PlanExpression("timestamp", [variable("createdBy")]),
          ]),
        ]),
      );

    const record = (updatedAt: string) => ({ id: "x", updatedAt, createdBy: "2024-06-01T00:00:00Z" });

    expect(shifted("add", "9223369200s")(record("9999-12-31T23:59:59Z"))).toBe(false);
    expect(shifted("add", "1s")(record("9999-12-31T23:59:58Z"))).toBe(true);
    expect(shifted("sub", "1s")(record("0001-01-01T00:00:00Z"))).toBe(false);
    expect(shifted("sub", "1s")(record("0001-01-01T00:00:01Z"))).toBe(true);
  });

  // Corpus gap. `R.attr.aDouble > 1e19` and `R.attr.aNumber in [9.5e18]`: the client writes a
  // whole number in integer form, and Chroma rejects a where-clause integer past int64.
  test("a whole literal between 2^63 and 2^64 is refused, not sent to Chroma", () => {
    for (const condition of [
      new PlanExpression("gt", [variable("aDouble"), new PlanExpressionValue(1e19)]),
      new PlanExpression("in", [variable("aNumber"), new PlanExpressionValue([9.5e18])]),
      new PlanExpression("ne", [variable("aNumber"), new PlanExpressionValue(2 ** 63)]),
    ]) {
      expect(() => queryPlanToChromaDB({ queryPlan: plan(condition), fieldNameMapper: PRESENT_EVERYWHERE })).toThrow(
        UnsupportedOperatorError,
      );
    }

    expect(postFiltered(new PlanExpression("gt", [variable("aDouble"), new PlanExpressionValue(1e19)]))({ id: "x", aDouble: 2e19 })).toBe(true);
  });

  // Corpus gap. `R.attr.aNumber in [0.0, 1e21]` and `[0.0, -9.223372036854776e18]`: the client
  // writes 1e21 in exponent form and -2^63 as -9223372036854776000, which Chroma reads as floats,
  // and Chroma rejects an `$in` list mixing integers and floats.
  test("an $in list never mixes numbers Chroma reads as integers with ones it reads as floats", () => {
    const result = queryPlanToChromaDB({
      queryPlan: plan(new PlanExpression("in", [variable("aDouble"), new PlanExpressionValue([0, 1e21, -1e19, 5, -(2 ** 63)])])),
      fieldNameMapper: FIELD_NAME_MAPPER,
    });

    expect("filters" in result && result.filters).toEqual({ $or: [{ aDouble: { $in: [0, 5] } }, { aDouble: { $in: [1e21, -1e19, -(2 ** 63)] } }] });
  });

  // Corpus gap. `int(R.attr.aString) != 9007199254740993` and `R.attr.aNumber == 9007199254740993`
  // arrive with 9007199254740992, which a value of exactly 2^53 equals though CEL's exact int
  // comparison says it differs. A large literal beside a double key still translates.
  test("a whole literal at or past 2^53 is refused beside an int or an integer key", () => {
    const refused = [
      new PlanExpression("ne", [new PlanExpression("int", [variable("aString")]), new PlanExpressionValue(2 ** 53)]),
      new PlanExpression("in", [new PlanExpression("size", [variable("aString")]), new PlanExpressionValue([1, -(2 ** 60)])]),
      new PlanExpression("add", [new PlanExpression("int", [variable("aString")]), new PlanExpressionValue(2 ** 53)]),
      new PlanExpression("eq", [variable("aNumber"), new PlanExpressionValue(2 ** 53)]),
      new PlanExpression("ne", [variable("aNumber"), new PlanExpressionValue(-(2 ** 53))]),
      new PlanExpression("in", [variable("aNumber"), new PlanExpressionValue([0, 2 ** 53])]),
    ];

    for (const condition of refused) {
      expect(() => queryPlanToChromaDB({ queryPlan: plan(condition), fieldNameMapper: PRESENT_EVERYWHERE, allowPostFilter: true })).toThrow(
        UnsupportedOperatorError,
      );
    }

    for (const condition of [
      new PlanExpression("eq", [variable("aDouble"), new PlanExpressionValue(2 ** 53)]),
      new PlanExpression("ne", [new PlanExpression("int", [variable("aString")]), new PlanExpressionValue(2 ** 53 - 1)]),
    ]) {
      expect(() => queryPlanToChromaDB({ queryPlan: plan(condition), fieldNameMapper: PRESENT_EVERYWHERE, allowPostFilter: true })).not.toThrow();
    }
  });
});
