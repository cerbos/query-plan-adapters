import {
  PlanResourcesResponse,
  PlanExpressionOperand,
  PlanKind,
} from "@cerbos/core";
import type {
  Expression,
  FilterBuilder,
  GenericDocument,
  GenericTableInfo,
} from "convex/server";

import { UnsupportedQueryPlanError } from "./errors";
import { evaluate } from "./evaluate";
import { isBoolean } from "./narrowing";
import { isExpression, withOmittedNullDefault } from "./operands";
import { canPushToDb, translateExpression } from "./pushdown";
import {
  assertEveryReferenceMapped,
  assertNoListValuedCondition,
  assertNoNullComparisonOperands,
  validateStructure,
} from "./validate";
import { rewriteSetFunctions } from "./set-functions";

export { PlanKind, UnsupportedQueryPlanError };

/**
 * What `.filter()` takes. Mapped field names are runtime strings, so the filter reads any table's
 * field paths, and a function of every table's builder is accepted by every table's `.filter()`.
 */
export type ConvexFilter = (
  q: FilterBuilder<GenericTableInfo>,
) => Expression<boolean>;

export type MapperConfig = {
  field?: string;
  /**
   * The mapped path may be absent from a document (CEL's missing-attribute case), so comparisons
   * over it stay with the post-filter. Left undeclared, it follows the call's
   * `nullAttributeRepresentation`: `true` under `"omitted"` (the default), `false` under
   * `"explicit"`.
   */
  nullable?: boolean;
};

export type Mapper =
  | Record<string, MapperConfig>
  | ((key: string) => MapperConfig);

/**
 * How the caller represents a NULL field when building the attributes it sends to `check()`.
 *
 * The planner emits the same `eq(attr, null)` node either way, so the plan cannot reveal which
 * convention is in use and the adapter has to be told.
 *
 * - `"explicit"` — a NULL field is sent as an explicit `null` attribute. CEL compares
 *   `null == null`, so matching null selects exactly the documents `check()` allows.
 * - `"omitted"` (default) — a NULL field sends no attribute at all. CEL then raises a
 *   missing-attribute error, which Cerbos treats as a deny, so a filter that *selects* null documents returns
 *   documents the PDP denies. Null comparison operands are rejected instead of translated, every
 *   mapper entry that does not declare `nullable` is treated as `nullable: true`, and the
 *   post-filter reads a stored `null` as a missing attribute.
 *
 * The default is the convention whose wrong guess fails closed: a caller that actually sends
 * explicit nulls gets a refusal naming this option, never a filter returning documents the PDP
 * denies (docs/adr/0011-denial-fails-closed-in-the-result.md).
 *
 * See https://github.com/cerbos/query-plan-adapters/issues/302 and
 * cerbos/query-plan-adapters#493.
 */
export type NullAttributeRepresentation = "explicit" | "omitted";

export interface QueryPlanToConvexArgs {
  queryPlan: PlanResourcesResponse;
  mapper?: Mapper;
  allowPostFilter?: boolean;
  /**
   * Which NULL-field representation the caller uses when building `check()` attributes.
   * Defaults to `"omitted"`, which refuses every null comparison operand.
   */
  nullAttributeRepresentation?: NullAttributeRepresentation;
}

type PostFilter = (doc: GenericDocument) => boolean;

// `filter` is only ever the whole condition, so applying it alone is correct wherever it appears.
// The pushable half of a split condition is a `prefilter`: it narrows the candidates and decides
// nothing, because the `postFilter` beside it evaluates the WHOLE condition and is correct alone.
// A caller that applies `filter` without reading `path` gets a type error, or a throw from
// `.filter(undefined)`, rather than a partial filter
// (docs/adr/0011-denial-fails-closed-in-the-result.md).
type ConditionalResult =
  | {
      kind: PlanKind.CONDITIONAL;
      path: "db";
      filter: ConvexFilter;
    }
  | {
      kind: PlanKind.CONDITIONAL;
      path: "post";
      postFilter: PostFilter;
    }
  | {
      kind: PlanKind.CONDITIONAL;
      path: "split";
      prefilter: ConvexFilter;
      postFilter: PostFilter;
    };

/** An unconditional result carries no filter at all, so none can be applied by mistake. */
export type QueryPlanToConvexResult =
  | { kind: PlanKind.ALWAYS_ALLOWED | PlanKind.ALWAYS_DENIED; path?: undefined }
  | ConditionalResult;

/**
 * Routes a validated condition to the half of the output that answers it: Convex's filter engine
 * (`db`), the adapter's own evaluator (`post`), or — for a root `and` that mixes the two — both
 * (`split`), the engine narrowing the candidates with the pushable conjuncts before the
 * post-filter decides on the whole condition.
 */
const buildFilters = (
  expression: PlanExpressionOperand,
  mapper: Mapper,
  nullIsMissing: boolean,
): ConditionalResult => {
  if (canPushToDb(expression, mapper)) {
    return {
      kind: PlanKind.CONDITIONAL,
      path: "db",
      filter: convexFilter(expression, mapper),
    };
  }

  if (
    isExpression(expression) &&
    expression.operator === "and" &&
    expression.operands.length > 1
  ) {
    const pushable: PlanExpressionOperand[] = [];
    const nonPushable: PlanExpressionOperand[] = [];

    for (const op of expression.operands) {
      (canPushToDb(op, mapper) ? pushable : nonPushable).push(op);
    }

    if (pushable.length > 0 && nonPushable.length > 0) {
      return {
        kind: PlanKind.CONDITIONAL,
        path: "split",
        prefilter: convexFilter(conjunction(pushable), mapper),
        postFilter: postFilterFor(expression, mapper, nullIsMissing),
      };
    }
  }

  return {
    kind: PlanKind.CONDITIONAL,
    path: "post",
    postFilter: postFilterFor(expression, mapper, nullIsMissing),
  };
};

const conjunction = (
  operands: PlanExpressionOperand[],
): PlanExpressionOperand =>
  operands.length === 1
    ? operands[0]!
    : { operator: "and", operands };

const convexFilter =
  (expression: PlanExpressionOperand, mapper: Mapper): ConvexFilter =>
  (q) =>
    translateExpression(expression, q, mapper);

const postFilterFor =
  (
    expression: PlanExpressionOperand,
    mapper: Mapper,
    nullIsMissing: boolean,
  ): PostFilter =>
  (doc) =>
    evaluate(expression, { doc, mapper, bindings: {}, nullIsMissing }) === true;

export function queryPlanToConvex({
  queryPlan,
  mapper = {},
  allowPostFilter = false,
  nullAttributeRepresentation = "omitted",
}: QueryPlanToConvexArgs): QueryPlanToConvexResult {
  if (nullAttributeRepresentation !== "omitted" && nullAttributeRepresentation !== "explicit") {
    throw new TypeError('nullAttributeRepresentation must be "omitted" or "explicit"');
  }

  if (!isBoolean(allowPostFilter)) {
    throw new TypeError("allowPostFilter must be a boolean");
  }

  switch (queryPlan.kind) {
    case PlanKind.ALWAYS_ALLOWED:
      return { kind: PlanKind.ALWAYS_ALLOWED };
    case PlanKind.ALWAYS_DENIED:
      return { kind: PlanKind.ALWAYS_DENIED };
    case PlanKind.CONDITIONAL: {
      const condition = rewriteSetFunctions(queryPlan.condition);
      const omitted = nullAttributeRepresentation === "omitted";
      assertNoListValuedCondition(condition);

      if (omitted) {
        assertNoNullComparisonOperands(condition);
      }

      validateStructure(condition);
      assertEveryReferenceMapped(condition, mapper);

      const result = buildFilters(
        condition,
        omitted ? withOmittedNullDefault(mapper) : mapper,
        omitted,
      );

      if (result.path !== "db" && !allowPostFilter) {
        throw new Error(
          "The query plan contains conditions that cannot be evaluated by Convex's " +
            "query engine and require trusted-backend filtering (postFilter). Apply " +
            "postFilter to every candidate before it is serialized or returned. Set " +
            "{ allowPostFilter: true } to opt in to this behavior.",
        );
      }

      return result;
    }

    default:
      throw new UnsupportedQueryPlanError("Invalid query plan.");
  }
}
