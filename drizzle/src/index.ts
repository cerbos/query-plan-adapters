import { PlanKind } from "@cerbos/core";
import type { PlanExpressionOperand, Value } from "@cerbos/core";

import { UnsupportedQueryPlanError } from "./errors";
import { unrollKnownValueMaps } from "./collections";
import { buildFilterFromExpression, rejectInexactIntLiterals, rejectNullConstructors } from "./filter";
import { inferRelations } from "./inference";
import { foldConstantConstructors, isExpressionOperand, isValueOperand } from "./operands";
import { isString } from "./narrowing";
import { rewritePlan } from "./rewrite";
import type {
  BuildFilterOptions,
  QueryPlanToDrizzleArgs,
  QueryPlanToDrizzleResult,
} from "./types";
import { rewriteSetFunctions } from "./set-functions";

/**
 * The public surface: `queryPlanToDrizzle` and the types a caller needs to build its mapper.
 *
 * The translation itself lives in internal modules, each owning one kind of shape:
 * `filter.ts` dispatches every operator in condition position; `comparison.ts`,
 * `collections.ts`, `intersection.ts`, `hierarchy.ts` and `indexed.ts` translate their operator
 * families; `values.ts` renders operands in value position; `predicates.ts` holds the leaf SQL;
 * `mapper.ts` and `relations.ts` resolve references and build the correlated subqueries;
 * `rewrite.ts` rewrites plan shapes into equivalent ones the translators already handle.
 */

export type { Indexable } from "./indexed";

export type {
  DeclaredRelation,
  Mapper,
  MapperEntry,
  DrizzleFilter,
  NullAttributeRepresentation,
  QueryPlanToDrizzleArgs,
  QueryPlanToDrizzleResult,
  RelationMapping,
} from "./types";

export { PlanKind };

export { UnsupportedQueryPlanError };

const holdsNul = (value: Value): boolean =>
  Array.isArray(value) ? value.some(holdsNul) : isString(value) && value.includes("\u0000");

/** PostgreSQL's text types cannot hold NUL, so a parameter carrying one fails the whole query there. */
const rejectNulStrings = (operand: PlanExpressionOperand): void => {
  if (isValueOperand(operand) && holdsNul(operand.value)) {
    throw new UnsupportedQueryPlanError("A string literal holding NUL is not supported: PostgreSQL text cannot store it, so the query fails there");
  }

  if (isExpressionOperand(operand)) operand.operands.forEach(rejectNulStrings);
};

export function queryPlanToDrizzle({
  queryPlan,
  mapper: declaredMapper = {},
  table,
  schema,
  nullAttributeRepresentation = "omitted",
}: QueryPlanToDrizzleArgs): QueryPlanToDrizzleResult {
  if (nullAttributeRepresentation !== "omitted" && nullAttributeRepresentation !== "explicit") {
    throw new TypeError('nullAttributeRepresentation must be "omitted" or "explicit"');
  }

  const mapper = inferRelations(declaredMapper, table, schema);

  const options: BuildFilterOptions = {
    nullRepresentation: nullAttributeRepresentation,
  };

  switch (queryPlan.kind) {
    case PlanKind.ALWAYS_ALLOWED:
      return { kind: PlanKind.ALWAYS_ALLOWED };
    case PlanKind.ALWAYS_DENIED:
      return { kind: PlanKind.ALWAYS_DENIED };
    case PlanKind.CONDITIONAL:
      rejectNullConstructors(queryPlan.condition, options);
      rejectInexactIntLiterals(queryPlan.condition);

      rejectNulStrings(queryPlan.condition);

      return {
        kind: PlanKind.CONDITIONAL,
        filter: buildFilterFromExpression(
          rewritePlan(
            foldConstantConstructors(unrollKnownValueMaps(rewriteSetFunctions(queryPlan.condition))),
            mapper,
          ),
          mapper,
          options,
        ),
      };
    default:
      throw new UnsupportedQueryPlanError("Invalid plan kind");
  }
}
