// The translator's core: one dispatch from a plan operator to its handler, the negation that
// every handler shares, and the resolution of an operand into a column or a constant.

import type { PlanExpressionOperand, Value } from "@cerbos/core";

import {
  buildNegatedCollectionFilter,
  handleCollectionOperator,
  handleHasIntersectionOperator,
  handleLambdaOperator,
  handleMapOperator,
} from "./collections";
import {
  containsMapLiteralLookup,
  handleInOperator,
  handleRelationalOperator,
  tryHandleMapLiteralLookup,
} from "./comparison";
import { ARITHMETIC_OPERATORS, foldArithmetic } from "./evaluate";
import { buildFieldFilter } from "./fields";
import {
  handleAncestorDescendantOperator,
  handleOverlapsOperator,
} from "./hierarchy";
import type { PrismaFilter } from "./index";
import {
  isResolvedValue,
  lookupMapping,
  recordErroringNullElement,
  resolveFieldReference,
} from "./mapping";
import type { ResolvedOperand, TranslationContext } from "./mapping";
import {
  assertDefined,
  assertLogicalOperands,
  isNamedOperand,
  isOperatorOperand,
  isValueOperand,
} from "./plan";
import type { OperatorOperand } from "./plan";
import { handleHasOperator } from "./presence";
import { negateRequiringHops, referencesRequiredHop } from "./relations";
import { containsCollectionOperator } from "./rewrite";
import { handleMatchesOperator } from "./regex";
import { handleStringOperator } from "./strings";
import { handleBooleanTernaryOperator, tryHandleTernaryComparison } from "./ternary";
import { normalizeRfc3339Milliseconds, parseRfc3339Instant } from "./timestamp";
import { UnsupportedQueryPlanError } from "./errors";
import { isString, lookup, triple } from "./narrowing";

/**
 * Builds a Prisma filter from a Cerbos expression.
 */
export function buildPrismaFilterFromCerbosExpression(
  expression: PlanExpressionOperand,
  context: TranslationContext
): PrismaFilter {
  // A bare named operand represents a boolean field reference (e.g. `R.attr.booleanAttr`)
  if (isNamedOperand(expression)) {
    return buildFieldFilter(
      booleanFieldReference(expression.name, context),
      "equals",
      true
    );
  }

  if (!isOperatorOperand(expression)) {
    throw new UnsupportedQueryPlanError("Invalid Cerbos expression structure");
  }

  const { operator, operands } = expression;
  assertLogicalOperands(operator, operands);
  const handler = lookup(OPERATOR_HANDLERS, operator);

  if (handler === undefined) {
    throw new UnsupportedQueryPlanError(`Unsupported operator: ${operator}`);
  }

  return handler(operands, context, operator);
}

type OperatorHandler = (
  operands: PlanExpressionOperand[],
  context: TranslationContext,
  operator: string
) => PrismaFilter;

const relational: OperatorHandler = (operands, context, operator) =>
  handleRelationalOperator(operator, operands, context);

const stringMatch: OperatorHandler = (operands, context, operator) =>
  handleStringOperator(operator, operands, context);

const collection: OperatorHandler = (operands, context, operator) =>
  handleCollectionOperator(operator, operands, context);

// Every plan operator this adapter translates. Adding an operator is adding an entry here;
// anything else is refused as unsupported. Each entry calls its handler lazily: the handler
// modules import this one back.
const OPERATOR_HANDLERS = {
  and: (operands, context) => ({
    AND: operands.map((operand) => buildPrismaFilterFromCerbosExpression(operand, context)),
  }),
  or: (operands, context) => ({
    OR: operands.map((operand) => buildPrismaFilterFromCerbosExpression(operand, context)),
  }),
  not: (operands, context) =>
    buildNegatedFilter(assertDefined(operands[0], "not operator requires an operand"), context),
  if: (operands, context) => handleBooleanTernaryOperator(operands, context),
  eq: relational,
  ne: relational,
  lt: relational,
  le: relational,
  gt: relational,
  ge: relational,
  in: (operands, context) => handleInOperator(operands, context),
  contains: stringMatch,
  startsWith: stringMatch,
  endsWith: stringMatch,
  matches: (operands, context) => handleMatchesOperator(operands, context),
  has: (operands, context) => handleHasOperator(operands, context, false),
  hasIntersection: (operands, context) => handleHasIntersectionOperator(operands, context),
  lambda: (operands, context) => handleLambdaOperator(operands, context),
  exists: collection,
  exists_one: collection,
  all: collection,
  except: collection,
  filter: collection,
  map: (operands, context) => handleMapOperator(operands, context),
  overlaps: (operands, context) => handleOverlapsOperator(operands, context),
  ancestorOf: (operands, context) => handleAncestorDescendantOperator(operands, context, "ancestor"),
  descendentOf: (operands, context) =>
    handleAncestorDescendantOperator(operands, context, "descendant"),
} satisfies Record<string, OperatorHandler>;

/**
 * Builds the filter for `!expr`. Plain field predicates negate correctly with Prisma's NOT
 * (SQL three-valued logic keeps NULL rows excluded under both polarities), but relation
 * subqueries collapse UNKNOWN to false at the EXISTS boundary, so `NOT(some(P))` would
 * wrongly include rows whose elements make P UNKNOWN (a NULL element column is a missing
 * attribute — a CEL error — on the check side, which Cerbos treats as deny). Negation is
 * therefore pushed down to the collection operators, which encode CEL's exact error
 * semantics:
 *
 * - exists(c,P) is TRUE with a true witness, FALSE if every element is definitively false,
 *   and an ERROR otherwise — so `!exists` admits only rows with no P-match AND no
 *   UNKNOWN-element (the nullable-field guard).
 * - all(c,P) is FALSE only with a definitive false witness (a false witness absorbs error
 *   elements) — so `!all` is `some(NOT P)`, which SQL already evaluates definitively.
 */
/**
 * A field read where CEL needs a boolean. A field declared another type is a no-overload error,
 * which no Prisma filter keeps out under both polarities, so it is refused.
 */
function booleanFieldReference(name: string, context: TranslationContext) {
  if (lookupMapping(context.mapper, name)?.relation?.type === "many") {
    throw new UnsupportedQueryPlanError("A list in boolean position is a CEL type error");
  }

  const fieldRef = resolveFieldReference(name, context);

  if (fieldRef.valueType !== undefined && fieldRef.valueType !== "boolean") {
    throw new UnsupportedQueryPlanError(
      `A ${fieldRef.valueType} field in boolean position is a CEL type error`
    );
  }

  // A null element of a boolean list in condition position is an error, not false.
  recordErroringNullElement(context, { name }, fieldRef);

  return fieldRef;
}

export function buildNegatedFilter(
  operand: PlanExpressionOperand,
  context: TranslationContext
): PrismaFilter {
  if (isOperatorOperand(operand)) {
    if (operand.operator === "not") {
      return buildPrismaFilterFromCerbosExpression(
        assertDefined(operand.operands[0], "not requires an operand"),
        context
      );
    }

    if (operand.operator === "has") {
      return handleHasOperator(operand.operands, context, true);
    }

    const ternary = tryHandleTernaryComparison(
      operand.operator,
      operand.operands,
      context,
      true
    );

    if (ternary !== null) return ternary;

    const lookup = tryHandleMapLiteralLookup(
      operand.operator,
      operand.operands,
      context,
      true
    );

    if (lookup !== null) return lookup;
  }

  if (isNamedOperand(operand)) {
    const { relations, ...fieldRef } = booleanFieldReference(operand.name, context);

    if (!relations || relations.length === 0) {
      return buildFieldFilter(fieldRef, "equals", false);
    }

    return negateRequiringHops(
      operand,
      buildPrismaFilterFromCerbosExpression(operand, context),
      context
    );
  }

  // `and`/`or` must be pushed through with De Morgan whenever a branch can be UNKNOWN, so
  // CEL's error absorption survives: `!(A && B)` with A erroring and B false is TRUE in CEL,
  // and `OR[!A, !B]` reproduces that where a single outer NOT over the conjunction — with the
  // hop requirement ANDed outside it — would deny. A to-one hop is the second source of UNKNOWN
  // besides the collection macros, so it opens the same push-down, and each leaf requires only
  // the hops it reads itself. (A nested `not` was already unwrapped above.) A lookup into a map literal
  // is the third: a missing key is an error, which the comparison's own negation leaves out.
  if (
    isOperatorOperand(operand) &&
    (containsCollectionOperator(operand) ||
      containsMapLiteralLookup(operand) ||
      referencesRequiredHop(operand, context))
  ) {
    switch (operand.operator) {
      case "and":
        return {
          OR: operand.operands.map((o) => buildNegatedFilter(o, context)),
        };
      case "or":
        return {
          AND: operand.operands.map((o) => buildNegatedFilter(o, context)),
        };
      // `!(c ? a : b)` is `c ? !a : !b`, errors included: a condition that errors errors either
      // way. A NOT over the guarded-branch disjunction instead selects the rows where the
      // condition is UNKNOWN, which neither guarded branch matched.
      case "if":
        if (operand.operands.length === 3) {
          const [condition, thenBranch, elseBranch] = triple(operand.operands);

          return handleBooleanTernaryOperator(
            [
              condition,
              { operator: "not", operands: [thenBranch] },
              { operator: "not", operands: [elseBranch] },
            ],
            context
          );
        }

        break;
      case "exists":
      case "all":
      case "except":
      case "exists_one":
      case "filter":
        return buildNegatedCollectionFilter(
          operand.operator,
          operand.operands,
          context
        );
    }

    if (containsMapLiteralLookup(operand)) {
      // A missing key is an error under both polarities, which a NOT over the positive filter
      // would turn into a match; only and/or and the comparison itself push the negation down.
      throw new UnsupportedQueryPlanError(
        `Cannot negate ${operand.operator} over an index into a map literal: a missing key is an ` +
          "error under both polarities, and a NOT over its filter would select it"
      );
    }
  }

  return negateRequiringHops(
    operand,
    buildPrismaFilterFromCerbosExpression(operand, context),
    context
  );
}

/**
 * Resolves a plan operand into a column reference or a constant. A nested expression that is
 * neither a timestamp nor foldable arithmetic resolves to the filter it translates to.
 *
 * A timestamp literal between two milliseconds is refused unless `allowSubMillisecond` is set, by
 * a caller that compares it against a column and applies roundSubMillisecond.
 */
export function resolveOperand(
  operand: PlanExpressionOperand,
  context: TranslationContext,
  allowSubMillisecond = false
): ResolvedOperand {
  if (isNamedOperand(operand)) {
    return resolveFieldReference(operand.name, context);
  }

  if (isValueOperand(operand)) {
    return { value: operand.value };
  }

  if (isOperatorOperand(operand)) {
    if (operand.operator === "timestamp") {
      return resolveTimestampOperand(operand, context, allowSubMillisecond);
    }

    const identity = resolveIdentityCast(operand, context);

    if (identity !== undefined) return identity;
    const folded = tryFoldValueExpression(operand, context);

    if (folded !== null) return { value: folded };

    return { value: buildPrismaFilterFromCerbosExpression(operand, context) };
  }

  throw new UnsupportedQueryPlanError("Operand must have name, value, or be an expression");
}

/**
 * `string(column)` over a string column and `double(column)` over a number column convert nothing:
 * the column itself, except that the cast of a null VALUE is an error. The reference is resolved
 * as one whose NULL is missing, so no comparison against it can select a NULL row.
 */
function resolveIdentityCast(
  expression: OperatorOperand,
  context: TranslationContext
): ResolvedOperand | undefined {
  const target = lookup(IDENTITY_CASTS, expression.operator);
  const [operand] = expression.operands;

  if (
    target === undefined ||
    expression.operands.length !== 1 ||
    operand === undefined ||
    !isNamedOperand(operand)
  ) {
    return undefined;
  }

  const fieldRef = resolveFieldReference(operand.name, context);

  if (fieldRef.valueType !== target) return undefined;

  return { ...fieldRef, nullAttributeRepresentation: "omitted" };
}

const IDENTITY_CASTS = { string: "string", double: "number" } satisfies Record<string, string>;

function resolveTimestampOperand(
  expression: OperatorOperand,
  context: TranslationContext,
  allowSubMillisecond: boolean
): ResolvedOperand {
  if (expression.operands.length !== 1) {
    throw new UnsupportedQueryPlanError("timestamp() requires exactly one operand");
  }

  const operand = assertDefined(
    expression.operands[0],
    "timestamp() requires an operand"
  );

  if (isNamedOperand(operand)) {
    const fieldRef = resolveFieldReference(operand.name, context);

    if (fieldRef.valueType !== "dateTime") {
      throw new UnsupportedQueryPlanError(
        `timestamp() field ${operand.name} must be mapped with valueType: \"dateTime\"`
      );
    }

    return { ...fieldRef, timestampWrapped: true };
  }

  if (!isValueOperand(operand) || !isString(operand.value)) {
    throw new UnsupportedQueryPlanError("timestamp() requires a field reference or RFC 3339 string");
  }

  if (!allowSubMillisecond) {
    return { value: normalizeRfc3339Milliseconds(operand.value) };
  }

  const { iso, subMillisecond } = parseRfc3339Instant(operand.value);

  return subMillisecond ? { value: iso, subMillisecond } : { value: iso };
}

/** The value of arithmetic over two constant operands, or null when it cannot be folded. */
export function tryFoldValueExpression(
  expr: OperatorOperand,
  context: TranslationContext
): Value | null {
  if (!ARITHMETIC_OPERATORS.has(expr.operator)) return null;
  const leftOp = expr.operands[0];
  const rightOp = expr.operands[1];

  if (!leftOp || !rightOp) return null;

  const left = resolveOperand(leftOp, context);

  if (!isResolvedValue(left)) return null;
  const right = resolveOperand(rightOp, context);

  if (!isResolvedValue(right)) return null;

  try {
    return foldArithmetic(expr.operator, left.value, right.value);
  } catch {
    return null;
  }
}
