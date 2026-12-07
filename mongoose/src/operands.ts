import type {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
} from "@cerbos/core";

import { UnsupportedQueryPlanError } from "./errors";
import type { MongoValue } from "./expression";
import { PLANNER_OPERATORS } from "./planner-operators";

export const isExpression = (e: PlanExpressionOperand): e is PlanExpression =>
  "operator" in e;

export const isValue = (e: PlanExpressionOperand): e is PlanExpressionValue =>
  "value" in e;

export const isVariable = (
  e: PlanExpressionOperand,
): e is PlanExpressionVariable => "name" in e;

export const getOperandAt = (
  operands: PlanExpressionOperand[],
  index: number,
  errorMessage: string,
): PlanExpressionOperand => {
  const operand = operands[index];

  if (!operand) {
    throw new UnsupportedQueryPlanError(errorMessage);
  }

  return operand;
};

/** Every variable name referenced anywhere below `operand`, in plan order. */
export const collectVariableNames = (
  operand: PlanExpressionOperand,
): string[] => {
  if (isVariable(operand)) {
    return [operand.name];
  }

  if (isExpression(operand)) {
    return operand.operands.flatMap(collectVariableNames);
  }

  return [];
};

const MACROS = new Set(["exists", "exists_one", "all", "filter", "map"]);

/**
 * The variables CEL reads whatever the document holds: a ternary's branches are skipped, since
 * only the selected one is evaluated, and with `skipLogic` so are the operands of `&&` and `||`.
 * With `skipBodies`, a macro's body is skipped too: it is not evaluated over an empty list.
 */
export const strictVariableNames = (
  operand: PlanExpressionOperand,
  skipLogic: boolean,
  skipBodies = false,
): string[] => {
  if (isVariable(operand)) return [operand.name];

  if (!isExpression(operand)) return [];

  if (skipLogic && (operand.operator === "and" || operand.operator === "or")) return [];

  const read =
    operand.operator === "if" || (skipBodies && MACROS.has(operand.operator))
      ? operand.operands.slice(0, 1)
      : operand.operands;

  return read.flatMap((child) => strictVariableNames(child, skipLogic, skipBodies));
};

/**
 * Whether a comparison operand carries a plan-level `null` — directly, or as an element of an
 * `in` list. This is the null-representation guard's own predicate rather than a reuse of
 * `requireExists`: the two happen to coincide today, but `requireExists` means "the field must be
 * present", and a future caller setting it for that reason alone must not trip the null rejection.
 */
export const carriesNullOperand = (value: MongoValue): boolean =>
  value === null || (Array.isArray(value) && value.includes(null));

export const assertPlannerOperators = (operand: PlanExpressionOperand): void => {
  if (!isExpression(operand)) return;

  if (!PLANNER_OPERATORS.has(operand.operator)) {
    throw new UnsupportedQueryPlanError(`Unsupported operator: ${operand.operator}`);
  }

  operand.operands.forEach(assertPlannerOperators);
};
