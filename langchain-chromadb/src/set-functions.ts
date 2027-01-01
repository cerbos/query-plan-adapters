// hasAll, hasAny, hasOnly and hasExactly (CEL list extensions, Cerbos 0.58) rewritten into the
// hasIntersection and isSubset calls the translator already lowers, and the deprecated
// has_intersection spelling into hasIntersection. Each rewrite is exact in CEL, errors included.

import type { PlanExpression, PlanExpressionOperand, Value } from "@cerbos/core";

const call = (operator: string, operands: PlanExpressionOperand[]): PlanExpression => ({
  operator,
  operands,
});

const literalValues = (operand: PlanExpressionOperand): Value[] | undefined =>
  "value" in operand && Array.isArray(operand.value) ? operand.value : undefined;

export function rewriteSetFunctions(expr: PlanExpressionOperand): PlanExpressionOperand {
  if (!("operator" in expr)) return expr;

  const operands = expr.operands.map(rewriteSetFunctions);

  return setFunction(expr.operator, operands) ?? call(expr.operator, operands);
}

function setFunction(
  called: string,
  operands: PlanExpressionOperand[],
): PlanExpressionOperand | undefined {
  const [first, second] = operands;

  if (operands.length !== 2 || !first || !second) return undefined;

  // The symmetric calls put a lone literal second, where a `Where` clause wants it.
  const [list, other] =
    literalValues(first) !== undefined && literalValues(second) === undefined
      ? [second, first]
      : [first, second];

  switch (called) {
    case "has_intersection":
      return call("hasIntersection", operands);
    case "hasAny":
      return call("hasIntersection", [list, other]);
    case "hasAll":
      return subset(second, first);
    case "hasOnly":
      return subset(first, second);
    case "hasExactly":
      return call("and", [subset(other, list), subset(list, other)]);
    default:
      return undefined;
  }
}

/** Whether `of` holds every element of `elements`: one membership test per literal element, which a `Where` clause can hold. */
function subset(elements: PlanExpressionOperand, of: PlanExpressionOperand): PlanExpressionOperand {
  const values = literalValues(elements);

  if (values === undefined) return call("isSubset", [elements, of]);

  const intersects = (value: Value[]): PlanExpression => call("hasIntersection", [of, { value }]);

  if (values.length === 0) return call("not", [intersects([])]);

  const tests = values.map((value) => intersects([value]));
  const [only] = tests;

  return tests.length === 1 && only ? only : call("and", tests);
}
