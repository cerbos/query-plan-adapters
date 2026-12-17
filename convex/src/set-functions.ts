// hasAll, hasAny, hasOnly and hasExactly (CEL list extensions, Cerbos 0.58) rewritten into the
// hasIntersection and isSubset calls the translator already lowers. Each rewrite is exact in CEL,
// errors included; a call without exactly one literal list operand is left for the translator to
// refuse.

import type { PlanExpression, PlanExpressionOperand } from "@cerbos/core";

const call = (operator: string, operands: PlanExpressionOperand[]): PlanExpression => ({
  operator,
  operands,
});

const isLiteralList = (operand: PlanExpressionOperand): boolean =>
  "value" in operand && Array.isArray(operand.value);

export function rewriteSetFunctions(expr: PlanExpressionOperand): PlanExpressionOperand {
  if (!("operator" in expr)) return expr;

  const operands = expr.operands.map(rewriteSetFunctions);
  const [first, second] = operands;

  // The post-filter can test either subset direction directly, even for an empty list.
  // Expanding hasAll into one intersection per literal would re-evaluate the list each time.
  if (operands.length === 2 && first && second && isLiteralList(first) !== isLiteralList(second)) {
    switch (expr.operator) {
      case "hasAny":
        return call("hasIntersection", operands);
      case "hasAll":
        return call("isSubset", [second, first]);
      case "hasOnly":
        return call("isSubset", operands);
      case "hasExactly":
        return call("and", [call("isSubset", [second, first]), call("isSubset", operands)]);
    }
  }

  return call(expr.operator, operands);
}
