// The plan's spellings the translator does not read, rewritten into the ones it lowers: hasAll,
// hasAny, hasOnly and hasExactly (CEL list extensions, Cerbos 0.58) as hasIntersection and isSubset
// calls, the deprecated has_intersection as hasIntersection, and dyn(x), which only defers CEL's
// type check, as x. Each rewrite is exact in CEL, errors included; a set function over two literal
// lists is left for the translator to refuse.

import type { PlanExpression, PlanExpressionOperand, Value } from "@cerbos/core";

const SET_FUNCTIONS = new Set(["hasAll", "hasAny", "hasOnly", "hasExactly"]);

/** `literal.hasAll(list)` is `list.hasOnly(literal)`, and the reverse. */
const FLIPPED = new Map([
  ["hasAll", "hasOnly"],
  ["hasOnly", "hasAll"],
]);

const call = (operator: string, operands: PlanExpressionOperand[]): PlanExpression => ({
  operator,
  operands,
});

const literalValues = (operand: PlanExpressionOperand): Value[] | undefined =>
  "value" in operand && Array.isArray(operand.value) ? operand.value : undefined;

export function rewriteSetFunctions(expr: PlanExpressionOperand): PlanExpressionOperand {
  if (!("operator" in expr)) return expr;

  const operands = expr.operands.map(rewriteSetFunctions);
  const [first, second] = operands;

  if (expr.operator === "dyn" && operands.length === 1 && first) return first;

  if (expr.operator === "has_intersection") return call("hasIntersection", operands);

  if (!SET_FUNCTIONS.has(expr.operator) || operands.length !== 2 || !first || !second) {
    return call(expr.operator, operands);
  }

  return setFunction(expr.operator, first, second) ?? call(expr.operator, operands);
}

function setFunction(
  called: string,
  first: PlanExpressionOperand,
  second: PlanExpressionOperand,
): PlanExpressionOperand | undefined {
  const firstValues = literalValues(first);
  const secondValues = literalValues(second);

  // A constant that is not a list has no overload, and two constants fold in the planner.
  if ((firstValues === undefined) === (secondValues === undefined)) {
    return "value" in first || "value" in second ? undefined : listFunction(called, first, second);
  }

  const flipped = firstValues !== undefined;
  const list = flipped ? second : first;
  const literal = flipped ? first : second;
  const values = firstValues ?? secondValues ?? [];
  const subset = (): PlanExpression => call("isSubset", [list, literal]);

  switch (flipped ? (FLIPPED.get(called) ?? called) : called) {
    case "hasAny":
      return call("hasIntersection", [list, literal]);
    case "hasAll":
      return containsAll(list, values);
    case "hasOnly":
      return subset();
    default:
      return call("and", [containsAll(list, values), subset()]);
  }
}

/** A set function over two lists neither of which is a constant, as the set relation it names. */
function listFunction(
  called: string,
  first: PlanExpressionOperand,
  second: PlanExpressionOperand,
): PlanExpression {
  const within = call("isSubset", [first, second]);
  const covers = call("isSubset", [second, first]);

  switch (called) {
    case "hasAny":
      return call("hasIntersection", [first, second]);
    case "hasAll":
      return covers;
    case "hasOnly":
      return within;
    default:
      return call("and", [within, covers]);
  }
}

function containsAll(list: PlanExpressionOperand, values: Value[]): PlanExpressionOperand {
  const intersects = (value: Value[]): PlanExpression =>
    call("hasIntersection", [list, { value }]);

  if (values.length === 0) return call("not", [intersects([])]);

  const tests = values.map((value) => intersects([value]));
  const [only] = tests;

  return tests.length === 1 && only ? only : call("and", tests);
}
