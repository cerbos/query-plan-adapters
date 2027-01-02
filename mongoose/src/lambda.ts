import type {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  Value,
} from "@cerbos/core";

import { UnsupportedQueryPlanError } from "./errors";
import type { MongooseFilter } from "./index";
import { getOperandAt, isExpression, isVariable } from "./operands";
import { isObject } from "./narrowing";

// Operators whose second operand is a lambda that binds an iteration variable.
export const LAMBDA_BINDING_OPERATORS = new Set([
  "exists",
  "exists_one",
  "all",
  "filter",
  "map",
  "except",
]);

/**
 * Substitute a lambda iteration variable with a concrete collection element
 * inside a lambda body. A bare reference to the variable becomes the element
 * itself; a `variable.path.to.field` reference drills into the element. A
 * nested collection macro whose lambda rebinds the same variable name shadows
 * the outer variable, so substitution only descends into its collection
 * operand.
 */
export const substituteLambdaVariable = (
  operand: PlanExpressionOperand,
  variableName: string,
  element: Value,
): PlanExpressionOperand => {
  if (isVariable(operand)) {
    if (operand.name === variableName) {
      return { value: element };
    }

    return operand.name.startsWith(`${variableName}.`)
      ? { value: elementField(element, operand.name, variableName) }
      : operand;
  }

  if (!isExpression(operand)) return operand;

  const [nestedCollection, nestedLambda] = operand.operands;

  // A nested lambda that rebinds our variable shadows it: substitute only in the collection operand.
  if (nestedCollection !== undefined && nestedLambda !== undefined && rebinds(operand, variableName)) {
    return {
      operator: operand.operator,
      operands: [substituteLambdaVariable(nestedCollection, variableName, element), nestedLambda],
    };
  }

  return {
    operator: operand.operator,
    operands: operand.operands.map((o) =>
      substituteLambdaVariable(o, variableName, element),
    ),
  };
};

/** The field of `element` that `reference`, a `variable.path.to.field`, drills into. */
const elementField = (element: Value, reference: string, variableName: string): Value => {
  let current: Value = element;

  for (const segment of reference.slice(variableName.length + 1).split(".")) {
    const next = isObject(current) && !Array.isArray(current) && segment in current ? current[segment] : undefined;

    if (next === undefined) {
      throw new UnsupportedQueryPlanError(
        `Cannot resolve "${reference}": collection element has no field "${segment}"`,
      );
    }

    current = next;
  }

  return current;
};

/** Whether `macro` is a collection macro whose lambda binds `variableName` itself. */
const rebinds = (macro: PlanExpression, variableName: string): boolean => {
  const lambda = macro.operands[1];

  if (
    !LAMBDA_BINDING_OPERATORS.has(macro.operator) ||
    macro.operands.length !== 2 ||
    lambda === undefined ||
    !isExpression(lambda) ||
    lambda.operator !== "lambda"
  ) {
    return false;
  }

  const variable = lambda.operands[1];

  return variable !== undefined && isVariable(variable) && variable.name === variableName;
};

/**
 * Fold a collection macro whose collection operand is a literal value list.
 *
 * The planner emits this shape when a known-value collection (typically a
 * folded principal attribute) has more than 10 elements — at 10 or fewer it
 * unrolls `exists`/`all` into an or/and chain itself (cerbos/cerbos#2570,
 * cerbos/cerbos#2817; `maxItems = 10` in the planner's struct matcher). Apply
 * the same fold here so the translated filter does not depend on which side of
 * that threshold the collection lands: substitute each element into the lambda
 * body and combine the per-element filters with `$or` (`exists`) or `$and`
 * (`all`).
 *
 * A literal collection has no relation to `$elemMatch` against, so this is the
 * only translation available — and the only one needed, since every element is
 * already known at plan time.
 */
export const foldLiteralCollection = (
  operator: "exists" | "all" | "exists_one",
  collection: PlanExpressionValue,
  lambda: PlanExpressionOperand,
  translate: (body: PlanExpressionOperand) => MongooseFilter,
): MongooseFilter => {
  const elements = collection.value;

  if (!Array.isArray(elements)) {
    throw new UnsupportedQueryPlanError(
      `${operator} over a literal collection requires a list value`,
    );
  }

  if (!isExpression(lambda) || lambda.operator !== "lambda") {
    throw new UnsupportedQueryPlanError(
      `Second operand of ${operator} must be a lambda expression`,
    );
  }

  if (lambda.operands.length !== 2) {
    throw new UnsupportedQueryPlanError(
      `${operator} over a literal collection supports single-variable lambdas only`,
    );
  }

  const body = getOperandAt(
    lambda.operands,
    0,
    "Lambda expression must provide a condition",
  );

  const variable = getOperandAt(
    lambda.operands,
    1,
    "Lambda variable must have a name",
  );

  if (!isVariable(variable)) {
    throw new UnsupportedQueryPlanError("Lambda variable must have a name");
  }

  if (elements.length === 0) {
    // CEL identity semantics over an empty collection: exists() matches
    // nothing, all() matches everything. MongoDB rejects an empty `$or`/`$and`,
    // so state the constant directly.
    return { $expr: operator === "all" };
  }

  // `translate` carries the enclosing collection scope through unchanged: a fold
  // nested inside another macro's lambda must keep rejecting outer-document
  // references exactly as the equivalent or/and chain would.
  const bodies = elements.map((element) =>
    substituteLambdaVariable(body, variable.name, element),
  );

  if (operator === "exists_one") {
    // "Exactly one element matches" is "some element matches and every other does not",
    // duplicates included. An element whose body errors makes CEL's count an error, and each
    // disjunct reads every body once, under one polarity or the other, so the negation's guards
    // deny that document in all of them.
    const filters = bodies.map((positive, index) => {
      const others = bodies
        .filter((_, otherIndex) => otherIndex !== index)
        .map((negative) => translate({ operator: "not", operands: [negative] }));

      return others.length === 0
        ? translate(positive)
        : { $and: [translate(positive), ...others] };
    });

    return filters.length === 1 ? filters[0]! : { $or: filters };
  }

  const filters = bodies.map(translate);

  return operator === "exists" ? { $or: filters } : { $and: filters };
};
