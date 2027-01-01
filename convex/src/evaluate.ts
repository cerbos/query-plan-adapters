import type {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
} from "@cerbos/core";

import { UnsupportedQueryPlanError } from "./errors";
import {
  CelDuration,
  EVALUATION_ERROR,
  asBoolean,
  checkedDuration,
  checkedTimestamp,
  compareValues,
  convertToDouble,
  convertToInt,
  convertToString,
  getNestedValue,
  intArithmetic,
  isEvaluationError,
  Hierarchy,
  hierarchiesOverlap,
  isRecord,
  isStrictAncestor,
  listMembership,
  parseCelDuration,
  parseRfc3339Timestamp,
  splitHierarchy,
  timeSince,
  utcYear,
  valuesEqual,
} from "./cel";
import type { ArithmeticOperator } from "./cel";
import type { Mapper } from "./index";
import {
  isComparisonOperator,
  isExpression,
  isValue,
  isVariable,
  operandAt,
  resolveField,
} from "./operands";
import { compileRe2 } from "./regex";
import { isBigint, isNumber, isString, lookup, triple } from "./narrowing";
import type { CelMap, CelValue, EvaluationError } from "./cel";

/**
 * The adapter's own CEL evaluator: the post-filter that answers, one document at a time, every
 * part of a plan Convex's filter engine cannot.
 *
 * `OPERATORS` is the whole operator roster. An operator is known to the adapter exactly when it
 * has an entry here — structural validation refuses any other — so adding one is adding an entry:
 * how it evaluates, and, when a plan can carry a form of it the evaluator cannot answer faithfully,
 * the translation-time check that refuses that form before a filter exists.
 */

type Bindings = CelMap;

interface Scope {
  doc: CelMap;
  mapper: Mapper;
  /** Lambda variables in scope, by name. */
  bindings: Bindings;
  /**
   * Whether a stored `null` reads as a missing attribute: the `"omitted"` convention, under which
   * the caller sends no attribute for a NULL field and CEL raises a missing-attribute error.
   */
  nullIsMissing: boolean;
}

interface Call {
  operator: string;
  operands: PlanExpressionOperand[];
  scope: Scope;
}

interface Operator {
  evaluate: (call: Call) => CelValue;
  /** Throws for a node of this operator that has no faithful translation. */
  validate?: (expression: PlanExpression) => void;
}

/** Evaluates `operand` against one document. */
export const evaluate = (
  operand: PlanExpressionOperand,
  scope: Scope,
): CelValue => {
  if (isValue(operand)) return operand.value;

  if (isVariable(operand)) return lookUp(operand.name, scope);

  const { operator, operands } = expressionOf(operand);

  return operatorOf(operator).evaluate({ operator, operands, scope });
};

/**
 * A lambda variable (or a path through one) first, then the mapped document field. A bare lambda
 * variable is a list element, which a caller cannot omit, so only a path reads a null as missing.
 */
const lookUp = (name: string, scope: Scope): CelValue => {
  const { doc, mapper, bindings } = scope;
  const dotIdx = name.indexOf(".");

  if (dotIdx !== -1) {
    const root = name.substring(0, dotIdx);

    if (root in bindings) {
      return readPath(
        getNestedValue(bindings[root], name.substring(dotIdx + 1)),
        scope,
      );
    }
  }

  if (name in bindings) return bindings[name];

  return readPath(getNestedValue(doc, resolveField(name, mapper)), scope);
};

/**
 * `has(name)`: the key at the end of the path is present, resolving the path as `lookUp` does. A
 * stored null is absent under the omitted convention, where the caller sends no attribute for it.
 */
const hasPath = (name: string, scope: Scope): CelValue => {
  const { doc, mapper, bindings, nullIsMissing } = scope;
  const dotIdx = name.indexOf(".");
  const root = dotIdx === -1 ? name : name.substring(0, dotIdx);

  const [base, path]: [CelValue, string] =
    dotIdx !== -1 && root in bindings
      ? [bindings[root], name.substring(dotIdx + 1)]
      : [doc, resolveField(name, mapper)];

  const parts = path.split(".");
  const key = parts.pop()!;
  const parent = parts.length === 0 ? base : getNestedValue(base, parts.join("."));

  if (!isRecord(parent)) return EVALUATION_ERROR;

  if (!Object.prototype.hasOwnProperty.call(parent, key)) return false;
  const value = parent[key];

  return value !== undefined && !(nullIsMissing && value === null);
};

const readPath = (value: CelValue, { nullIsMissing }: Scope): CelValue =>
  nullIsMissing && value === null ? EVALUATION_ERROR : value;

/** Evaluates the operand at `index`, failing with `"<operator> <role>"` when it is missing. */
const arg = (call: Call, index: number, role: string): CelValue =>
  evaluate(
    operandAt(call.operands, index, `${call.operator} ${role}`),
    call.scope,
  );

// -- operator families ---------------------------------------------------------------------------

/** CEL's commutative `&&` / `||`: a deciding operand wins over an error in any position. */
const junction =
  (decisive: boolean) =>
  ({ operands, scope }: Call): CelValue => {
    let sawError = false;

    for (const operand of operands) {
      const value = asBoolean(evaluate(operand, scope));

      if (value === decisive) return decisive;

      if (isEvaluationError(value)) sawError = true;
    }

    return sawError ? EVALUATION_ERROR : !decisive;
  };

const comparison = (call: Call): CelValue =>
  isComparisonOperator(call.operator)
    ? compareValues(
        call.operator,
        arg(call, 0, "left operand"),
        arg(call, 1, "right operand"),
      )
    : EVALUATION_ERROR;

const stringTest =
  (argumentRole: string, test: (receiver: string, arg: string) => boolean) =>
  (call: Call): CelValue => {
    const receiver = arg(call, 0, "receiver");
    const argument = arg(call, 1, argumentRole);

    return isString(receiver) && isString(argument)
      ? test(receiver, argument)
      : EVALUATION_ERROR;
  };

const looksLikeLambdaVariable = (
  operand: PlanExpressionOperand,
): operand is PlanExpressionVariable =>
  isVariable(operand) && !operand.name.includes(".");

type LambdaComponents = { body: PlanExpressionOperand; variables: PlanExpressionVariable[] };

/**
 * A lambda's body and its variables. With one variable the planner does not fix the order of the
 * two operands: the variable is the bare name. CEL's two-variable comprehensions (`exists(i, v,
 * ...)`, `all(k, v, ...)`) arrive as `lambda(body, first, second)`, the planner appending the
 * variables after the body in declaration order — the index or key first, the element or value
 * second.
 */
export const lambdaComponents = (
  lambda: PlanExpressionOperand,
): LambdaComponents => {
  if (!isExpression(lambda) || lambda.operator !== "lambda") {
    throw new UnsupportedQueryPlanError("Expected a lambda operand");
  }

  if (lambda.operands.length === 3) {
    const [body, first, second] = triple(lambda.operands);

    if (looksLikeLambdaVariable(first) && looksLikeLambdaVariable(second)) {
      return { body, variables: [first, second] };
    }

    throw new UnsupportedQueryPlanError(
      "A two-variable lambda requires its body followed by two variable operands",
    );
  }

  if (lambda.operands.length !== 2) {
    throw new UnsupportedQueryPlanError(
      "Lambda requires a body and one or two variables",
    );
  }

  const first = operandAt(lambda.operands, 0, "Lambda body is required");
  const second = operandAt(lambda.operands, 1, "Lambda variable is required");

  if (looksLikeLambdaVariable(second)) {
    return { body: first, variables: [second] };
  }

  if (looksLikeLambdaVariable(first)) {
    return { body: second, variables: [first] };
  }

  throw new UnsupportedQueryPlanError("Lambda requires a variable operand");
};

/**
 * Translation-time check of a macro's lambda: well formed, and with as many variables as the macro
 * binds. `exists`, `exists_one` and `all` take one or two; `filter` and `map` one.
 */
const validateMacro =
  (maxVariables: 1 | 2) =>
  ({ operator, operands }: PlanExpression): void => {
    const { variables } = lambdaComponents(
      operandAt(operands, 1, `${operator} lambda`),
    );

    if (variables.length > maxVariables) {
      throw new UnsupportedQueryPlanError(
        `${operator} binds one variable, and the plan's lambda declares ${variables.length}`,
      );
    }
  };

type Lambda = {
  arity: number;
  body: (first: CelValue, second?: CelValue) => CelValue;
};

/**
 * The macro's lambda (its second operand) as a function of one collection item: the element, or
 * for two variables the (index, element) or (key, value) pair.
 */
const lambdaOf = (
  call: Call,
): Lambda => {
  const { body, variables } = lambdaComponents(
    operandAt(call.operands, 1, `${call.operator} lambda`),
  );

  const { scope } = call;

  return {
    arity: variables.length,
    body: (first, second) => {
      const bindings: Bindings = { ...scope.bindings };
      const [firstVariable, secondVariable] = variables;
      bindings[firstVariable!.name] = first;

      if (secondVariable) bindings[secondVariable.name] = second;

      return evaluate(body, { ...scope, bindings });
    },
  };
};

/**
 * The (first, second) pairs a two-variable comprehension binds: a list's (index, element) pairs,
 * or a map's (key, value) pairs.
 */
const comprehensionPairs = (
  collection: CelValue,
): [CelValue, CelValue][] | undefined => {
  if (Array.isArray(collection)) {
    return collection.map((element, index) => [index, element]);
  }

  if (isRecord(collection)) return Object.entries(collection);

  return undefined;
};

/** What a macro ranges over: a list's elements, or a map's keys. */
const macroItems = (collection: CelValue): CelValue[] | undefined => {
  if (Array.isArray(collection)) return collection;

  if (isRecord(collection)) return Object.keys(collection);

  return undefined;
};

/** `exists`, `exists_one` and `all`, with CEL's error absorption across elements. */
const quantifier = (call: Call): CelValue => {
  const { arity, body } = lambdaOf(call);
  const target = arg(call, 0, "collection");

  const items: CelValue[][] | undefined =
    arity === 2
      ? comprehensionPairs(target)
      : macroItems(target)?.map((item) => [item]);

  if (items === undefined) return EVALUATION_ERROR;
  let trueCount = 0;
  let sawError = false;

  for (const item of items) {
    const value = asBoolean(body(item[0], item[1]));

    if (value === true) {
      trueCount += 1;

      if (call.operator === "exists") return true;
    } else if (value === false && call.operator === "all") {
      return false;
    } else if (isEvaluationError(value)) {
      sawError = true;
    }
  }

  if (sawError) return EVALUATION_ERROR;

  if (call.operator === "exists") return false;

  if (call.operator === "exists_one") return trueCount === 1;

  return true;
};

/**
 * `filter` and `map`: the list of what `emit` gives for each item and its lambda result, in order.
 * An error for any item is the macro's.
 */
const listMacro =
  (emit: (item: CelValue, result: CelValue) => CelValue[] | EvaluationError) =>
  (call: Call): CelValue => {
    const collection = macroItems(arg(call, 0, "collection"));

    if (collection === undefined) return EVALUATION_ERROR;
    const { body } = lambdaOf(call);
    const list: CelValue[] = [];

    for (const item of collection) {
      const emitted = emit(item, body(item));

      if (isEvaluationError(emitted)) return EVALUATION_ERROR;
      list.push(...emitted);
    }

    return list;
  };

// IEEE-754 keeps the sign of a zero, so `n / -0.0` is the OPPOSITE infinity from `n / 0.0`.
// The planner does ship the sign — the wire operand for -0.0 is `-0` — but a plan reaching a
// Convex function is JSON-encoded on the way in, and `JSON.stringify(-0)` is `"0"`, so the sign
// bit is already gone by the time the adapter sees it. Guessing returns rows the PDP denies, so
// fail closed instead (cerbos/query-plan-adapters#312). A zero numerator is unaffected: 0/0 is
// NaN under either sign.
const INDETERMINATE_ZERO_DIVISOR_MESSAGE =
  "division by a constant zero whose sign is indeterminate: a query plan is " +
  "JSON-encoded on its way into a Convex function and JSON has no -0, so the " +
  "adapter cannot tell +Infinity from -Infinity";

const arithmetic = (call: Call): CelValue => {
  const { operator } = call;

  if (
    (operator === "add" || operator === "sub") &&
    call.operands.some((operand) => temporalKindOf(operand) !== undefined)
  ) {
    return temporalArithmetic(call);
  }

  const left = arg(call, 0, "left");
  const right = arg(call, 1, "right");
  // A ternary operand has the type of the branch this document selects.
  const operands = call.operands.map((operand) => selectedBranch(operand, call.scope));

  // Over two int operands CEL does int arithmetic: `int(3) / 2` truncates to 1, where JavaScript
  // divides to 1.5. The plan carries no numeric type, so the mode is chosen from the expression.
  if (isIntExpression({ operator, operands })) {
    // SAFETY: OPERATORS dispatches only the arithmetic operators here.
    return intArithmetic(operator as ArithmeticOperator, left, right);
  }

  // CEL has no overload mixing int and double, so `int(x) + R.attr.aDouble` is an error, where
  // JavaScript adds the two numbers and a negation would turn the sum into a grant.
  if (
    operands.some(isIntExpression) &&
    operands.some((operand) => isDoubleOperand(operand, call.scope))
  ) {
    return EVALUATION_ERROR;
  }

  if (isNumber(left) && isNumber(right)) return doubleArithmetic(call, left, right);

  // CEL overloads `+` on strings and on lists, and only `+`: `sub`/`mult`/`div`/`mod` over either
  // stay a CEL error (cerbos/query-plan-adapters#376).
  if (operator !== "add") return EVALUATION_ERROR;

  if (isString(left) && isString(right)) return left + right;

  return Array.isArray(left) && Array.isArray(right)
    ? [...left, ...right]
    : EVALUATION_ERROR;
};

const doubleArithmetic = (call: Call, left: number, right: number): CelValue => {
  switch (call.operator) {
    case "add":
      return left + right;
    case "sub":
      return left - right;
    case "mult":
      return left * right;
    case "div":
      if (right === 0 && left !== 0 && !hasKnownZeroSign(call)) {
        throw new UnsupportedQueryPlanError(INDETERMINATE_ZERO_DIVISOR_MESSAGE);
      }

      return left / right;
    default:
      return modulo(call, left, right);
  }
};

type TemporalKind = "timestamp" | "duration";

/**
 * Whether the operand is certainly a CEL timestamp or duration, read from the expression: a
 * timestamp is held as a bigint of nanoseconds, which an int beyond the safe range also is, so the
 * type comes from the node that produced the value — `timestamp()`, `duration()`, `timeSince()`,
 * and `+`/`-` over those with the overloads CEL defines — never from the value.
 */
const temporalKindOf = (
  operand: PlanExpressionOperand,
): TemporalKind | undefined => {
  if (!isExpression(operand)) return undefined;

  switch (operand.operator) {
    case "timestamp":
      return "timestamp";
    case "duration":
    case "timeSince":
      return "duration";
    case "add":
    case "sub": {
      const [left, right] = operand.operands;

      if (left === undefined || right === undefined) return undefined;

      return temporalResultKind(
        operand.operator,
        temporalKindOf(left),
        temporalKindOf(right),
      );
    }

    default:
      return undefined;
  }
};

/** The kind CEL's `+`/`-` overloads give two temporal operands; undefined where none exists. */
const temporalResultKind = (
  operator: string,
  left: TemporalKind | undefined,
  right: TemporalKind | undefined,
): TemporalKind | undefined => {
  if (left === "duration" && right === "duration") return "duration";

  if (left === "timestamp" && right === "duration") return "timestamp";

  if (operator === "add" && left === "duration" && right === "timestamp") {
    return "timestamp";
  }

  if (operator === "sub" && left === "timestamp" && right === "timestamp") {
    return "duration";
  }

  return undefined;
};

/**
 * `+`/`-` with a timestamp or duration operand: timestamp ± duration, duration ± duration, and
 * timestamp - timestamp. An overflow, a result outside CEL's timestamp range, and any pairing CEL
 * has no overload for (a duration beside a number or a string attribute) are errors.
 */
const temporalArithmetic = (call: Call): CelValue => {
  const [leftOperand, rightOperand] = call.operands;

  const kind = temporalResultKind(
    call.operator,
    leftOperand && temporalKindOf(leftOperand),
    rightOperand && temporalKindOf(rightOperand),
  );

  const left = arg(call, 0, "left");
  const right = arg(call, 1, "right");

  if (kind === undefined) return EVALUATION_ERROR;

  const nanosOf = (value: CelValue): bigint | undefined =>
    value instanceof CelDuration
      ? value.nanos
      : isBigint(value)
        ? value
        : undefined;

  const a = nanosOf(left);
  const b = nanosOf(right);

  if (a === undefined || b === undefined) return EVALUATION_ERROR;
  const nanos = call.operator === "add" ? a + b : a - b;

  return kind === "timestamp"
    ? checkedTimestamp(nanos)
    : checkedDuration(nanos);
};

/**
 * Whether a zero the operand evaluates to carries the sign CEL computed. Convex preserves the sign
 * of a stored float64 and JavaScript's arithmetic is the IEEE arithmetic CEL's doubles use, so the
 * only zero whose sign is lost is a constant one: the plan passed through JSON, which has no -0.
 */
const keepsZeroSign = (
  operand: PlanExpressionOperand,
  isField: (variable: PlanExpressionVariable) => boolean,
): boolean => {
  if (isValue(operand)) return isNumber(operand.value) && operand.value !== 0;

  if (isVariable(operand)) return isField(operand);

  return (
    ["add", "sub", "mult", "div"].includes(operand.operator) &&
    operand.operands.every((inner) => keepsZeroSign(inner, isField))
  );
};

const hasKnownZeroSign = ({ operands: [, divisor], scope }: Call): boolean =>
  divisor !== undefined &&
  keepsZeroSign(divisor, (variable) => isDocumentField(variable, scope));

const isDocumentField = (
  operand: PlanExpressionOperand,
  scope: Scope,
): boolean => {
  if (!isVariable(operand)) return false;
  const root = operand.name.split(".")[0] ?? operand.name;

  return !(root in scope.bindings);
};

/**
 * Whether the operand is certainly not a CEL int, so that beside a certain int it is a
 * no-such-overload error: a document field (every number an attribute carries is a double, and
 * any other type is no number at all), a fractional constant, or `double()`.
 */
/** The branch a ternary selects for this document, through nested ternaries; else the operand. */
const selectedBranch = (
  operand: PlanExpressionOperand,
  scope: Scope,
): PlanExpressionOperand => {
  if (!isExpression(operand) || operand.operator !== "if") return operand;
  const [condition, whenTrue, whenFalse] = operand.operands;

  if (!condition || !whenTrue || !whenFalse) return operand;
  const selected = evaluate(condition, scope);

  if (selected === true) return selectedBranch(whenTrue, scope);

  if (selected === false) return selectedBranch(whenFalse, scope);

  return operand;
};

const isDoubleOperand = (
  operand: PlanExpressionOperand,
  scope: Scope,
): boolean => {
  if (isValue(operand)) {
    return (
      isNumber(operand.value) && !Number.isInteger(operand.value)
    );
  }

  if (isVariable(operand)) return isDocumentField(operand, scope);

  return isExpression(operand) && operand.operator === "double";
};

// CEL's `%` has int and uint overloads only. Every number an attribute carries is a double (a
// resource or principal attribute reaches the PDP as a protobuf Value), so a field read as either
// operand is a no-such-overload error on every row, and an int modulus by zero is an error too.
// JavaScript's `%` would answer both, and a negation would turn that answer into a grant.
const modulo = (call: Call, left: number, right: number): CelValue => {
  if (call.operands.some(isVariable) || right === 0) return EVALUATION_ERROR;

  return left % right;
};

/**
 * Whether the operand is certainly a CEL int: an integral constant (a policy literal: an int
 * literal against a statically typed int operand is the only spelling that type-checks), `int()`,
 * `size()`, int arithmetic over those, a ternary whose branches are all ints, or an element of a
 * constant list of integral numbers. A field read is certainly a double; anything else has a type
 * the plan does not carry.
 */
const isIntOperand = (operand: PlanExpressionOperand): boolean => {
  if (isValue(operand)) return Number.isInteger(operand.value);

  if (isTernary(operand)) return ternaryBranches(operand).every(isIntOperand);

  if (isExpression(operand) && operand.operator === "index") {
    const list = operand.operands[0];

    return (
      list !== undefined &&
      isValue(list) &&
      Array.isArray(list.value) &&
      list.value.every(Number.isInteger)
    );
  }

  return isIntExpression(operand);
};

const isTernary = (operand: PlanExpressionOperand): operand is PlanExpression =>
  isExpression(operand) && operand.operator === "if";

const ternaryBranches = ({
  operands,
}: PlanExpression): PlanExpressionOperand[] => operands.slice(1);

/**
 * Whether the operand is an expression whose result is certainly a CEL int: `int()`, `size()`, or
 * arithmetic over ints of which at least one is such an expression. Arithmetic over integral
 * constants alone is not: the planner keeps `0.0 / 0.0` unfolded beside `now()`, and ships it as
 * `0 / 0`.
 */
const isIntExpression = (operand: PlanExpressionOperand): boolean => {
  if (!isExpression(operand)) return false;

  switch (operand.operator) {
    case "int":
    case "size":
    case "getFullYear":
      return true;
    case "if":
      return (
        ternaryBranches(operand).every(isIntOperand) &&
        ternaryBranches(operand).some(isIntExpression)
      );
    case "add":
    case "sub":
    case "mult":
    case "div":
    case "mod":
      return (
        operand.operands.every(isIntOperand) &&
        operand.operands.some(isIntExpression)
      );
    default:
      return false;
  }
};

type NumericType = "int" | "double";

/**
 * The CEL numeric type the plan says the operand certainly has: `int` for a certain int (see
 * `isIntExpression`), `double` for `double()` or a fractional constant, and for a ternary whatever
 * one of its branches fixes, since CEL gives both branches one type. Undefined when the plan does
 * not say: a document field, or an integral constant, which the plan ships as a bare number
 * whether the policy wrote `1000000` or `1000000.0`.
 */
const numericTypeOf = (
  operand: PlanExpressionOperand,
): NumericType | undefined => {
  if (isValue(operand)) {
    return isNumber(operand.value) && !Number.isInteger(operand.value)
      ? "double"
      : undefined;
  }

  if (isIntExpression(operand)) return "int";

  if (!isExpression(operand)) return undefined;

  if (operand.operator === "double") return "double";

  if (operand.operator !== "if") return undefined;
  const [, whenTrue, whenFalse] = operand.operands;

  return (
    (whenTrue && numericTypeOf(whenTrue)) ??
    (whenFalse && numericTypeOf(whenFalse))
  );
};

/**
 * Whether `string()` over the operand could render an integral constant whose type the plan
 * dropped, where the int and double renderings differ ("1000000" and "1e+06"). `type` is the
 * type an enclosing ternary fixes for its branches.
 */
const rendersUntypedConstant = (
  operand: PlanExpressionOperand,
  type: NumericType | undefined,
): boolean => {
  if (isValue(operand)) {
    const { value } = operand;

    return (
      type === undefined &&
      isNumber(value) &&
      Number.isInteger(value) &&
      convertToString(value, true) !== convertToString(value, false)
    );
  }

  if (!isExpression(operand) || operand.operator !== "if") return false;
  const branchType = type ?? numericTypeOf(operand);

  return operand.operands
    .slice(1)
    .some((branch) => rendersUntypedConstant(branch, branchType));
};

const validateStringConversion = ({ operands }: PlanExpression): void => {
  const operand = operands[0];

  if (operand !== undefined && rendersUntypedConstant(operand, undefined)) {
    throw new UnsupportedQueryPlanError(
      "string() over an integral constant whose int or double type the plan does not carry: " +
        'CEL renders the int 1000000 as "1000000" and the double as "1e+06", and the plan ' +
        "ships both as the same bare number",
    );
  }
};

const isImpreciseInt = (value: PlanExpressionValue["value"]): boolean =>
  isNumber(value) && Number.isInteger(value) && Math.abs(value) >= 2 ** 53;

/**
 * The plan ships every number as a double, so past 2^53 it cannot say which int the policy wrote:
 * `9007199254740993` arrives as 2^53. Beside a certain int the literal is an int, and refused.
 */
const validateIntLiteralPrecision = ({ operands }: PlanExpression): void => {
  const imprecise = operands.some(
    (operand) =>
      isValue(operand) &&
      (isImpreciseInt(operand.value) || (Array.isArray(operand.value) && operand.value.some(isImpreciseInt))),
  );

  if (imprecise && operands.some(isIntExpression)) {
    throw new UnsupportedQueryPlanError(
      "an int literal at or past 2^53 beside an int: the plan carries it as a double, which " +
        "cannot say which int the policy wrote",
    );
  }
};

const validateModulo = (expression: PlanExpression): void => {
  validateIntLiteralPrecision(expression);
  const { operands } = expression;

  if (!operands.every((op) => isVariable(op) || isIntOperand(op))) {
    throw new UnsupportedQueryPlanError(
      "modulo requires int operands, and the plan does not carry the numeric type of this one: " +
        "CEL's % is a no-such-overload error on a double, which JavaScript's % would answer",
    );
  }
};

/**
 * Whether the plan says nothing about the operand's numeric type where it could still be a number:
 * a lambda binding, an index into a list, or a ternary with such a branch. Beside a certain int it
 * is int arithmetic if an int and an error if a double, and the post-filter cannot pick.
 */
const hasUntypedNumericType = (operand: PlanExpressionOperand): boolean => {
  if (isValue(operand) || isIntOperand(operand)) return false;

  if (isVariable(operand)) return !operand.name.startsWith("request.");

  if (!isExpression(operand)) return false;

  if (operand.operator === "double" || temporalKindOf(operand) !== undefined) {
    return false;
  }

  if (operand.operator === "if") {
    return ternaryBranches(operand).some(hasUntypedNumericType);
  }

  return ["add", "sub", "mult", "div", "mod"].includes(operand.operator)
    ? operand.operands.some(hasUntypedNumericType)
    : true;
};

const validateIntArithmetic = (expression: PlanExpression): void => {
  validateIntLiteralPrecision(expression);
  const { operands } = expression;

  if (operands.some(isIntExpression) && operands.some(hasUntypedNumericType)) {
    throw new UnsupportedQueryPlanError(
      "arithmetic between a certain int and an operand whose int or double type the plan does " +
        "not carry: CEL computes int arithmetic over two ints and errors over an int and a double",
    );
  }
};

// Reject at translation, not at post-filter evaluation: by the time the evaluator sees the zero
// the filter already exists, and the invariant is that an inexpressible shape must throw before
// its filter can be used. `arithmetic` keeps the same check as a backstop for zeros that are only
// computed at evaluation time.
const validateDivision = (expression: PlanExpression): void => {
  validateIntArithmetic(expression);
  const [numerator, denominator] = expression.operands;

  if (denominator === undefined) return;

  // A quotient as the denominator: computed, unless a zero in it could have lost its sign.
  if (
    isExpression(denominator) &&
    denominator.operator === "div" &&
    !isIntExpression(denominator) &&
    !keepsZeroSign(denominator, ({ name }) => name.startsWith("request."))
  ) {
    throw new UnsupportedQueryPlanError(
      "division by a quotient whose zero may have lost its sign: a query plan is JSON-encoded " +
        "on its way into a Convex function and JSON has no -0, so the adapter cannot tell " +
        "+Infinity from -Infinity",
    );
  }

  if (
    isValue(denominator) &&
    denominator.value === 0 &&
    !(numerator !== undefined && isValue(numerator) && numerator.value === 0)
  ) {
    throw new UnsupportedQueryPlanError(INDETERMINATE_ZERO_DIVISOR_MESSAGE);
  }
};

const hierarchyRelation = (call: Call): CelValue => {
  const left = arg(call, 0, "left");
  const right = arg(call, 1, "right");

  if (!(left instanceof Hierarchy) || !(right instanceof Hierarchy)) {
    return EVALUATION_ERROR;
  }

  switch (call.operator) {
    case "ancestorOf":
      return isStrictAncestor(left, right);
    case "descendentOf":
      return isStrictAncestor(right, left);
    default:
      return hierarchiesOverlap(left, right);
  }
};

/** Cerbos's list operations: both operands lists, or an error. */
const listOperation =
  (operation: (left: CelValue[], right: CelValue[]) => CelValue) =>
  (call: Call): CelValue => {
    const left = arg(call, 0, "left");
    const right = arg(call, 1, "right");

    return Array.isArray(left) && Array.isArray(right)
      ? operation(left, right)
      : EVALUATION_ERROR;
  };

const asciiFold =
  (letters: RegExp, fold: (letter: string) => string) =>
  (call: Call): CelValue => {
    const value = arg(call, 0, "operand");

    return isString(value) ? value.replace(letters, fold) : EVALUATION_ERROR;
  };

const hasIntersection = listOperation((left, right) => left.some(listMembership(right)));

const isSubset = (left: CelValue[], right: CelValue[]): boolean => left.every(listMembership(right));

/** A struct literal's entries: `set-field` nodes, each a constant string key and a value. */
const validateStruct = ({ operands }: PlanExpression): void => {
  for (const entry of operands) {
    if (
      !isExpression(entry) ||
      entry.operator !== "set-field" ||
      entry.operands.length !== 2 ||
      !isValue(entry.operands[0]!) ||
      !isString(entry.operands[0].value)
    ) {
      throw new UnsupportedQueryPlanError(
        "A map literal's entries must each be a set-field with a constant string key",
      );
    }
  }
};

// -- the roster ----------------------------------------------------------------------------------

const OPERATORS = {
  and: { evaluate: junction(false) },
  or: { evaluate: junction(true) },
  not: {
    evaluate: (call) => {
      const value = asBoolean(arg(call, 0, "operand"));

      return isEvaluationError(value) ? value : !value;
    },
  },

  eq: { evaluate: comparison, validate: validateIntLiteralPrecision },
  ne: { evaluate: comparison, validate: validateIntLiteralPrecision },
  lt: { evaluate: comparison, validate: validateIntLiteralPrecision },
  le: { evaluate: comparison, validate: validateIntLiteralPrecision },
  gt: { evaluate: comparison, validate: validateIntLiteralPrecision },
  ge: { evaluate: comparison, validate: validateIntLiteralPrecision },

  in: {
    evaluate: (call) => {
      const needle = arg(call, 0, "needle");
      const haystack = arg(call, 1, "haystack");

      if (isEvaluationError(needle) || isEvaluationError(haystack)) {
        return EVALUATION_ERROR;
      }

      // CEL's `in` over a map tests its keys. Only a map-valued attribute reaches here as a map:
      // the planner rewrites a map literal, or a principal map, into its key list first.
      if (Array.isArray(haystack)) return haystack.some((value) => valuesEqual(value, needle));

      if (isRecord(haystack)) {
        return isString(needle) && Object.prototype.propertyIsEnumerable.call(haystack, needle);
      }

      return EVALUATION_ERROR;
    },
    validate: validateIntLiteralPrecision,
  },

  contains: {
    evaluate: stringTest("needle", (receiver, needle) =>
      receiver.includes(needle),
    ),
  },
  startsWith: {
    evaluate: stringTest("prefix", (receiver, prefix) =>
      receiver.startsWith(prefix),
    ),
  },
  endsWith: {
    evaluate: stringTest("suffix", (receiver, suffix) =>
      receiver.endsWith(suffix),
    ),
  },
  // A pattern RE2 rejects, or one that is not a string, is a CEL error on every row.
  matches: {
    evaluate: (call) => {
      const receiver = arg(call, 0, "receiver");
      const pattern = arg(call, 1, "pattern");

      if (!isString(receiver) || !isString(pattern)) {
        return EVALUATION_ERROR;
      }

      return compileRe2(pattern)?.test(receiver) ?? EVALUATION_ERROR;
    },
  },

  hasIntersection: { evaluate: hasIntersection },
  // The deprecated spelling, which the planner passes through unchanged.
  has_intersection: { evaluate: hasIntersection },
  // CEL's list extensions (Cerbos 0.58): set tests between two lists.
  hasAny: { evaluate: hasIntersection },
  hasAll: { evaluate: listOperation((left, right) => isSubset(right, left)) },
  hasOnly: { evaluate: listOperation(isSubset) },
  hasExactly: {
    evaluate: listOperation((left, right) => isSubset(right, left) && isSubset(left, right)),
  },
  // Cerbos's `except`: the elements of the first list absent from the second, duplicates kept.
  except: {
    evaluate: listOperation((left, right) => {
      const contains = listMembership(right);

      return left.filter((value) => !contains(value));
    }),
  },
  // Cerbos's `intersect`: the elements of the SHORTER list (the first, on a tie) present in the
  // longer one, in order and with the shorter list's duplicates kept.
  intersect: {
    evaluate: listOperation((left, right) => {
      const [shorter, longer] =
        left.length > right.length ? [right, left] : [left, right];

      return shorter.filter(listMembership(longer));
    }),
  },
  // `isSubset(a, b)`: every element of `a` is in `b`. An empty `a` is a subset of anything.
  isSubset: { evaluate: listOperation(isSubset) },
  // A list literal holding an expression; any element's error is the list's.
  list: {
    evaluate: (call) => {
      const elements: CelValue[] = [];

      for (const operand of call.operands) {
        const value = evaluate(operand, call.scope);

        if (isEvaluationError(value)) return EVALUATION_ERROR;
        elements.push(value);
      }

      return elements;
    },
  },
  // A map literal. A repeated key is an error in CEL, at evaluation.
  struct: {
    evaluate: (call) => {
      const entries: CelMap = Object.create(null);

      // SAFETY: validateStruct admits only set-field entries keyed by a constant string.
      for (const entry of call.operands as PlanExpression[]) {
        // SAFETY: as above.
        const key = (entry.operands[0] as PlanExpressionValue).value as string;
        const value = evaluate(entry.operands[1]!, call.scope);

        if (
          isEvaluationError(value) ||
          Object.prototype.hasOwnProperty.call(entries, key)
        ) {
          return EVALUATION_ERROR;
        }

        entries[key] = value;
      }

      return entries;
    },
    validate: validateStruct,
  },
  "set-field": {
    evaluate: () => {
      throw new UnsupportedQueryPlanError(
        "set-field is only meaningful as a map literal's entry",
      );
    },
  },

  // `has(a.b)`: whether the attribute carries key `b`, the presence test the planner emits from
  // Cerbos 0.57.0. A missing value is never an error here, only `false`; selecting through a
  // missing or non-map parent is, as it is in CEL.
  has: {
    evaluate: ({ operands: [operand], scope }) =>
      operand !== undefined && isVariable(operand)
        ? hasPath(operand.name, scope)
        : EVALUATION_ERROR,
    validate: ({ operands }: PlanExpression): void => {
      const [operand] = operands;

      if (operands.length !== 1 || operand === undefined || !isVariable(operand)) {
        throw new UnsupportedQueryPlanError(
          "has requires exactly one attribute reference",
        );
      }
    },
  },

  exists: { evaluate: quantifier, validate: validateMacro(2) },
  exists_one: { evaluate: quantifier, validate: validateMacro(2) },
  all: { evaluate: quantifier, validate: validateMacro(2) },
  filter: {
    evaluate: listMacro((item, result) => {
      const keep = asBoolean(result);

      return isEvaluationError(keep) ? keep : keep ? [item] : [];
    }),
    validate: validateMacro(1),
  },
  map: {
    evaluate: listMacro((_item, result) => (isEvaluationError(result) ? result : [result])),
    validate: validateMacro(1),
  },
  lambda: {
    evaluate: () => {
      throw new UnsupportedQueryPlanError(
        "lambda should not be evaluated directly",
      );
    },
  },

  add: { evaluate: arithmetic, validate: validateIntArithmetic },
  sub: { evaluate: arithmetic, validate: validateIntArithmetic },
  mult: { evaluate: arithmetic, validate: validateIntArithmetic },
  div: { evaluate: arithmetic, validate: validateDivision },
  mod: { evaluate: arithmetic, validate: validateModulo },

  index: {
    evaluate: (call) => {
      const collection = arg(call, 0, "collection");
      const index = arg(call, 1, "value");

      // A map is indexed by key; an absent key is an error. Every map the evaluator holds has
      // string keys (a document map, or a literal whose keys `validateStruct` fixed as strings),
      // so a key of any other type is absent too.
      if (isRecord(collection)) {
        return isString(index) &&
          Object.prototype.hasOwnProperty.call(collection, index)
          ? collection[index]
          : EVALUATION_ERROR;
      }

      if (
        !Array.isArray(collection) ||
        !isNumber(index) ||
        !Number.isInteger(index) ||
        index < 0 ||
        index >= collection.length
      ) {
        return EVALUATION_ERROR;
      }

      return collection[index];
    },
  },
  "get-field": {
    evaluate: (call) => {
      const target = arg(call, 0, "target");
      const fieldOperand = operandAt(call.operands, 1, "get-field name");

      const field = isVariable(fieldOperand)
        ? fieldOperand.name
        : isValue(fieldOperand) && isString(fieldOperand.value)
          ? fieldOperand.value
          : undefined;

      return field
        ? readPath(getNestedValue(target, field), call.scope)
        : EVALUATION_ERROR;
    },
  },
  size: {
    evaluate: (call) => {
      const value = arg(call, 0, "operand");

      if (isString(value)) return Array.from(value).length;

      if (Array.isArray(value)) return value.length;

      if (isRecord(value)) return Object.keys(value).length;

      return EVALUATION_ERROR;
    },
  },

  // Each conversion maps an evaluation error to itself, so an error operand needs no special case.
  string: {
    // An int renders "1000000" where a double of the same value renders "1e+06".
    evaluate: (call) =>
      convertToString(
        arg(call, 0, "operand"),
        numericTypeOf(operandAt(call.operands, 0, "string operand")) === "int",
      ),
    validate: validateStringConversion,
  },
  double: { evaluate: (call) => convertToDouble(arg(call, 0, "operand")) },
  int: { evaluate: (call) => convertToInt(arg(call, 0, "operand")) },
  // CEL's strings-extension `upperAscii()` and `lowerAscii()`: only the ASCII letters are folded.
  upperAscii: { evaluate: asciiFold(/[a-z]/g, (letter) => letter.toUpperCase()) },
  lowerAscii: { evaluate: asciiFold(/[A-Z]/g, (letter) => letter.toLowerCase()) },
  duration: {
    evaluate: (call) => {
      const value = arg(call, 0, "operand");

      return isString(value)
        ? parseCelDuration(value)
        : EVALUATION_ERROR;
    },
  },
  // Relative to the evaluating clock: the post-filter runs when the query does, as check() does.
  timeSince: {
    evaluate: (call) => {
      const operand = operandAt(call.operands, 0, "timeSince operand");
      const value = arg(call, 0, "operand");

      if (
        temporalKindOf(operand) !== "timestamp" ||
        !isBigint(value)
      ) {
        return EVALUATION_ERROR;
      }

      return timeSince(BigInt(Date.now()) * 1_000_000n, value);
    },
  },
  timestamp: {
    evaluate: (call) => {
      const value = arg(call, 0, "operand");

      if (!isString(value)) return EVALUATION_ERROR;

      return parseRfc3339Timestamp(value);
    },
  },
  // The timestamp's year in UTC, an int. The overload taking a time zone is refused.
  getFullYear: {
    evaluate: (call) => {
      const value = arg(call, 0, "operand");

      if (
        temporalKindOf(operandAt(call.operands, 0, "getFullYear operand")) !== "timestamp" ||
        !isBigint(value)
      ) {
        return EVALUATION_ERROR;
      }

      return utcYear(value);
    },
    validate: ({ operands }) => {
      if (operands.length !== 1) {
        throw new UnsupportedQueryPlanError(
          "getFullYear in a named time zone: the post-filter reads a timestamp in UTC only",
        );
      }
    },
  },

  if: {
    evaluate: (call) => {
      const condition = asBoolean(arg(call, 0, "condition"));

      if (isEvaluationError(condition)) return condition;

      return arg(call, condition ? 1 : 2, "selected branch");
    },
  },

  hierarchy: {
    evaluate: (call) => {
      const value = arg(call, 0, "value");
      const delimiterOperand = call.operands[1];

      if (delimiterOperand) {
        const delimiter = evaluate(delimiterOperand, call.scope);

        return isString(value) && isString(delimiter)
          ? splitHierarchy(value, delimiter)
          : EVALUATION_ERROR;
      }

      // One argument: a string split on ".", a list of string segments, or a hierarchy.
      if (isString(value)) return splitHierarchy(value, ".");

      if (value instanceof Hierarchy) return value;

      const segments = Array.isArray(value) ? [...value] : [];

      if (Array.isArray(value) && segments.every(isString)) {
        return new Hierarchy(segments);
      }

      return EVALUATION_ERROR;
    },
  },
  ancestorOf: { evaluate: hierarchyRelation },
  descendentOf: { evaluate: hierarchyRelation },
  overlaps: { evaluate: hierarchyRelation },
} satisfies Record<string, Operator>;

/** The operand as an operator node; any other shape is a malformed plan. */
export const expressionOf = (operand: PlanExpressionOperand): PlanExpression => {
  if (!isExpression(operand)) {
    throw new UnsupportedQueryPlanError("Invalid Cerbos expression structure");
  }

  return operand;
};

/** The operator's entry in the roster; one the adapter does not know throws. */
export const operatorOf = (name: string): Operator => {
  const operator: Operator | undefined = lookup(OPERATORS, name);

  if (!operator) {
    throw new UnsupportedQueryPlanError(`Unsupported operator: ${name}`);
  }

  return operator;
};
