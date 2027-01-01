import type {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
} from "@cerbos/core";

import {
  CelHierarchy,
  CelTimestamp,
  EVALUATION_ERROR,
  asBoolean,
  compareValues,
  containsInexactInteger,
  convertToDouble,
  convertToInt,
  convertToString,
  getNestedValue,
  intArithmetic,
  isEvaluationError,
  isRecord,
  isSegmentPrefix,
  isStrictAncestor,
  listMembership,
  parseGoDuration,
  parseRfc3339Timestamp,
  temporalArithmetic,
  timeSince,
  toHierarchy,
  utcYear,
  valuesEqual,
} from "./cel";
import type { CelMap, CelValue, ComparisonOperator } from "./cel";
import { UnsupportedOperatorError } from "./errors";
import { compileRegex } from "./regex";
import { isBigint, isBoolean, isNumber, isString, lookup, pair, single, triple } from "./narrowing";

/**
 * The post-filter: the part of a plan Chroma's `Where` grammar cannot hold, compiled into a
 * predicate over one record's metadata and evaluated with CEL's semantics.
 *
 * Compiling is where every refusal happens. The invariant is that a shape the adapter cannot
 * answer exactly throws before a predicate exists, so `compile` walks the whole expression up
 * front and the predicate it returns never throws. Evaluation itself follows CEL: a metadata key
 * the record does not carry is a missing-attribute error, an error propagates through `not` and
 * through `&&`/`||` unless another operand decides them, and a root that is not `true` denies.
 *
 * The evaluator's CEL semantics are the convex adapter's, ported and copied rather than shared
 * (docs/adr/0007-adapters-share-data-not-code.md).
 */

/** A record's metadata as Chroma returns it. `null` for a record stored without any. */
export type PostFilter = (
  metadata: Readonly<CelMap> | null | undefined,
) => boolean;

/** What the post-filter needs from the caller's mapper. */
export interface PostFilterFields {
  /** Whether the mapper declares this reference: an undeclared one is data the record may not store. */
  isMapped: (reference: string) => boolean;
  /** The metadata key a declared reference is stored under. */
  metadataKey: (reference: string) => string;
  /** Whether the mapping declares every value stored under the reference a boolean. */
  isBoolean: (reference: string) => boolean;
  /** Whether the mapping declares every value stored under the reference an integer. */
  isInteger: (reference: string) => boolean;
  /**
   * For a reference resolved through a key declared `valueType: "json"`, the path from the
   * document the key holds to the value; `undefined` for a scalar key.
   */
  jsonPath: (reference: string) => string[] | undefined;
  /**
   * The JSON key and path through which a reference's presence can be read: its own
   * `valueType: "json"` entry, or a declared prefix's document, which holds a nested attribute as
   * the PDP saw it even where the reference itself is also flattened onto a scalar key.
   */
  jsonPresence: (reference: string) => { key: string; path: string[] } | undefined;
}

/** Compiles `condition` into a predicate, or throws `UnsupportedOperatorError`. */
export function compilePostFilter(
  condition: PlanExpressionOperand,
  fields: PostFilterFields,
): PostFilter {
  const compiled = compile(condition, {
    fields,
    bindings: new Map(),
    parent: "eq",
    falseDenies: true,
  });

  return (metadata) =>
    compiled.run({ metadata: metadata ?? {}, bindings: {} }) === true;
}

// -- static types --------------------------------------------------------------------------------
//
// A plan carries values, not CEL types, and two of CEL's rules depend on the type: arithmetic has
// no int/double overload (`R.attr.x + 1` is a no-such-overload error, `R.attr.x + 1.0` is not), and
// `string()` renders an int and a double differently past 1e6 ("1000000" against "1e+06"). A
// numeric literal on the wire is only a number, so an integral one could have been written either
// way. The compiler tracks what each operand certainly is and refuses where the answer would turn
// on a type the plan dropped.

type StaticType =
  /** Certainly a CEL int: `int()`, `size()`, or int arithmetic. */
  | "int"
  /** Certainly a CEL double: a fractional literal, `double()`, or double arithmetic. */
  | "double"
  /** An integral numeric literal: written `1` or `1.0`, the plan cannot say which. */
  | "ambiguous"
  /** A metadata read: whatever the record stores, and every stored number is a CEL double. */
  | "attribute"
  /** A timestamp. */
  | "timestamp"
  /** A duration. */
  | "duration"
  /** Certainly not a number: a string, a bool, a list, a map. */
  | "other"
  /** Anything else — a list element, a ternary mixing the above. */
  | "unknown";

// -- the compiled form ---------------------------------------------------------------------------

interface Env {
  metadata: Readonly<CelMap>;
  /** Lambda variables in scope, by name. */
  bindings: CelMap;
}

interface Compiled {
  type: StaticType;
  run: (env: Env) => CelValue;
  /** A literal holding a whole number at or past 2^53, which may round a different int. */
  inexactInt?: true;
}

/** An int operand beside a literal the plan may have rounded from a different int. */
function refuseInexactBesideInt(operator: string, operands: Compiled[]): void {
  if (operands.some(({ type }) => type === "int") && operands.some(({ inexactInt }) => inexactInt)) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} meets an int with a whole literal at or past 2^53, which the plan carries as a double that may round a different int the policy wrote`,
    );
  }
}

interface Context {
  fields: PostFilterFields;
  /** The static type of each lambda variable in scope. */
  bindings: ReadonlyMap<string, StaticType>;
  /** The operator enclosing the operand being compiled, which a refusal of a leaf reports. */
  parent: string;
  /**
   * Whether the operand being compiled decides the record only through `&&` and `||` up to the
   * root, where answering `false` for a CEL error denies it all the same. A negation, a ternary's
   * condition or an operator's operand tells the two apart.
   */
  falseDenies: boolean;
}

const isExpression = (e: PlanExpressionOperand): e is PlanExpression =>
  "operator" in e;

const isValue = (e: PlanExpressionOperand): e is PlanExpressionValue =>
  "value" in e;

const isVariable = (e: PlanExpressionOperand): e is PlanExpressionVariable =>
  "name" in e;

const constant = (type: StaticType, value: CelValue): Compiled => ({
  type,
  run: () => value,
});

function compile(operand: PlanExpressionOperand, ctx: Context): Compiled {
  if (isVariable(operand)) return compileVariable(operand.name, ctx);

  if (isValue(operand)) return compileValue(operand.value);

  if (!isExpression(operand)) {
    throw Error(
      `Query plan did not contain an expression for operand ${String(operand)}`,
    );
  }

  const compiler = lookup(OPERATORS, operand.operator);

  if (!compiler) {
    throw new UnsupportedOperatorError(
      operand.operator,
      `Unsupported operator ${operand.operator}: the post-filter has no evaluation for it`,
    );
  }

  if (operand.operator === "has" && !ctx.falseDenies) {
    refuseNestedPresence(operand.operands, ctx);
  }

  return compiler(operand.operands, {
    ...ctx,
    parent: operand.operator,
    falseDenies:
      ctx.falseDenies && (operand.operator === "and" || operand.operator === "or"),
  });
}

/**
 * `has(parent.x)` through a missing `parent` is an error CEL denies under both polarities, and
 * `false` only when `parent` is present without `x`. A record's metadata is flat, so a missing
 * `parent.x` key cannot tell the two apart. Where `false` denies anyway the answer is exact;
 * anywhere else, as under `!`, it would select every record without a parent. A `parent` stored
 * whole as a JSON document tells them apart, and is read instead.
 */
function refuseNestedPresence(operands: PlanExpressionOperand[], ctx: Context): void {
  const [operand] = operands;

  if (
    operand !== undefined &&
    isVariable(operand) &&
    operand.name.startsWith("request.resource.attr.") &&
    operand.name.substring("request.resource.attr.".length).includes(".") &&
    ctx.fields.jsonPresence(operand.name) === undefined
  ) {
    throw new UnsupportedOperatorError(
      "has",
      `has(${operand.name}) outside a plain conjunction or disjunction: flat metadata cannot tell a missing enclosing attribute, which is an error, from a missing ${operand.name.substring(operand.name.lastIndexOf(".") + 1)}, which is false`,
    );
  }
}

function compileValue(value: CelValue): Compiled {
  const compiled = isNumber(value)
    ? constant(Number.isInteger(value) ? "ambiguous" : "double", value)
    : constant("other", value);

  return containsInexactInteger(value) ? { ...compiled, inexactInt: true } : compiled;
}

function compileVariable(name: string, ctx: Context): Compiled {
  const dot = name.indexOf(".");
  const root = dot === -1 ? name : name.substring(0, dot);
  const bound = ctx.bindings.get(root);

  if (bound !== undefined) {
    if (dot === -1) {
      return { type: bound, run: ({ bindings }) => bindings[name] };
    }

    const path = name.substring(dot + 1);

    return {
      type: "unknown",
      run: ({ bindings }) => getNestedValue(bindings[root], path),
    };
  }

  if (!ctx.fields.isMapped(name)) {
    throw new UnsupportedOperatorError(
      ctx.parent,
      `${name} has no fieldNameMapper entry, so the post-filter cannot read it: an attribute the mapping does not declare is one a Chroma record may not store (a list, a relation), and reading it as missing would deny records the PDP allows`,
    );
  }

  const key = ctx.fields.metadataKey(name);
  const path = ctx.fields.jsonPath(name);

  if (path !== undefined) {
    return {
      type: "attribute",
      run: ({ metadata }) => readJsonMetadata(metadata, key, path),
    };
  }

  return {
    // A key declared `valueType: "boolean"` never holds a number, so no zero whose sign was lost.
    type: ctx.fields.isBoolean(name) ? "other" : "attribute",
    run: ({ metadata }) => readMetadata(metadata, key),
  };
}

/**
 * `has(name)`, the presence test the planner emits from Cerbos 0.57.0: whether the attribute
 * carries the key. A record stores a present attribute under its key and a missing one nowhere,
 * since Chroma metadata has no null; a value the post-filter does not read (a list, a sparse
 * vector) is an error rather than an answer, as `readMetadata` treats it, so neither polarity
 * selects the record. Selecting through a missing or non-map lambda element is an error, as in CEL.
 */
function compilePresence(name: string, ctx: Context): Compiled {
  const dot = name.indexOf(".");
  const root = dot === -1 ? name : name.substring(0, dot);

  if (dot !== -1 && ctx.bindings.has(root)) {
    const path = name.substring(dot + 1).split(".");
    const key = path.pop()!;

    return {
      type: "other",
      run: ({ bindings }) => {
        const parent =
          path.length === 0 ? bindings[root] : getNestedValue(bindings[root], path.join("."));

        if (!isRecord(parent)) return EVALUATION_ERROR;

        return Object.prototype.hasOwnProperty.call(parent, key) && parent[key] !== undefined;
      },
    };
  }

  if (!ctx.fields.isMapped(name)) {
    throw new UnsupportedOperatorError(
      "has",
      `${name} has no fieldNameMapper entry, so the post-filter cannot tell whether a record carries it`,
    );
  }

  const viaJson = ctx.fields.jsonPresence(name);

  if (viaJson !== undefined) {
    // A JSON document holds a present null, so presence is the key, or the field in the document.
    const { key, path } = viaJson;
    const field = path[path.length - 1];
    const parentPath = path.slice(0, -1);

    return {
      type: "other",
      run: ({ metadata }) => {
        if (field === undefined) {
          if (!Object.prototype.hasOwnProperty.call(metadata, key)) return false;

          return isEvaluationError(readJsonMetadata(metadata, key, [])) ? EVALUATION_ERROR : true;
        }

        // Selecting through an absent enclosing attribute is an error, as in CEL.
        const parent = readJsonMetadata(metadata, key, parentPath);

        if (!isRecord(parent)) return EVALUATION_ERROR;

        return Object.prototype.hasOwnProperty.call(parent, field);
      },
    };
  }

  const key = ctx.fields.metadataKey(name);

  return {
    type: "other",
    run: ({ metadata }) => {
      if (!Object.prototype.hasOwnProperty.call(metadata, key)) return false;

      return isEvaluationError(readMetadata(metadata, key)) ? EVALUATION_ERROR : true;
    },
  };
}

/**
 * A key declared `valueType: "json"`, as CEL reads the attribute it encodes: the parsed document,
 * or the value at `path` inside it. An absent key, a value that is not a string, text that is not
 * JSON, and a path the document does not hold are each the missing-attribute error.
 */
function readJsonMetadata(
  metadata: Readonly<CelMap>,
  key: string,
  path: readonly string[],
): CelValue {
  if (!Object.prototype.hasOwnProperty.call(metadata, key)) {
    return EVALUATION_ERROR;
  }

  const text = metadata[key];

  if (!isString(text)) return EVALUATION_ERROR;
  let document: CelValue;

  try {
    document = JSON.parse(text);
  } catch {
    return EVALUATION_ERROR;
  }

  return path.length === 0 ? document : getNestedValue(document, path.join("."));
}

/**
 * A metadata key as CEL reads the attribute. An absent key is the missing-attribute error. A value
 * that is not a string, finite number or boolean — a list or sparse vector the caller stored — is
 * read as missing too: the post-filter reads scalar metadata only, so such a record is denied
 * rather than compared as something the PDP may not have seen
 * (cerbos/query-plan-adapters#475).
 */
function readMetadata(
  metadata: Readonly<CelMap>,
  key: string,
): CelValue {
  if (!Object.prototype.hasOwnProperty.call(metadata, key)) {
    return EVALUATION_ERROR;
  }

  const value = metadata[key];

  if (
    isString(value) ||
    isBoolean(value) ||
    (isNumber(value) && Number.isFinite(value))
  ) {
    return value;
  }

  return EVALUATION_ERROR;
}

// -- operand helpers -----------------------------------------------------------------------------

function exactly(
  operands: PlanExpressionOperand[],
  count: number,
  operator: string,
): PlanExpressionOperand[] {
  if (operands.length !== count || operands.some((op) => !op)) {
    throw Error(
      count === 1
        ? "Expected exactly one operand"
        : count === 2
          ? "Expected exactly two operands"
          : `Expected exactly ${count} operands for ${operator}`,
    );
  }

  return operands;
}

function compileAll(
  operands: PlanExpressionOperand[],
  count: number,
  ctx: Context,
): Compiled[] {
  return exactly(operands, count, ctx.parent).map((op) => compile(op, ctx));
}

/** Evaluates each compiled operand, short-circuiting to the error if any is one. */
function runAll(
  compiled: Compiled[],
  env: Env,
): CelValue[] | typeof EVALUATION_ERROR {
  const values: CelValue[] = [];

  for (const operand of compiled) {
    const value = operand.run(env);

    if (isEvaluationError(value)) return EVALUATION_ERROR;
    values.push(value);
  }

  return values;
}

type Compiler = (operands: PlanExpressionOperand[], ctx: Context) => Compiled;

/** A compiler for an operator of fixed arity whose result is a function of its operand values. */
const strict =
  (
    count: number,
    type: StaticType,
    apply: (values: CelValue[]) => CelValue,
  ): Compiler =>
  (operands, ctx) => {
    const compiled = compileAll(operands, count, ctx);
    refuseInexactBesideInt(ctx.parent, compiled);

    return {
      type,
      run: (env) => {
        const values = runAll(compiled, env);

        return isEvaluationError(values) ? values : apply(values);
      },
    };
  };

// -- operator families ---------------------------------------------------------------------------

/** CEL's commutative `&&` / `||`: a deciding operand wins over an error in any position. */
const junction =
  (decisive: boolean): Compiler =>
  (operands, ctx) => {
    if (operands.length < 2) throw Error("Expected at least 2 operands");
    const compiled = operands.map((op) => compile(op, ctx));

    return {
      type: "other",
      run: (env) => {
        let sawError = false;

        for (const operand of compiled) {
          const value = asBoolean(operand.run(env));

          if (value === decisive) return decisive;

          if (isEvaluationError(value)) sawError = true;
        }

        return sawError ? EVALUATION_ERROR : !decisive;
      },
    };
  };

const comparison = (operator: ComparisonOperator): Compiler =>
  strict(2, "other", ([left, right]) => compareValues(operator, left, right));

const stringTest = (
  test: (receiver: string, argument: string) => boolean,
): Compiler =>
  strict(2, "other", ([receiver, argument]) =>
    isString(receiver) && isString(argument)
      ? test(receiver, argument)
      : EVALUATION_ERROR,
  );

const asciiFold = (letters: RegExp, fold: (letters: string) => string): Compiler =>
  strict(1, "other", ([receiver]) =>
    isString(receiver) ? receiver.replace(letters, fold) : EVALUATION_ERROR,
  );

// -- arithmetic ----------------------------------------------------------------------------------

type ArithmeticOperator = "add" | "sub" | "mult" | "div" | "mod";

type Mode =
  /** CEL int arithmetic, exact over bigints. */
  | "int"
  /** Double arithmetic, string and list concatenation; anything else is an error at runtime. */
  | "dynamic"
  /** A no-such-overload error on every record: an int against a double, or `%` on a double. */
  | "error";

/**
 * How CEL evaluates `operator` over operands of these static types, or a refusal where that turns
 * on a type the plan does not carry.
 */
function arithmeticMode(
  operator: ArithmeticOperator,
  left: StaticType,
  right: StaticType,
): Mode {
  const types = [left, right];
  const has = (type: StaticType) => types.includes(type);

  if (has("unknown") || has("timestamp")) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} over an operand whose CEL type the plan does not carry (a list element, a mixed ternary or a timestamp) cannot be evaluated exactly`,
    );
  }

  const intLike = (type: StaticType) => type === "int" || type === "ambiguous";

  if (operator === "mod") {
    // CEL's `%` has int and uint overloads only: over a double or a stored number it is an error.
    return intLike(left) && intLike(right) ? "int" : "error";
  }

  if (has("int")) {
    if (intLike(left) && intLike(right)) return "int";

    if (has("double")) {
      throw new UnsupportedOperatorError(
        operator,
        `${operator} mixes an int with a double, which does not type-check`,
      );
    }

    // A stored number is a double, and anything else is no number at all.
    return "error";
  }

  // Next to a certain double or a stored number, which is a double, an integral literal can only
  // be a double: an int would not type-check. The planner drops the literal's type, so the int
  // spelling has the same plan (cerbos/query-plan-adapters#544).
  if (has("double") || has("attribute")) return "dynamic";

  if (left === "ambiguous" && right === "ambiguous") {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} over two integral literals, and the plan does not carry whether each was written as an int or a double: \`0 / 0\` is an error where \`0.0 / 0.0\` is NaN`,
    );
  }

  return "dynamic";
}

/**
 * The result type of timestamp and duration arithmetic, `undefined` when neither operand is a
 * timestamp or a duration. The overloads are cel-go's: `timestamp ± duration`, `duration +
 * timestamp`, `timestamp - timestamp` and `duration ± duration`. An operand of any other static
 * type next to one is refused, since the plan does not say which overload the policy selected.
 */
function temporalType(
  operator: ArithmeticOperator,
  left: StaticType,
  right: StaticType,
): StaticType | undefined {
  const temporal = (type: StaticType) =>
    type === "timestamp" || type === "duration";

  if (!temporal(left) && !temporal(right)) return undefined;
  const types = `${left} ${right}`;

  if (operator === "add") {
    if (types === "timestamp duration" || types === "duration timestamp") {
      return "timestamp";
    }

    if (types === "duration duration") return "duration";
  }

  if (operator === "sub") {
    if (types === "timestamp duration") return "timestamp";

    if (types === "timestamp timestamp" || types === "duration duration") {
      return "duration";
    }
  }

  throw new UnsupportedOperatorError(
    operator,
    `${operator} over a ${left} and a ${right}: the post-filter evaluates a timestamp plus or minus a duration, the difference of two timestamps and the sum or difference of two durations only`,
  );
}

/**
 * Why the sign of a stored zero is unknown. The chromadb JS client sends metadata as JSON, and
 * `JSON.stringify(-0)` is `"0"`, so a -0.0 the PDP saw as an attribute reads back from Chroma as 0.
 * Only an operation that can observe a zero's sign is affected: a divisor, and `string()`. A key
 * declared `numericType: "integer"` holds no -0.0 to lose.
 */
const SIGNED_ZERO =
  "the chromadb client stores metadata through JSON, which writes -0.0 as 0, so a stored zero's sign is lost";

/**
 * Whether the operand's value can depend on a metadata read that may have lost a zero's sign: a
 * reference that is neither a lambda variable nor a key declared an integer.
 */
function readsMetadata(operand: PlanExpressionOperand, ctx: Context): boolean {
  if (isVariable(operand)) {
    return !ctx.bindings.has(operand.name.split(".")[0]!) && !ctx.fields.isInteger(operand.name);
  }

  if (isExpression(operand)) {
    // A reference under a lambda may be the lambda's own variable, which is not in `ctx`; counting
    // it as a read only refuses more.
    return operand.operands.some((op) => readsMetadata(op, ctx));
  }

  return false;
}

const dynamicArithmetic = (
  operator: ArithmeticOperator,
  left: CelValue,
  right: CelValue,
): CelValue => {
  if (isNumber(left) && isNumber(right)) {
    switch (operator) {
      case "add":
        return left + right;
      case "sub":
        return left - right;
      case "mult":
        return left * right;
      case "div":
        // IEEE division, as CEL's double division: a zero divisor gives a signed infinity or NaN.
        return left / right;
      default:
        return EVALUATION_ERROR;
    }
  }

  if (operator === "add") {
    if (isString(left) && isString(right)) {
      return left + right;
    }

    if (Array.isArray(left) && Array.isArray(right)) return [...left, ...right];
  }

  return EVALUATION_ERROR;
};

const arithmetic =
  (operator: ArithmeticOperator): Compiler =>
  (operands, ctx) => {
    const [left, right] = pair(compileAll(operands, 2, ctx));
    refuseInexactBesideInt(operator, [left, right]);
    const temporal = temporalType(operator, left.type, right.type);

    if (temporal !== undefined && (operator === "add" || operator === "sub")) {
      return {
        type: temporal,
        run: (env) => {
          const values = runAll([left, right], env);

          if (isEvaluationError(values)) return values;

          return temporalArithmetic(operator, values[0], values[1]);
        },
      };
    }

    const mode = arithmeticMode(operator, left.type, right.type);

    if (
      operator === "div" &&
      mode === "dynamic" &&
      readsMetadata(operands[1]!, ctx)
    ) {
      throw new UnsupportedOperatorError(
        "div",
        `div by a value read from metadata not declared numericType: "integer": ${SIGNED_ZERO}, and IEEE division by a zero gives the infinity of its sign`,
      );
    }

    const type: StaticType =
      mode === "int"
        ? "int"
        : mode === "error"
          ? "other"
          : left.type === "double" || right.type === "double"
            ? "double"
            : left.type === "attribute" || right.type === "attribute"
              ? "attribute"
              : "other";

    return {
      type,
      run: (env) => {
        const values = runAll([left, right], env);

        if (isEvaluationError(values)) return values;
        const [a, b] = values;

        if (mode === "error") return EVALUATION_ERROR;

        return mode === "int"
          ? intArithmetic(operator, a, b)
          : dynamicArithmetic(operator, a, b);
      },
    };
  };

// -- collections and lambdas ---------------------------------------------------------------------

type LambdaComponents = {
  body: PlanExpressionOperand;
  /** The lambda's variables in CEL order: the element alone, or the index (or key) then the value. */
  variables: string[];
};

/** The planner does not fix the order of a lambda's operands: the variable is the bare name. */
function lambdaComponents(lambda: PlanExpressionOperand | undefined): LambdaComponents {
  if (!lambda || !isExpression(lambda)) {
    throw Error("Expected a lambda operand");
  }

  if (lambda.operator !== "lambda") {
    throw new UnsupportedOperatorError(lambda.operator, `Unsupported operator in place of a lambda: ${lambda.operator}`);
  }

  if (lambda.operands.length !== 2 && lambda.operands.length !== 3) {
    throw Error("Expected two or three operands for lambda");
  }

  const bare = (op: PlanExpressionOperand): op is PlanExpressionVariable =>
    isVariable(op) && !op.name.includes(".");

  const [first, second] = lambda.operands;

  // A body that is itself the element (`exists(n, n)`) is bare too; the planner puts it first.
  if (lambda.operands.length === 2 && first && second && bare(first) && bare(second)) {
    return { body: first, variables: [second.name] };
  }

  const bodies = lambda.operands.filter((op) => !bare(op));
  const variables = lambda.operands.filter(bare).map((op) => op.name);

  if (bodies.length !== 1 || bodies[0] === undefined) {
    throw new UnsupportedOperatorError(
      "lambda",
      "A lambda needs exactly one body beside its variables; a body that is itself a bare variable cannot be told apart from them"
    );
  }

  return { body: bodies[0], variables };
}

/**
 * The static type of an element of `collection`. Only a literal list says anything: an integral
 * number in it makes the element ambiguous, a fractional one a double.
 */
function elementType(collection: PlanExpressionOperand): StaticType {
  if (!isValue(collection) || !Array.isArray(collection.value)) {
    return "unknown";
  }

  const numbers = collection.value.filter((v) => isNumber(v));

  if (numbers.length === 0) return "other";

  if (numbers.length !== collection.value.length) return "unknown";

  return numbers.every((n) => !Number.isInteger(n)) ? "double" : "ambiguous";
}

type Macro = "exists" | "exists_one" | "all" | "filter" | "map";

const macro =
  (operator: Macro): Compiler =>
  (operands, ctx) => {
    const [collectionOperand, lambda] = pair(exactly(operands, 2, operator));

    const collection = compile(collectionOperand, ctx);
    const { body, variables } = lambdaComponents(lambda);
    const [first, second] = variables;
    // One variable binds the element (or a map's key). Two bind the index then the element over a
    // list, or the key then the value over a map: the index is a CEL int, the rest is whatever the
    // collection holds.
    const bindings = new Map(ctx.bindings);

    if (second === undefined) {
      bindings.set(first!, elementType(collectionOperand));
    } else {
      bindings.set(first!, "unknown");
      bindings.set(second, elementType(collectionOperand));
    }

    const bodyCtx: Context = { ...ctx, bindings };

    const compiledBody = compile(body, bodyCtx);

    const each = (env: Env, item: CelValue, position: CelValue): CelValue =>
      compiledBody.run({
        ...env,
        bindings:
          second === undefined
            ? { ...env.bindings, [first!]: item }
            : { ...env.bindings, [first!]: position, [second]: item },
      });

    return {
      type: "other",
      run: (env) => {
        const iterated = collection.run(env);

        if (!Array.isArray(iterated) && !isRecord(iterated)) return EVALUATION_ERROR;

        // A CEL macro over a map ranges over its keys; with two variables, over its entries.
        const entries: [CelValue, CelValue][] = Array.isArray(iterated)
          ? iterated.map((item, index) => [item, index])
          : second === undefined
            ? Object.keys(iterated).map((k) => [k, k])
            : Object.entries(iterated).map(([k, v]) => [v, k]);

        switch (operator) {
          case "filter":
          case "map": {
            const out: CelValue[] = [];

            for (const [item, position] of entries) {
              const value = each(env, item, position);

              if (isEvaluationError(value)) return EVALUATION_ERROR;

              if (operator === "map") {
                out.push(value);
                continue;
              }

              const keep = asBoolean(value);

              if (isEvaluationError(keep)) return EVALUATION_ERROR;

              if (keep) out.push(second === undefined ? item : position);
            }

            return out;
          }

          default: {
            // CEL's error absorption across elements: a deciding element wins over an error.
            let trueCount = 0;
            let sawError = false;

            for (const [item, position] of entries) {
              const value = asBoolean(each(env, item, position));

              if (value === true) {
                trueCount += 1;

                if (operator === "exists") return true;
              } else if (value === false && operator === "all") {
                return false;
              } else if (isEvaluationError(value)) {
                sawError = true;
              }
            }

            if (sawError) return EVALUATION_ERROR;

            if (operator === "exists") return false;

            if (operator === "exists_one") return trueCount === 1;

            return true;
          }
        }
      },
    };
  };

// -- conversions ---------------------------------------------------------------------------------

/** How a refused conversion names the overload its operand may select. */
const MAY_BE: Readonly<Record<StaticType, string>> = {
  int: "an int",
  ambiguous: "an int",
  double: "a double",
  attribute: "a stored value",
  timestamp: "a timestamp",
  duration: "a duration",
  other: "a string, bool, list or map",
  unknown: "of a type the plan does not carry",
};

/**
 * A one-argument conversion, refused over an operand whose static type selects an overload the
 * evaluator does not model: `int()` and `double()` of a timestamp (seconds since the epoch), and
 * `timestamp()` of an int (the same, the other way).
 */
const conversion =
  (
    operator: string,
    type: StaticType,
    refused: StaticType[],
    convert: (value: CelValue) => CelValue,
  ): Compiler =>
  (operands, ctx) => {
    const [operand] = single(compileAll(operands, 1, ctx));

    if (refused.includes(operand.type)) {
      throw new UnsupportedOperatorError(
        operator,
        `${operator}() over an operand that may be ${MAY_BE[operand.type]}: the post-filter does not evaluate that overload`,
      );
    }

    return {
      type,
      run: (env) => {
        const value = operand.run(env);

        return isEvaluationError(value) ? value : convert(value);
      },
    };
  };

// -- hierarchies ---------------------------------------------------------------------------------

const hierarchyRelation = (
  operator: "ancestorOf" | "descendentOf" | "overlaps",
): Compiler =>
  strict(2, "other", ([left, right]) => {
    if (!(left instanceof CelHierarchy) || !(right instanceof CelHierarchy)) {
      return EVALUATION_ERROR;
    }

    switch (operator) {
      case "ancestorOf":
        return isStrictAncestor(left, right);
      case "descendentOf":
        return isStrictAncestor(right, left);
      default:
        return isSegmentPrefix(left, right) || isSegmentPrefix(right, left);
    }
  });

// -- index ---------------------------------------------------------------------------------------

/** CEL's `[]`: a list by an integral position, a map by a key it holds; anything else is an error. */
function indexValue(collection: CelValue, index: CelValue): CelValue {
  if (Array.isArray(collection)) {
    const position =
      isBigint(index)
        ? Number(index)
        : isNumber(index) && Number.isInteger(index)
          ? index
          : undefined;

    return position !== undefined &&
      position >= 0 &&
      position < collection.length
      ? collection[position]
      : EVALUATION_ERROR;
  }

  if (isRecord(collection) && isString(index)) {
    return Object.prototype.hasOwnProperty.call(collection, index)
      ? collection[index]
      : EVALUATION_ERROR;
  }

  return EVALUATION_ERROR;
}

function indexInto(collection: Compiled, key: Compiled): Compiled {
  return {
    type: "unknown",
    run: (env) => {
      const values = runAll([collection, key], env);

      return isEvaluationError(values)
        ? values
        : indexValue(values[0], values[1]);
    },
  };
}

/**
 * A map literal, `{"a": x, "b": y}`, as the plan's `struct` node carries it. Each key must be a string literal, since a JavaScript record cannot tell the CEL key `1` from
 * `"1"`, and no two keys may repeat. A value that errors makes the whole map one.
 */
function compileMapLiteral(
  entries: PlanExpressionOperand[],
  ctx: Context,
): Compiled {
  const keys = new Set<string>();

  const fields = entries.map((entry) => {
    if (!isExpression(entry) || entry.operator !== "set-field") {
      throw new UnsupportedOperatorError(
        "struct",
        "a struct literal whose entries are not set-field pairs has no evaluation in the post-filter",
      );
    }

    const [key, value] = pair(exactly(entry.operands, 2, "set-field"));

    if (!isValue(key) || !isString(key.value) || keys.has(key.value)) {
      throw new UnsupportedOperatorError(
        "struct",
        "a map literal is evaluated only with distinct string literal keys: a JavaScript record cannot tell the CEL key 1 from \"1\"",
      );
    }

    keys.add(key.value);

    return [key.value, compile(value, { ...ctx, parent: "set-field" })] as const;
  });

  return {
    type: "other",
    run: (env) => {
      const values = runAll(
        fields.map(([, value]) => value),
        env,
      );

      if (isEvaluationError(values)) return values;

      return Object.fromEntries(fields.map(([key], i) => [key, values[i]]));
    },
  };
}

// -- the roster ----------------------------------------------------------------------------------

/**
 * Every operator the post-filter evaluates. An operator with no entry is refused at compile time,
 * so adding one is adding an entry.
 */
const OPERATORS = {
  and: junction(false),
  or: junction(true),
  not: (operands, ctx) => {
    const [operand] = single(exactly(operands, 1, "not"));
    const compiled = compile(operand, ctx);

    return {
      type: "other",
      run: (env) => {
        const value = asBoolean(compiled.run(env));

        return isEvaluationError(value) ? value : !value;
      },
    };
  },

  eq: comparison("eq"),
  ne: comparison("ne"),
  lt: comparison("lt"),
  le: comparison("le"),
  gt: comparison("gt"),
  ge: comparison("ge"),

  in: strict(2, "other", ([needle, haystack]) => {
    if (Array.isArray(haystack)) {
      return haystack.some((value) => valuesEqual(value, needle));
    }

    // A map's `in` tests its keys, which a JSON map literal only ever has as strings.
    if (isRecord(haystack)) {
      return (
        isString(needle) &&
        Object.prototype.hasOwnProperty.call(haystack, needle)
      );
    }

    return EVALUATION_ERROR;
  }),

  contains: stringTest((receiver, needle) => receiver.includes(needle)),
  startsWith: stringTest((receiver, prefix) => receiver.startsWith(prefix)),
  endsWith: stringTest((receiver, suffix) => receiver.endsWith(suffix)),
  // cel-go's strings extension: only the 26 ASCII letters are folded, every other code point kept.
  upperAscii: asciiFold(/[a-z]+/g, (letters) => letters.toUpperCase()),
  lowerAscii: asciiFold(/[A-Z]+/g, (letters) => letters.toLowerCase()),
  matches: (operands, ctx) => {
    const [receiver, pattern] = pair(exactly(operands, 2, "matches"));

    const compiledReceiver = compile(receiver, ctx);

    // A literal pattern is compiled once; one the plan computes is compiled per record. A pattern
    // RE2 rejects is an evaluation error, as it is in Cerbos.
    const constant =
      isValue(pattern) && isString(pattern.value)
        ? compileRegex(pattern.value)
        : undefined;

    const compiledPattern = compile(pattern, ctx);

    return {
      type: "other",
      run: (env) => {
        const value = compiledReceiver.run(env);

        if (isEvaluationError(value)) return value;

        if (!isString(value)) return EVALUATION_ERROR;
        let regex = constant;

        if (regex === undefined) {
          const text = compiledPattern.run(env);

          if (isEvaluationError(text)) return text;

          if (!isString(text)) return EVALUATION_ERROR;
          regex = compileRegex(text);
        }

        return regex === EVALUATION_ERROR ? regex : regex.matches(value);
      },
    };
  },

  has: (operands, ctx) => {
    const [operand] = single(exactly(operands, 1, "has"));

    if (!isVariable(operand)) {
      throw new UnsupportedOperatorError("has", "has requires an attribute reference");
    }

    return compilePresence(operand.name, ctx);
  },

  hasIntersection: strict(2, "other", ([left, right]) =>
    Array.isArray(left) && Array.isArray(right)
      ? left.some(listMembership(right))
      : EVALUATION_ERROR,
  ),
  // Cerbos's list functions (internal/conditions/cerbos_lib.go): `except` keeps the elements of
  // the first list the second does not contain, `intersect` the elements of the shorter list the
  // longer contains, duplicates included, and `isSubset` holds when the second contains every
  // element of the first.
  except: strict(2, "other", ([left, right]) => {
    if (!Array.isArray(left) || !Array.isArray(right)) return EVALUATION_ERROR;
    const contains = listMembership(right);

    return left.filter((value) => !contains(value));
  }),
  intersect: strict(2, "other", ([left, right]) => {
    if (!Array.isArray(left) || !Array.isArray(right)) return EVALUATION_ERROR;
    const [shorter, longer] = left.length > right.length ? [right, left] : [left, right];

    return shorter.filter(listMembership(longer));
  }),
  isSubset: strict(2, "other", ([left, right]) =>
    Array.isArray(left) && Array.isArray(right)
      ? left.every(listMembership(right))
      : EVALUATION_ERROR,
  ),

  exists: macro("exists"),
  exists_one: macro("exists_one"),
  all: macro("all"),
  filter: macro("filter"),
  map: macro("map"),

  add: arithmetic("add"),
  sub: arithmetic("sub"),
  mult: arithmetic("mult"),
  div: arithmetic("div"),
  mod: arithmetic("mod"),

  // `dyn()` changes what the type checker accepts, never the value.
  dyn: (operands, ctx) => single(compileAll(operands, 1, ctx))[0],

  // A list literal the plan builds from expressions: an element that errors makes the whole list one.
  list: (operands, ctx) => {
    const compiled = operands.map((op) => compile(op, ctx));

    return { type: "other", run: (env) => runAll(compiled, env) };
  },

  index: (operands, ctx) => {
    const [target, key] = pair(exactly(operands, 2, "index"));

    const collection = compile(target, ctx);

    // An element of a literal list is as certain, and as inexact, as the list.
    return { ...collection, ...indexInto(collection, compile(key, ctx)), type: elementType(target) };
  },
  struct: (operands, ctx) => compileMapLiteral(operands, ctx),
  "get-field": (operands, ctx) => {
    const [targetOperand, fieldOperand] = pair(exactly(operands, 2, "get-field"));

    const field = isVariable(fieldOperand)
      ? fieldOperand.name
      : isValue(fieldOperand) && isString(fieldOperand.value)
        ? fieldOperand.value
        : undefined;

    if (field === undefined) throw Error("get-field requires a field name");
    const target = compile(targetOperand, ctx);

    return {
      type: "unknown",
      run: (env) => {
        const value = target.run(env);

        if (isEvaluationError(value)) return value;

        return isRecord(value) &&
          Object.prototype.hasOwnProperty.call(value, field)
          ? value[field]
          : EVALUATION_ERROR;
      },
    };
  },
  size: strict(1, "int", ([value]) => {
    if (isString(value)) return Array.from(value).length;

    if (Array.isArray(value)) return value.length;

    if (value instanceof CelHierarchy) return value.segments.length;

    if (isRecord(value)) return Object.keys(value).length;

    return EVALUATION_ERROR;
  }),

  string: (operands, ctx) => {
    const [operand] = single(compileAll(operands, 1, ctx));

    if (operand.type === "timestamp" || operand.type === "duration") {
      throw new UnsupportedOperatorError(
        "string",
        `string() over a ${operand.type} renders it in ${operand.type === "timestamp" ? "RFC 3339" : "seconds"}, an overload the post-filter does not evaluate`,
      );
    }

    if (operand.type === "ambiguous" || operand.type === "unknown") {
      throw new UnsupportedOperatorError(
        "string",
        'string() renders an int and a double differently past 1e6 ("1000000" against "1e+06"), and the plan does not carry which this operand is',
      );
    }

    if (
      operand.type !== "int" &&
      operand.type !== "other" &&
      readsMetadata(operands[0]!, ctx)
    ) {
      throw new UnsupportedOperatorError(
        "string",
        `string() over a number read from metadata not declared numericType: "integer": ${SIGNED_ZERO}, and string() renders -0.0 as "-0"`,
      );
    }

    const isInt = operand.type === "int";

    return {
      type: "other",
      run: (env) => {
        const value = operand.run(env);

        if (isInt && (isNumber(value) || isBigint(value))) {
          return BigInt(value).toString();
        }

        return convertToString(value);
      },
    };
  },
  double: conversion(
    "double",
    "double",
    ["timestamp", "duration", "unknown"],
    convertToDouble,
  ),
  int: conversion(
    "int",
    "int",
    ["timestamp", "duration", "unknown"],
    convertToInt,
  ),
  timestamp: conversion(
    "timestamp",
    "timestamp",
    ["int", "ambiguous", "duration", "unknown"],
    (value) =>
      isString(value)
        ? parseRfc3339Timestamp(value)
        : EVALUATION_ERROR,
  ),
  duration: conversion(
    "duration",
    "duration",
    ["int", "ambiguous", "timestamp", "unknown"],
    (value) =>
      isString(value) ? parseGoDuration(value) : EVALUATION_ERROR,
  ),
  // `timestamp.getFullYear()`: the UTC year, a CEL int.
  getFullYear: (operands, ctx) => {
    if (operands.length !== 1) {
      throw new UnsupportedOperatorError(
        "getFullYear",
        "getFullYear() with a time zone: the post-filter evaluates the UTC overload only",
      );
    }

    return strict(1, "int", ([value]) =>
      value instanceof CelTimestamp ? utcYear(value) : EVALUATION_ERROR,
    )(operands, ctx);
  },
  timeSince: (operands, ctx) => {
    const [operand] = single(compileAll(operands, 1, ctx));
    // Cerbos evaluates `timeSince` against one clock reading per request. The plan carries none, so
    // the post-filter takes its own when the plan is translated, and holds it for every record.
    const now = new CelTimestamp(BigInt(Date.now()) * 1_000_000n);

    return {
      type: "duration",
      run: (env) => {
        const value = operand.run(env);

        return isEvaluationError(value) ? value : timeSince(now, value);
      },
    };
  },

  if: (operands, ctx) => {
    const [condition, then, otherwise] = triple(
      exactly(operands, 3, "if").map((op) => compile(op, ctx)),
    );

    return {
      type: joinTypes(then.type, otherwise.type),
      run: (env) => {
        const chosen = asBoolean(condition.run(env));

        if (isEvaluationError(chosen)) return chosen;

        return (chosen ? then : otherwise).run(env);
      },
    };
  },

  hierarchy: (operands, ctx) => {
    if (operands.length < 1 || operands.length > 2) {
      throw Error("Expected one or two operands for hierarchy");
    }

    const compiled = operands.map((op) => compile(op, ctx));
    const [value] = single(compiled);
    const delimiter = compiled[1];

    return {
      type: "other",
      run: (env) => {
        const path = value.run(env);

        if (isEvaluationError(path)) return path;

        if (!delimiter) return toHierarchy(path);
        const separator = delimiter.run(env);

        return isEvaluationError(separator)
          ? separator
          : toHierarchy(path, separator);
      },
    };
  },
  ancestorOf: hierarchyRelation("ancestorOf"),
  descendentOf: hierarchyRelation("descendentOf"),
  overlaps: hierarchyRelation("overlaps"),
} satisfies Record<string, Compiler>;

/** The static type of a ternary: its branches' when they agree, and a number only when certain. */
function joinTypes(a: StaticType, b: StaticType): StaticType {
  if (a === b) return a;
  const pair = [a, b];

  if (pair.includes("ambiguous")) {
    if (pair.includes("int")) return "int";

    if (pair.includes("double")) return "double";

    return "unknown";
  }

  if (pair.every((t) => t === "attribute" || t === "double" || t === "other")) {
    return "attribute";
  }

  return "unknown";
}
