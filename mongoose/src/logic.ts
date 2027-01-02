import type { PlanExpression, PlanExpressionOperand } from "@cerbos/core";

import {
  LAMBDA_OPERATORS,
  ORDERINGS,
  buildAggregationExpression,
  buildConstant,
  guardFor,
  isListTyped,
  relationElements,
  temporalMismatch,
} from "./aggregation";
import { FinalUnsupportedQueryPlanError, UnsupportedQueryPlanError } from "./errors";
import type { ResolvedMapperConfig, ResolvedRelation, ScopedMapper } from "./mapper";
import {
  isNullableReference,
  relationOfReference,
  resolveFieldReference,
  valueTypeOf,
} from "./mapper";
import { getOperandAt, isExpression, isValue, isVariable } from "./operands";
import { isBoolean, isString, lookup, triple } from "./narrowing";
import type { MongoValue } from "./expression";

/**
 * CEL's three-valued logic as one aggregation expression: every condition evaluates to true,
 * false, or null for a CEL error. It is what a query filter cannot say. `$elemMatch` rebases every
 * path onto the array element, and MongoDB accepts `$expr` only at the top level, so an element
 * compared with the enclosing document, arithmetic or a ternary inside a macro, and a macro nested
 * over the same collection have no filter form; and a filter has no UNKNOWN, so a negated macro
 * would turn an element's error into a match. Evaluated here instead, a condition is kept where it
 * is `true`, and a negated one where it is `false`: an error is neither, so it denies under both
 * polarities, as it does in CEL.
 *
 * Errors follow CEL: `&&` is false if any operand is false, `||` true if any is true, and an error
 * otherwise wins; exists() is true if any element is, all() false if any element is, and
 * exists_one() raises if any element does. A leaf is an error where one of its operands cannot be
 * evaluated: a nullable field that is null or missing, an absent to-one parent, a field read on an
 * element that is not a document, or any guard the aggregation lowering declares.
 */

/** A macro's elements are bound to `$$cel_<name>`, apart from the internal `$$cerbos_*`. */
const BINDING_PREFIX = "cel_";

type Bound = readonly string[];

const COMPARISONS = new Set(["eq", "ne", "lt", "le", "gt", "ge"]);

const isComparison = (operator: string): boolean => COMPARISONS.has(operator);

const LEAF_OPERATORS = new Set([
  ...COMPARISONS,
  "matches", "contains", "startsWith", "endsWith", "in", "ancestorOf", "descendentOf", "overlaps",
  "hasIntersection", "isSubset",
]);

/** An aggregation expression evaluating to true, false or null. */
export const truth = (node: PlanExpressionOperand, mapper: ScopedMapper, bound: Bound = []): MongoValue => {
  if (isValue(node)) {
    if (!isBoolean(node.value)) {
      throw new UnsupportedQueryPlanError("A non-boolean constant in boolean position is an error");
    }

    return node.value;
  }

  if (isVariable(node)) return bareTruth(node.name, mapper, bound);

  if (!isExpression(node)) throw new UnsupportedQueryPlanError("Invalid Cerbos expression structure");

  const { operator, operands } = node;

  if (operator === "and" || operator === "or") {
    const values = operands.map((child) => truth(child, mapper, bound));

    return operator === "and" ? allOf(values) : anyOf(values);
  }

  if (operator === "not") return negate(truth(getOperandAt(operands, 0, "not requires an operand"), mapper, bound));

  // A list or map where CEL needs a boolean is a runtime type error.
  if (NON_BOOLEAN_OPERATORS.has(operator)) return null;

  const evaluate = lookup(TRUTH_OPERATORS, operator) ?? (LEAF_OPERATORS.has(operator) ? leaf : undefined);

  if (!evaluate) throw new UnsupportedQueryPlanError(`${operator} has no three-valued aggregation form`);

  return evaluate(node, mapper, bound);
};

const NON_BOOLEAN_OPERATORS = new Set(["filter", "map", "except", "intersect", "list", "struct"]);

const allOf = (values: MongoValue[]): MongoValue =>
  withValues(values, (list) => ({
    $cond: [{ $in: [false, list] }, false, { $cond: [{ $in: [null, list] }, null, true] }],
  }));

const anyOf = (values: MongoValue[]): MongoValue =>
  withValues(values, (list) => ({
    $cond: [{ $in: [true, list] }, true, { $cond: [{ $in: [null, list] }, null, false] }],
  }));

const negate = (value: MongoValue): MongoValue => ({
  $let: { vars: { cerbos_x: value }, in: { $cond: [{ $eq: ["$$cerbos_x", null] }, null, { $not: ["$$cerbos_x"] }] } },
});

const withValues = (values: MongoValue, body: (list: string) => MongoValue): MongoValue => ({
  $let: { vars: { cerbos_values: values }, in: body("$$cerbos_values") },
});

const ok = (conditions: MongoValue[]): MongoValue => {
  const unique = [...new Map(conditions.map((condition) => [JSON.stringify(condition), condition])).values()];

  return unique.length === 0 ? true : { $and: unique };
};

const guarded = (condition: MongoValue, value: MongoValue): MongoValue => ({ $cond: [condition, value, null] });

/** A boolean field in boolean position: anything but a boolean is an error. */
const bareTruth = (name: string, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const value = buildAggregationExpression({ name }, mapper);

  return guarded(ok([...variableOks([name], mapper, bound), { $eq: [{ $type: value }, "bool"] }]), value);
};

/** A comparison or string predicate: its value where every operand evaluates, else null. */
const leaf = (node: PlanExpression, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const [left, right] = node.operands;

  if (isComparison(node.operator) && temporalMismatch(left, right, mapper)) {
    // No ordering between the two types (an error on every document); `==` is false.
    if (ORDERINGS.has(node.operator)) return null;

    return guarded(evaluates(node, mapper, bound), node.operator === "ne");
  }

  if (
    isComparison(node.operator) &&
    node.operands.some((op) => isVariable(op) && valueTypeOf(op.name, mapper) === "dateTime") &&
    !node.operands.some((op) => isValue(op) && op.value === null)
  ) {
    throw new FinalUnsupportedQueryPlanError(
      "Bare temporal field comparison cannot preserve CEL string comparison: stored Dates " +
        "discard the original lexical spelling; compare timestamp(...) values instead",
    );
  }

  return guardedValue(node, mapper, bound);
};

/** Every filter() and map() under `node` that its scope evaluates: none inside another macro's lambda. */
const listMacrosIn = (node: PlanExpressionOperand): PlanExpression[] => {
  if (!isExpression(node)) return [];

  if (node.operator === "filter" || node.operator === "map") return [node];

  return LAMBDA_OPERATORS.has(node.operator) ? [] : node.operands.flatMap(listMacrosIn);
};

type Sharing = {
  /** The mapper that reads each bound macro through its variable. */
  scope: ScopedMapper;
  /** Wraps what was rendered in `scope` in the bindings it reads. */
  bind: (rendered: MongoValue) => MongoValue;
};

/**
 * A scope that binds each filter() and map() under `node` to a variable, which the guard of
 * `node` and its value then both read, and `bind`, which wraps what is rendered in that scope.
 * Rendered by each reader instead, a macro nested in another is written out again at every level,
 * and the expression doubles per level. A filter() or map() is null where it raises and never
 * aborts the query, so evaluating it ahead of a branch that would have skipped it returns the same
 * value.
 */
const sharing = (node: PlanExpressionOperand, mapper: ScopedMapper, bound: Bound): Sharing => {
  const macros = listMacrosIn(node).filter((macro) => !mapper.shared?.has(macro));

  if (macros.length === 0) return { scope: mapper, bind: (rendered) => rendered };

  const shared = new Map(mapper.shared);
  const vars: Record<string, MongoValue> = {};

  for (const macro of macros) {
    // Numbered past the enclosing scope's, so a nested binding never shadows one still read.
    const name = `cerbos_shared${shared.size}`;

    vars[name] = macro.operator === "filter" ? filterValue(macro, mapper, bound) : mapValue(macro, mapper, bound);
    shared.set(macro, `$$${name}`);
  }

  return { scope: { ...mapper, shared }, bind: (rendered) => ({ $let: { vars, in: rendered } }) };
};

/**
 * `node` where every operand evaluates and `otherwise` where one raises, each filter() and map()
 * under it read once. `wrap` is applied to the value.
 */
const guardedValue = (
  node: PlanExpressionOperand,
  mapper: ScopedMapper,
  bound: Bound,
  wrap: (value: MongoValue) => MongoValue = (value) => value,
): MongoValue => {
  const { scope, bind } = sharing(node, mapper, bound);

  return bind(guarded(evaluates(node, scope, bound), wrap(buildAggregationExpression(node, scope))));
};

/**
 * Whether `node` evaluates without a CEL error: each operand does, and the node's own guard
 * holds. A ternary evaluates only the branch its condition selects, and only a boolean condition.
 * `||` evaluates where any operand evaluates to true or every operand to a boolean, `&&` likewise
 * with false.
 */
const evaluates = (node: PlanExpressionOperand, mapper: ScopedMapper, bound: Bound): MongoValue => {
  if (isValue(node)) return true;

  if (isVariable(node)) return ok(variableOks([node.name], mapper, bound));

  if (!isExpression(node)) throw new UnsupportedQueryPlanError("Invalid Cerbos expression structure");

  if (node.operator === "if" && node.operands.length === 3) {
    const [condition, whenTrue, whenFalse] = triple(node.operands);

    const selected = buildAggregationExpression(condition, mapper);

    return ok([
      evaluates(condition, mapper, bound),
      { $eq: [{ $type: selected }, "bool"] },
      { $cond: [selected, evaluates(whenTrue, mapper, bound), evaluates(whenFalse, mapper, bound)] },
    ]);
  }

  if (node.operator === "and" || node.operator === "or") {
    const decisive = node.operator === "or";

    // Each operand's value where it evaluates and null where it raises, read once: an operand
    // written out per test would double a nested `&&` or `||` at every level.
    const operands = node.operands.map((child) =>
      guarded(evaluates(child, mapper, bound), buildAggregationExpression(child, mapper)),
    );

    return {
      $let: {
        vars: { cerbos_operands: operands },
        in: {
          $or: [
            { $in: [decisive, "$$cerbos_operands"] },
            { $allElementsTrue: [{ $map: { input: "$$cerbos_operands", in: { $eq: [{ $type: "$$this" }, "bool"] } } }] },
          ],
        },
      },
    };
  }

  if (node.operator === "filter") return { $ne: [filterValue(node, mapper, bound), null] };

  if (node.operator === "map") return { $ne: [mapValue(node, mapper, bound), null] };

  if (LAMBDA_OPERATORS.has(node.operator)) {
    throw new UnsupportedQueryPlanError(`${node.operator} inside a value has no three-valued form`);
  }

  const guard = guardFor(node, mapper);

  if (guard && !(Object.keys(guard).length === 1 && "$expr" in guard)) {
    throw new UnsupportedQueryPlanError("A guard with no aggregation form");
  }

  return ok([...node.operands.map((child) => evaluates(child, mapper, bound)), ...(guard ? [guard["$expr"]] : [])]);
};

/**
 * has(x): whether the path is stored (and, where a stored null is a missing attribute, not null),
 * or null, an error, where the selection reads through a missing to-one parent or a macro element
 * that is not a document.
 */
const presence = (node: PlanExpression, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const [operand] = node.operands;

  if (node.operands.length !== 1 || operand === undefined || !isVariable(operand)) {
    throw new UnsupportedQueryPlanError("has takes exactly one attribute reference");
  }

  const { path, relation } = resolveFieldReference(operand.name, mapper);

  if (relation && relation.type !== "one") {
    throw new UnsupportedQueryPlanError(
      `Cannot translate has(${operand.name}): a presence test over a to-many relation has no filter that matches what the application sends for it`,
    );
  }

  const field = path.join(".");
  const namesRelation = relation !== undefined && field === relation.name;
  let receiver: string | undefined;

  if (relation && !namesRelation) {
    receiver = relation.name;
  } else if (namesRelation) {
    const parent = operand.name.slice(0, Math.max(0, operand.name.lastIndexOf(".")));
    const outer = parent === "" ? undefined : relationOfReference(parent, mapper);
    receiver = outer?.type === "one" ? outer.name : undefined;
  }

  const notNull = namesRelation || isNullableReference(operand.name, mapper);
  const absent = notNull ? ["missing", "null"] : ["missing"];
  const present = { $not: [{ $in: [{ $type: buildAggregationExpression(operand, mapper) }, absent] }] };
  const receivers: MongoValue[] = [];
  const element = bound.find((variable) => operand.name.startsWith(`${variable}.`));

  if (element !== undefined) receivers.push({ $eq: [{ $type: `$$${BINDING_PREFIX}${element}` }, "object"] });

  if (receiver !== undefined) receivers.push({ $eq: [{ $type: `$${receiver}` }, "object"] });

  return receivers.length === 0 ? present : guarded(ok(receivers), present);
};

const ternary = (node: PlanExpression, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const [condition, whenTrue, whenFalse] = node.operands;

  if (!condition || !whenTrue || !whenFalse) throw new UnsupportedQueryPlanError("if requires three operands");

  return {
    $let: {
      vars: { cerbos_condition: truth(condition, mapper, bound) },
      in: {
        $switch: {
          branches: [
            { case: { $eq: ["$$cerbos_condition", true] }, then: truth(whenTrue, mapper, bound) },
            { case: { $eq: ["$$cerbos_condition", false] }, then: truth(whenFalse, mapper, bound) },
          ],
          default: null,
        },
      },
    },
  };
};

/**
 * What must hold for each variable to be readable: a nullable one is neither null nor missing, a
 * to-one parent is a document, and a macro element read through a field is a document.
 */
const variableOks = (names: string[], mapper: ScopedMapper, bound: Bound): MongoValue[] =>
  [...new Set(names)].flatMap((name) => {
    const element = bound.find((variable) => name.startsWith(`${variable}.`));

    if (element !== undefined) {
      return [{ $eq: [{ $type: `$$${BINDING_PREFIX}${element}` }, "object"] }, ...nullableOk(name, mapper)];
    }

    if (bound.includes(name)) {
      // A relation's element read as its projected field is read through a document.
      const value = buildAggregationExpression({ name }, mapper);
      const projected = isString(value) && value.includes(".");

      return [
        ...(projected ? [{ $eq: [{ $type: `$$${BINDING_PREFIX}${name}` }, "object"] }] : []),
        ...nullableOk(name, mapper),
      ];
    }

    const relation = relationOfReference(name, mapper);
    let parent: MongoValue[] = [];

    if (relation?.type === "one") {
      parent = [{ $eq: [{ $type: `$${relation.name}` }, "object"] }];
    } else if (relation?.requiresParent !== undefined) {
      // The to-one parent, stored as an array, is stored at all.
      parent = [{ $ne: [buildAggregationExpression({ name }, mapper), null] }];
    }

    return [...parent, ...nullableOk(name, mapper)];
  });

const nullableOk = (name: string, mapper: ScopedMapper): MongoValue[] =>
  isNullableReference(name, mapper)
    ? [{ $not: [{ $in: [{ $type: buildAggregationExpression({ name }, mapper) }, ["missing", "null"]] }] }]
    : [];

const lambdaParts = (node: PlanExpression, what: string) => {
  const [collection, lambda] = node.operands;
  const variable = lambda && isExpression(lambda) ? lambda.operands[1] : undefined;

  if (
    !collection ||
    !lambda ||
    !isExpression(lambda) ||
    lambda.operator !== "lambda" ||
    !variable ||
    !isVariable(variable)
  ) {
    throw new UnsupportedQueryPlanError(`${what} requires a collection and a single-variable lambda`);
  }

  return { collection, lambda, variable: variable.name };
};

/**
 * exists(), all() and exists_one() over a list: the elements' truths, folded as CEL folds them,
 * where the list is an array; an error otherwise.
 */
const macro = (node: PlanExpression, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const { collection, lambda, variable } = lambdaParts(node, node.operator);

  if (lambda.operands.length === 3) return twoVariableMacro(node, mapper, bound);
  const { input, listOk, scoped, bind } = elementScope(collection, variable, mapper, bound);

  const values = {
    $map: {
      input,
      as: `${BINDING_PREFIX}${variable}`,
      in: truth(lambda.operands[0]!, scoped, [...bound, variable]),
    },
  };

  return bind(guarded(listOk, foldMacro(node.operator, values)));
};

/**
 * exists(i, e, ...), all(i, e, ...) and exists_one(i, e, ...) over a list: CEL binds the first
 * variable to each position and the second to the element there. Over a map CEL binds a key and
 * its value instead, which a stored subdocument does not carry, so only a reference the mapper
 * declares as a list, or a list the plan builds, is iterated.
 */
const twoVariableMacro = (node: PlanExpression, mapper: ScopedMapper, bound: Bound): MongoValue => {
  const { collection, lambda } = lambdaParts(node, node.operator);
  const [body, indexVariable, elementVariable] = lambda.operands;

  if (!body || !indexVariable || !elementVariable || !isVariable(indexVariable) || !isVariable(elementVariable)) {
    throw new UnsupportedQueryPlanError(`${node.operator} requires named iteration variables`);
  }

  if (
    isVariable(collection) &&
    mapper.lookup(collection.name) === undefined &&
    relationOfReference(collection.name, mapper) === undefined
  ) {
    throw new UnsupportedQueryPlanError(
      `A two-variable ${node.operator}() over ${collection.name}, which the mapper declares neither a field nor a relation: over a map CEL ranges over its keys and values, which a stored document does not carry as the application sends them`,
    );
  }

  const index = indexVariable.name;
  const element = elementVariable.name;
  const { input, listOk, scoped: elementScoped, bind } = elementScope(collection, element, mapper, bound);
  const scoped = elementMapper(elementScoped, index, `$${BINDING_PREFIX}${index}`, undefined);

  const values = {
    $map: {
      input: { $range: [0, { $size: [input] }] },
      as: `${BINDING_PREFIX}${index}`,
      in: {
        $let: {
          vars: { [`${BINDING_PREFIX}${element}`]: { $arrayElemAt: [input, `$$${BINDING_PREFIX}${index}`] } },
          in: truth(body, scoped, [...bound, element, index]),
        },
      },
    },
  };

  return bind(guarded(listOk, foldMacro(node.operator, values)));
};

/** The elements' truths, folded as CEL folds them for `operator`. */
const foldMacro = (operator: string, values: MongoValue): MongoValue => {
  let folded: MongoValue;

  if (operator === "exists") {
    folded = { $cond: [{ $in: [true, "$$cerbos_values"] }, true, { $cond: [{ $in: [null, "$$cerbos_values"] }, null, false] }] };
  } else if (operator === "all") {
    folded = { $cond: [{ $in: [false, "$$cerbos_values"] }, false, { $cond: [{ $in: [null, "$$cerbos_values"] }, null, true] }] };
  } else {
    folded = {
      $cond: [
        { $in: [null, "$$cerbos_values"] },
        null,
        { $eq: [{ $size: { $filter: { input: "$$cerbos_values", cond: { $eq: ["$$this", true] } } } }, 1] },
      ],
    };
  }

  return { $let: { vars: { cerbos_values: values }, in: folded } };
};

/**
 * filter(): the elements whose condition is true, or null (a CEL error) where the list is not an
 * array or any element's condition raises. A relation's projection yields the projected field of
 * each kept element.
 */
export const filterValue = (node: PlanExpression, mapper: ScopedMapper, bound: Bound = mapper.bound): MongoValue => {
  const shared = mapper.shared?.get(node);

  if (shared !== undefined) return shared;

  const { collection, lambda, variable } = lambdaParts(node, "filter");
  const binding = `${BINDING_PREFIX}${variable}`;
  const { input, listOk, scoped, bind } = elementScope(collection, variable, mapper, bound);
  const truths = { $map: { input, as: binding, in: truth(lambda.operands[0]!, scoped, [...bound, variable]) } };

  // Each element beside its truth, so the condition is written once for both the error test and
  // the selection.
  let kept: MongoValue = {
    $map: {
      input: {
        $filter: {
          input: { $zip: { inputs: [input, "$$cerbos_truths"] } },
          as: "cerbos_pair",
          cond: { $arrayElemAt: ["$$cerbos_pair", 1] },
        },
      },
      as: "cerbos_pair",
      in: { $arrayElemAt: ["$$cerbos_pair", 0] },
    },
  };

  const relation = isVariable(collection) ? mapper.lookup(collection.name)?.relation : undefined;

  if (relation?.field) {
    const field = relation.fields?.[relation.field]?.field ?? relation.field;
    kept = { $map: { input: kept, as: binding, in: `$$${binding}.${field}` } };
  }

  return bind(
    guarded(listOk, {
      $let: { vars: { cerbos_truths: truths }, in: { $cond: [{ $in: [null, "$$cerbos_truths"] }, null, kept] } },
    }),
  );
};

/**
 * map(): each element's projection, or null (a CEL error) where the list is not an array or any
 * projection raises.
 */
export const mapValue = (node: PlanExpression, mapper: ScopedMapper, bound: Bound = mapper.bound): MongoValue => {
  const shared = mapper.shared?.get(node);

  if (shared !== undefined) return shared;

  const { collection, lambda, variable } = lambdaParts(node, "map");

  if (lambda.operands.length !== 2) {
    throw new UnsupportedQueryPlanError("map requires a collection and a single-variable lambda");
  }

  const binding = `${BINDING_PREFIX}${variable}`;
  const { input, listOk, scoped, bind } = elementScope(collection, variable, mapper, bound);

  // Each projection in a one-element list where it evaluates, and null where it raises: one pass
  // that writes the projection's guard and its value once each.
  const projections = {
    $map: {
      input,
      as: binding,
      in: guardedValue(lambda.operands[0]!, scoped, [...bound, variable], (value) => [value]),
    },
  };

  const projected = { $map: { input: "$$cerbos_projections", in: { $arrayElemAt: ["$$this", 0] } } };

  return bind(
    guarded(listOk, {
      $let: {
        vars: { cerbos_projections: projections },
        in: { $cond: [{ $in: [null, "$$cerbos_projections"] }, null, projected] },
      },
    }),
  );
};

type ElementScope = {
  input: MongoValue;
  listOk: MongoValue;
  scoped: ScopedMapper;
  /** Wraps the macro's whole expression in what `input` and `listOk` read. */
  bind: (macro: MongoValue) => MongoValue;
};

/**
 * A macro reads its list several times over: to test it is one, to range over it, and to pick
 * from it. Anything but a path is bound to `$$cerbos_list` and read through that, or a macro over
 * the result of another would write the inner one out at each read.
 */
const listOnce = (list: MongoValue): Pick<ElementScope, "input" | "bind"> =>
  isString(list)
    ? { input: list, bind: (macro) => macro }
    : { input: "$$cerbos_list", bind: (macro) => ({ $let: { vars: { cerbos_list: list }, in: macro } }) };

/**
 * The array a macro ranges over, what must hold for it to be one, and the mapper its body reads
 * the element with.
 */
const elementScope = (
  collection: PlanExpressionOperand,
  variable: string,
  mapper: ScopedMapper,
  bound: Bound,
): ElementScope => {
  const binding = `$${BINDING_PREFIX}${variable}`;

  if (isValue(collection)) {
    if (!Array.isArray(collection.value)) {
      throw new UnsupportedQueryPlanError("A macro over a constant that is not a list");
    }

    return {
      ...listOnce(buildConstant(collection.value)),
      listOk: true,
      scoped: elementMapper(mapper, variable, binding, undefined),
    };
  }

  // A list the plan builds from attributes (`[R.attr.a, R.attr.b].exists(...)`, a
  // concatenation): it errors where any part of it does.
  if (isExpression(collection) && isListTyped(collection)) {
    const shared = sharing(collection, mapper, bound);
    const list = listOnce(buildAggregationExpression(collection, shared.scope));

    return {
      input: list.input,
      listOk: ok([evaluates(collection, shared.scope, bound), { $isArray: [list.input] }]),
      scoped: elementMapper(shared.scope, variable, binding, undefined),
      bind: (macro) => shared.bind(list.bind(macro)),
    };
  }

  if (!isVariable(collection)) throw new UnsupportedQueryPlanError("A macro's collection must be a field or a list");
  const relation = mapper.lookup(collection.name)?.relation;

  if (relation && relation.type !== "many") {
    throw new UnsupportedQueryPlanError("A macro over a to-one relation ranges over its keys, which have no three-valued form");
  }

  let elements: MongoValue;

  if (relation?.requiresParent !== undefined) {
    elements = relationElements(relation, undefined);
  } else if (relation) {
    elements = `$${relation.name}`;
  } else {
    elements = buildAggregationExpression(collection, mapper);
  }

  const { input, bind } = listOnce(elements);
  const listOk = ok([...variableOks([collection.name], mapper, bound), { $isArray: [input] }]);

  return { input, listOk, scoped: elementMapper(mapper, variable, binding, relation), bind };
};

/**
 * The mapper a macro's body reads with: the element as `$$cel_<variable>` (its projected field
 * for a relation that names one), each element field under it, and every other key as the
 * enclosing mapper reads it.
 */
const elementMapper = (
  outer: ScopedMapper,
  variable: string,
  binding: string,
  relation: ResolvedRelation | undefined,
): ScopedMapper => {
  const nullableDefault = outer.nullableDefault;

  const lookup = (key: string): ResolvedMapperConfig | undefined => {
    if (key !== variable && !key.startsWith(`${variable}.`)) return outer.lookup(key);
    const field = key === variable ? relation?.field : key.slice(variable.length + 1);

    if (field === undefined) return { field: binding, nullable: false };
    const config = relation?.fields?.[field];
    const nested = config?.relation && { ...config.relation, name: `${binding}.${config.relation.name}` };

    const scoped: ResolvedMapperConfig = {
      field: `${binding}.${config?.field ?? field}`,
      nullable: config?.nullable ?? nullableDefault,
    };

    if (config?.valueParser) scoped.valueParser = config.valueParser;

    if (config?.valueType) scoped.valueType = config.valueType;

    if (config?.unrecognisedType) scoped.unrecognisedType = config.unrecognisedType;

    if (nested) scoped.relation = nested;

    return scoped;
  };

  return { lookup, nullableDefault, bound: [...outer.bound, variable], ...(outer.shared && { shared: outer.shared }) };
};

const TRUTH_OPERATORS = {
  exists: macro,
  all: macro,
  exists_one: macro,
  if: ternary,
  has: presence,
} satisfies Record<string, (node: PlanExpression, mapper: ScopedMapper, bound: Bound) => MongoValue>;
