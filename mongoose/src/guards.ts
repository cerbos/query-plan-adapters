import type { PlanExpressionOperand } from "@cerbos/core";

import { buildEvaluationGuards } from "./aggregation";
import type { MongooseFilter } from "./index";
import type { ScopedMapper } from "./mapper";
import {
  isNullableReference,
  relationOfReference,
  resolveFieldReference,
} from "./mapper";
import { UnsupportedQueryPlanError } from "./errors";
import { LAMBDA_BINDING_OPERATORS } from "./lambda";
import { collectVariableNames, isExpression, isVariable, strictVariableNames } from "./operands";
import { isMongoDocument, type MongoValue } from "./expression";

/** `["a", "b"]`, `v` → `{ a: { b: v } }`; an empty path is `v` itself. */
export const buildFieldFilter = (path: string[], value: MongoValue): MongooseFilter => {
  const filter = path.reduceRight<MongoValue>((acc, key) => ({ [key]: acc }), value);

  if (!isMongoDocument(filter)) {
    throw new UnsupportedQueryPlanError("A field filter needs a field path or an operator document");
  }

  return filter;
};

/**
 * A single-field comparison, with the field required to exist (`requireExists`) and/or to be
 * non-null (`nullable`: a stored null is a missing Cerbos attribute) ANDed in front of it.
 */
export const buildGuardedFieldFilter = (
  path: string[],
  value: MongoValue,
  nullable: boolean,
  requireExists = false,
): MongooseFilter => {
  const filter = buildFieldFilter(path, value);

  if (!nullable && !requireExists) {
    return filter;
  }

  const guards: MongooseFilter[] = [];

  if (requireExists) {
    guards.push(buildFieldFilter(path, { $exists: true }));
  }

  if (nullable) {
    guards.push(buildFieldFilter(path, { $ne: null }));
  }

  return {
    $and: [...guards, filter],
  };
};

/** ANDs `{ field: { $ne: null } }` in front of `filter` for every nullable field the operands read. */
// An operand of && or || may be null where another decides it; its evaluation guard says when.
const namesOutsideLogic = (operand: PlanExpressionOperand): string[] =>
  isExpression(operand) && (operand.operator === "and" || operand.operator === "or")
    ? []
    : isExpression(operand)
      ? operand.operands.flatMap(namesOutsideLogic)
      : collectVariableNames(operand);

export const withNullableGuards = (
  filter: MongooseFilter,
  operands: PlanExpressionOperand[],
  mapper: ScopedMapper,
  branchesGuarded = false,
  bodiesGuarded = false,
): MongooseFilter => {
  const guardedNames = [
    ...new Set(
      operands
        .flatMap((operand) =>
          branchesGuarded ? strictVariableNames(operand, true, bodiesGuarded) : namesOutsideLogic(operand),
        )
        .filter((name) => isNullableReference(name, mapper)),
    ),
  ];

  if (guardedNames.length === 0) {
    return filter;
  }

  const guards = guardedNames.map((name) => {
    const { path } = resolveFieldReference(name, mapper);

    return buildFieldFilter(path, { $ne: null });
  });

  return { $and: [...guards, filter] };
};

/**
 * "Every to-one parent this expression dots through is present", as a Mongoose filter, or
 * undefined when it dots through none.
 *
 * CEL cannot dot through a list, so each intermediate segment of `a.b.c` is a to-ONE parent:
 * absent, the application sends no attribute at all and CEL raises a missing-path error,
 * which denies. The flattened `a.b` path a Mongo filter matches against cannot see that — an
 * absent parent and a childless parent both fail the match — so any `$nor` over it is TRUE
 * for a parentless document and returns rows the PDP denies.
 *
 * `requiresParent` already carried this for the `$size` aggregation (#309); membership,
 * `hasIntersection` and the negated count spelling reach the same chain without ever passing
 * through it (cerbos/query-plan-adapters#315, #316). Requiring the parent OUTSIDE the `$nor`
 * fixes all of them at once, and is unconditionally faithful to CEL rather than a
 * per-operator patch: a missing parent denies under BOTH polarities regardless of which
 * operator sits above the chain.
 *
 * `<parent>.0` exists exactly when the parent array is non-empty, which is how the document
 * model spells "the to-one parent was serialised" — the same test the `$size` guard makes
 * with `$ifNull`. That `$size` guard alone is not enough: it makes the count `null`, and BSON
 * orders `null` BELOW every number, so `$eq`/`$gt`/`$gte` against it are false but `$lte`/`$lt`
 * are TRUE — `size(chain) <= 0` admitted every parentless document. A filter-level conjunct
 * has no such ordering to get wrong.
 *
 * `requiresParent` only ever appears on a top-level mapping, so the paths produced here are
 * always rooted at the document. A nested `fields` entry that declared one would need its
 * path rebased onto the enclosing `$elemMatch` scope instead.
 *
 * A `type: "one"` relation needs no `requiresParent` to opt in: a to-one hop is BY DEFINITION
 * a level that can be absent, and reaching a scalar through one is a missing-path error when it
 * is. `{ path: { $ne: null } }` is the subdocument spelling of the same requirement — a missing
 * path compares equal to null in MongoDB, so it excludes both the absent and the stored-null
 * case, and on a two-level path it subsumes the level above (cerbos/query-plan-adapters#375).
 */
const buildRequiredParentsFilter = (
  operand: PlanExpressionOperand,
  mapper: ScopedMapper,
  bodiesGuarded: boolean,
): MongooseFilter | undefined => {
  const arrayParents = new Set<string>();
  const toOnePaths = new Set<string>();

  for (const name of strictVariableNames(operand, false, bodiesGuarded)) {
    const relation = relationOfReference(name, mapper);

    if (relation?.requiresParent !== undefined) {
      arrayParents.add(relation.requiresParent);
    }

    if (relation?.type === "one") {
      toOnePaths.add(relation.name);
    }
  }

  const clauses: MongooseFilter[] = [
    ...[...arrayParents].map((parentPath) => ({
      [`${parentPath}.0`]: { $exists: true },
    })),
    ...[...toOnePaths].map((path) => ({ [path]: { $ne: null } })),
  ];

  if (clauses.length === 0) {
    return undefined;
  }

  return clauses.length === 1 ? clauses[0]! : { $and: clauses };
};

/**
 * The collection variables `operand` reads as a list: the collection of a `needle in list`, a
 * `hasIntersection` operand, and the collection a `map` or other macro ranges over. Stops at a
 * lambda body, whose references are element-scoped. With `strictOnly`, also stops at `&&`, `||`
 * and a ternary, which CEL may evaluate without reading every operand.
 */
const collectListReads = (
  operand: PlanExpressionOperand,
  strictOnly: boolean,
): string[] => {
  if (!isExpression(operand)) {
    return [];
  }

  const [first, second] = operand.operands;

  switch (operand.operator) {
    case "in":
      return second && isVariable(second) ? [second.name] : [];
    case "hasIntersection":
      return operand.operands.flatMap((child) =>
        isVariable(child) ? [child.name] : collectListReads(child, strictOnly),
      );
    case "and":
    case "or":
    case "if":
      if (strictOnly) {
        return [];
      }

      break;
    default:
      if (LAMBDA_BINDING_OPERATORS.has(operand.operator)) {
        return first && isVariable(first) ? [first.name] : [];
      }
  }

  return operand.operands.flatMap((child) => collectListReads(child, strictOnly));
};

/**
 * "Every list the negated `operand` reads is stored as an array", as a Mongoose filter, or
 * undefined when it reads none (cerbos/query-plan-adapters#534).
 *
 * A list that is null or absent is a CEL error — `2 in null` has no overload, and an absent
 * attribute is a missing-path error — so `check()` denies the document under BOTH polarities.
 * MongoDB answers the membership `false` there instead (the uncast membership reads a non-array
 * as `[]`, and an `$elemMatch` over a missing array fails), which the `$nor` a negation wraps it
 * in turns into a match. `{ list: { $type: "array" } }` holds for every stored array, the empty
 * one included, and for nothing else, so requiring it OUTSIDE the `$nor` denies exactly the
 * documents CEL cannot evaluate.
 *
 * Only a membership CEL is certain to evaluate can be guarded: a list read under `&&`, `||` or a
 * ternary may be skipped by CEL, where the guard would deny a document the PDP allows. Those, and
 * a list read inside a collection predicate (whose path is element-relative), are refused.
 */
export const buildListTypeGuard = (
  operand: PlanExpressionOperand,
  mapper: ScopedMapper,
  rootScope: boolean,
): MongooseFilter | undefined => {
  const names = [...new Set(collectListReads(operand, false))];

  if (names.length === 0) {
    return undefined;
  }

  const alwaysRead = new Set(collectListReads(operand, true));

  if (!rootScope || names.some((name) => !alwaysRead.has(name))) {
    throw new UnsupportedQueryPlanError(
      "a negated membership whose list may go unevaluated, or is element-scoped, cannot be guarded " +
        "against a null or absent list, which CEL denies and a $nor would match",
    );
  }

  const paths = new Set<string>();

  for (const name of names) {
    const { path, relation } = resolveFieldReference(name, mapper);

    if (!relation) {
      paths.add(path.join("."));
    } else if (relation.type === "many" && relation.requiresParent === undefined) {
      // A to-many relation's elements live in one array on the document; a relation that
      // declares its parent is already guarded by `buildRequiredParentsFilter`.
      paths.add(relation.name);
    }
  }

  const clauses = [...paths].map((path) => ({ [path]: { $type: "array" } }));

  if (clauses.length === 0) {
    return undefined;
  }

  return clauses.length === 1 ? clauses[0]! : { $and: clauses };
};

/**
 * Keeps out every document on which an operand of `filter` could not be evaluated: a nullable
 * field that is null, a guarded expression (see `AggregationOperator.guard`) that cannot be
 * evaluated, and an absent to-one parent. Each is ANDed OUTSIDE `filter`.
 */
export const withEvaluationGuards = (
  filter: MongooseFilter,
  operands: PlanExpressionOperand[],
  mapper: ScopedMapper,
  bodiesGuarded = false,
): MongooseFilter => {
  // A ternary branch's variables are guarded only where it is selected (`branchGuards`). With
  // `bodiesGuarded`, `filter` is one aggregation expression, whose macro bodies are already null
  // where they raise, so a variable read only in a body is not required outside it.
  const guardedFilter = withNullableGuards(filter, operands, mapper, true, bodiesGuarded);

  const guards = operands.flatMap((operand) =>
    buildEvaluationGuards(operand, mapper),
  );

  // The absent to-one parent is the other way an operand can be undefined, and it belongs
  // here with the rest: a filter-level conjunct applies to whatever `filter` already is, so
  // both the plain comparison and the `$nor` a negation wraps it in inherit it (#315, #316).
  const requiredParents = operands.flatMap((operand) => {
    const parents = buildRequiredParentsFilter(operand, mapper, bodiesGuarded);

    return parents === undefined ? [] : [parents];
  });

  const conjuncts = [...guards, ...requiredParents];

  return conjuncts.length === 0
    ? guardedFilter
    : { $and: [...conjuncts, guardedFilter] };
};
