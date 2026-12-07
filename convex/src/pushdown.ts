import type {
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
  Value,
} from "@cerbos/core";
import type {
  Expression,
  FilterBuilder,
  GenericTableInfo,
} from "convex/server";

import { UnsupportedQueryPlanError } from "./errors";
import type { Mapper } from "./index";
import {
  isComparisonOperator,
  isExpression,
  isNullableField,
  isValue,
  isVariable,
  operandAt,
  resolveField,
} from "./operands";
import type { ComparisonOperator } from "./operands";
import { isBoolean, isNumber, isObject, lookup, typeofValue } from "./narrowing";

/**
 * What Convex's filter engine can answer on its own, and the builder calls that answer it.
 *
 * `PUSHDOWN_RULES` is the whole list: an operator with no rule is always left to the post-filter.
 * Each rule pairs the test (`accepts`) with the emission (`emit`), and `emit` is only ever called
 * on a node its `accepts` passed, so adding a pushable operator is adding one entry.
 */

/**
 * The builder of any table. Mapped field names are runtime strings, so the filter is built over
 * every table's field paths; `FilterBuilder<T>` of a concrete table is assignable to it.
 */
export type AnyFilterBuilder = FilterBuilder<GenericTableInfo>;

type Field = ReturnType<AnyFilterBuilder["field"]>;

interface PushdownRule {
  accepts: (operands: PlanExpressionOperand[], mapper: Mapper) => boolean;
  /**
   * `negated` is whether an odd number of `not`s encloses the node. The emitted filter matches
   * exactly the documents on which the node, under that polarity, is CEL `true`. A CEL error is
   * false under BOTH polarities, so a rule whose operator can error cannot leave its negation to an
   * enclosing `q.not`, which would turn the error's `false` into `true`.
   */
  emit: (
    operands: PlanExpressionOperand[],
    q: AnyFilterBuilder,
    mapper: Mapper,
    operator: string,
    negated: boolean,
  ) => Expression<boolean>;
}

type Comparison = (
  q: AnyFilterBuilder,
  field: Field,
  literal: Value,
) => Expression<boolean>;

/**
 * CEL reads an int64 field holding `3n` as equal to the plan's `3`, while Convex orders every int64
 * apart from every float64: an integral literal matches either representation, and 0 matches -0,
 * which Convex also keeps apart. A literal outside int64 has no int64 representation.
 */
const equalsLiteral = (q: AnyFilterBuilder, field: Field, literal: Value): Expression<boolean> =>
  literal === 0
    ? q.or(q.eq(field, 0), q.eq(field, -0), q.eq(field, 0n))
    : isNumber(literal) && Number.isInteger(literal) && literal >= -(2 ** 63) && literal < 2 ** 63
      ? q.or(q.eq(field, literal), q.eq(field, BigInt(literal)))
      : q.eq(field, literal);

// Convex equates NaN with NaN and tells -0 from 0 inside a list or map, so those literals stay in
// the post-filter.
const engineEquatable = (literal: Value): boolean =>
  isNumber(literal)
    ? !Number.isNaN(literal)
    : isObject(literal)
      ? !Object.values(literal).some((v) => isNumber(v) || !engineEquatable(v))
      : true;

const CONVEX_COMPARISON: Record<ComparisonOperator, Comparison> = {
  eq: (q, field, literal) => equalsLiteral(q, field, literal),
  ne: (q, field, literal) => q.not(equalsLiteral(q, field, literal)),
  // Convex orders -0 below 0, so each bound takes the zero that keeps -0 and 0 on the same side.
  lt: (q, field, literal) => q.lt(field, literal === 0 ? -0 : literal),
  le: (q, field, literal) => q.lte(field, literal === 0 ? 0 : literal),
  gt: (q, field, literal) => q.gt(field, literal === 0 ? 0 : literal),
  ge: (q, field, literal) => q.gte(field, literal === 0 ? -0 : literal),
};

/** `5 < x` is `x > 5`: the comparison that holds once the operands are swapped. */
const MIRRORED_COMPARISON: Record<ComparisonOperator, ComparisonOperator> = {
  eq: "eq",
  ne: "ne",
  lt: "gt",
  le: "ge",
  gt: "lt",
  ge: "le",
};

/** A comparison's field and literal, in either order; undefined for any other operand pair. */
const fieldAndLiteral = (
  operands: PlanExpressionOperand[],
):
  | {
      field: PlanExpressionVariable;
      literal: PlanExpressionValue;
      swapped: boolean;
    }
  | undefined => {
  const [left, right] = operands;

  if (!left || !right) return undefined;

  if (isVariable(left) && isValue(right)) {
    return { field: left, literal: right, swapped: false };
  }

  if (isValue(left) && isVariable(right)) {
    return { field: right, literal: left, swapped: true };
  }

  return undefined;
};

/** `in` with the field first and a literal list second. */
const fieldInList = (
  operands: PlanExpressionOperand[],
): { field: PlanExpressionVariable; values: Value[] } | undefined => {
  const [needle, haystack] = operands;

  if (!needle || !haystack) return undefined;

  if (
    isVariable(needle) &&
    isValue(haystack) &&
    Array.isArray(haystack.value)
  ) {
    return { field: needle, values: haystack.value };
  }

  return undefined;
};

const allPushable = (operands: PlanExpressionOperand[], mapper: Mapper) =>
  operands.every((operand) => canPushToDb(operand, mapper));

/** The largest int64. Convex orders every int64 below every float64. */
const INT64_MAX = 2n ** 63n - 1n;

/**
 * A filter holding for exactly the documents whose `field` has the Convex type a JSON `literal` is
 * stored as, or undefined for a literal CEL has no ordering for at all (null, a list, a map).
 *
 * Convex orders values ACROSS types — undefined < null < int64 < float64 < boolean < string <
 * bytes < array < object — so `q.lt(field, "5")` is true for every number, and `q.gt(field, 0)`
 * for every boolean and every string. CEL has no ordering between types: the same comparison is an
 * error, which denies the document under either polarity. Each guard is bounded by the values
 * just outside the literal's own type in that order.
 */
const sameTypeAs = (
  literal: Value,
  q: AnyFilterBuilder,
  field: Field,
): Expression<boolean> | undefined => {
  switch (typeofValue(literal)) {
    case "number":
      return q.and(q.gt(field, INT64_MAX), q.lt(field, false));
    case "boolean":
      return q.and(q.gte(field, false), q.lte(field, true));
    case "string":
      return q.and(q.gte(field, ""), q.lt(field, new ArrayBuffer(0)));
    default:
      return undefined;
  }
};

/** The field and the Convex comparison of it with the literal, operand order resolved. */
const comparisonParts = (
  operands: PlanExpressionOperand[],
  q: AnyFilterBuilder,
  mapper: Mapper,
  operator: string,
) => {
  const pair = fieldAndLiteral(operands);

  if (!pair) {
    throw new UnsupportedQueryPlanError(
      `${operator} operator requires one field and one value operand`,
    );
  }

  if (!isComparisonOperator(operator)) {
    throw new UnsupportedQueryPlanError(`${operator} is not a comparison`);
  }

  const cel = operator;

  const compare =
    CONVEX_COMPARISON[pair.swapped ? MIRRORED_COMPARISON[cel] : cel];

  const field = q.field(resolveField(pair.field.name, mapper));

  return { field, literal: pair.literal.value, compare };
};

/** `==` and `!=`: CEL equality across types is false, never an error, exactly as in Convex. */
const equalityRule: PushdownRule = {
  accepts: (operands, mapper) => {
    const pair = fieldAndLiteral(operands);

    return pair !== undefined && !isNullableField(pair.field.name, mapper) && engineEquatable(pair.literal.value);
  },
  emit: (operands, q, mapper, operator, negated) => {
    const { field, literal, compare } = comparisonParts(
      operands,
      q,
      mapper,
      operator,
    );

    const compared = compare(q, field, literal);

    return negated ? q.not(compared) : compared;
  },
};

/**
 * `<`, `<=`, `>`, `>=`: pushed only behind a guard confining the field to the literal's type, and
 * the guard stays OUTSIDE any negation. `!(x < "5")` over a number is still a CEL error, so it
 * must not become Convex's `!(true)` for the same document — or, for `!(x >= "5")`, `!(false)`,
 * which returns every number (cerbos/query-plan-adapters#516).
 */
const orderingRule: PushdownRule = {
  accepts: (operands, mapper) => {
    const pair = fieldAndLiteral(operands);

    return pair !== undefined && !isNullableField(pair.field.name, mapper);
  },
  emit: (operands, q, mapper, operator, negated) => {
    const { field, literal, compare } = comparisonParts(
      operands,
      q,
      mapper,
      operator,
    );

    const guard = sameTypeAs(literal, q, field);

    // Ordering against null, a list or a map is an error for every document: false either way.
    if (guard === undefined) return q.eq(true, false);

    // Convex orders NaN above Infinity, where CEL's ordering against NaN is false.
    const compared = isNumber(literal)
      ? q.and(q.gte(field, -Infinity), q.lte(field, Infinity), compare(q, field, literal))
      : compare(q, field, literal);

    return q.and(guard, negated ? q.not(compared) : compared);
  },
};

const PUSHDOWN_RULES = {
  // Negation is pushed inward (De Morgan) rather than wrapped around the built predicate, so each
  // leaf sees its own polarity. That is sound under CEL's three-valued logic: `!(a && b)` is true
  // exactly when `!a` or `!b` is true, with an error in either counting as not true.
  and: {
    accepts: allPushable,
    emit: (operands, q, mapper, _operator, negated) =>
      junction(operands, q, mapper, negated, negated ? "or" : "and"),
  },
  or: {
    accepts: allPushable,
    emit: (operands, q, mapper, _operator, negated) =>
      junction(operands, q, mapper, negated, negated ? "and" : "or"),
  },
  not: {
    accepts: allPushable,
    emit: (operands, q, mapper, _operator, negated) =>
      emitExpression(
        operandAt(operands, 0, "not operator requires at least one operand"),
        q,
        mapper,
        !negated,
      ),
  },
  eq: equalityRule,
  ne: equalityRule,
  lt: orderingRule,
  le: orderingRule,
  gt: orderingRule,
  ge: orderingRule,
  in: {
    accepts: (operands, mapper) => {
      const membership = fieldInList(operands);

      return (
        membership !== undefined &&
        !isNullableField(membership.field.name, mapper) &&
        membership.values.every(engineEquatable)
      );
    },
    emit: (operands, q, mapper, _operator, negated) => {
      const membership = fieldInList(operands);

      if (!membership) {
        throw new UnsupportedQueryPlanError(
          "in operator requires one field and one array value",
        );
      }

      const field = resolveField(membership.field.name, mapper);
      const { values } = membership;

      const equalities = values.map((v) => equalsLiteral(q, q.field(field), v));
      const [only] = equalities;

      const built =
        only === undefined
          ? q.eq(true, false)
          : equalities.length === 1
            ? only
            : q.or(...equalities);

      return negated ? q.not(built) : built;
    },
  },
} satisfies Record<string, PushdownRule>;

const ruleFor = (operator: string): PushdownRule | undefined =>
  Object.prototype.hasOwnProperty.call(PUSHDOWN_RULES, operator)
    ? lookup(PUSHDOWN_RULES, operator)
    : undefined;

/** Whether Convex's filter engine answers `expression` exactly as CEL does. */
export const canPushToDb = (
  expression: PlanExpressionOperand,
  mapper: Mapper,
): boolean => {
  if (isValue(expression)) return true;

  // A BARE variable in boolean position is subject to the same nullability rule as one under a
  // comparison. It was exempt, which is only invisible while every bare boolean is a required
  // field: `R.attr.parent.aBool` is absent for a row with no parent, and Convex's engine cannot
  // tell an absent path from a false one, so the negation readmits every parentless row
  // (cerbos/query-plan-adapters#375). Keeping it off the engine hands it to the adapter's own CEL
  // evaluator, which has the missing-attribute error the semantics need.
  if (isVariable(expression)) return !isNullableField(expression.name, mapper);

  if (!isExpression(expression)) return false;
  const rule = ruleFor(expression.operator);

  return rule !== undefined && rule.accepts(expression.operands, mapper);
};

/** The builder calls for an expression `canPushToDb` accepted. */
export const translateExpression = (
  expression: PlanExpressionOperand,
  q: AnyFilterBuilder,
  mapper: Mapper,
): Expression<boolean> => emitExpression(expression, q, mapper, false);

const emitExpression = (
  expression: PlanExpressionOperand,
  q: AnyFilterBuilder,
  mapper: Mapper,
  negated: boolean,
): Expression<boolean> => {
  const polarised = (built: Expression<boolean>) =>
    negated ? q.not(built) : built;

  if (isValue(expression)) {
    if (isBoolean(expression.value)) {
      return polarised(q.eq(true, expression.value));
    }

    throw new UnsupportedQueryPlanError("Unexpected bare value in expression");
  }

  // Only a stored boolean is a condition: `!x` over any other value is a CEL error, so the negated
  // form matches a stored false rather than everything that is not true.
  if (isVariable(expression)) {
    return q.eq(q.field(resolveField(expression.name, mapper)), !negated);
  }

  if (!isExpression(expression)) {
    throw new UnsupportedQueryPlanError("Invalid Cerbos expression structure");
  }

  const rule = ruleFor(expression.operator);

  if (!rule) {
    throw new UnsupportedQueryPlanError(
      `Unsupported operator: ${expression.operator}`,
    );
  }

  return rule.emit(
    expression.operands,
    q,
    mapper,
    expression.operator,
    negated,
  );
};

/** `and`/`or` over operands that each carry the enclosing polarity. */
const junction = (
  operands: PlanExpressionOperand[],
  q: AnyFilterBuilder,
  mapper: Mapper,
  negated: boolean,
  combine: "and" | "or",
): Expression<boolean> => {
  if (operands.length === 0) return q.eq(true, combine === "and");
  const emitted = operands.map((op) => emitExpression(op, q, mapper, negated));
  const [only] = emitted;

  if (emitted.length === 1 && only) return only;

  return q[combine](...emitted);
};
