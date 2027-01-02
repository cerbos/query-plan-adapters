// `cond ? a : b`, in boolean position and as an operand of a comparison. Both lower to the same
// guarded disjunction, which keeps CEL's error semantics when the condition is UNKNOWN.

import type { PlanExpressionOperand, Value } from "@cerbos/core";

import { handleRelationalOperator } from "./comparison";
import { evaluateConstantComparison } from "./evaluate";
import { rejectConstantFalse } from "./fields";
import type { PrismaFilter } from "./index";
import type { TranslationContext } from "./mapping";
import {
  CERBOS_TO_PRISMA_OPERATOR,
  assertDefined,
  isOperatorOperand,
  isValueOperand,
  normalizeBinaryOperands,
} from "./plan";
import {
  buildNegatedFilter,
  buildPrismaFilterFromCerbosExpression,
} from "./translate";
import { normalizeRfc3339Milliseconds } from "./timestamp";
import { UnsupportedQueryPlanError } from "./errors";
import { isBoolean, isString, lookup, triple } from "./narrowing";

/** What one ternary branch contributes: a known constant, or a filter to be guarded. */
type TernaryBranchPredicate =
  | { kind: "constant"; value: boolean }
  | { kind: "filter"; filter: PrismaFilter };

// The comparison that holds exactly when `operator` does not, over two definite operands.
const COMPLEMENT_OPERATOR = {
  eq: "ne",
  ne: "eq",
  lt: "ge",
  le: "gt",
  gt: "le",
  ge: "lt",
} satisfies Record<string, string>;

type TernaryOperands = {
  condition: PlanExpressionOperand;
  thenBranch: PlanExpressionOperand;
  elseBranch: PlanExpressionOperand;
};

function getTernaryOperands(operands: PlanExpressionOperand[]): TernaryOperands {
  if (operands.length !== 3) {
    throw new UnsupportedQueryPlanError(
      `if (ternary) requires exactly 3 operands (condition, then, else), got ${operands.length}`
    );
  }

  return balanceNestedCondition({
    condition: assertDefined(
      operands[0],
      "if (ternary) requires a condition operand"
    ),
    thenBranch: assertDefined(
      operands[1],
      "if (ternary) requires a then operand"
    ),
    elseBranch: assertDefined(
      operands[2],
      "if (ternary) requires an else operand"
    ),
  });
}

/** The branches of one ternary: what it is when its condition is true, then when it is false. */
type Branches = readonly [whenTrue: PlanExpressionOperand, whenFalse: PlanExpressionOperand];

/** The ternaries chainOf built. They are balanced already, and balancing one again undoes it. */
const balanced = new WeakSet<PlanExpressionOperand>();

/**
 * The chain `condition` starts: `condition` selects between `selecting[0]`, the result selects
 * between `selecting[1]`, and so on outwards. Returned with the ternaries nested as `condition`'s
 * own condition unfolded into it: `start` is the condition the innermost one reads, and `pairs`
 * every pair of branches, innermost first.
 *
 * `!c ? a : b` is `c ? b : a`. A constant condition has selected its branch already, and that
 * branch is the condition of the next ternary out; the outermost `keep` pairs are never selected
 * from, so that the caller still has a ternary to translate or refuse.
 */
function conditionChain(
  condition: PlanExpressionOperand,
  selecting: readonly Branches[],
  keep: number
) {
  // Outermost first, so the pair `start` selects between is the last.
  const pairs = [...selecting].reverse();
  let start = condition;

  for (;;) {
    if (isValueOperand(start) && isBoolean(start.value) && pairs.length > keep) {
      const [whenTrue, whenFalse] = pairs.pop()!;

      start = start.value ? whenTrue : whenFalse;
    } else if (!isOperatorOperand(start) || balanced.has(start)) {
      break;
    } else if (start.operator === "not" && start.operands.length === 1 && pairs.length > 0) {
      const [whenTrue, whenFalse] = pairs.pop()!;

      pairs.push([whenFalse, whenTrue]);
      start = start.operands[0]!;
    } else if (start.operator === "if" && start.operands.length === 3) {
      const [nested, whenTrue, whenFalse] = triple(start.operands);

      pairs.push([whenTrue, whenFalse]);
      start = nested;
    } else {
      break;
    }
  }

  return { start, pairs: pairs.reverse() };
}

/**
 * The same ternary, with the ternaries nested as its condition's own condition rearranged so that
 * a chain of `n` of them nests about `log2(n)` deep.
 *
 * A where-object has no CASE: a ternary's filter reads its condition three times (see
 * buildGuardedTernaryFilter). When that condition is a ternary, each reading reads ITS condition
 * three times, so a chain `(((c ? a1 : b1) ? a2 : b2) ? ... : bn)` multiplies the filter at every
 * level. Translated as written, five levels are more parameters than SQLite accepts.
 *
 * The chain reads `c`, then lets each pair of branches pick the next condition. Whatever the first
 * half of the chain gives, the rest is one of two shorter chains: the one that starts from the
 * middle pair's true branch, and the one that starts from its false branch. So the chain is the
 * ternary of those three, each at most half as long, and the filter grows polynomially with the
 * depth (about `n^2.3`). An erroring condition errors every ternary above it, and a branch is
 * still read only when its condition selects it, so the rows do not change.
 */
function balanceNestedCondition(ternary: TernaryOperands): TernaryOperands {
  const { start, pairs } = conditionChain(ternary.condition, [[ternary.thenBranch, ternary.elseBranch]], 1);

  return start === ternary.condition ? ternary : splitChain(start, pairs);
}

/** `start` as the condition of `pairs[0]`, whose result is the condition of `pairs[1]`, and on. */
function chainOf(start: PlanExpressionOperand, pairs: readonly Branches[]): PlanExpressionOperand {
  // A branch that starts a chain is a condition now, and may be a nest of ternaries itself.
  const whole = conditionChain(start, pairs, 0);

  if (whole.pairs.length === 0) return whole.start;

  const { condition, thenBranch, elseBranch } = splitChain(whole.start, whole.pairs);
  const ternary = { operator: "if", operands: [condition, thenBranch, elseBranch] };

  balanced.add(ternary);

  return ternary;
}

function splitChain(start: PlanExpressionOperand, pairs: readonly Branches[]): TernaryOperands {
  const middle = Math.floor((pairs.length - 1) / 2);
  const [whenTrue, whenFalse] = pairs[middle]!;
  const rest = pairs.slice(middle + 1);

  return {
    condition: chainOf(start, pairs.slice(0, middle)),
    thenBranch: chainOf(whenTrue, rest),
    elseBranch: chainOf(whenFalse, rest),
  };
}

function getConstantBooleanCondition(
  condition: PlanExpressionOperand
): boolean | undefined {
  if (!isValueOperand(condition)) {
    return undefined;
  }

  if (!isBoolean(condition.value)) {
    throw new UnsupportedQueryPlanError("if (ternary) condition must be a boolean expression");
  }

  return condition.value;
}

function buildBooleanBranchFilter(
  branch: PlanExpressionOperand,
  context: TranslationContext
): TernaryBranchPredicate {
  if (!isValueOperand(branch)) {
    return {
      kind: "filter",
      filter: buildPrismaFilterFromCerbosExpression(branch, context),
    };
  }

  if (!isBoolean(branch.value)) {
    throw new UnsupportedQueryPlanError(
      "if (ternary) branch in boolean position must be a boolean"
    );
  }

  return { kind: "constant", value: branch.value };
}

/**
 * `((cond AND then) OR NOT cond) AND (cond OR else)`, dropping whatever a constant branch makes
 * redundant.
 *
 * With the condition TRUE this is `then`, with it FALSE it is `else`, and with it UNKNOWN (a NULL
 * column) both conjuncts hold an UNKNOWN operand the other operand cannot turn TRUE, so the whole
 * ternary stays UNKNOWN under an outer NOT instead of authorizing the row. It reads the condition
 * three times; the guarded disjunction `(cond AND then) OR (NOT cond AND else) OR (cond AND NOT
 * cond)` it replaces read it four times, which is a filter a third larger for the same rows.
 *
 * "The condition is definitively FALSE" is buildNegatedFilter's contract — three-valued, so a
 * condition that is UNKNOWN (a NULL column, an erroring lambda body, an absent to-one parent)
 * selects NEITHER branch. It delegates rather than spelling a second negation. A private copy is
 * how the ternary missed the hop requirement #315/#316 added: a bare `NOT` over a chain filter is
 * TRUE when the to-one parent is absent, so the else-branch was selected for rows CEL denies
 * outright — the missing path is an evaluation error, not a false condition
 * (cerbos/query-plan-adapters#334). Delegating also gives the ternary the De Morgan push-down,
 * which a chained `and`/`or` condition needs for CEL's error absorption to survive.
 */
function buildGuardedTernaryFilter(
  condition: PlanExpressionOperand,
  thenFilter: TernaryBranchPredicate,
  elseFilter: TernaryBranchPredicate,
  context: TranslationContext
): PrismaFilter {
  const conditionTrue = buildPrismaFilterFromCerbosExpression(
    condition,
    context
  );

  // `cond ? true : false` is the condition, UNKNOWN included.
  if (
    thenFilter.kind === "constant" &&
    thenFilter.value &&
    elseFilter.kind === "constant" &&
    !elseFilter.value
  ) {
    return conditionTrue;
  }

  const conditionFalse = buildNegatedFilter(condition, context);

  // (cond AND then) OR NOT cond: `then` where the condition holds, TRUE where it is false.
  const selectsThen: PrismaFilter =
    thenFilter.kind === "filter"
      ? { OR: [{ AND: [conditionTrue, thenFilter.filter] }, conditionFalse] }
      : thenFilter.value
        ? { OR: [conditionTrue, conditionFalse] }
        : conditionFalse;

  // cond OR else: `else` where the condition is false, TRUE where it holds. A constant TRUE
  // else-branch leaves nothing to add: the first conjunct is already UNKNOWN under an UNKNOWN
  // condition.
  if (elseFilter.kind === "filter") {
    return { AND: [selectsThen, { OR: [conditionTrue, elseFilter.filter] }] };
  }

  return elseFilter.value ? selectsThen : { AND: [selectsThen, conditionTrue] };
}

function finalizeTernaryBranchPredicate(
  predicate: TernaryBranchPredicate
): PrismaFilter {
  if (predicate.kind === "filter") {
    return predicate.filter;
  }

  return predicate.value ? {} : rejectConstantFalse();
}

export function handleBooleanTernaryOperator(
  operands: PlanExpressionOperand[],
  context: TranslationContext
): PrismaFilter {
  const { condition, thenBranch, elseBranch } = getTernaryOperands(operands);
  const constantCondition = getConstantBooleanCondition(condition);

  if (constantCondition !== undefined) {
    return finalizeTernaryBranchPredicate(
      buildBooleanBranchFilter(
        constantCondition ? thenBranch : elseBranch,
        context
      )
    );
  }

  return buildGuardedTernaryFilter(
    condition,
    buildBooleanBranchFilter(thenBranch, context),
    buildBooleanBranchFilter(elseBranch, context),
    context
  );
}

/** The comparison with its ternary operand replaced by `branch`, as a branch predicate. */
// A timestamp() literal compares as its canonical instant, never against a bare string.
function constantOf(
  operand: PlanExpressionOperand | undefined
): { value: Value; timestamp: boolean } | undefined {
  if (operand === undefined) return undefined;

  if (isValueOperand(operand)) return { value: operand.value, timestamp: false };

  if (
    isOperatorOperand(operand) &&
    operand.operator === "timestamp" &&
    operand.operands.length === 1
  ) {
    const literal = operand.operands[0];

    if (literal !== undefined && isValueOperand(literal) && isString(literal.value)) {
      return { value: normalizeRfc3339Milliseconds(literal.value), timestamp: true };
    }
  }

  return undefined;
}

function buildTernaryComparisonBranch(
  operator: string,
  operands: PlanExpressionOperand[],
  ternaryIndex: number,
  branch: PlanExpressionOperand,
  context: TranslationContext,
  negated: boolean
): TernaryBranchPredicate {
  const substitutedOperands = operands.map((operand, index) =>
    index === ternaryIndex ? branch : operand
  );

  assertDefined(substitutedOperands[0], `${operator} requires a left operand`);
  assertDefined(substitutedOperands[1], `${operator} requires a right operand`);

  // Membership is not symmetric: its member stays first even when it is the constant.
  const normalized =
    operator === "in"
      ? { operator, operands: substitutedOperands }
      : normalizeBinaryOperands(operator, substitutedOperands);

  const [normalizedFirst, normalizedSecond] = normalized.operands;
  const first = constantOf(normalizedFirst);
  const second = constantOf(normalizedSecond);

  if (
    normalized.operands.length === 2 &&
    first !== undefined &&
    second !== undefined &&
    first.timestamp === second.timestamp
  ) {
    return {
      kind: "constant",
      value:
        evaluateConstantComparison(
          normalized.operator,
          first.value,
          second.value
        ) !== negated,
    };
  }

  if (!negated) {
    return {
      kind: "filter",
      filter: buildPrismaFilterFromCerbosExpression(normalized, context),
    };
  }

  const nested = tryHandleTernaryComparison(
    normalized.operator,
    normalized.operands,
    context,
    true
  );

  if (nested !== null) return { kind: "filter", filter: nested };

  if (normalized.operator === "in") {
    return {
      kind: "filter",
      filter: buildNegatedFilter(
        { operator: "in", operands: normalized.operands },
        context
      ),
    };
  }

  // Keep missing-value and relation guards inside the selected branch. Constants
  // are negated above, since !(NaN <= n) is true but NaN > n is false in CEL 0.30.
  return {
    kind: "filter",
    filter: handleRelationalOperator(
      assertDefined(
        lookup(COMPLEMENT_OPERATOR, normalized.operator),
        "Unsupported negated comparison"
      ),
      normalized.operands,
      context
    ),
  };
}

/**
 * A comparison or membership test with a ternary operand (`(c ? a : b) == x`,
 * `x in (c ? a : b)`), translated by distributing the
 * comparison into both branches; or null when `operator` is not a comparison or no operand is a
 * ternary. `negated` builds the filter for the comparison's negation instead.
 */
export function tryHandleTernaryComparison(
  operator: string,
  operands: PlanExpressionOperand[],
  context: TranslationContext,
  negated = false
): PrismaFilter | null {
  if (lookup(CERBOS_TO_PRISMA_OPERATOR, operator) === undefined && operator !== "in") {
    return null;
  }

  const ternaryIndex = operands.findIndex(
    (operand) => isOperatorOperand(operand) && operand.operator === "if"
  );

  if (ternaryIndex === -1) {
    return null;
  }

  if (operands.length !== 2) {
    throw new UnsupportedQueryPlanError(
      `${operator} with a ternary requires exactly 2 operands, got ${operands.length}`
    );
  }

  const ternary = assertDefined(
    operands[ternaryIndex],
    "Ternary comparison operand is missing"
  );

  if (!isOperatorOperand(ternary)) {
    throw new UnsupportedQueryPlanError("Ternary comparison operand must be an expression");
  }

  const { condition, thenBranch, elseBranch } = getTernaryOperands(
    ternary.operands
  );

  const branchFor = (branch: PlanExpressionOperand) =>
    buildTernaryComparisonBranch(
      operator,
      operands,
      ternaryIndex,
      branch,
      context,
      negated
    );

  const constantCondition = getConstantBooleanCondition(condition);

  if (constantCondition !== undefined) {
    return finalizeTernaryBranchPredicate(
      branchFor(constantCondition ? thenBranch : elseBranch)
    );
  }

  return buildGuardedTernaryFilter(
    condition,
    branchFor(thenBranch),
    branchFor(elseBranch),
    context
  );
}
