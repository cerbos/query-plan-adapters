import type { PlanExpressionOperand, Value } from "@cerbos/core";
import { sql } from "drizzle-orm";
import { dataTypeOf, not } from "./compat";
import { is } from "drizzle-orm";
import type { AnyColumn, SQL } from "drizzle-orm";
import { MySqlColumn } from "drizzle-orm/mysql-core";
import { PgColumn } from "drizzle-orm/pg-core";

import { exactPgOrdering } from "./collation";
import { UnsupportedQueryPlanError } from "./errors";
import {
  ARITHMETIC_OPERATORS,
  evaluateConstantNumberComparison,
  evaluateScalarValueComparison,
  findZeroCapableDivision,
  foldWithSubstitution,
  resolveConstantNumber,
} from "./arithmetic";
import type { LeafComparisonOperator } from "./arithmetic";
import { parseCelDoubleString } from "./conversion";
import { buildFilterFromExpression, guardedCase } from "./filter";
import {
  buildIndexedComparison,
  indexedListEquality,
  resolveIndexedList,
} from "./indexed";
import {
  exceedsMillisecondPrecision,
  formatRfc3339Nanoseconds,
  parseRfc3339Nanoseconds,
  sqliteInstantLiteral,
  sqliteTextInstant,
  timestampColumnForm,
} from "./timestamp";
import type { TimestampColumnForm } from "./timestamp";
import {
  buildColumnExpression,
  columnForOperand,
  isMappingConfig,
  mappingNullRepresentation,
  resolveFieldReference,
} from "./mapper";
import {
  isExpressionOperand,
  isNameOperand,
  isOperatorCall,
  isStringConversion,
  isValueOperand,
} from "./operands";
import type { ExpressionOperand } from "./operands";
import {
  applyComparison,
  applyComparisonWithExpression,
  buildNullGuard,
  constantCondition,
  bindConstant,
  operandExpression,
  UNKNOWN_CONDITION,
  withPolarity,
} from "./predicates";
import { buildOrderedListEquality, buildPositionedComparison } from "./ordered";
import { wrapCombinedRelations, wrapRelationChain } from "./relations";
import {
  buildCheckedIntComparison,
  buildValueExpression,
  isIntegerColumnReference,
  resolveScalarOperand,
} from "./values";
import type {
  BuildFilterOptions,
  ResolvedMapper,
  RelationMapping,
  ResolvedMapping,
} from "./types";
import { isBoolean, isNumber, isObject, isString, typeofValue } from "./narrowing";

/**
 * `eq`, `ne`, `lt`, `le`, `gt`, `ge` between two operands, each of which may be a field, a
 * constant, arithmetic, a ternary or an index access. The shapes are tried from the most
 * specific to the plain column-against-constant case, which is the last branch.
 */

/** One comparison being translated: its operator and the context every branch needs. */
interface ComparisonContext {
  operator: LeafComparisonOperator;
  mapper: ResolvedMapper;
  options: BuildFilterOptions;
  /** The polarity a `not` pushed down to this comparison. */
  negated: boolean;
}

/** The operators whose result is always a boolean, so a comparison with `true` / `false` is one. */
const BOOLEAN_VALUED_OPERATORS = new Set([
  "and",
  "or",
  "not",
  "matches",
  "contains",
  "startsWith",
  "endsWith",
  "in",
  "hasIntersection",
  "ancestorOf",
  "descendentOf",
  "overlaps",
  "exists",
  "exists_one",
  "all",
]);

const isBooleanValued = (operand: PlanExpressionOperand): operand is ExpressionOperand =>
  isExpressionOperand(operand) && BOOLEAN_VALUED_OPERATORS.has(operand.operator);

const LEAF_COMPARISON_OPERATORS = new Set(["eq", "ne", "lt", "le", "gt", "ge"]);

/**
 * Whether `operand` is a boolean wherever CEL evaluates it: a boolean literal or column, a
 * predicate, a logical connective, or a ternary whose two arms are.
 */
const isBooleanExpression = (operand: PlanExpressionOperand, mapper: ResolvedMapper): boolean => {
  if (isValueOperand(operand)) return isBoolean(operand.value);

  if (isNameOperand(operand)) return dataTypeOf(columnForOperand(operand, mapper)) === "boolean";

  if (!isExpressionOperand(operand)) return false;
  const { operator, operands } = operand;

  if (isBooleanValued(operand) || LEAF_COMPARISON_OPERATORS.has(operator)) return true;

  return (
    operator === "if" &&
    operands.length === 3 &&
    isBooleanExpression(operands[1]!, mapper) &&
    isBooleanExpression(operands[2]!, mapper)
  );
};

/**
 * Whether `operand` is a CEL int wherever it evaluates: an `int()` conversion, a `size()`, or a
 * ternary with such an arm. CEL types a ternary's two arms alike, so a bare integral number
 * literal on the other arm is an int as well; alone it is the plan's untyped number, which may be
 * the double CEL renders `1e+06`.
 */
const isIntExpression = (operand: PlanExpressionOperand): boolean => {
  if (!isExpressionOperand(operand)) return false;
  const { operator, operands } = operand;

  if ((operator === "int" || operator === "size") && operands.length === 1) return true;

  if (operator !== "if" || operands.length !== 3) return false;
  const arms = [operands[1]!, operands[2]!];

  const integral = (arm: PlanExpressionOperand) =>
    isIntExpression(arm) ||
    (isValueOperand(arm) && isNumber(arm.value) && Number.isSafeInteger(arm.value));

  return arms.some(isIntExpression) && arms.every(integral);
};

/** The int whose CEL rendering is exactly `text`, within the range the checked int() compares. */
const intRenderedAs = (text: string): number | undefined => {
  if (!/^-?(0|[1-9][0-9]*)$/.test(text)) return undefined;
  const value = Number(text);

  return Number.isSafeInteger(value) ? value : undefined;
};

/**
 * `string(x) == "lit"` / `!=` where `x` is a boolean or an int, lowered without rendering `x` at
 * all: CEL spells a boolean `true` / `false` and an int in plain decimal, so the comparison holds
 * exactly when `x` is the one value the literal spells, and raises wherever `x` does.
 *
 * A boolean `x` is translated in condition position, in whichever polarity the literal and the
 * comparison call for; that handles a boolean read through a to-one hop, a predicate and a ternary
 * alike, each with its own error semantics. A literal no boolean spells makes the comparison false
 * wherever `x` evaluates and an error elsewhere, so it is UNKNOWN unless `x` or `!x` holds.
 *
 * An int `x` compares with the int the literal spells; `int()` keeps its checked lowering, and a
 * literal no int spells is refused rather than guessed at.
 */
const buildRenderedComparison = (
  context: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
): SQL | undefined => {
  const { operator, mapper, options, negated } = context;
  const [conversion, literal] = isStringConversion(left) ? [left, right] : [right, left];

  if (
    !isStringConversion(conversion) ||
    !isExpressionOperand(conversion) ||
    conversion.operands.length !== 1 ||
    !isValueOperand(literal) ||
    !isString(literal.value)
  ) {
    return undefined;
  }

  const inner = conversion.operands[0]!;
  const holdsWhenEqual = (operator === "eq") !== negated;

  if (isBooleanExpression(inner, mapper)) {
    if (literal.value === "true" || literal.value === "false") {
      const spelled = literal.value === "true";

      return buildFilterFromExpression(inner, mapper, options, spelled !== holdsWhenEqual);
    }

    const definite = sql`(${buildFilterFromExpression(inner, mapper, options, false)} or ${
      buildFilterFromExpression(inner, mapper, options, true)
    })`;

    return holdsWhenEqual ? sql`(case when ${definite} then ${constantCondition(false)} end)` : definite;
  }

  if (isIntExpression(inner)) {
    const value = intRenderedAs(literal.value);

    if (value === undefined) {
      throw new UnsupportedQueryPlanError(
        `Cannot translate string() of an int compared with "${literal.value}": no int renders as ` +
          "that text, and the adapter has no SQL form for whether the int evaluates at all",
      );
    }

    return buildComparisonFilter(operator, inner, { value }, mapper, options, negated);
  }

  return undefined;
};

// Mirror map for value-first comparisons: the planner preserves source order, so
// `3 <= R.attr.aNumber` arrives as le(value, variable) and must become `aNumber >= 3`,
// never `aNumber <= 3` (see cerbos/query-plan-adapters#258/#259 for the same bug class
// in other adapters).
const MIRRORED_OPERATORS: Record<LeafComparisonOperator, LeafComparisonOperator> = {
  eq: "eq",
  ne: "ne",
  lt: "gt",
  le: "ge",
  gt: "lt",
  ge: "le",
};

/** `[side, other]` in wire order, given which side of the comparison `side` was on. */
const inWireOrder = <T>(sideIsLeft: boolean, side: T, other: T): [T, T] =>
  sideIsLeft ? [side, other] : [other, side];

/**
 * A comparison against a ternary, distributed over its branches: `(c ? a : b) op x` becomes
 * `CASE WHEN c THEN a op x WHEN NOT c THEN b op x END`, UNKNOWN when c is.
 */
const buildTernaryComparison = (
  context: ComparisonContext,
  ternary: ExpressionOperand,
  other: PlanExpressionOperand,
  ternaryIsLeft: boolean,
): SQL => {
  if (ternary.operands.length !== 3) {
    throw new UnsupportedQueryPlanError("'if' operator requires exactly three operands");
  }

  const [conditionOperand, thenOperand, elseOperand] = ternary.operands;

  if (!conditionOperand || !thenOperand || !elseOperand) {
    throw new UnsupportedQueryPlanError("'if' operator is missing operands");
  }

  const { operator, mapper, options, negated } = context;
  const condition = buildFilterFromExpression(conditionOperand, mapper, options);

  const compareBranch = (branch: PlanExpressionOperand): SQL =>
    buildComparisonFilter(
      operator,
      ...inWireOrder(ternaryIsLeft, branch, other),
      mapper,
      options,
      negated,
    );

  const thenFilter = compareBranch(thenOperand);
  const elseFilter = compareBranch(elseOperand);

  return guardedCase(condition, thenFilter, elseFilter);
};

/**
 * Fold a division whose denominator may be zero, at the comparison site.
 *
 * CEL attribute arithmetic is double-typed, so `0/0` is NaN and `x/0` is a
 * signed infinity — neither of which SQL can represent. Lowering the division
 * to NULL (SQLite's division-by-zero result) makes every comparison UNKNOWN.
 * That agrees with CEL for ORDERED comparisons, which is why `arithmetic/divide/self-division-greater-than`
 * passed, but it silently denies rows an INEQUALITY allows: `NaN != 1.0` is
 * TRUE in CEL while `NULL != 1.0` is UNKNOWN.
 *
 * Keep the three IEEE cases as CASE arms and fold each against the other
 * operand in JavaScript's own IEEE space, so no NaN or Infinity is ever bound
 * as a driver parameter. Comparing a non-finite against the finite sentinel 0
 * gives the same answer as against any finite comparand, which is the same
 * trick `buildDynamicNaNComparison` uses.
 *
 * A NULL numerator, denominator or comparand leaves the result NULL, so the
 * row stays excluded under BOTH polarities — CEL's missing-attribute deny.
 */
const buildDivisionComparison = (
  context: ComparisonContext,
  enclosing: PlanExpressionOperand,
  division: ExpressionOperand,
  other: PlanExpressionOperand,
  divisionIsLeft: boolean,
): SQL => {
  const { operator, mapper, options, negated } = context;
  const [numeratorOperand, denominatorOperand] = division.operands;

  if (!numeratorOperand || !denominatorOperand) {
    throw new UnsupportedQueryPlanError("'div' operator is missing operands");
  }

  if (
    findZeroCapableDivision(numeratorOperand) ||
    findZeroCapableDivision(denominatorOperand)
  ) {
    throw new UnsupportedQueryPlanError(
      "Nested division cannot be lowered safely: SQL may evaluate an inner zero divisor before the outer non-finite comparison guards",
    );
  }

  const numerator = buildValueExpression(numeratorOperand, mapper, options);
  const denominator = buildValueExpression(denominatorOperand, mapper, options);
  const otherExpr = buildValueExpression(other, mapper, options);

  // IEEE-754 keeps the sign of a zero, so `n / -0.0` is the OPPOSITE infinity from
  // `n / 0.0`. The planner ships the denominator verbatim (the wire operand is `-0`),
  // so a CONSTANT denominator's sign is knowable and must be applied, and an integer
  // column's zero is always positive. Any other denominator's is not: SQLite stores
  // -0.0 as 0 and no portable function reads the sign bit, so when the two infinities
  // answer the comparison differently the shape is refused below.
  const constantDenominator = resolveConstantNumber(denominatorOperand);
  const denominatorIsNegativeZero = Object.is(constantDenominator, -0);

  // A zero numerator never reaches an infinite arm, so the sign cannot matter there.
  const zeroSignIsKnown =
    constantDenominator !== undefined ||
    isIntegerColumnReference(denominatorOperand, mapper) ||
    resolveConstantNumber(numeratorOperand) === 0;

  const signed = (infinity: number): number =>
    denominatorIsNegativeZero ? -infinity : infinity;

  // The comparison may sit above the division rather than on it — `div(a, b) + 1 != 2`.
  // Substitute each IEEE outcome for the division and fold the rest of the enclosing
  // expression in JavaScript's own IEEE space, so `NaN + 1.0` stays NaN instead of
  // becoming SQL NULL (which would exclude a row `NaN != 2.0` allows).
  const arm = (nonFinite: number): boolean => {
    const folded = foldWithSubstitution(enclosing, division, nonFinite);

    if (folded === undefined) {
      throw new UnsupportedQueryPlanError(
        "Cannot translate arithmetic over a division whose denominator may be zero: " +
          "the surrounding expression mixes the non-finite result with a column, and " +
          "SQL has no NaN or Infinity to carry it through",
      );
    }

    const result = evaluateConstantNumberComparison(
      operator,
      ...inWireOrder(divisionIsLeft, folded, 0),
    );

    return result !== negated;
  };

  const armFilter = (holds: boolean): SQL => (holds ? sql`true` : sql`false`);

  const positiveArm = arm(signed(Number.POSITIVE_INFINITY));
  const negativeArm = arm(signed(Number.NEGATIVE_INFINITY));

  if (!zeroSignIsKnown && positiveArm !== negativeArm) {
    throw new UnsupportedQueryPlanError(
      "Cannot translate a division by a column that may hold a signed zero: CEL divides by " +
        "-0.0 to the opposite infinity from 0.0 and the comparison tells them apart, but SQLite " +
        "stores -0.0 as 0 and no SQL dialect has a portable way to read the sign of a zero",
    );
  }

  const enclosingExpr = buildValueExpression(enclosing, mapper, options);

  const finite = applyComparisonWithExpression(
    operator,
    ...inWireOrder(divisionIsLeft, enclosingExpr, otherExpr),
  );

  // Only the operands that reach a column can be NULL; a constant one is settled here, and
  // asking PostgreSQL `$1 IS NULL` about a bare parameter is an error, not a redundancy.
  const nullGuard = buildNullGuard(
    operandExpression(numerator, numeratorOperand),
    operandExpression(denominator, denominatorOperand),
    operandExpression(otherExpr, other),
  );

  const ieeeArms = sql`
      when ${denominator} = 0 and ${numerator} = 0 then ${armFilter(arm(Number.NaN))}
      when ${denominator} = 0 and ${numerator} > 0 then ${armFilter(positiveArm)}
      when ${denominator} = 0 then ${armFilter(negativeArm)}
      else ${withPolarity(finite, negated)}
    end)`;

  return nullGuard
    ? sql`(case
      when ${nullGuard} then null ${ieeeArms}`
    : sql`(case ${ieeeArms}`;
};

/**
 * A comparison against a NaN constant. Every IEEE comparison with NaN has the same result for
 * every present value: only != is true. Preserve SQL NULL as UNKNOWN so a missing CEL attribute
 * still denies under either polarity, without ever sending a NaN parameter to a driver.
 */
const buildDynamicNaNComparison = (
  context: ComparisonContext,
  dynamicOperand: PlanExpressionOperand,
  nanIsLeft: boolean,
): SQL => {
  const { operator, mapper, options, negated } = context;
  const dynamic = resolveScalarOperand(dynamicOperand, mapper, options);

  const presentResult = evaluateConstantNumberComparison(
    operator,
    ...inWireOrder(nanIsLeft, Number.NaN, 0),
  );

  const presentCondition = presentResult ? sql`true` : sql`false`;
  const filter = sql`(case when ${dynamic.expr} is null then null else ${presentCondition} end)`;

  const reference = isNameOperand(dynamicOperand)
    ? dynamicOperand.name
    : `'${operator}' operand`;

  return withPolarity(
    wrapRelationChain(dynamic.relations, filter, reference, options),
    negated,
  );
};

/**
 * Operands of two different CEL types. CEL's heterogeneous equality makes `eq` false and `ne`
 * true for present values, and an ordering between them is a no-overload error (UNKNOWN). SQL
 * would instead coerce one side — MySQL reads `'true'` as 0 — so the answer is spelled out.
 */
const buildMixedTypeComparison = (
  context: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
): SQL => {
  const { operator, mapper, options, negated } = context;

  const declaresExplicitNull = (operand: PlanExpressionOperand): boolean =>
    isNameOperand(operand) &&
    mappingNullRepresentation(
      resolveFieldReference(operand.name, mapper).mapping,
    ) === "explicit";

  // A `string()` over a NULL boolean is NULL (`buildBooleanString`), and arithmetic over a NULL
  // column is NULL: CEL raises there.
  const canBeNull = (operand: PlanExpressionOperand): boolean =>
    isStringConversion(operand) ||
    (isExpressionOperand(operand) && operand.operator in ARITHMETIC_OPERATORS) ||
    (isNameOperand(operand) && !declaresExplicitNull(operand));

  const leftResolved = resolveScalarOperand(left, mapper, options);
  const rightResolved = resolveScalarOperand(right, mapper, options);

  const nullGuard = buildNullGuard(
    { expr: leftResolved.expr, canBeNull: canBeNull(left) },
    { expr: rightResolved.expr, canBeNull: canBeNull(right) },
  );

  const bothExplicitNull = [left, right].every(declaresExplicitNull);

  const equality = bothExplicitNull
    ? sql`(${leftResolved.expr} is null and ${rightResolved.expr} is null)`
    : sql`false`;

  const present =
    operator === "eq"
      ? equality
      : operator === "ne"
        ? bothExplicitNull
          ? not(equality)
          : sql`true`
        : // A boolean UNKNOWN on every dialect; bare NULL is inferred as text by
          // PostgreSQL when both CASE arms are NULL, and NOT then rejects it.
          sql`(null = true)`;

  const comparison = nullGuard
    ? sql`(case when ${nullGuard} then null else ${present} end)`
    : present;

  const filter = wrapCombinedRelations(
    comparison,
    leftResolved.relations,
    rightResolved.relations,
    "mixed-type comparison",
    options,
  );

  return withPolarity(filter, negated);
};

/**
 * The fractional-second digits every value of a native timestamp column carries at most, read off
 * its Drizzle declaration: a PostgreSQL `timestamp`'s `precision` (the server's default is 6), a
 * MySQL `datetime` / `timestamp`'s `fsp` (MySQL's default is 0).
 */
const timestampColumnDigits = (column: AnyColumn): number | undefined => {
  if (is(column, PgColumn) && column.columnType.startsWith("PgTimestamp")) {
    return "precision" in column && isNumber(column.precision) ? column.precision : 6;
  }

  if (
    is(column, MySqlColumn) &&
    (column.columnType.startsWith("MySqlDateTime") || column.columnType.startsWith("MySqlTimestamp"))
  ) {
    return "fsp" in column && isNumber(column.fsp) ? column.fsp : 0;
  }

  return undefined;
};

/** A bare attribute typed "timestamp": its column may not hold the spelling the caller sends. */
const readsNativeInstant = (operand: PlanExpressionOperand, mapper: ResolvedMapper): boolean => {
  if (!isNameOperand(operand)) return false;
  const { mapping } = resolveFieldReference(operand.name, mapper);

  return isMappingConfig(mapping) && mapping.valueType === "timestamp";
};

/** `timestamp(<field typed "timestamp">)` over a column, with how that column compares instants. */
const timestampColumnOperand = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
): { name: string; resolved: ResolvedMapping; form: TimestampColumnForm } | undefined => {
  const field = timestampField(operand, mapper);

  if (field === undefined) return undefined;
  const resolved = resolveFieldReference(field.name, mapper);
  const column = isMappingConfig(resolved.mapping) ? resolved.mapping.column : undefined;

  if (column === undefined) return undefined;

  return { name: field.name, resolved, form: timestampColumnForm(column, field.name) };
};

/** `timestamp("<literal>")`, as its literal. */
const timestampLiteral = (operand: PlanExpressionOperand): string | undefined => {
  if (!isOperatorCall(operand, "timestamp") || !isExpressionOperand(operand)) return undefined;
  const [inner] = operand.operands;

  return operand.operands.length === 1 &&
    inner !== undefined &&
    isValueOperand(inner) &&
    isString(inner.value)
    ? inner.value
    : undefined;
};

/**
 * A timestamp comparison with a SQLite text column on either side. Both sides are brought to the
 * one fixed-width UTC form (`sqliteTextInstant`, `sqliteInstantLiteral`), whose string order is
 * instant order, at CEL's nanosecond resolution, so no literal needs a grid point. The other side
 * must be a `timestamp()` literal or another such column: anything else would meet the rewritten
 * string in a comparison that knows nothing of its form.
 */
const buildSqliteTextTimestampComparison = (
  context: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
): SQL | undefined => {
  const { operator, mapper, options, negated } = context;
  const leftColumn = timestampColumnOperand(left, mapper);
  const rightColumn = timestampColumnOperand(right, mapper);

  if (leftColumn?.form !== "sqlite-text" && rightColumn?.form !== "sqlite-text") return undefined;
  const reference = (leftColumn ?? rightColumn)!.name;

  type ComparisonSide = { expr: SQL; relations: RelationMapping[] };

  const side = (
    operand: PlanExpressionOperand,
    column: ReturnType<typeof timestampColumnOperand>,
  ): ComparisonSide => {
    if (column?.form === "sqlite-text") {
      return {
        expr: sqliteTextInstant(buildColumnExpression(column.resolved.mapping, column.name)),
        relations: column.resolved.relations,
      };
    }

    const literal = timestampLiteral(operand);

    if (column === undefined && literal !== undefined) {
      return { expr: sql`${sqliteInstantLiteral(literal)}`, relations: [] };
    }

    throw new UnsupportedQueryPlanError(
      `Cannot compare the SQLite text timestamp '${reference}' with anything but a timestamp() ` +
        "constant or another SQLite text timestamp: the stored string is compared in a rewritten " +
        "UTC form that nothing else is written in",
    );
  };

  const leftSide = side(left, leftColumn);
  const rightSide = side(right, rightColumn);

  return withPolarity(
    wrapCombinedRelations(
      applyComparisonWithExpression(operator, leftSide.expr, rightSide.expr),
      leftSide.relations,
      rightSide.relations,
      reference,
      options,
    ),
    negated,
  );
};

/**
 * A typed timestamp column compared with a literal finer than the adapter binds — in practice the
 * planner's `now()`, which it folds at nanosecond precision.
 *
 * Rounding the literal would compare a different instant. But every value the column holds lies on
 * its precision grid `g`, and between two grid points there is no value to disagree about, so each
 * ordering has an exact equivalent against a grid point: `c < T` is `c < ceil(T)`, `c <= T` is
 * `c <= floor(T)`, `c > T` is `c > floor(T)` and `c >= T` is `c >= ceil(T)`. An off-grid `T` equals
 * no value, so `==` is false and `!=` true for every present row; a NULL column stays UNKNOWN, as
 * everywhere else a timestamp is compared. With the column's grid unknown, the shape is refused.
 */
const buildOffGridTimestampComparison = (
  context: ComparisonContext,
  operator: LeafComparisonOperator,
  field: { name: string },
  literal: string,
): SQL => {
  const { mapper, options, negated } = context;
  const resolved = resolveFieldReference(field.name, mapper);
  const column = isMappingConfig(resolved.mapping) ? resolved.mapping.column : undefined;
  const digits = column === undefined ? undefined : timestampColumnDigits(column);

  if (digits === undefined || digits > 9) {
    throw new UnsupportedQueryPlanError(
      `Cannot compare '${field.name}' with a timestamp finer than a millisecond (${literal}): ` +
        "the column's precision is not declared on a PostgreSQL timestamp or a MySQL datetime or " +
        "timestamp, so no grid point is known to compare against instead",
    );
  }

  const instant = parseRfc3339Nanoseconds(literal);
  const grid = 10n ** BigInt(9 - digits);
  const remainder = ((instant % grid) + grid) % grid;
  const floor = instant - remainder;
  const ceil = remainder === 0n ? floor : floor + grid;
  const expr = buildColumnExpression(resolved.mapping, field.name);

  const bound = (nanoseconds: bigint): SQL =>
    sql`${formatRfc3339Nanoseconds(nanoseconds, digits)}`;

  const comparison =
    remainder === 0n
      ? applyComparisonWithExpression(operator, expr, bound(floor))
      : operator === "lt"
        ? sql`${expr} < ${bound(ceil)}`
        : operator === "le"
          ? sql`${expr} <= ${bound(floor)}`
          : operator === "gt"
            ? sql`${expr} > ${bound(floor)}`
            : operator === "ge"
              ? sql`${expr} >= ${bound(ceil)}`
              : sql`(case when ${expr} is null then null else ${constantCondition(operator === "ne")} end)`;

  return withPolarity(
    wrapRelationChain(resolved.relations, comparison, field.name, options),
    negated,
  );
};

/** `timestamp(<field typed "timestamp">)`, as the field it converts. */
const timestampField = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
): { name: string } | undefined => {
  if (!isOperatorCall(operand, "timestamp") || !isExpressionOperand(operand)) return undefined;
  const [inner] = operand.operands;

  if (operand.operands.length !== 1 || inner === undefined || !isNameOperand(inner)) {
    return undefined;
  }

  const { mapping } = resolveFieldReference(inner.name, mapper);

  return isMappingConfig(mapping) && mapping.valueType === "timestamp" ? inner : undefined;
};

/** `timestamp("<literal>")` whose literal has non-zero digits below the millisecond. */
const subMillisecondTimestampLiteral = (operand: PlanExpressionOperand): string | undefined => {
  if (!isOperatorCall(operand, "timestamp") || !isExpressionOperand(operand)) return undefined;
  const [inner] = operand.operands;

  return operand.operands.length === 1 &&
    inner !== undefined &&
    isValueOperand(inner) &&
    isString(inner.value) &&
    exceedsMillisecondPrecision(inner.value)
    ? inner.value
    : undefined;
};

/**
 * `string(x) == "lit"` / `!=` over a number column, lowered without a CAST (which would render the
 * number in the store's format, not CEL's — see `UNSUPPORTED_CONVERSIONS` in `values.ts`).
 *
 * CEL's `string()` over a double is a function, so the equality holds exactly when `x` is the one
 * double CEL spells `lit` (`parseCelDoubleString`), and a numeric comparison against that double
 * says so. When no double is spelled `lit` — `"2.0"`, `"1e6"`, `"abc"` — equality is false for
 * every present row and inequality true. A NULL column is a missing attribute or a null value, for
 * which CEL's `string()` raises, so it is UNKNOWN under both polarities either way.
 *
 * Zero is refused: CEL spells `-0.0` as `"-0"`, and SQL's `x = 0` cannot tell it from `0.0`. So is
 * a non-finite spelling (`"NaN"`), which no SQL comparison reproduces on every store.
 */
const buildNumberStringComparison = (
  context: ComparisonContext,
  conversion: ExpressionOperand,
  literal: string,
): SQL => {
  const { operator, mapper, options, negated } = context;
  const inner = conversion.operands[0]!;
  const target = parseCelDoubleString(literal);

  if (target !== undefined && (target === 0 || !Number.isFinite(target))) {
    throw new UnsupportedQueryPlanError(
      `Cannot translate string() of a number compared with "${literal}": SQL cannot tell the ` +
        "doubles CEL spells differently here apart (0 from -0), or has no comparison for them " +
        "(NaN)",
    );
  }

  const dynamic = resolveScalarOperand(inner, mapper, options);

  const present =
    target === undefined
      ? sql`(case when ${dynamic.expr} is null then null else ${constantCondition(operator === "ne")} end)`
      : operator === "eq"
        ? sql`(${dynamic.expr} = ${bindConstant(target)})`
        : sql`(${dynamic.expr} <> ${bindConstant(target)})`;

  const reference = isNameOperand(inner) ? inner.name : "'string' operand";

  return withPolarity(
    wrapRelationChain(dynamic.relations, present, reference, options),
    negated,
  );
};

/** A `string()` over one number column, if `operand` is one. */
const numberStringConversion = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
): ExpressionOperand | undefined => {
  if (!isStringConversion(operand) || !isExpressionOperand(operand)) return undefined;
  const [inner] = operand.operands;

  return operand.operands.length === 1 &&
    inner !== undefined &&
    dataTypeOf(columnForOperand(inner, mapper)) === "number"
    ? operand
    : undefined;
};

/**
 * The CEL type of an operand where the plan or the mapping settles it, or `undefined`. A
 * transform owns its own comparison, so its column's type is not the operand's.
 */
const scalarType = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
): string | undefined => {
  if (isValueOperand(operand)) {
    return operand.value === null ? undefined : typeofValue(operand.value);
  }

  // CEL's `string()` returns a string whatever it converts. Typing it here routes
  // `string(flag) == R.attr.aNumber` to the heterogeneous-equality arm, where MySQL would
  // otherwise coerce `'true'` to 0 and match every row whose number is 0.
  if (isStringConversion(operand)) return "string";

  // CEL has no mixed-type arithmetic, so an operand of a known type types the result: `+` over a
  // string is a concatenation, and over a number, like `-`, `*`, `/` and `%`, a number. Untyped
  // here, `aString < aNumber + 1` reached SQL, where SQLite compares the two as text
  // (cerbos/query-plan-adapters#575).
  if (isExpressionOperand(operand) && operand.operator in ARITHMETIC_OPERATORS) {
    const types = operand.operands.map((inner) => scalarType(inner, mapper));

    if (operand.operator === "add" && types.includes("string")) return "string";

    return types.includes("number") ? "number" : undefined;
  }

  if (isNameOperand(operand)) {
    const mapping = resolveFieldReference(operand.name, mapper).mapping;

    if (isMappingConfig(mapping) && mapping.transform) return undefined;
  }

  return dataTypeOf(columnForOperand(operand, mapper));
};

const SCALAR_TYPES = new Set(["string", "number", "boolean"]);

/** A field reached through a to-many relation outside the lambda that iterates it. */
const readsElementRows = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
  options: BuildFilterOptions,
): boolean =>
  isNameOperand(operand) &&
  resolveFieldReference(operand.name, mapper).relations.some(
    (relation) => relation.type === "many" && !options.skipRelations?.has(relation),
  );

const isOrdering = (operator: LeafComparisonOperator): boolean =>
  operator !== "eq" && operator !== "ne";

/** Every column the operands read, however deeply nested. */
const operandColumns = (operands: PlanExpressionOperand[], mapper: ResolvedMapper): AnyColumn[] =>
  operands.flatMap((operand) =>
    isExpressionOperand(operand)
      ? operandColumns(operand.operands, mapper)
      : [columnForOperand(operand, mapper)].filter((column) => column !== undefined),
  );

/** Two fields, each possibly behind a relation. */
const buildFieldToFieldComparison = (
  context: ComparisonContext,
  left: { name: string },
  right: { name: string },
): SQL => {
  const { operator, mapper, options } = context;
  const leftResolved = resolveFieldReference(left.name, mapper);
  const rightResolved = resolveFieldReference(right.name, mapper);

  if (
    [leftResolved.mapping, rightResolved.mapping].some(
      (mapping) => isMappingConfig(mapping) && mapping.valueType === "timestamp",
    )
  ) {
    throw new UnsupportedQueryPlanError(
      "Bare temporal field comparison cannot preserve CEL string equality: SQL timestamp columns discard the original lexical spelling; compare timestamp(...) values instead",
    );
  }

  const [leftExpr, rightExpr] = isOrdering(operator)
    ? exactPgOrdering(
        [columnForOperand({ name: left.name }, mapper), columnForOperand({ name: right.name }, mapper)],
        buildColumnExpression(leftResolved.mapping, left.name),
        buildColumnExpression(rightResolved.mapping, right.name),
      )
    : [
        buildColumnExpression(leftResolved.mapping, left.name),
        buildColumnExpression(rightResolved.mapping, right.name),
      ];

  const comparison = applyComparisonWithExpression(
    operator,
    leftExpr,
    rightExpr,
    mappingNullRepresentation(leftResolved.mapping) === "explicit",
    mappingNullRepresentation(rightResolved.mapping) === "explicit",
  );

  return wrapCombinedRelations(
    comparison,
    leftResolved.relations,
    rightResolved.relations,
    left.name,
    options,
  );
};

/** A field against a constant, the field on the left (a value-first comparison is mirrored). */
const buildFieldToConstantComparison = (
  context: ComparisonContext,
  operator: LeafComparisonOperator,
  field: { name: string },
  value: { value: Value },
): SQL => {
  const resolved = resolveFieldReference(field.name, context.mapper);

  const comparison = applyComparison(
    resolved.mapping,
    operator,
    value.value,
    context.options,
  );

  return wrapRelationChain(
    resolved.relations,
    comparison,
    field.name,
    context.options,
  );
};

type ComparisonStage = (
  context: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
) => SQL | undefined;

const isEquality = (operator: LeafComparisonOperator): operator is "eq" | "ne" =>
  operator === "eq" || operator === "ne";

const isListLiteral = (operand: PlanExpressionOperand): operand is { value: Value[] } =>
  isValueOperand(operand) && Array.isArray(operand.value);

/** Each operand beside the other, with the operator as that order reads it. */
const orientations = (
  operator: LeafComparisonOperator,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
) =>
  [
    { operand: left, other: right, operator, operandIsLeft: true },
    { operand: right, other: left, operator: MIRRORED_OPERATORS[operator], operandIsLeft: false },
  ] as const;

// An attribute is a JSON value — a string, number, boolean, null, list or map — never a CEL
// timestamp, whatever the column stores. Against a timestamp, an ordering is a no-overload error,
// denied under both polarities, and heterogeneous equality makes `==` false and `!=` true. Only
// a `timestamp(attribute)` conversion compares as an instant.
const compareAttributeWithTimestamp: ComparisonStage = (context, left, right) => {
  const isAttribute = (operand: PlanExpressionOperand) =>
    isNameOperand(operand) && operand.name.startsWith("request.");

  const bareAgainstTimestamp =
    (isAttribute(left) && isOperatorCall(right, "timestamp")) ||
    (isAttribute(right) && isOperatorCall(left, "timestamp"));

  if (bareAgainstTimestamp) {
    if (!isEquality(context.operator)) return UNKNOWN_CONDITION;

    if (timestampLiteral(isAttribute(left) ? right : left) === undefined) {
      throw new UnsupportedQueryPlanError(
        "A bare attribute compared with timestamp() over a non-literal: CEL answers by type, false for == and true for !=, only where the converted value is present",
      );
    }

    return buildMixedTypeComparison(context, left, right);
  }

  if (
    [left, right].some((operand) => readsNativeInstant(operand, context.mapper)) &&
    ![left, right].some((operand) => isValueOperand(operand) && operand.value === null)
  ) {
    throw new UnsupportedQueryPlanError(
      "A timestamp attribute compared without timestamp() is a CEL string comparison, which a timestamp column cannot reproduce: it keeps the instant, not the spelling the caller sends",
    );
  }

  return undefined;
};

/** Positional reads, list equality, and `pred == true` folded into the predicate's polarity. */
const compareElementsAndPredicates: ComparisonStage = (context, left, right) => {
  const { operator, mapper, options, negated } = context;
  const indexed = [left, right].find((operand) => isOperatorCall(operand, "index"));

  if (indexed && isExpressionOperand(indexed)) {
    return buildIndexedComparison(operator, indexed, indexed === left ? right : left, mapper, options, negated);
  }

  const wholeValue = isEquality(operator)
    ? buildRenderedComparison(context, left, right) ??
      buildOrderedListEquality(operator, left, right, mapper, options, negated)
    : undefined;

  const positioned =
    wholeValue ?? buildPositionedComparison(operator, left, right, mapper, options, negated);

  if (positioned !== undefined || !isEquality(operator)) return positioned;

  // `pred == true` is `pred`, and `pred == false` is `!pred` — an error stays an error under
  // both — so the predicate is translated in condition position with the polarity folded in.
  const [predicate, literal] =
    isBooleanValued(left) && isValueOperand(right) ? [left, right] : [right, left];

  if (isBooleanValued(predicate) && isValueOperand(literal) && isBoolean(literal.value)) {
    const same = (operator === "eq") === literal.value;

    return buildFilterFromExpression(predicate, mapper, options, negated === same);
  }

  return undefined;
};

const compareTernaryOrDivision: ComparisonStage = (context, left, right) => {
  const sides = orientations(context.operator, left, right);

  for (const { operand, other, operandIsLeft } of sides) {
    if (isOperatorCall(operand, "if")) {
      return buildTernaryComparison(context, operand, other, operandIsLeft);
    }
  }

  // A zero denominator is only reachable when it is not a known non-zero constant;
  // otherwise fall through to the plain arithmetic path. The division may be nested inside
  // further arithmetic, so search the whole tree rather than only the comparison operand.
  const [leftDivision, rightDivision] = [findZeroCapableDivision(left), findZeroCapableDivision(right)];

  if (leftDivision && rightDivision) {
    // Both sides can go non-finite, and each CASE rewrite only folds its own side — the other
    // would still lower to NULL, turning `NaN != NaN` (TRUE in CEL) into UNKNOWN. Fail closed
    // rather than emit the under-granting filter.
    throw new UnsupportedQueryPlanError(
      "Cannot translate a comparison with a zero-capable division on BOTH sides: only one " +
        "side can be folded into IEEE arms, and the other would lower to SQL NULL",
    );
  }

  if (leftDivision) return buildDivisionComparison(context, left, leftDivision, right, true);

  return rightDivision && buildDivisionComparison(context, right, rightDivision, left, false);
};

const compareConstants: ComparisonStage = (context, left, right) => {
  const { operator, negated } = context;
  const leftConstant = resolveConstantNumber(left);
  const rightConstant = resolveConstantNumber(right);

  if (leftConstant !== undefined && rightConstant !== undefined) {
    return constantCondition(
      evaluateConstantNumberComparison(operator, leftConstant, rightConstant) !== negated,
    );
  }

  if (leftConstant !== undefined && Number.isNaN(leftConstant) && !isValueOperand(right)) {
    return buildDynamicNaNComparison(context, right, true);
  }

  if (rightConstant !== undefined && Number.isNaN(rightConstant) && !isValueOperand(left)) {
    return buildDynamicNaNComparison(context, left, false);
  }

  if (!isValueOperand(left) || !isValueOperand(right)) return undefined;
  const result = evaluateScalarValueComparison(operator, left.value, right.value);

  if (result === undefined) {
    throw new UnsupportedQueryPlanError(
      `'${operator}' cannot compare the provided constant value types`,
    );
  }

  return constantCondition(result !== negated);
};

const compareLists: ComparisonStage = ({ operator, mapper, options, negated }, left, right) => {
  const listField = isNameOperand(left) ? left : isNameOperand(right) ? right : undefined;
  const listLiteral = [left, right].find(isListLiteral);

  const indexed =
    listField !== undefined && listLiteral !== undefined && isEquality(operator)
      ? resolveIndexedList(listField.name, mapper)
      : undefined;

  if (indexed && listField && listLiteral) {
    const equality = indexedListEquality({
      ...indexed,
      values: listLiteral.value,
      nullIsValue:
        (mappingNullRepresentation(resolveFieldReference(listField.name, mapper).mapping) ??
          options.nullRepresentation) === "explicit",
    });

    return withPolarity(equality, (operator === "ne") !== negated);
  }

  if ([left, right].some((operand) => readsElementRows(operand, mapper, options))) {
    throw new UnsupportedQueryPlanError(
      "A field read through a to-many relation is a list, or a missing key on one object, never a scalar: compare its elements inside exists() or all(), or test membership with in",
    );
  }

  // A string, number or boolean column never equals a list, which the heterogeneous-equality
  // arm below answers; only a field that might hold a list needs the whole-list refusal.
  if (
    listField !== undefined && listLiteral !== undefined &&
    ![left, right].some((operand) => {
      const type = isNameOperand(operand) ? scalarType(operand, mapper) : undefined;

      return type !== undefined && SCALAR_TYPES.has(type);
    })
  ) {
    throw new UnsupportedQueryPlanError(
      "Whole-list comparison is not supported: a relation mapping exposes element rows, not an ordered list value",
    );
  }

  return undefined;
};

const compareConversions: ComparisonStage = (context, left, right) => {
  const { operator, mapper, options, negated } = context;

  const checkedInt =
    buildCheckedIntComparison(operator, left, right, mapper, options) ??
    buildCheckedIntComparison(MIRRORED_OPERATORS[operator], right, left, mapper, options);

  if (checkedInt !== undefined) return withPolarity(checkedInt, negated);
  const sqliteTextTimestamp = buildSqliteTextTimestampComparison(context, left, right);

  if (sqliteTextTimestamp !== undefined) return sqliteTextTimestamp;

  for (const side of orientations(operator, left, right)) {
    const field = timestampField(side.operand, mapper);
    const literal = subMillisecondTimestampLiteral(side.other);

    if (field && literal !== undefined) {
      return buildOffGridTimestampComparison(context, side.operator, field, literal);
    }
  }

  if (!isEquality(operator)) return undefined;
  const leftConversion = numberStringConversion(left, mapper);
  const rightConversion = numberStringConversion(right, mapper);

  if (leftConversion && isValueOperand(right) && isString(right.value)) {
    return buildNumberStringComparison(context, leftConversion, right.value);
  }

  if (rightConversion && isValueOperand(left) && isString(left.value)) {
    return buildNumberStringComparison(context, rightConversion, left.value);
  }

  return undefined;
};

const SCALAR_OPERATORS = new Set([...Object.keys(ARITHMETIC_OPERATORS), "lowerAscii", "upperAscii"]);

/**
 * The to-one relation chains the fields of two scalar expressions are read through, when there
 * are one or two and the expressions are arithmetic, concatenation and case folds over fields and
 * constants. The comparison is then evaluated inside those relations' subqueries, where the
 * related columns are in scope, and is UNKNOWN where a hop is absent, as CEL's missing path is.
 */
const toOneChains = (
  operands: PlanExpressionOperand[],
  mapper: ResolvedMapper,
  options: BuildFilterOptions,
): RelationMapping[][] | undefined => {
  const chains: RelationMapping[][] = [];

  const visit = (operand: PlanExpressionOperand): boolean => {
    if (isValueOperand(operand)) return true;

    if (!isNameOperand(operand)) {
      return isExpressionOperand(operand) && SCALAR_OPERATORS.has(operand.operator) && operand.operands.every(visit);
    }

    const chain = resolveFieldReference(operand.name, mapper).relations;
    const open = chain.filter((relation) => !options.skipRelations?.has(relation));

    if (open.length > 0 && !chains.some((known) => known.length === chain.length && known.every((relation, i) => relation === chain[i]))) {
      chains.push(chain);
    }

    return open.every((relation) => relation.type === "one");
  };

  return operands.every(visit) && chains.length > 0 && chains.length <= 2 ? chains : undefined;
};

const compareExpressions = (
  { operator, mapper, options: outer }: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
  ordersStrings: boolean,
): SQL => {
  const chains = toOneChains([left, right], mapper, outer);

  const options = chains
    ? { ...outer, skipRelations: new Set([...(outer.skipRelations ?? []), ...chains.flat()]) }
    : outer;

  const leftExpr = buildValueExpression(left, mapper, options);
  const rightExpr = buildValueExpression(right, mapper, options);

  const [l, r] = ordersStrings
    ? exactPgOrdering(operandColumns([left, right], mapper), leftExpr, rightExpr)
    : [leftExpr, rightExpr];

  const explicitNull = (operand: PlanExpressionOperand): boolean =>
    isNameOperand(operand) &&
    mappingNullRepresentation(resolveFieldReference(operand.name, mapper).mapping) === "explicit";

  const comparison = applyComparisonWithExpression(operator, l, r, explicitNull(left), explicitNull(right));

  return chains
    ? wrapCombinedRelations(comparison, chains[0]!, chains[1] ?? [], "scalar expression", outer)
    : comparison;
};

const compareScalars = (
  context: ComparisonContext,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
): SQL => {
  const { operator, mapper, negated } = context;
  const leftType = scalarType(left, mapper);
  const rightType = scalarType(right, mapper);

  // A map literal equals no string, number or boolean — but a JSON column may hold a map equal to
  // it, so the heterogeneous answer is only given against a scalar column.
  const isMapLiteral = (operand: PlanExpressionOperand): boolean =>
    isValueOperand(operand) && isObject(operand.value) &&
    !Array.isArray(operand.value);

  if (
    [left, right].some(isMapLiteral) &&
    ![leftType, rightType].some((type) => type && SCALAR_TYPES.has(type))
  ) {
    throw new UnsupportedQueryPlanError(
      "A map literal can only be compared with a string, number or boolean attribute",
    );
  }

  if (leftType && rightType && leftType !== rightType) {
    return buildMixedTypeComparison(context, left, right);
  }

  if (isExpressionOperand(left) || isExpressionOperand(right)) {
    const ordersStrings = isOrdering(operator) && (leftType === "string" || rightType === "string");

    return withPolarity(compareExpressions(context, left, right, ordersStrings), negated);
  }

  if (isNameOperand(left) && isNameOperand(right)) {
    return withPolarity(buildFieldToFieldComparison(context, left, right), negated);
  }

  for (const side of orientations(operator, left, right)) {
    if (isNameOperand(side.operand) && isValueOperand(side.other)) {
      return withPolarity(
        buildFieldToConstantComparison(context, side.operator, side.operand, side.other),
        negated,
      );
    }
  }

  throw new UnsupportedQueryPlanError(`'${operator}' operator requires field or value operands`);
};

/** Tried in order: the first stage that recognises the comparison answers it. */
const COMPARISON_STAGES: ComparisonStage[] = [
  compareAttributeWithTimestamp,
  compareElementsAndPredicates,
  compareTernaryOrDivision,
  compareConstants,
  compareLists,
  compareConversions,
];

export const buildComparisonFilter = (
  operator: LeafComparisonOperator,
  left: PlanExpressionOperand,
  right: PlanExpressionOperand,
  mapper: ResolvedMapper,
  options: BuildFilterOptions,
  negated: boolean,
): SQL => {
  const context: ComparisonContext = { operator, mapper, options, negated };

  for (const stage of COMPARISON_STAGES) {
    const filter = stage(context, left, right);

    if (filter !== undefined) return filter;
  }

  return compareScalars(context, left, right);
};
