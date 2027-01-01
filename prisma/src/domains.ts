// Columns that hold only some strings: a Prisma enum holds its members' names, and a PostgreSQL
// uuid column reads back as a lower-case, hyphenated UUID. A literal no row holds is settled before
// Prisma binds it, and the column is read nowhere else.

import type { PlanExpressionOperand } from "@cerbos/core";

import { resolveFieldReference } from "./mapping";
import type { ResolvedFieldReference, TranslationContext } from "./mapping";
import { isNamedOperand, isOperatorOperand, isValueOperand } from "./plan";
import type { NamedOperand, OperatorOperand } from "./plan";
import { isString } from "./narrowing";
import { scopedContext } from "./types";
import { UnsupportedQueryPlanError } from "./errors";

const CANONICAL_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** An empty map: compared with a string column, CEL's equality settles it like any type mismatch. */
const NO_ROW_HOLDS: PlanExpressionOperand = { operator: "struct", operands: [] };

type Domain = { describe: string; holds: (value: string) => boolean };

function domainOf(fieldRef: ResolvedFieldReference): Domain | undefined {
  const { enumValues } = fieldRef;

  if (enumValues !== undefined) {
    return { describe: "an enum column", holds: (value) => enumValues.includes(value) };
  }

  if (fieldRef.uuid) {
    return { describe: "a uuid column", holds: (value) => CANONICAL_UUID.test(value) };
  }

  return undefined;
}

function referenceDomain(
  operand: PlanExpressionOperand,
  context: TranslationContext
): Domain | undefined {
  if (!isNamedOperand(operand)) return undefined;

  try {
    return domainOf(resolveFieldReference(operand.name, context));
  } catch {
    // Left for the translator, which refuses the reference itself.
    return undefined;
  }
}

/**
 * The plan with every comparison between such a column and a literal it never holds settled, and
 * refused where the column is read any other way. Only `==`, `!=`, `in` a literal list and
 * `has()` are kept: the enum filter Prisma offers has nothing else, and PostgreSQL orders and
 * matches a uuid neither as CEL orders and matches the string Prisma reads.
 *
 * - `x == "lit"` and `x != "lit"`: CEL compares two unequal strings, false (true) on every row
 *   holding a value. Prisma would reject an enum literal and PostgreSQL a malformed UUID, failing
 *   the whole query, or match an upper-case UUID CEL holds unequal.
 * - `x in [...]`: each member no row holds is dropped, being false for every row.
 */
export function settleColumnDomains(
  expr: PlanExpressionOperand,
  context: TranslationContext
): PlanExpressionOperand {
  if (isNamedOperand(expr)) {
    rejectRead(expr, context);

    return expr;
  }

  if (!isOperatorOperand(expr)) return expr;

  const { operator, operands } = expr;

  const settled = settleDomainComparison(expr, context);

  if (settled !== undefined) return settled;

  if (operator === "has") return expr;

  const lambda = operands[1];
  const collection = operands[0];

  if (
    collection !== undefined &&
    isNamedOperand(collection) &&
    lambda !== undefined &&
    isOperatorOperand(lambda) &&
    lambda.operator === "lambda" &&
    lambda.operands.length === 2
  ) {
    const [body, variable] = lambda.operands;
    rejectRead(collection, context);

    if (body !== undefined && variable !== undefined && isNamedOperand(variable)) {
      const scoped = scopeOf(context, collection.name, variable.name);

      return {
        operator,
        operands: [
          collection,
          { operator: "lambda", operands: [settleColumnDomains(body, scoped), variable] },
          ...operands.slice(2),
        ],
      };
    }
  }

  return { operator, operands: operands.map((operand) => settleColumnDomains(operand, context)) };
}

/** `eq`, `ne` or `in` of a column with a closed domain against literals outside it. */
function settleDomainComparison(
  expr: OperatorOperand,
  context: TranslationContext
): PlanExpressionOperand | undefined {
  const { operator, operands } = expr;

  if (operands.length !== 2) return undefined;

  if (operator === "eq" || operator === "ne") {
    const domains = operands.map((operand) => referenceDomain(operand, context));
    const index = domains.findIndex((domain) => domain !== undefined);
    const other = operands[1 - index];
    const domain = domains[index];

    if (domain === undefined || other === undefined || !isValueOperand(other)) return undefined;

    if (!isString(other.value) || domain.holds(other.value)) return expr;

    return { operator, operands: operands.map((operand, i) => (i === index ? operand : NO_ROW_HOLDS)) };
  }

  if (operator !== "in") return undefined;
  const [element, list] = operands;
  const domain = element && referenceDomain(element, context);

  if (!domain || !list || !isValueOperand(list) || !Array.isArray(list.value)) return undefined;
  const held = list.value.filter((value) => !isString(value) || domain.holds(value));

  if (held.length === 0) return { operator: "eq", operands: [element, NO_ROW_HOLDS] };

  return { operator, operands: [element, { value: held }] };
}

/** The lambda body's context, or the enclosing one where the translator will refuse the scope. */
function scopeOf(
  context: TranslationContext,
  collection: string,
  variable: string
): TranslationContext {
  try {
    return scopedContext(context, collection, variable) ?? context;
  } catch {
    return context;
  }
}

function rejectRead(operand: NamedOperand, context: TranslationContext): void {
  const domain = referenceDomain(operand, context);

  if (domain !== undefined) {
    throw new UnsupportedQueryPlanError(
      `"${operand.name}" is ${domain.describe}, which is only translated in ==, != or in ` +
        "against literals: Prisma's filter for it, or the store's comparison, differs from CEL's elsewhere"
    );
  }
}
