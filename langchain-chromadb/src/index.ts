import {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
  PlanKind as PK,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";
import type { Where } from "chromadb";

import { containsInexactInteger } from "./cel";
import { UnsupportedOperatorError } from "./errors";
import { compilePostFilter } from "./postFilter";
import type { PostFilter, PostFilterFields } from "./postFilter";
import { isBoolean, isFunction, isNumber, isString, isTypeofObject, pair, typeofValue } from "./narrowing";
import { rewriteSetFunctions } from "./set-functions";

export { UnsupportedOperatorError };

export type PlanKind = PK;

export const PlanKind = PK;

export interface FieldNameMapperConfig {
  field: string;
  required?: boolean;
  numericType?: "integer" | "float";
  /**
   * `"boolean"`: every value stored under the key is a boolean. `"json"`: the key holds the
   * attribute as a JSON document in a string (a list, a map, a null or a scalar), which only the
   * post-filter reads; a reference below the attribute (`R.attr.doc.field`) resolves through it.
   * Mutually exclusive with `numericType`.
   */
  valueType?: "boolean" | "json";
  /** `valueType: "json"` only: a native list key holding the non-null elements, absent when none. */
  listElements?: ListElements;
}

export interface ListElements {
  field: string;
  type: "string" | "integer";
}

type FieldNameMapperValue = string | FieldNameMapperConfig;

export type FieldMapper =
  | Record<string, FieldNameMapperValue>
  | ((key: string) => FieldNameMapperValue);

export interface QueryPlanToChromaDBArgs {
  queryPlan: PlanResourcesResponse;
  fieldNameMapper: FieldMapper;
  /**
   * Opt in to a `postFilter` for the parts of a plan Chroma's `Where` grammar cannot express.
   * Off by default: without it, such a plan throws `UnsupportedOperatorError` exactly as it would
   * if the option did not exist. See the README, "Post-filtering".
   */
  allowPostFilter?: boolean;
}

export type { PostFilter };

// Exported so a consumer can name what it is handed, as prisma and drizzle already do for theirs.
// A caller that passes the result to a function of its own — which is what composing the clause
// with an application-owned one looks like — otherwise has to write it out or reach for
// `ReturnType<typeof queryPlanToChromaDB>`. Found by `example/`, which is the only thing here that
// resolves this package through its published surface
// (docs/adr/0002-examples-install-the-packed-artifact.md).
//
// Only a conditional result carries a filter, so a caller cannot read one without narrowing on
// `kind` first, and `filters`, wherever it appears, is the whole condition
// (docs/adr/0011-denial-fails-closed-in-the-result.md).
//
// `AllowPostFilter` is `false` unless the call passes `allowPostFilter`, so a caller that has not
// opted in never sees a `postFilter`. An opted-in call's post-filtered result carries no `filters`
// at all: its `postFilter` decides the whole condition, and the conjuncts Chroma can express ride
// beside it as a `prefilter`, which only narrows the candidates. Reading `filters` off such a result
// does not compile without narrowing first.
export type QueryPlanToChromaDBResult<AllowPostFilter extends boolean = false> =
  | { kind: PK.ALWAYS_ALLOWED | PK.ALWAYS_DENIED }
  | { kind: PK.CONDITIONAL; filters: Where }
  | (AllowPostFilter extends true
      ? { kind: PK.CONDITIONAL; prefilter?: Where; postFilter: PostFilter }
      : never);

export function queryPlanToChromaDB(
  args: QueryPlanToChromaDBArgs & { allowPostFilter?: false },
): QueryPlanToChromaDBResult;
export function queryPlanToChromaDB(
  args: QueryPlanToChromaDBArgs,
): QueryPlanToChromaDBResult<boolean>;
export function queryPlanToChromaDB({
  queryPlan,
  fieldNameMapper,
  allowPostFilter = false,
}: QueryPlanToChromaDBArgs): QueryPlanToChromaDBResult<boolean> {
  if (!isBoolean(allowPostFilter)) {
    throw new TypeError("allowPostFilter must be a boolean");
  }

  switch (queryPlan.kind) {
    case PlanKind.ALWAYS_ALLOWED:
      return { kind: PlanKind.ALWAYS_ALLOWED };
    case PlanKind.ALWAYS_DENIED:
      return { kind: PlanKind.ALWAYS_DENIED };
    case PlanKind.CONDITIONAL: {
      const resolveField = fieldResolver(fieldNameMapper);
      const condition = rewriteSetFunctions(queryPlan.condition);
      refuseInexactBesideIntegerKey(condition, resolveField);

      if (!allowPostFilter) {
        return {
          kind: PlanKind.CONDITIONAL,
          filters: mapOperand(condition, resolveField),
        };
      }

      return splitCondition(condition, fieldNameMapper, resolveField);
    }

    default:
      throw Error("Invalid query plan.");
  }
}

/**
 * A key declared `numericType: "integer"` compared with a whole literal at or past 2^53. The plan
 * carries the literal as a double that may round a different int the policy wrote, so neither the
 * `Where` nor the post-filter, which reads the key as a double, can answer it exactly.
 */
function refuseInexactBesideIntegerKey(operand: PlanExpressionOperand, resolveField: FieldResolver): void {
  if (!isExpression(operand)) return;

  const variable = operand.operands.find(isVariable);
  const value = operand.operands.find(isValue);

  if (
    variable !== undefined &&
    value !== undefined &&
    resolveField(variable.name).numericType === "integer" &&
    containsInexactInteger(value.value)
  ) {
    throw new UnsupportedOperatorError(
      operand.operator,
      `${operand.operator} compares ${variable.name}, declared numericType: "integer", with a whole literal at or past 2^53, which the plan carries as a double that may round a different int the policy wrote`,
    );
  }

  for (const child of operand.operands) refuseInexactBesideIntegerKey(child, resolveField);
}

// -- the post-filter split -------------------------------------------------------------------------

/** The `Where` for `operand`, or `undefined` when Chroma cannot express it. */
function tryPushdown(
  operand: PlanExpressionOperand,
  resolveField: FieldResolver,
): Where | undefined {
  try {
    return mapOperand(operand, resolveField);
  } catch (error) {
    if (error instanceof UnsupportedOperatorError) return undefined;
    throw error;
  }
}

/**
 * An opted-in condition, split between Chroma and the post-filter. Whatever Chroma can express
 * still narrows the similarity search:
 *
 * - the whole condition, when it translates, is `filters` alone, as without the option;
 * - otherwise the post-filter evaluates the whole condition, so it is correct on its own. A root
 *   `and` also hands its expressible conjuncts to Chroma as a `prefilter`, which only narrows: a
 *   record satisfies the conjunction only if it satisfies every conjunct. Pushing half of any other
 *   shape — an `or` with an inexpressible child, say — would drop the records only the other half
 *   admits, so it carries no prefilter.
 *
 * The post-filtered part compiles before anything is returned, so a shape it cannot evaluate
 * exactly throws `UnsupportedOperatorError` here, never from the predicate.
 */
function splitCondition(
  condition: PlanExpressionOperand,
  fieldNameMapper: FieldMapper,
  resolveField: FieldResolver,
): QueryPlanToChromaDBResult<true> {
  const whole = tryPushdown(condition, resolveField);

  if (whole !== undefined) return { kind: PlanKind.CONDITIONAL, filters: whole };

  const postFilter = compilePostFilter(
    condition,
    postFilterFields(fieldNameMapper, resolveField),
  );

  const pushed =
    isExpression(condition) && condition.operator === "and"
      ? condition.operands.flatMap((conjunct) => {
          const where = tryPushdown(conjunct, resolveField);

          return where === undefined ? [] : [where];
        })
      : [];

  if (pushed.length === 0) return { kind: PlanKind.CONDITIONAL, postFilter };

  return {
    kind: PlanKind.CONDITIONAL,
    prefilter: pushed.length === 1 ? pushed[0]! : { $and: pushed },
    postFilter,
  };
}

/**
 * The mapper as the post-filter reads it. A reference is declared when the mapper has an entry for
 * it; the fallback that uses an unmapped path verbatim as a key is the pushdown's alone, because a
 * key no record carries is a missing attribute to the post-filter, and that denies records the
 * PDP allows instead of refusing the shape.
 */
function postFilterFields(
  fieldNameMapper: FieldMapper,
  resolveField: FieldResolver,
): PostFilterFields {
  const declared = (reference: string): boolean =>
    isFunction(fieldNameMapper)
      ? Boolean(fieldNameMapper(reference))
      : Object.prototype.hasOwnProperty.call(fieldNameMapper, reference);

  return {
    isMapped: (reference) =>
      declared(reference) || resolveField(reference).jsonPath !== undefined,
    metadataKey: (reference) => resolveField(reference).name,
    isBoolean: (reference) => resolveField(reference).valueType === "boolean",
    isInteger: (reference) => resolveField(reference).numericType === "integer",
    jsonPath: (reference) => resolveField(reference).jsonPath,
    jsonPresence: (reference) => {
      const field = resolveField(reference);

      const viaJson =
        field.jsonPath !== undefined ? field : resolveField.throughJson(reference);

      return viaJson?.jsonPath === undefined
        ? undefined
        : { key: viaJson.name, path: viaJson.jsonPath };
    },
  };
}

// -- the comparisons Chroma can express ------------------------------------------------------------

type ChromaLiteral = string | number | boolean;

interface Comparison {
  /** The Chroma operator the comparison is emitted as. */
  chroma: "$eq" | "$ne" | "$lt" | "$lte" | "$gt" | "$gte" | "$in" | "$nin";
  /** Validates the literal operand, refusing one Chroma metadata cannot be compared with. */
  literal: (value: Value, operator: string) => ChromaLiteral | ChromaLiteral[];
  /** The operator `not(key <op> literal)` becomes. Absent: the comparison cannot be negated. */
  negated?: string;
  /** The operator `literal <op> key` becomes once the key is moved left. Absent: no mirror. */
  mirrored?: string;
  /**
   * Chroma matches a document that is missing the metadata key, where CEL raises a
   * missing-attribute error and the PDP denies — so it is only sound over a `required` field.
   */
  matchesMissingKey?: true;
  /** An ordered comparison: a fractional threshold needs a field declared `numericType: "float"`. */
  ordered?: true;
  /**
   * Never a plan operator — only ever reached by negating one. A plan node naming it with the
   * wrong operands is therefore a shape this adapter does not know, not a malformed comparison.
   */
  negationOnly?: true;
}

/**
 * Every comparison this adapter emits, keyed by the plan operator it translates. Adding an operator
 * is adding a row here: operand validation, negation, mirroring and the optional-key and
 * fractional-threshold guards are all read from it.
 */
// prettier-ignore
const COMPARISONS: ReadonlyMap<string, Comparison> = new Map(
  Object.entries<Comparison>({
    eq:  { chroma: "$eq",  literal: requireLiteral,     negated: "ne",  mirrored: "eq" },
    ne:  { chroma: "$ne",  literal: requireLiteral,     negated: "eq",  mirrored: "ne", matchesMissingKey: true },
    lt:  { chroma: "$lt",  literal: requireNumber,      negated: "ge",  mirrored: "gt", ordered: true },
    le:  { chroma: "$lte", literal: requireNumber,      negated: "gt",  mirrored: "ge", ordered: true },
    gt:  { chroma: "$gt",  literal: requireNumber,      negated: "le",  mirrored: "lt", ordered: true },
    ge:  { chroma: "$gte", literal: requireNumber,      negated: "lt",  mirrored: "le", ordered: true },
    in:  { chroma: "$in",  literal: requireLiteralList, negated: "nin" },
    nin: { chroma: "$nin", literal: requireLiteralList, matchesMissingKey: true, negationOnly: true },
  }),
);

/** A comparison the planner emits, as opposed to any other operator or one only negation reaches. */
function isPlanComparison(operator: string): boolean {
  const comparison = COMPARISONS.get(operator);

  return comparison !== undefined && !comparison.negationOnly;
}

/** `{ field: { $op: literal } }`, once the literal has passed the comparison's validation. */
function emit(field: string, operator: string, value: Value): Where {
  const { chroma, literal, ordered } = COMPARISONS.get(operator)!;
  const validated = literal(value, operator);

  if ((operator === "eq" || ordered) && isFractional(validated)) {
    return fractional(field, operator, validated);
  }

  if (operator === "in" && Array.isArray(validated) && validated.some(isFractional)) {
    const whole = validated.filter((v) => !isFractional(v));
    const clauses = validated.filter(isFractional).map((v) => fractional(field, "eq", v));

    if (whole.length > 0) clauses.unshift(emit(field, operator, whole));

    return clauses.length === 1 ? clauses[0]! : { $or: clauses };
  }

  if (Array.isArray(validated)) {
    // Chroma rejects a `$in`/`$nin` list whose values are not all one type, so a mixed CEL list
    // (`x in ["5", 2]`) is split into one list per scalar type, and a whole number past int64 (sent
    // as a float) is split from those inside it. That is exact rather than a
    // coercion because Chroma's comparisons are type-exact, as CEL's heterogeneous equality is:
    // `"5"` never matches a stored 5, and `$nin: ["5"]` holds for every stored number. So
    // membership is the disjunction of the per-type memberships, and `nin` their conjunction.
    const groups = splitByType(validated);

    if (groups.length > 1) {
      const clauses = groups.map((group) => clause(field, chroma, group));

      return operator === "in" ? { $or: clauses } : { $and: clauses };
    }
  }

  return clause(field, chroma, validated);
}

function isFractional(value: ChromaLiteral | ChromaLiteral[]): value is number {
  return isNumber(value) && !Number.isInteger(value);
}

/**
 * `field <operator> value` for a fractional `value`. The pinned server compares a float literal
 * with integer metadata against the literal truncated toward zero (`$eq: 0.3` matches a stored 0),
 * and the client writes a whole-valued double as integer metadata, because JSON has no `2.0`. So
 * the literal is only compared between the integers around it, which compare exactly with both.
 */
function fractional(field: string, operator: string, value: number): Where {
  const below = Math.floor(value);
  const above = Math.ceil(value);

  const between: Where = {
    $and: [
      clause(field, "$gt", below),
      clause(field, "$lt", above),
      clause(field, COMPARISONS.get(operator)!.chroma, value),
    ],
  };

  switch (operator) {
    case "gt":
    case "ge":
      return { $or: [clause(field, "$gte", above), between] };
    case "lt":
    case "le":
      return { $or: [clause(field, "$lte", below), between] };
    default:
      return between;
  }
}

/** `{ field: { operator: value } }`. */
function clause(field: string, operator: string, value: ChromaLiteral | ChromaLiteral[]): Where {
  if ((Array.isArray(value) ? value : [value]).some(isUnsigned64)) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} compares ${field} with a whole number past the int64 maximum, which the client writes as an integer and Chroma rejects`,
    );
  }

  // SAFETY: a computed operator key widens past Chroma's operator union; every caller passes an
  // operator from COMPARISONS or $contains/$not_contains, with the operand type that operator takes.
  return { [field]: { [operator]: value } } as Where;
}

/**
 * The integer the client writes for `value`, or undefined where it writes a fraction or an exponent.
 * It writes the shortest round-trip digits, so -2^63 goes out as -9223372036854776000, past int64.
 */
function wireInteger(value: ChromaLiteral): bigint | undefined {
  return isNumber(value) && Number.isInteger(value) && Math.abs(value) < 1e21 ? BigInt(String(value)) : undefined;
}

/** A literal Chroma reads as a uint64 past int64, which it rejects in a where clause. */
function isUnsigned64(value: ChromaLiteral): boolean {
  const integer = wireInteger(value);

  return integer !== undefined && integer >= 2n ** 63n && integer < 2n ** 64n;
}

/** The type Chroma parses `value` as: a number written as an int64 integer is one, any other a float. */
function wireType(value: ChromaLiteral): string {
  if (!isNumber(value)) return typeofValue(value);

  const integer = wireInteger(value);

  return integer !== undefined && integer >= -(2n ** 63n) && integer < 2n ** 63n ? "integer" : "float";
}

/** A literal list partitioned by scalar type, each partition in first-appearance order. */
function splitByType(values: ChromaLiteral[]): ChromaLiteral[][] {
  const groups = new Map<string, ChromaLiteral[]>();

  for (const value of values) {
    const type = wireType(value);
    const group = groups.get(type);

    if (group) group.push(value);
    else groups.set(type, [value]);
  }

  return [...groups.values()];
}

function unsupported(operator: string): UnsupportedOperatorError {
  return new UnsupportedOperatorError(operator, `Unsupported operator ${operator}`);
}

function negationOf(operator: string): string {
  const negated = COMPARISONS.get(operator)?.negated;

  if (negated === undefined) {
    throw new UnsupportedOperatorError(
      operator,
      `Cannot negate operator ${operator}`,
    );
  }

  return negated;
}

/** `literal <op> key` as `key <op'> literal`, the only orientation a `Where` clause has. */
function mirrorOf(operator: string): string {
  if (operator === "in") {
    throw new UnsupportedOperatorError(
      operator,
      "ChromaDB filters cannot test whether a literal is contained in a metadata field",
    );
  }

  const mirrored = COMPARISONS.get(operator)?.mirrored;

  if (mirrored === undefined) {
    throw unsupported(operator);
  }

  return mirrored;
}

// -- literal operands ------------------------------------------------------------------------------

function isChromaLiteral(value: Value): value is ChromaLiteral {
  return (
    typeof value === "string" ||
    typeof value === "boolean" ||
    (typeof value === "number" && Number.isFinite(value))
  );
}

function requireLiteral(value: Value, operator: string): ChromaLiteral {
  if (!isChromaLiteral(value)) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} requires a finite number, string, or boolean literal`,
    );
  }

  return value;
}

function requireNumber(value: Value, operator: string): number {
  if (!isNumber(value) || !Number.isFinite(value)) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} requires a finite number literal`,
    );
  }

  return value;
}

function requireLiteralList(value: Value, operator: string): ChromaLiteral[] {
  if (!Array.isArray(value) || value.length === 0) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} requires a non-empty literal list`,
    );
  }

  if (!value.every(isChromaLiteral)) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} requires a list containing only finite numbers, strings, or booleans`,
    );
  }

  return value;
}

// -- metadata fields -------------------------------------------------------------------------------

type ResolvedField = {
  name: string;
  numericType?: "integer" | "float";
  valueType?: "boolean" | "json";
  listElements?: ListElements;
  required: boolean;
  /**
   * Set for a key declared `valueType: "json"`: the path from the document the key holds to the
   * referenced value, empty when the reference is the attribute itself.
   */
  jsonPath?: string[];
};

interface FieldResolver {
  (key: string): ResolvedField;
  /** The reference read through a `valueType: "json"` prefix alone, whatever its own entry says. */
  throughJson: (key: string) => ResolvedField | undefined;
}

// Fields default to optional: Chroma's $ne/$nin match records where the metadata key is absent,
// while Cerbos denies on a missing attribute. Without an explicit `required: true` assertion from
// the integrator the adapter cannot know the key is always present, so those operators are
// rejected rather than allowed to over-grant — unless the key's declared type gives the inequality
// a spelling that needs no `$ne` (`inequalityWithoutNe`).
function fieldResolver(fieldNameMapper: FieldMapper): FieldResolver {
  const lookup = (key: string): FieldNameMapperValue | undefined =>
    isFunction(fieldNameMapper)
      ? fieldNameMapper(key)
      : fieldNameMapper[key];

  const resolve = (
    key: string,
    mapped: FieldNameMapperValue | undefined,
    jsonPath?: string[],
  ): ResolvedField => {
    const field: ResolvedField =
      isString(mapped)
        ? { name: mapped, required: false }
        : mapped
          ? {
              name: mapped.field,
              numericType: mapped.numericType,
              valueType: mapped.valueType,
              listElements: mapped.listElements,
              required: mapped.required ?? false,
            }
          : { name: key, required: false };

    if (!field.name) {
      throw Error("Field name is required");
    }

    if (
      field.valueType !== undefined &&
      field.valueType !== "boolean" &&
      field.valueType !== "json"
    ) {
      throw Error(
        `Unknown valueType ${JSON.stringify(field.valueType)} for field ${field.name}`,
      );
    }

    if (field.valueType !== undefined && field.numericType !== undefined) {
      throw Error(
        `Field ${field.name} cannot declare both valueType and numericType`,
      );
    }

    if (field.listElements !== undefined) {
      const { field: key, type } = field.listElements;

      if (field.valueType !== "json") {
        throw Error(
          `Field ${field.name} declares listElements without valueType: "json"`,
        );
      }

      if (!key)
        throw Error(
          `Field ${field.name} declares listElements without a field`,
        );

      if (type !== "string" && type !== "integer") {
        throw Error(
          `Unknown listElements type ${JSON.stringify(type)} for field ${field.name}`,
        );
      }
    }

    if (field.valueType === "json") field.jsonPath = jsonPath ?? [];

    return field;
  };

  // A reference below an attribute declared `valueType: "json"` is read out of its document.
  const throughJson = (key: string): ResolvedField | undefined => {
    for (let dot = key.lastIndexOf("."); dot !== -1; dot = key.lastIndexOf(".", dot - 1)) {
      const prefix = lookup(key.substring(0, dot));

      if (isTypeofObject(prefix) && prefix.valueType === "json") {
        return resolve(key, prefix, key.substring(dot + 1).split("."));
      }
    }

    return undefined;
  };

  return Object.assign(
    (key: string): ResolvedField => {
      const mapped = lookup(key);

      if (mapped !== undefined) return resolve(key, mapped);

      return throughJson(key) ?? resolve(key, undefined);
    },
    { throughJson },
  );
}

/**
 * `key != literal` spelled without `$ne`, over a key whose declared type allows it; `undefined` when
 * it does not. Chroma's `$ne` matches a record missing the key, where CEL raises a missing-attribute
 * error and the PDP denies. `$eq`, `$lt`, `$gt` and `$gte` match only a record that carries the key,
 * so these spellings are sound whether or not the key is `required`. Each relies on the declaration
 * holding for every stored value: a string stored under a key declared boolean would be missed.
 */
function inequalityWithoutNe(
  field: ResolvedField,
  value: ChromaLiteral,
): Where | undefined {
  const key = field.name;

  if (field.valueType === "boolean" && isBoolean(value)) {
    // A stored boolean that differs from one boolean is the other one.
    return { [key]: { $eq: !value } };
  }

  if (field.numericType === "integer") {
    if (isNumber(value) && Number.isInteger(value)) {
      return {
        $or: [clause(key, "$lt", value), clause(key, "$gt", value)],
      };
    }

    if (!isNumber(value)) {
      // CEL equality across types is false, so every present integer differs from a string or
      // boolean literal. Chroma has no existence test, so presence is spelled as the whole integer
      // line, split at zero. A fractional literal is not lowered: the pinned server compares a
      // fractional threshold with integer metadata inexactly (`$lt: 0.5` misses a stored 0), so it
      // keeps the `$ne` path and its `required` gate.
      return {
        $or: [{ [key]: { $lt: 0 } }, { [key]: { $gte: 0 } }],
      };
    }
  }

  return undefined;
}

function requirePresenceFor(field: ResolvedField, operator: string): void {
  if (!field.required && COMPARISONS.get(operator)?.matchesMissingKey) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} is unsafe for optional Chroma metadata because missing fields match the filter`,
    );
  }
}

// -- the walk --------------------------------------------------------------------------------------

// Operands are classified by shape, never with `instanceof`. `instanceof` is nominal, so it
// answers "was this built by MY copy of @cerbos/core?" rather than "what kind of operand is
// this?" — and a consumer whose Cerbos client resolves a different copy of core than this
// adapter does is an ordinary npm outcome, not a misconfiguration. No dependency declaration
// prevents it: npm resolves a peer to the highest version satisfying it, not the one that
// dedupes with the rest of the tree, so every range leaves some consumer with two copies
// (cerbos/query-plan-adapters#419). The three operand types have disjoint shapes, so matching
// on them is exact and survives however many copies exist. Same trio as every other adapter.
const isExpression = (e: PlanExpressionOperand): e is PlanExpression =>
  "operator" in e;

const isValue = (e: PlanExpressionOperand): e is PlanExpressionValue =>
  "value" in e;

const isVariable = (e: PlanExpressionOperand): e is PlanExpressionVariable =>
  "name" in e;

function mapOperand(
  operand: PlanExpressionOperand,
  resolveField: FieldResolver,
  negate = false,
): Where {
  if (isVariable(operand)) {
    return mapBooleanVariable(operand, resolveField, negate);
  }

  if (!isExpression(operand)) {
    throw Error(
      `Query plan did not contain an expression for operand ${String(operand)}`,
    );
  }

  const { operator, operands } = operand;

  if (operator === "and" || operator === "or") {
    if (operands.length < 2) throw Error("Expected at least 2 operands");

    const children = operands.map((child) =>
      mapOperand(child, resolveField, negate),
    );

    // De Morgan: under negation a conjunction becomes a disjunction and vice versa.
    return (operator === "and") !== negate
      ? { $and: children }
      : { $or: children };
  }

  if (operator === "not") {
    if (operands.length !== 1 || !operands[0])
      throw Error("Expected exactly one operand");

    return mapOperand(operands[0], resolveField, !negate);
  }

  return mapComparison(operator, operands, resolveField, negate);
}

/** A bare boolean key as a condition: `key == true`, or `key != true` under negation. */
function mapBooleanVariable(
  variable: PlanExpressionVariable,
  resolveField: FieldResolver,
  negate: boolean,
): Where {
  return compare(resolveField(variable.name), "eq", !negate);
}

function mapComparison(
  planOperator: string,
  operands: PlanExpressionOperand[],
  resolveField: FieldResolver,
  negate: boolean,
): Where {
  const membership = mapListMembership(
    planOperator,
    operands,
    resolveField,
    negate,
  );

  if (membership !== undefined) return membership;

  // Checked before the operands are read, so a non-negatable shape keeps its refusal site under
  // negation whatever its operands are.
  if (negate) {
    negationOf(planOperator);
  }

  const { variable, literalFirst, value } = binaryOperands(
    planOperator,
    operands,
  );

  const oriented = literalFirst ? mirrorOf(planOperator) : planOperator;
  const operator = negate ? negationOf(oriented) : oriented;

  return compare(resolveField(variable.name), operator, value);
}

function isListElement(type: ListElements["type"], value: Value): value is string | number {
  switch (type) {
    case "string":
      return isString(value);
    case "integer":
      return isNumber(value) && Number.isSafeInteger(value);
  }
}

// `$not_contains` matches a record whose attribute is missing or null, where the PDP denies, so the
// negated forms need `required`. Any other shape returns undefined and takes the refusals below.
function mapListMembership(
  planOperator: string,
  operands: PlanExpressionOperand[],
  resolveField: FieldResolver,
  negate: boolean,
): Where | undefined {
  if (operands.length !== 2) return undefined;

  const [left, right] = pair(operands);

  let variable: PlanExpressionVariable;
  let needles: Value[];

  if (planOperator === "in" && isValue(left) && isVariable(right)) {
    variable = right;
    needles = [left.value];
  } else if (planOperator === "hasIntersection") {
    const membership =
      isVariable(left) && isValue(right)
        ? { variable: left, value: right.value }
        : isValue(left) && isVariable(right)
          ? { variable: right, value: left.value }
          : undefined;

    if (
      membership === undefined ||
      !Array.isArray(membership.value) ||
      membership.value.length === 0
    ) {
      return undefined;
    }

    variable = membership.variable;
    needles = membership.value;
  } else {
    return undefined;
  }

  const field = resolveField(variable.name);
  const list = field.listElements;

  if (list === undefined || field.jsonPath?.length !== 0) return undefined;

  const elements = needles.filter((needle) => isListElement(list.type, needle));

  if (elements.length !== needles.length) return undefined;

  if (negate && !field.required) {
    throw new UnsupportedOperatorError(
      planOperator,
      `negated ${planOperator} is unsafe for ${field.name} unless it is required, because $not_contains matches records missing ${list.field}`,
    );
  }

  const clauses = elements.map((needle) =>
    clause(list.field, negate ? "$not_contains" : "$contains", needle),
  );

  if (clauses.length === 1) return clauses[0]!;

  return negate ? { $and: clauses } : { $or: clauses };
}

/** `key <operator> literal`, with the operator already mirrored and negated into key-first form. */
function compare(field: ResolvedField, operator: string, value: Value): Where {
  const comparison = COMPARISONS.get(operator);

  if (!comparison) {
    throw unsupported(operator);
  }

  if (field.valueType === "json") {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} compares ${field.name}, a key declared valueType: "json": a Where clause would compare the JSON text, not the value it encodes`,
    );
  }

  // A literal Chroma cannot hold (a null, a list) is left to the `$ne` path, which refuses it.
  if (operator === "ne" && isChromaLiteral(value)) {
    const lowered = inequalityWithoutNe(field, value);

    if (lowered !== undefined) return lowered;
  }

  requirePresenceFor(field, operator);

  if (
    comparison.ordered &&
    isNumber(value) &&
    !Number.isInteger(value) &&
    field.numericType !== "float"
  ) {
    throw new UnsupportedOperatorError(
      operator,
      `${operator} cannot safely compare a fractional threshold unless the mapped Chroma metadata field declares numericType: "float"`,
    );
  }

  return emit(field.name, operator, value);
}

type KeyOrLiteral =
  | { variable: PlanExpressionVariable }
  | { value: PlanExpressionValue["value"] };

type BinaryOperands = {
  variable: PlanExpressionVariable;
  literalFirst: boolean;
  value: PlanExpressionValue["value"];
};

/**
 * The metadata key and the literal a comparison relates, and which side the literal is on. Anything
 * else — a computed operand, two keys, two literals — is a shape the `Where` grammar cannot hold.
 */
function binaryOperands(
  operator: string,
  operands: PlanExpressionOperand[],
): BinaryOperands {
  if (operands.length !== 2) {
    // A known comparison short of an operand is a malformed plan; any other operator — a ternary,
    // in the corpus — is a shape the `Where` grammar has no comparison for.
    if (isPlanComparison(operator)) {
      throw Error("Expected exactly two operands");
    }

    throw new UnsupportedOperatorError(
      operator,
      "Expected exactly two operands",
    );
  }

  const [left, right] = pair(operands.map((operand): KeyOrLiteral => {
    if (isVariable(operand)) return { variable: operand };

    if (isValue(operand)) return { value: operand.value };
    // Inside a comparison, the computed operand is the part Chroma cannot evaluate. Inside
    // anything else — a collection macro, whose second operand is always its lambda — the
    // operator itself is what has no `Where` form, and `lambda` would tell a caller nothing.
    throw new UnsupportedOperatorError(
      isPlanComparison(operator) ? operand.operator : operator,
      "Nested expressions are not supported by ChromaDB filters",
    );
  }));

  if ("variable" in left && "value" in right) {
    return { variable: left.variable, literalFirst: false, value: right.value };
  }

  if ("value" in left && "variable" in right) {
    return { variable: right.variable, literalFirst: true, value: left.value };
  }

  throw new UnsupportedOperatorError(
    operator,
    "variable" in left
      ? "Variable-to-variable comparisons are not supported by ChromaDB filters"
      : "Value-to-value comparisons are not supported by ChromaDB filters",
  );
}
