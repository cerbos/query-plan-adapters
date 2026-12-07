import type { PlanExpressionOperand, Value } from "@cerbos/core";
import { sql } from "drizzle-orm";
import { not } from "./compat";
import type { SQL } from "drizzle-orm";

import { UnsupportedQueryPlanError } from "./errors";
import {
  buildColumnExpression,
  createCollectionScope,
  isColumn,
  isMappingConfig,
  isScalarColumnReference,
  resolveFieldReference,
  resolveRelationDefaultField,
} from "./mapper";
import { indexedMembership, resolveIndexedMembership } from "./indexed";
import {
  extractArrayValue,
  extractLambdaComponents,
  isNameOperand,
  isOperatorCall,
} from "./operands";
import type { ExpressionOperand } from "./operands";
import { applyComparison, UNKNOWN_CONDITION } from "./predicates";
import {
  requireLeadingHops,
  wrapRelationChain,
  wrapWithRelations,
} from "./relations";
import type {
  BuildFilterOptions,
  ResolvedMapper,
  RelationMapping,
  ResolvedMapping,
} from "./types";

/**
 * `hasIntersection(collection, [literals])`, where the collection is a mapped relation or
 * `map(relation, x, x.field)`.
 */

/**
 * `filter` where `guard` holds, UNKNOWN where it does not. A CASE, not an AND: under a `not`,
 * `NOT (filter AND guard)` is TRUE wherever the guard fails, which returns the very rows whose
 * projection errors.
 */
const conjoin = (filter: SQL, guard: SQL | undefined): SQL =>
  guard ? sql`(case when ${guard} then ${filter} end)` : filter;

/**
 * CEL projects EVERY element before intersecting, so an element whose projected attribute is
 * missing (a NULL column) is an evaluation error — deny — even when another element
 * intersects. Guard with NOT EXISTS(element with NULL projection); a no-op for NOT NULL
 * columns.
 */
const nullProjectionGuard = (
  relations: RelationMapping[],
  mapping: ResolvedMapping["mapping"],
  reference: string,
  options: BuildFilterOptions,
): SQL | undefined => {
  const effective = relations.filter(
    (relation) => !options.skipRelations?.has(relation),
  );

  if (!effective.length) {
    return undefined;
  }

  const isPlainColumn =
    isColumn(mapping) ||
    (isMappingConfig(mapping) &&
      mapping.column !== undefined &&
      !mapping.relation &&
      !mapping.transform);

  if (!isPlainColumn) {
    return undefined;
  }

  const colExpr = buildColumnExpression(mapping, reference);

  // An absent to-one hop is a missing attribute too, which NOT EXISTS(… IS NULL) reads as present.
  if (effective.every((relation) => relation.type === "one")) {
    return wrapWithRelations(relations, sql`${colExpr} is not null`, reference, options);
  }

  if (effective.some((relation) => relation.type === "one")) {
    throw new UnsupportedQueryPlanError(
      `Cannot guard the projection ${reference}: it reads a to-one relation through a to-many one`,
    );
  }

  return not(
    wrapWithRelations(relations, sql`${colExpr} is null`, reference, options),
  );
};

/** `element IN (values)` evaluated over the chain the element lives behind. */
const buildChainMembership = (
  element: ResolvedMapping,
  values: Value[],
  reference: string,
  options: BuildFilterOptions,
  guardNullProjection: boolean,
): SQL => {
  const filter = applyComparison(element.mapping, "in", values, options);
  const wrapped = wrapRelationChain(element.relations, filter, reference, options);

  return conjoin(
    wrapped,
    guardNullProjection
      ? nullProjectionGuard(element.relations, element.mapping, reference, options)
      : undefined,
  );
};

/** `hasIntersection(map(relation, x, x.field), values)`. */
const buildMappedIntersection = (
  mapOperand: ExpressionOperand,
  values: Value[],
  mapper: ResolvedMapper,
  options: BuildFilterOptions,
): SQL => {
  if (mapOperand.operands.length !== 2) {
    throw new UnsupportedQueryPlanError("'map' operator within hasIntersection requires two operands");
  }

  const [collectionOperand, lambdaOperand] = mapOperand.operands;

  if (!collectionOperand || !lambdaOperand) {
    throw new UnsupportedQueryPlanError("Map expression is missing operands");
  }

  if (!isNameOperand(collectionOperand)) {
    throw new UnsupportedQueryPlanError("Map collection operand must be a field reference");
  }

  const { variable, expression: projectionOperand } = extractLambdaComponents(
    lambdaOperand,
    "Map lambda operand",
  );

  if (!isNameOperand(projectionOperand)) {
    throw new UnsupportedQueryPlanError("Invalid map lambda structure");
  }

  const scope = createCollectionScope(
    collectionOperand.name,
    variable.name,
    mapper,
  );

  if (scope.leadingRelations.length > 0) {
    throw new UnsupportedQueryPlanError(
      "'hasIntersection' over a map() whose collection lies behind another relation is not supported",
    );
  }

  const reference = projectionOperand.name;

  const projection = resolveRelationDefaultField(
    resolveFieldReference(reference, scope.mapper),
    reference,
  );

  const projectedFilter = buildChainMembership(
    projection,
    values,
    reference,
    { ...options, skipRelations: scope.skipRelations },
    true,
  );

  // Exclude rows whose projected element column is NULL (CEL map() errors on a missing
  // element attribute → deny). Only emit this guard when the projection is a direct column
  // of the primary relation's table (no relations beyond the primary one already skipped):
  // when it lives behind further nested relations, buildChainMembership already wrapped an
  // equivalent NULL guard through that chain inside projectedFilter, and re-guarding here with
  // only the primary relation would reference the nested table's column without joining it.
  const projectionBeyondPrimary = projection.relations.filter(
    (relation) => !scope.skipRelations.has(relation),
  );

  const elementGuard = nullProjectionGuard(
    projection.relations,
    projection.mapping,
    reference,
    { ...options, skipRelations: scope.skipRelations },
  );

  return conjoin(
    wrapWithRelations([scope.primaryRelation], projectedFilter, reference),
    projectionBeyondPrimary.length === 0
      ? nullProjectionGuard(
          [scope.primaryRelation],
          projection.mapping,
          reference,
          options,
        )
      : elementGuard && not(wrapWithRelations([scope.primaryRelation], not(elementGuard), reference)),
  );
};

export const buildHasIntersectionFilter = (
  operands: PlanExpressionOperand[],
  mapper: ResolvedMapper,
  options: BuildFilterOptions,
): SQL => {
  if (operands.length !== 2) {
    throw new UnsupportedQueryPlanError("'hasIntersection' operator requires exactly two operands");
  }

  const [firstOperand, secondOperand] = operands;

  if (!firstOperand || !secondOperand) {
    throw new UnsupportedQueryPlanError("'hasIntersection' requires exactly two operands");
  }

  // hasIntersection is commutative and the planner preserves source order, so the constant
  // list arrives FIRST when the policy spells it first. The two operands are not
  // interchangeable in the emitted SQL — one is a column the store can index, the other a
  // parameter list — so normalize to collection-first rather than reading them positionally.
  const collectionFirst = extractArrayValue(firstOperand) === undefined;
  const leftOperand = collectionFirst ? firstOperand : secondOperand;
  const rightOperand = collectionFirst ? secondOperand : firstOperand;

  // A missing list is NOT an empty one. Folding the two together used to translate the
  // value-first spelling into `FALSE`, returning no rows for a shape the adapter can express
  // — an emitted filter the corpus forbids, silent because it never threw (#387).
  const values = extractArrayValue(rightOperand);

  if (values === undefined) {
    throw new UnsupportedQueryPlanError(
      "'hasIntersection' requires a literal list as one of its operands",
    );
  }

  if (isNameOperand(leftOperand)) {
    const indexed = resolveIndexedMembership(leftOperand.name, mapper, options);

    if (indexed) {
      return indexedMembership({ ...indexed, values });
    }

    // hasIntersection over a scalar column is a CEL no-overload error.
    if (isScalarColumnReference(leftOperand.name, mapper)) return UNKNOWN_CONDITION;
  }

  if (values.length === 0) {
    if (isNameOperand(leftOperand)) {
      const resolved = resolveFieldReference(leftOperand.name, mapper);

      return requireLeadingHops(
        resolved.relations.slice(0, -1),
        sql`false`,
        leftOperand.name,
        options,
      );
    }

    throw new UnsupportedQueryPlanError(
      "Empty intersection over a computed collection requires preserving its evaluation errors",
    );
  }

  if (isOperatorCall(leftOperand, "map")) {
    return buildMappedIntersection(leftOperand, values, mapper, options);
  }

  if (!isNameOperand(leftOperand)) {
    throw new UnsupportedQueryPlanError(
      "'hasIntersection' requires a field reference or map expression as the first operand",
    );
  }

  return buildChainMembership(
    resolveRelationDefaultField(
      resolveFieldReference(leftOperand.name, mapper),
      leftOperand.name,
    ),
    values,
    leftOperand.name,
    options,
    false,
  );
};
