import type { PlanExpressionOperand } from "@cerbos/core";
import { aliasedTableColumn, getTableName } from "drizzle-orm";
import type { AnyColumn, SQL } from "drizzle-orm";

import { columnTable, dataTypeOf } from "./compat";
import { exactString } from "./collation";
import { assertRecognisedColumnType } from "./column-types";
import { UnsupportedQueryPlanError } from "./errors";
import { isNameOperand } from "./operands";
import { bindRelation, rebindColumn, rebindColumns, relationAlias, resolveTableName } from "./relations";
import { SCOPED_RELATION } from "./types";
import type {
  BaseMapperEntry,
  MapperEntry,
  DeclaredMappingConfig,
  ResolvedMapper,
  ResolvedMapperEntry,
  MapperTransform,
  MappingConfig,
  NullAttributeRepresentation,
  RelationMapping,
  RelationValue,
  ResolvedMapping,
  ScopedRelationEntry,
} from "./types";
import { isFunction } from "./narrowing";

/**
 * Resolving a CEL attribute reference through the caller's mapper: which column, transform or
 * relation it names, and which relation chain has to be joined to reach it.
 */

// -- entry shapes --------------------------------------------------------------------------------

const isScopedRelationEntry = (
  entry: MapperEntry,
): entry is ScopedRelationEntry =>
  typeof entry === "object" && entry !== null && SCOPED_RELATION in entry;

export function isMappingConfig(entry: ResolvedMapperEntry): entry is MappingConfig;
export function isMappingConfig(entry: MapperEntry): entry is DeclaredMappingConfig;
export function isMappingConfig(entry: MapperEntry): entry is DeclaredMappingConfig {
  return (
    typeof entry === "object" &&
    entry !== null &&
    !isScopedRelationEntry(entry) &&
    ("column" in entry ||
      "transform" in entry ||
      "relation" in entry ||
      "valueType" in entry ||
      "indexable" in entry ||
      "collectionValueType" in entry)
  );
}

export const isRelationValue = (
  entry: BaseMapperEntry,
): entry is RelationValue =>
  typeof entry === "object" &&
  entry !== null &&
  "kind" in entry &&
  entry.kind === "relation";

export const isColumn = (entry: BaseMapperEntry): entry is AnyColumn =>
  typeof entry === "object" &&
  entry !== null &&
  !isRelationValue(entry) &&
  !isMappingConfig(entry) &&
  typeof entry !== "function";

/** Whether an entry declares its relation a collection of scalars (`collectionValueType`). */
export const isScalarCollection = (entry: ResolvedMapperEntry | undefined): boolean =>
  entry !== undefined &&
  isMappingConfig(entry) &&
  entry.collectionValueType === "scalar";

const toBaseMapperEntry = (entry: ResolvedMapperEntry): BaseMapperEntry =>
  isScopedRelationEntry(entry) ? entry.resolve().mapping : entry;

const makeScopedRelationEntry = (
  resolution: ResolvedMapping,
): ScopedRelationEntry => ({
  [SCOPED_RELATION]: true,
  resolve: () => resolution,
});

/**
 * The convention declared on a mapper entry, if it declares one. An entry that declares nothing
 * inherits the call-level option.
 */
export const mappingNullRepresentation = (
  mapping: BaseMapperEntry,
): NullAttributeRepresentation | undefined =>
  isMappingConfig(mapping) ? mapping.nullAttributeRepresentation : undefined;

// -- resolution ----------------------------------------------------------------------------------

export const getMappingEntry = (
  reference: string,
  mapper: ResolvedMapper,
): ResolvedMapperEntry | undefined =>
  isFunction(mapper) ? mapper(reference) : mapper[reference];

/** Every `[prefix, suffix]` split of a dotted reference, longest prefix first. */
function* referencePrefixes(reference: string): Generator<[string, string[]]> {
  const parts = reference.split(".");

  for (let i = parts.length - 1; i > 0; i--) {
    yield [parts.slice(0, i).join("."), parts.slice(i)];
  }
}

/** A principal attribute left in the plan is a value the planner did not fold, not a mapping mistake. */
const unmappedReference = (reference: string, message: string): Error =>
  reference.startsWith("request.principal.")
    ? new UnsupportedQueryPlanError(
        `The plan leaves ${reference} unresolved: the planner did not fold it into a value, and a principal attribute is not a column`,
      )
    : new Error(message);

/** A field of `relation` read from the row its alias names. */
const relationEntry = (relation: RelationMapping, entry: ResolvedMapperEntry, segment: string): BaseMapperEntry => {
  const mapping = toBaseMapperEntry(entry);
  const alias = relationAlias(relation);

  if (alias === undefined || isRelationValue(mapping)) return mapping;

  const transform = (fn: MapperTransform): MapperTransform => (args) =>
    rebindColumns(fn(args), relation.table, alias);

  if (isFunction(mapping)) return transform(mapping);

  if (isMappingConfig(mapping)) {
    const config: MappingConfig = { ...mapping };

    if (mapping.column !== undefined) config.column = rebindColumn(mapping.column, relation.table, alias);

    if (mapping.transform !== undefined) config.transform = transform(mapping.transform);

    if (mapping.relation !== undefined) config.relation = bindRelation(mapping.relation, relation, segment);

    return config;
  }

  return rebindColumn(mapping, relation.table, alias);
};

const ATTR = "request.resource.attr.";

/** The path segment a top-level mapper entry names, for its relation's alias. */
const rootSegment = (reference: string): string =>
  reference.startsWith(ATTR) ? reference.slice(ATTR.length) : reference;

/** `relation` (already bound to its alias) read along `path`. */
const resolveRelationField = (
  relation: RelationMapping,
  path: string[],
  reference: string,
  accumulated: RelationMapping[],
  allowDefaultField = true,
): ResolvedMapping => {
  const relations = [...accumulated, relation];

  if (path.length === 0) {
    if (!allowDefaultField) {
      return { relations, mapping: { kind: "relation", relation }, endsAtRelation: true };
    }

    if (!relation.field) {
      throw new UnsupportedQueryPlanError(
        `Relation mapping for '${reference}' does not define a default field, so the relation cannot be read as a value`,
      );
    }

    return { relations, mapping: relationEntry(relation, relation.field, ""), endsAtRelation: true };
  }

  const [segment, ...rest] = path;

  if (segment === undefined) {
    throw new UnsupportedQueryPlanError(
      `Invalid relation path for reference '${reference}': missing segment`,
    );
  }

  const fieldEntry = (relation.fields ?? {})[segment];

  if (fieldEntry !== undefined) {
    if (isMappingConfig(fieldEntry) && fieldEntry.relation) {
      return resolveRelationField(
        bindRelation(fieldEntry.relation, relation, segment),
        rest,
        reference,
        relations,
      );
    }

    if (rest.length > 0) {
      throw new UnsupportedQueryPlanError(
        `Mapping for '${segment}' does not support further nesting in '${reference}'`,
      );
    }

    return { relations, mapping: relationEntry(relation, fieldEntry, segment) };
  }

  // A segment the relation does not declare falls back to the table's own column of that name.
  const inferredColumn: BaseMapperEntry | undefined = Object.entries(relation.table).find(
    ([key]) => key === segment,
  )?.[1];

  if (inferredColumn !== undefined) {
    if (rest.length > 0) {
      throw new Error(
        `Unable to resolve nested path '${segment}.${rest.join(".")}' for relation '${reference}'`,
      );
    }

    return { relations, mapping: relationEntry(relation, inferredColumn, segment) };
  }

  throw new Error(
    `No mapping found for relation segment '${segment}' in reference '${reference}'`,
  );
};

/**
 * Resolve a reference to its mapping. An exact entry wins; otherwise the longest mapped prefix
 * that is a relation resolves the rest of the path through that relation's fields.
 */
const resolveMapping = (
  reference: string,
  mapper: ResolvedMapper,
): ResolvedMapping => {
  const direct = getMappingEntry(reference, mapper);

  if (direct !== undefined) {
    if (isScopedRelationEntry(direct)) {
      return direct.resolve();
    }

    if (isMappingConfig(direct) && direct.relation) {
      return resolveRelationField(
        bindRelation(direct.relation, undefined, rootSegment(reference)),
        [],
        reference,
        [],
        false,
      );
    }

    return { relations: [], mapping: direct };
  }

  for (const [prefix, suffix] of referencePrefixes(reference)) {
    const entry = getMappingEntry(prefix, mapper);

    if (!entry || !isMappingConfig(entry) || !entry.relation) {
      continue;
    }

    return resolveRelationField(
      bindRelation(entry.relation, undefined, rootSegment(prefix)),
      suffix,
      reference,
      [],
    );
  }

  throw unmappedReference(reference, `No mapping found for reference: ${reference}`);
};

export const columnOfMapping = (mapping: BaseMapperEntry): AnyColumn | undefined =>
  isMappingConfig(mapping) ? mapping.column : isColumn(mapping) ? mapping : undefined;

export const resolveFieldReference = (
  reference: string,
  mapper: ResolvedMapper,
): ResolvedMapping => {
  const resolved = resolveMapping(reference, mapper);
  const { mapping } = resolved;

  const column = isMappingConfig(mapping) && mapping.transform ? undefined : columnOfMapping(mapping);

  if (column !== undefined) assertRecognisedColumnType(column, reference);

  return resolved;
};

/** The relation chain a collection reference iterates, root first. */
const resolveRelationChain = (
  reference: string,
  mapper: ResolvedMapper,
): RelationMapping[] => {
  const direct = getMappingEntry(reference, mapper);

  if (direct !== undefined) {
    if (isScopedRelationEntry(direct)) {
      return direct.resolve().relations;
    }

    if (isMappingConfig(direct) && direct.relation) {
      return [bindRelation(direct.relation, undefined, rootSegment(reference))];
    }
  }

  for (const [prefix, suffix] of referencePrefixes(reference)) {
    const entry = getMappingEntry(prefix, mapper);

    if (!entry) {
      continue;
    }

    // A prefix inside an enclosing lambda scope carries the relations already joined to reach it.
    // A scoped entry's relation is already bound to the scope it was read in.
    const scoped = isScopedRelationEntry(entry);
    const { relations, mapping } = scoped ? entry.resolve() : { relations: [], mapping: entry };

    if (isMappingConfig(mapping) && mapping.relation) {
      const relation = scoped ? mapping.relation : bindRelation(mapping.relation, undefined, rootSegment(prefix));

      return resolveRelationField(relation, suffix, reference, relations).relations;
    }
  }

  throw new UnsupportedQueryPlanError(`No relation mapping found for reference: ${reference}`);
};

/** A reference that resolved to a whole relation stands for that relation's default `field`. */
export const resolveRelationDefaultField = (
  resolved: ResolvedMapping,
  reference: string,
): ResolvedMapping => {
  if (!isRelationValue(resolved.mapping)) {
    return resolved;
  }

  const defaultField = resolved.mapping.relation.field;

  if (!defaultField) {
    throw new Error(
      `Relation mapping for '${reference}' does not define a default field`,
    );
  }

  return {
    relations: resolved.relations,
    mapping: relationEntry(resolved.mapping.relation, defaultField, ""),
    endsAtRelation: true,
  };
};

// -- lambda scopes -------------------------------------------------------------------------------

/**
 * The scope a collection macro's lambda body is translated in: a mapper that resolves the lambda
 * variable to an element of the collection, and the relation chain that collection lives behind,
 * split into the relation being iterated (`primaryRelation`) and the hops leading to it.
 */
export interface CollectionScope {
  mapper: ResolvedMapper;
  primaryRelation: RelationMapping;
  leadingRelations: RelationMapping[];
  /** Every relation of the chain: the lambda body's subqueries are already correlated to them. */
  skipRelations: Set<RelationMapping>;
  /**
   * The alias the subquery over `primaryRelation` takes, when an enclosing macro already ranges
   * over the same table. The lambda variable's columns render against it, so the enclosing
   * element's columns — still rendered against the bare table name — resolve to the enclosing
   * row rather than to this one (#509).
   */
  alias?: string;
}

/**
 * Rebind an element mapping to the aliased subquery. Only a column of the iterated table can be
 * rebound: a transform closes over the unaliased column and a further relation hop correlates
 * through it, so either would silently read the enclosing element instead — refused instead.
 */
const aliasElementMapping = (
  resolved: ResolvedMapping,
  primaryRelation: RelationMapping,
  chainLength: number,
  alias: string,
  reference: string,
): ResolvedMapping => {
  const refuse = (): never => {
    throw new UnsupportedQueryPlanError(
      `Cannot correlate '${reference}' to a collection macro nested over the same table as an ` +
        "enclosing one: only a plain column of that table can be rebound to the inner " +
        "subquery's alias",
    );
  };

  if (resolved.relations.length !== chainLength) refuse();

  const rebind = (column: AnyColumn): AnyColumn =>
    getTableName(columnTable(column)) === relationAlias(primaryRelation)
      ? aliasedTableColumn(column, alias)
      : refuse();

  const { mapping } = resolved;

  if (isMappingConfig(mapping)) {
    const { column } = mapping;

    if (mapping.transform || mapping.relation || !column) return refuse();

    return {
      relations: resolved.relations,
      mapping: { ...mapping, column: rebind(column) },
    };
  }

  if (!isColumn(mapping)) return refuse();

  return {
    relations: resolved.relations,
    mapping: rebind(mapping),
  };
};

/** The name a collection subquery ranges under, as `openTables` records it. */
export const openSource = (relation: RelationMapping, reference: string): string =>
  relationAlias(relation) ?? resolveTableName(relation.table, reference);

export const createCollectionScope = (
  collectionReference: string,
  variableName: string,
  mapper: ResolvedMapper,
  openTables: readonly string[] = [],
): CollectionScope => {
  const relationChain = resolveRelationChain(collectionReference, mapper);
  const primaryRelation = relationChain[relationChain.length - 1];

  if (!primaryRelation) {
    throw unmappedReference(
      collectionReference,
      `No relation mapping found for reference: ${collectionReference}`,
    );
  }

  const leadingRelations = relationChain.slice(0, -1);

  // An enclosing macro already ranges over this relation: take a fresh alias, numbered by how many
  // enclosing scopes hold it, so the name is deterministic.
  const source = openSource(primaryRelation, collectionReference);
  const occurrences = openTables.filter((name) => name === source).length;

  const alias = occurrences > 0 ? `${source}$${occurrences}` : undefined;

  if (alias !== undefined && primaryRelation.subqueryFilter !== undefined) {
    throw new UnsupportedQueryPlanError(
      `Cannot nest a collection macro over '${collectionReference}' inside another over the ` +
        "same table: its subqueryFilter is written against the unaliased table, so it would " +
        "narrow the enclosing subquery's rows instead of the inner one's",
    );
  }

  const scoped = (resolved: ResolvedMapping, reference: string) =>
    makeScopedRelationEntry(
      alias === undefined
        ? resolved
        : aliasElementMapping(
            resolved,
            primaryRelation,
            relationChain.length,
            alias,
            reference,
          ),
    );

  const scopedMapper = (reference: string): ResolvedMapperEntry | undefined => {
    if (reference === variableName) {
      const resolved = resolveRelationField(
        primaryRelation,
        [],
        collectionReference,
        leadingRelations,
      );

      // An element of a scalar collection is a VALUE in CEL, so a NULL element is an explicit
      // null rather than a missing attribute.
      if (isScalarCollection(getMappingEntry(collectionReference, mapper))) {
        if (isColumn(resolved.mapping)) {
          resolved.mapping = {
            column: resolved.mapping,
            nullAttributeRepresentation: "explicit",
          };
        } else if (isMappingConfig(resolved.mapping)) {
          resolved.mapping = {
            ...resolved.mapping,
            nullAttributeRepresentation: "explicit",
          };
        }
      }

      return scoped(resolved, reference);
    }

    if (reference.startsWith(`${variableName}.`)) {
      const remainder = reference.slice(variableName.length + 1);

      return scoped(
        resolveRelationField(
          primaryRelation,
          remainder.split("."),
          `${collectionReference}.${remainder}`,
          leadingRelations,
        ),
        reference,
      );
    }

    return getMappingEntry(reference, mapper);
  };

  return {
    mapper: scopedMapper,
    primaryRelation,
    leadingRelations,
    skipRelations: new Set([primaryRelation, ...leadingRelations]),
    alias,
  };
};

// -- columns -------------------------------------------------------------------------------------

/** The drizzle column an operand names, if it names one directly. */
export const columnForOperand = (
  operand: PlanExpressionOperand,
  mapper: ResolvedMapper,
): AnyColumn | undefined => {
  if (!isNameOperand(operand)) {
    return undefined;
  }

  const { mapping } = resolveFieldReference(operand.name, mapper);

  if (isMappingConfig(mapping)) {
    return mapping.column;
  }

  return isColumn(mapping) ? mapping : undefined;
};

/** A mapping read as a scalar SQL value: only a column (bare or configured) qualifies. */
export const buildColumnExpression = (
  mapping: BaseMapperEntry,
  reference: string,
): SQL => {
  if (isRelationValue(mapping)) {
    throw new UnsupportedQueryPlanError(
      `Cannot use relation '${reference}' as a scalar value expression`,
    );
  }

  if (isFunction(mapping)) {
    throw new UnsupportedQueryPlanError(
      `Cannot use transform mapping for '${reference}' as a value expression`,
    );
  }

  if (isMappingConfig(mapping)) {
    if (mapping.relation) {
      throw new UnsupportedQueryPlanError(
        `Cannot use relation mapping for '${reference}' as a scalar value expression`,
      );
    }

    if (!mapping.column) {
      throw new Error(
        `Mapping for '${reference}' requires a column to be used as a value expression`,
      );
    }

    return exactString(mapping.column);
  }

  if (!isColumn(mapping)) {
    throw new Error(`Expected column mapping for '${reference}'`);
  }

  return exactString(mapping);
};

/**
 * Whether `reference` reads one scalar column, on this row or through to-one hops, where CEL has
 * no membership overload. An absent hop is an error as well, so the answer is the same either way.
 */
export const isScalarColumnReference = (reference: string, mapper: ResolvedMapper): boolean => {
  if (isScalarCollection(getMappingEntry(reference, mapper))) return false;
  const { relations, mapping, endsAtRelation } = resolveFieldReference(reference, mapper);
  const column = isMappingConfig(mapping) ? mapping.column : isColumn(mapping) ? mapping : undefined;

  return (
    endsAtRelation !== true &&
    relations.every((relation) => relation.type === "one") &&
    ["string", "number", "boolean"].includes(dataTypeOf(column) ?? "")
  );
};

/**
 * Throws when `resolved` reads a field of a to-many relation that no enclosing lambda iterates:
 * CEL's field selection on a list is an error, never "any element".
 */
export const assertNotPastToMany = (
  resolved: ResolvedMapping,
  reference: string,
  skipRelations: ReadonlySet<RelationMapping> | undefined,
): void => {
  const last = resolved.relations.length - 1;

  if (
    resolved.relations.some(
      (relation, index) =>
        relation.type === "many" &&
        !skipRelations?.has(relation) &&
        !(index === last && resolved.endsAtRelation === true),
    )
  ) {
    throw new UnsupportedQueryPlanError(
      `${reference} selects a field of a to-many relation, which CEL reads as a list: compare its elements inside exists() or all()`,
    );
  }
};
