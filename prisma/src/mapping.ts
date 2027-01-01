// Resolving plan references through the caller's mapper, and the per-translation state that
// resolution reads: the mapper in scope, the root model, the null convention and the lambda scopes.

import type { PlanExpressionOperand } from "@cerbos/core";

import type { MapperConfig, NullAttributeRepresentation, PrismaFilter } from "./index";
import { isNamedOperand, isOperatorOperand, isValueOperand } from "./plan";
import { UnsupportedQueryPlanError } from "./errors";
import { isFunction } from "./narrowing";

// Each translation owns its lambda scopes, including when a function mapper re-enters the
// adapter. Scopes collect nullable element fields for three-valued-logic guards.
export type LambdaScope = {
  variableName: string;
  relationModel: string | undefined;
  nullableFields: Set<string>;
  unknownFilters: PrismaFilter[];
};

export type PreparedMapperConfig = Omit<MapperConfig, "relation"> & {
  relation?: PreparedRelation;
  /** A PostgreSQL uuid column, which holds only lower-case, hyphenated UUIDs. */
  uuid?: boolean;
  /** Why a plan that reads this column is refused: its type is one the adapter does not translate. */
  unsupportedType?: string;
};

export type PreparedRelation = Omit<NonNullable<MapperConfig["relation"]>, "type" | "fields"> & {
  type: "one" | "many";
  fields?: Record<string, PreparedMapperConfig>;
};

export type PreparedMapper =
  | Record<string, PreparedMapperConfig>
  | ((key: string) => PreparedMapperConfig | undefined);

export type TranslationContext = {
  readonly mapper: PreparedMapper;
  readonly rootModel: string | undefined;
  readonly nullRepresentation: NullAttributeRepresentation;
  readonly scopes: readonly LambdaScope[];
};

/** The innermost lambda scope, if the translation is inside one. */
export function currentScope(context: TranslationContext): LambdaScope | undefined {
  return context.scopes[context.scopes.length - 1];
}

export type RelationConfig = {
  name: string;
  type: "one" | "many";
  model?: string;
  field?: string;
  subqueryFilter?: PrismaFilter;
};

export type ResolvedFieldReference = {
  path: string[];
  nullable?: boolean;
  timestampWrapped?: boolean;
  relations?: RelationConfig[];
  valueType?: MapperConfig["valueType"];
  int32?: boolean;
  enumValues?: readonly string[];
  uuid?: boolean;
  nullAttributeRepresentation?: NullAttributeRepresentation;
};

export type ResolvedValue = {
  value: any;
  /**
   * The value is a timestamp literal between two milliseconds, bound as the next millisecond: a
   * comparison against it must go through roundSubMillisecond.
   */
  subMillisecond?: boolean;
};

export type ResolvedOperand = ResolvedFieldReference | ResolvedValue;

export function isResolvedFieldReference(
  operand: ResolvedOperand
): operand is ResolvedFieldReference {
  return "path" in operand;
}

export function isResolvedValue(
  operand: ResolvedOperand
): operand is ResolvedValue {
  return "value" in operand;
}

/** Whether this reference is one the caller sends as an explicit `null` when the column is NULL. */
export function isExplicitNullReference(
  fieldRef: ResolvedFieldReference
): boolean {
  return fieldRef.nullAttributeRepresentation === "explicit";
}

export function getLeafField(path: string[]): string {
  const fieldName = path[path.length - 1];

  if (!fieldName) {
    throw new Error("Field path cannot be empty");
  }

  return fieldName;
}

/** The mapping the caller declared for `key`, through either mapper form. */
export function lookupMapping(
  mapper: PreparedMapper,
  key: string
): PreparedMapperConfig | undefined {
  return isFunction(mapper) ? mapper(key) : mapper[key];
}

/**
 * The element field mappings of the collection at `collectionPath`. A chained collection
 * (`R.attr.a.b`) has no mapping of its own, so it is found by descending from the longest mapped
 * prefix through the nested `relation.fields`, the same walk resolveFieldReference performs.
 */
export function lookupElementFields(
  mapper: PreparedMapper,
  collectionPath: string
): Record<string, PreparedMapperConfig> | undefined {
  const direct = lookupMapping(mapper, collectionPath);

  if (direct) {
    return direct.relation?.fields;
  }

  const parts = collectionPath.split(".");

  for (let i = parts.length - 1; i > 0; i--) {
    let relation = lookupMapping(mapper, parts.slice(0, i).join("."))?.relation;

    if (!relation) {
      continue;
    }

    for (const part of parts.slice(i)) {
      relation = relation?.fields?.[part]?.relation;
    }

    return relation?.fields;
  }

  return undefined;
}

/**
 * Whether `reference` names a to-one relation itself, rather than a column reached through it.
 * CEL reads such a relation as a map whose keys are the attribute names present on the related
 * row, and no Prisma filter enumerates those.
 */
export function namesToOneRelation(mapper: PreparedMapper, reference: string): boolean {
  const direct = lookupMapping(mapper, reference)?.relation;

  if (direct) return direct.type === "one" && direct.field === undefined;
  const parts = reference.split(".");

  for (let i = parts.length - 1; i > 0; i--) {
    let relation = lookupMapping(mapper, parts.slice(0, i).join("."))?.relation;

    if (!relation) {
      continue;
    }

    for (const part of parts.slice(i)) {
      relation = relation?.fields?.[part]?.relation;
    }

    return relation?.type === "one" && relation.field === undefined;
  }

  return false;
}

function toRelationConfig(relation: PreparedRelation): RelationConfig {
  return {
    name: relation.name,
    type: relation.type,
    model: relation.model,
    field: relation.field,
    subqueryFilter: relation.subqueryFilter,
  };
}

function longestMappedPrefix(
  parts: string[],
  context: TranslationContext
): { prefix: string; config: PreparedMapperConfig | undefined } {
  for (let i = parts.length - 1; i >= 0; i--) {
    const prefix = parts.slice(0, i + 1).join(".");
    const config = lookupMapping(context.mapper, prefix);

    if (config) return { prefix, config };
  }

  return { prefix: "", config: undefined };
}

/** A reference that names a column of the model itself, mapped or not. */
function scalarReference(
  reference: string,
  config: PreparedMapperConfig | undefined
): ResolvedFieldReference {
  assertSupportedColumn(reference, config);

  return {
    path: [config?.field || reference],
    valueType: config?.valueType ?? stringDomain(config),
    int32: config?.int32,
    enumValues: config?.enumValues,
    uuid: config?.uuid,
    nullable: config?.nullable,
    nullAttributeRepresentation: config?.nullAttributeRepresentation,
  };
}

/**
 * Resolves a field reference considering relations and nested fields.
 */
export function resolveFieldReference(
  reference: string,
  context: TranslationContext
): ResolvedFieldReference {
  const parts = reference.split(".");
  const config = lookupMapping(context.mapper, reference);

  // Without a direct match, the longest dotted prefix that has a mapping applies.
  const { prefix: matchedPrefix, config: matchedConfig } = config
    ? { prefix: "", config: undefined }
    : longestMappedPrefix(parts, context);

  const activeConfig = config ?? matchedConfig;

  if (!activeConfig && reference.startsWith("request.principal.")) {
    throw new UnsupportedQueryPlanError(
      `The plan leaves ${reference} unresolved: the planner did not fold it into a value, and a principal attribute is not a field of any model`,
    );
  }

  // A scalar column has no keys: reading one beneath it would compare the column itself.
  if (!config && matchedConfig && !matchedConfig.relation) {
    throw new UnsupportedQueryPlanError(
      `"${reference}" reads "${reference.slice(matchedPrefix.length + 1)}" beneath "${matchedPrefix}", which is mapped to a scalar field; map the full reference`,
    );
  }

  if (!activeConfig?.relation) return scalarReference(reference, activeConfig);

  const { fields } = activeConfig.relation;

  const remainingParts = matchedPrefix
    ? parts.slice(matchedPrefix.split(".").length)
    : [];

  const lastPart = parts[parts.length - 1];

  // A function mapper may return a relation config for the full leaf reference.
  // Resolve that leaf here too, before any filter is constructed.
  let field =
    activeConfig.relation.field ??
    (config && fields && lastPart
      ? (fields[lastPart]?.field ?? lastPart)
      : undefined);

  const relations = [toRelationConfig(activeConfig.relation)];

  let tailConfig: PreparedMapperConfig | undefined = activeConfig.relation.field
    ? fields?.[activeConfig.relation.field]
    : undefined;

  // Walk the remaining segments through nested relation mappings; the first segment that is
  // not a relation names the leaf column. A segment past that one would be read from the wrong
  // row: `parent.inner.x` with `inner` unmapped is not `parent.x`.
  let leafConfig: PreparedMapperConfig | undefined;

  const rejectUnmappedHop = (unresolved: string[]) => {
    if (unresolved.length > 1) {
      throw new UnsupportedQueryPlanError(
        `"${reference}" reads "${unresolved.join(".")}" beneath a relation, but "${unresolved[0]}" is not mapped as a relation; map it under \`relation.fields\` or pass \`datamodel\``
      );
    }
  };

  // CEL raises on a field of a list, where a relation filter would match any element.
  const rejectFieldOfList = () => {
    const last = relations[relations.length - 1];

    if (last?.type === "many") {
      throw new UnsupportedQueryPlanError(
        `"${reference}" reads a field of the to-many relation ${last.name} outside a macro: CEL ` +
          "raises on a field of a list, where a relation filter matches any element"
      );
    }
  };

  if (!fields) {
    rejectUnmappedHop(remainingParts);

    if (remainingParts.length > 0) rejectFieldOfList();
  }

  if (fields) {
    let currentMapper: Record<string, PreparedMapperConfig> = fields;
    let currentParts = remainingParts;

    while (currentParts.length > 0) {
      const currentPart = currentParts[0];

      if (!currentPart) {
        break;
      }

      const nextConfig: PreparedMapperConfig | undefined = currentMapper[currentPart];

      if (!nextConfig?.relation) {
        rejectUnmappedHop(currentParts);
        rejectFieldOfList();
        const leafPart = currentParts[currentParts.length - 1];

        if (leafPart) {
          field = nextConfig?.field || leafPart;
        }

        if (currentParts.length === 1) leafConfig = nextConfig;
        break;
      }

      relations.push(toRelationConfig(nextConfig.relation));
      field = nextConfig.relation.field;
      tailConfig = field ? nextConfig.relation.fields?.[field] : undefined;
      currentMapper = nextConfig.relation.fields || {};
      currentParts = currentParts.slice(1);
    }
  }

  // The column the reference compares: its own entry, or the one a projection names.
  const column = leafConfig ?? tailConfig;
  assertSupportedColumn(reference, column);

  return {
    path: field ? [field] : remainingParts,
    relations,
    enumValues: activeConfig.enumValues ?? column?.enumValues,
    uuid: activeConfig.uuid ?? column?.uuid,
    // A column reached through a relation is typed by its own entry in `relation.fields`.
    valueType: leafConfig?.valueType ?? activeConfig.valueType ?? stringDomain(column),
    int32: leafConfig ? leafConfig.int32 : activeConfig.int32,
    nullable: leafConfig ? leafConfig.nullable : (tailConfig?.nullable ?? activeConfig.nullable),
    nullAttributeRepresentation: activeConfig.nullAttributeRepresentation,
  };
}

/** An enum or uuid column holds strings, whether or not its `valueType` says so. */
function stringDomain(config: PreparedMapperConfig | undefined): "string" | undefined {
  return config?.enumValues !== undefined || config?.uuid ? "string" : undefined;
}

function assertSupportedColumn(reference: string, config: PreparedMapperConfig | undefined): void {
  if (config?.unsupportedType !== undefined) {
    throw new UnsupportedQueryPlanError(
      `"${reference}" reads ${config.unsupportedType}, which the adapter does not translate`
    );
  }
}

/**
 * Records that the lambda body being built touches a nullable element column, so the
 * enclosing collection operator can add its three-valued-logic guard.
 *
 * An element column is nullable unless its mapping says `nullable: false`. Omitting the guard is
 * what over-grants (a negated `exists`, an `all` or a `hasIntersection` over `map` would admit
 * rows holding a NULL element the PDP denies), so silence has to mean the safe reading. A
 * nested relation is not a column and never gets a NULL guard.
 */
function recordNullableElementField(
  context: TranslationContext,
  config: PreparedMapperConfig,
  defaultField: string
): void {
  if (config.nullable === false || config.relation) {
    return;
  }

  currentScope(context)?.nullableFields.add(config.field || defaultField);
}

/**
 * Records that `operand`, the bare variable of a projected scalar list (`tagNames.all(t, ...)`),
 * is read by a function that raises an error on a null element (`t.startsWith(...)`,
 * `t.upperAscii()`). A null element of such a list is a VALUE, so resolving the variable records
 * nothing; it is the function that errors, and the enclosing macro needs the same guard as for a
 * missing element column.
 */
export function recordErroringNullElement(
  context: TranslationContext,
  operand: PlanExpressionOperand,
  resolved: ResolvedOperand
): void {
  if (!isNamedOperand(operand) || !isResolvedFieldReference(resolved)) return;

  if (resolved.nullable === false || (resolved.relations?.length ?? 0) > 0) return;

  const scope = [...context.scopes]
    .reverse()
    .find((candidate) => candidate.variableName === operand.name);

  scope?.nullableFields.add(getLeafField(resolved.path));
}

/**
 * The context for a lambda body iterating `collectionPath`: `scope` is pushed, and references
 * to the lambda variable resolve against the collection's element mapping.
 */
export function enterLambdaScope(
  context: TranslationContext,
  collectionPath: string,
  scope: LambdaScope
): TranslationContext {
  const scopedContext: TranslationContext = {
    ...context,
    scopes: [...context.scopes, scope],
  };

  const { variableName } = scope;
  const fullMapper = context.mapper;

  const scopedMapper: PreparedMapper = (key: string) => {
    if (key === variableName) {
      const { relations } = resolveFieldReference(collectionPath, scopedContext);
      const projection = relations?.[relations.length - 1]?.field;

      if (projection) {
        const mapping = lookupMapping(fullMapper, collectionPath);
        const element = lookupElementFields(fullMapper, collectionPath)?.[projection];

        return {
          field: projection,
          valueType: mapping?.valueType ?? element?.valueType,
          int32: mapping?.int32 ?? element?.int32,
          enumValues: element?.enumValues,
          uuid: element?.uuid,
          unsupportedType: element?.unsupportedType,
          // A projected list carries null values, unlike missing fields on object elements.
          nullAttributeRepresentation: "explicit",
          nullable: element?.nullable,
        };
      }
    }

    // A key that starts with the variable name accesses the collection element.
    if (key.startsWith(variableName + ".")) {
      const strippedKey = key.replace(variableName + ".", "");
      const baseConfig = lookupElementFields(fullMapper, collectionPath);

      if (!baseConfig) {
        const fieldConfig = { field: strippedKey };

        if (!strippedKey.includes(".")) {
          recordNullableElementField(scopedContext, fieldConfig, strippedKey);
        }

        return fieldConfig;
      }

      // For nested paths, traverse the fields configuration.
      const parts = strippedKey.split(".");
      let currentConfig = baseConfig;
      let field = parts[0] || strippedKey;

      for (let i = 0; i < parts.length - 1; i++) {
        const part = parts[i];
        const nextPart = parts[i + 1];

        if (!part || !nextPart) {
          break;
        }

        const nextFields = currentConfig[part]?.relation?.fields;

        if (!nextFields) {
          break;
        }

        currentConfig = nextFields;
        field = nextPart;
      }

      // The field config if it exists, otherwise a default one.
      const fieldConfig = currentConfig[field] || { field };
      recordNullableElementField(scopedContext, fieldConfig, field);

      return fieldConfig;
    }

    if (key === variableName) {
      return { field: key };
    }

    throw new UnsupportedQueryPlanError(
      `${key} inside a lambda over ${collectionPath}: a Prisma relation filter reads only the ` +
        `fields of the element it iterates, so a column of the row or of an enclosing element ` +
        "would be read from the element instead"
    );
  };

  return { ...scopedContext, mapper: scopedMapper };
}

/**
 * Guards every site that would emit a NULL-selecting predicate out of a `null` comparison
 * operand.
 *
 * Under the `"omitted"` representation a NULL column carries no attribute, so CEL raises a
 * missing-attribute error and `check()` denies the row — `IS NULL` would return exactly the rows
 * the PDP refuses. The rejection is deliberately wider than the over-granting shapes: `ne(x,
 * null)` on its own is aligned, but Prisma applies negation by wrapping (`{ NOT: ... }`) rather
 * than by pushing it into the leaf, so a leaf cannot tell whether an enclosing `not` will flip
 * `IS NOT NULL` back into a NULL-selecting predicate. Rejecting every null operand is correct
 * under any nesting; narrowing it requires negation-parity tracking.
 */
export function assertNullOperandTranslatable(
  translation: TranslationContext,
  context: string,
  declared?: NullAttributeRepresentation
): void {
  if ((declared ?? translation.nullRepresentation) === "omitted") {
    throw new UnsupportedQueryPlanError(
      `Cannot translate ${context} under nullAttributeRepresentation "omitted": a NULL column ` +
        "sends no attribute, so Cerbos evaluates the comparison as a missing-attribute error " +
        "(deny) while a NULL-selecting filter would return those rows. Send NULL columns as " +
        'explicit nulls and use "explicit", or keep this shape out of the policy.'
    );
  }
}

/**
 * Applies the null-operand guard to struct literals (`set-field` members) anywhere in the plan,
 * under the convention of the attribute each literal is compared with.
 */
export function assertStructuralNulls(
  operand: PlanExpressionOperand,
  context: TranslationContext,
  declared?: NullAttributeRepresentation
): void {
  if (!isOperatorOperand(operand)) return;
  const sibling = operand.operands.find(isNamedOperand);
  const mapping = sibling && lookupMapping(context.mapper, sibling.name);
  const convention = mapping?.nullAttributeRepresentation ?? declared;

  if (
    operand.operator === "set-field" &&
    operand.operands.some((part) => isValueOperand(part) && part.value === null)
  ) {
    assertNullOperandTranslatable(
      context,
      "a null member in a struct literal",
      convention
    );
  }

  operand.operands.forEach((part) =>
    assertStructuralNulls(part, context, convention)
  );
}
