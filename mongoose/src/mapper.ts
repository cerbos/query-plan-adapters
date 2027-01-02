import type { PlanExpression } from "@cerbos/core";

import type { Mapper, MapperConfig } from "./index";
import { UnsupportedQueryPlanError } from "./errors";
import { isFunction, isObject, isString } from "./narrowing";
import type { MongoValue } from "./expression";
import { withSchema, type SchemaSource } from "./schema";

/** A mapping whose every relation, at any depth, has its `type` settled. */
export type ResolvedMapperConfig = Omit<MapperConfig, "relation"> & {
  relation?: ResolvedRelation;
  /** A schema type the adapter cannot compare with a CEL value, refused when the plan reads it. */
  unrecognisedType?: string;
};

const VALUE_TYPES: ReadonlySet<unknown> = new Set(["number", "string", "boolean", "dateTime", "objectId"]);

/** How an ObjectId prints: CEL compares the hex string exactly, so no other spelling equals one. */
export const isObjectIdHex = (value: MongoValue): boolean => isString(value) && /^[0-9a-f]{24}$/.test(value);

export type ResolvedRelation = Omit<NonNullable<MapperConfig["relation"]>, "type" | "fields"> & {
  type: "one" | "many";
  fields?: Record<string, ResolvedMapperConfig>;
};

/**
 * The caller's mapper as one translation scope reads it. `queryPlanToMongoose` builds the root
 * scope, and each macro body gets its own.
 */
export type ScopedMapper = {
  /** The entry for exactly `reference`. */
  readonly lookup: (reference: string) => ResolvedMapperConfig | undefined;
  /** Whether an entry that does not declare `nullable` is nullable (the call's convention). */
  readonly nullableDefault: boolean;
  /** The macro variables whose elements this scope reads. */
  readonly bound: readonly string[];
  /** The `$$variable` each filter() and map() already bound in this scope is read through. */
  readonly shared?: ReadonlyMap<PlanExpression, string>;
};

/** `a.b` → the `b` entry in the `fields` of the relation `a` is mapped to, if any. */
const relationFieldConfig = (
  reference: string,
  mapper: ScopedMapper,
): MapperConfig | undefined => {
  const parts = reference.split(".");
  const lastPart = parts.pop();

  if (parts.length === 0 || !lastPart) {
    return undefined;
  }

  return mapper.lookup(parts.join("."))?.relation?.fields?.[lastPart];
};

/** The mapper entry for a reference: its own, or the one its parent relation declares for it. */
export const resolveMapperConfig = (
  reference: string,
  mapper: ScopedMapper,
): MapperConfig | undefined =>
  recognised(reference, mapper.lookup(reference) || relationFieldConfig(reference, mapper));

/** `config`, unless it stores a type the adapter does not know how to compare. */
const recognised = <T extends ResolvedMapperConfig | MapperConfig | undefined>(reference: string, config: T): T => {
  const unrecognised = config && "unrecognisedType" in config ? config.unrecognisedType : undefined;

  if (unrecognised !== undefined) {
    throw new UnsupportedQueryPlanError(
      `${reference} is stored as a ${unrecognised}, which the adapter cannot compare with the value CEL sees`,
    );
  }

  if (config?.valueType !== undefined && !VALUE_TYPES.has(config.valueType)) {
    throw new TypeError(
      `The mapper entry for ${reference} declares valueType ${String(config.valueType)}: it must be "number", "string", "boolean", "dateTime" or "objectId"`,
    );
  }

  return config;
};

/**
 * The scalar type a reference's stored value is declared with — for a relation mapped to one
 * element field (`relation.field`), that element field's — or undefined when a constant cannot be
 * checked against it: no `valueType`, a `dateTime` (compared through its own path), or a
 * `valueParser`, which is the caller's explicit override of the constant.
 */
/** The config that types a reference: its own, or for a relation its projected element field's. */
const typedConfig = (config: MapperConfig | undefined): MapperConfig | undefined => {
  const relation = config?.relation;

  return relation ? (relation.field ? relation.fields?.[relation.field] : undefined) : config;
};

export const declaredScalarType = (
  reference: string,
  mapper: ScopedMapper,
): "number" | "string" | "boolean" | undefined => {
  const config = resolveMapperConfig(reference, mapper);
  const typed = typedConfig(config);

  // An ObjectId field is read as its hex string wherever CEL's type matters, whatever parser the
  // caller gave its constants.
  if (typed?.valueType === "objectId") {
    return "string";
  }

  if (!typed || typed.valueParser || config?.valueParser) {
    return undefined;
  }

  return typed.valueType === "dateTime" ? undefined : typed.valueType;
};

/** Whether a reference stores ObjectIds, as itself or, for a relation, its projected element field. */
export const storesObjectIds = (reference: string, mapper: ScopedMapper): boolean =>
  typedConfig(resolveMapperConfig(reference, mapper))?.valueType === "objectId";

/**
 * Whether the caller's `valueParser` converts constants into a stored type the adapter does not
 * know. An expression reads the stored value and a string function matches it, and neither can
 * apply the parser, so `R.attr.owner != R.attr.name` would compare an ObjectId with a string.
 */
export const hasOpaqueStoredType = (reference: string, mapper: ScopedMapper): boolean => {
  const config = resolveMapperConfig(reference, mapper);

  return (
    typedConfig(config)?.valueType !== "objectId" &&
    (config?.valueParser !== undefined || relationFieldConfig(reference, mapper)?.valueParser !== undefined)
  );
};

/** `config` with `nullable: true` wherever it, or a relation field beneath it, declares nothing. */
const nullableByDefault = (config: ResolvedMapperConfig): ResolvedMapperConfig => {
  const fields = config.relation?.fields;

  const defaulted: ResolvedMapperConfig = { ...config, nullable: config.nullable ?? true };

  if (config.relation && fields) {
    defaulted.relation = {
      ...config.relation,
      fields: Object.fromEntries(
        Object.entries(fields).map(([key, field]) => [key, nullableByDefault(field)]),
      ),
    };
  }

  return defaulted;
};

/**
 * The mapper as the `"omitted"` convention reads it: every entry that does not declare `nullable`
 * is `nullable: true`, and `nullable: false` still opts an entry out.
 *
 * The call-level convention is the default for an attribute that declares nothing (ADR 0004).
 * Under `"omitted"`, a NULL field sends no attribute and CEL denies the document on a
 * missing-attribute error, while MongoDB's `$ne` and `$nor` match a document the path is absent
 * from or null in. Refusing null operands alone left `R.attr.x != "a"` returning those documents
 * on every field that did not declare `nullable` (cerbos/query-plan-adapters#493).
 */
export const withOmittedNullDefault =
  (lookup: ScopedMapper["lookup"]): ScopedMapper["lookup"] =>
  (reference) => {
    const config = lookup(reference);

    return config && nullableByDefault(config);
  };

/** The root scope: the caller's mapper, in either of its two forms, under the call's convention. */
export const rootMapper = (
  mapper: Mapper,
  nullableDefault: boolean,
  schema?: SchemaSource,
): ScopedMapper => {
  const declared = isFunction(mapper) ? mapper : (reference: string) => lookupEntry(mapper, reference);
  const lookup = withSchema(declared, schema);

  return {
    lookup: nullableDefault ? withOmittedNullDefault(lookup) : lookup,
    nullableDefault,
    bound: [],
  };
};

const lookupEntry = (mapper: Record<string, MapperConfig>, reference: string): MapperConfig | undefined =>
  Object.hasOwn(mapper, reference) ? mapper[reference] : undefined;

export const isNullableReference = (
  reference: string,
  mapper: ScopedMapper,
): boolean => resolveMapperConfig(reference, mapper)?.nullable === true;

export const applyValueParser = (
  reference: string,
  value: MongoValue,
  mapper: ScopedMapper,
): MongoValue => {
  // Unlike resolveMapperConfig, a reference's own entry does not shadow its relation's parser.
  const parser =
    mapper.lookup(reference)?.valueParser ||
    relationFieldConfig(reference, mapper)?.valueParser;

  return parser ? parser(value) : value;
};

/**
 * Whether the caller's parser turns an upper-case spelling of an ObjectId into that ObjectId.
 * `new Types.ObjectId("65A1…")` matches the stored id, where CEL compares the lower-case string
 * `toString()` gives the application with the constant and finds them unequal.
 */
export const parsesToAnotherObjectId = (
  reference: string,
  constant: MongoValue,
  mapper: ScopedMapper,
): boolean => {
  if (!isString(constant)) return false;
  const parsed = applyValueParser(reference, constant, mapper);

  return (
    isObject(parsed) &&
    "_bsontype" in parsed &&
    parsed["_bsontype"] === "ObjectId" &&
    String(parsed) !== constant &&
    String(parsed) === constant.toLowerCase()
  );
};

export type ResolvedFieldReference = {
  /** The document path; a to-many relation keeps its array segment first so it can be split off. */
  path: string[];
  relation?: {
    name: string;
    type: "one" | "many";
    requiresParent?: string;
  };
};

const relationReference = (
  { name, type, requiresParent }: ResolvedRelation,
  field: string | undefined,
): ResolvedFieldReference => {
  return {
    path: !field ? [name] : type === "one" ? [`${name}.${field}`] : [name, field],
    relation: { name, type, requiresParent },
  };
};

/** The document path a plan variable maps to, or undefined when the mapper has no entry for it. */
const lookupFieldReference = (
  reference: string,
  mapper: ScopedMapper,
): ResolvedFieldReference | undefined => {
  const config = recognised(reference, mapper.lookup(reference));

  if (config?.relation) {
    if (config.relation.field) recognised(reference, config.relation.fields?.[config.relation.field]);

    return relationReference(config.relation, config.relation.field);
  }

  if (config?.field) {
    return { path: [config.field] };
  }

  const parts = reference.split(".");
  const lastPart = parts.pop();

  if (parts.length > 0 && lastPart) {
    const parentRelation = mapper.lookup(parts.join("."))?.relation;

    if (parentRelation?.type === "many" && parts.join(".").startsWith("request.")) {
      throw new UnsupportedQueryPlanError(
        `${reference} reads a field of the to-many relation ${parentRelation.name} outside a macro: CEL raises on a field of a list, where MongoDB matches any element`,
      );
    }

    if (parentRelation) {
      recognised(reference, parentRelation.fields?.[lastPart]);

      return relationReference(
        parentRelation,
        parentRelation.fields?.[lastPart]?.field || lastPart,
      );
    }
  }

  // An entry with neither `field` nor `relation` is the caller's opt-in to the plan path verbatim.
  return config ? { path: [reference] } : undefined;
};

/** Resolves a plan variable to a document path, through the relation it belongs to if any. */
export const resolveFieldReference = (
  reference: string,
  mapper: ScopedMapper,
): ResolvedFieldReference => {
  const resolved = lookupFieldReference(reference, mapper);

  if (!resolved) {
    throw unmappedReferenceError(reference);
  }

  return resolved;
};

/**
 * The relation a plan variable is reached through, if any. Unlike `resolveFieldReference` it does
 * not refuse an unmapped name: the guards that ask it walk every variable in an operand, field
 * names included (`get-field`'s second operand), and the emission site refuses the references.
 */
export const relationOfReference = (
  reference: string,
  mapper: ScopedMapper,
): ResolvedFieldReference["relation"] =>
  lookupFieldReference(reference, mapper)?.relation;

/**
 * An unmapped reference is refused rather than used verbatim as a document path.
 *
 * A plan reference such as `request.resource.attr.status` names no field in any real collection,
 * and MongoDB's negations match a document the path is absent from: `$ne` and `$nor` over a path
 * nothing stores select every document, so a typo or a missing mapper entry turned
 * `R.attr.status != "x"` into a filter returning the whole collection
 * (cerbos/query-plan-adapters#492). A caller whose documents really are shaped like the plan path
 * opts in per reference, with an entry — `{}` or `{ field: reference }` — or a function mapper
 * that returns one.
 */
export const unmappedReferenceError = (reference: string): Error =>
  reference.startsWith("request.principal.")
    ? new UnsupportedQueryPlanError(
        `The plan leaves ${reference} unresolved: the planner did not fold it into a value, and a principal attribute is not a field of any document`,
      )
    : new Error(
    `No mapper entry for ${reference}: an unmapped reference is not used verbatim as a ` +
      "document path, because MongoDB's $ne and $nor match every document a path is absent " +
      "from. Map it to a field, or declare it with an entry to use the plan path as-is.",
  );

/**
 * The mapper a collection macro's lambda body is translated with: the iteration variable (and
 * `variable.field`) resolve against the relation's element `fields`, relative to the element;
 * every other key falls through to the caller's mapper.
 */
export const createScopedMapper = (
  collectionPath: string,
  variableName: string,
  fullMapper: ScopedMapper,
): ScopedMapper => ({
  ...fullMapper,
  lookup: scopedLookup(collectionPath, variableName, fullMapper),
});

const scopedLookup =
  (collectionPath: string, variableName: string, fullMapper: ScopedMapper): ScopedMapper["lookup"] =>
  (key: string) => {
    if (key !== variableName && !key.startsWith(`${variableName}.`)) {
      return fullMapper.lookup(key);
    }

    const relation = fullMapper.lookup(collectionPath)?.relation;

    if (key === variableName) {
      const field = relation?.field;

      if (!field) return { field: key };

      return relation.fields?.[field] ?? { field };
    }

    const elementField = key.slice(variableName.length + 1);

    return relation?.fields?.[elementField] || { field: elementField };
  };

/** The declared stored type of a reference: its own entry's, or its relation's field's. */
export const valueTypeOf = (
  reference: string,
  mapper: ScopedMapper,
): MapperConfig["valueType"] => resolveMapperConfig(reference, mapper)?.valueType;
