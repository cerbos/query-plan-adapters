import type { MapperConfig } from "./index";
import type { ResolvedMapperConfig, ResolvedRelation, ScopedMapper } from "./mapper";
import { lookup } from "./narrowing";

/** The part of a Mongoose `SchemaType` the adapter reads. */
export type SchemaTypeLike = {
  readonly instance?: string;
  readonly $isSingleNested?: boolean;
  readonly $isMongooseDocumentArray?: boolean;
  readonly schema?: SchemaLike;
  /** An array's element type: `embeddedSchemaType` from Mongoose 9, `caster` before it. */
  readonly embeddedSchemaType?: { readonly instance?: string };
  readonly caster?: { readonly instance?: string };
};

/** The part of a Mongoose `Schema` the adapter reads, so the adapter need not import `mongoose`. */
export type SchemaLike = {
  path(path: string): SchemaTypeLike | undefined;
  pathType(path: string): string;
  readonly paths: Readonly<Record<string, SchemaTypeLike>>;
};

/** A `Schema`, or a `Model`, which carries one. */
export type SchemaSource = SchemaLike | { readonly schema: SchemaLike };

const RESOURCE_ATTR = "request.resource.attr.";

const SCALAR_TYPES = {
  String: "string",
  Number: "number",
  Double: "number",
  Int32: "number",
  Boolean: "boolean",
  Date: "dateTime",
  ObjectId: "objectId",
} as const satisfies Record<string, NonNullable<MapperConfig["valueType"]>>;

/** Types stored as a value CEL reads as is, so a path of one is untyped rather than refused. */
const UNTYPED = new Set(["Mixed", "Map"]);

/** The element types of an array path whose elements compare as CEL compares them, uncast. */
const UNTYPED_ELEMENTS = new Set(["String", "Number", "Double", "Int32", "Boolean", "Date", "Mixed", "Array"]);

type Stored =
  | { kind: "one" | "many" }
  | { kind: "scalar"; valueType?: MapperConfig["valueType"] }
  | { kind: "unrecognised"; type: string }
  | { kind: "absent" };

const schemaOf = (source: SchemaSource): SchemaLike =>
  "path" in source ? source : source.schema;

/**
 * What a document path holds. A single-nested subdocument or a nested object is to-one, a document
 * array is to-many, and a `Mixed`, a `Map` or an array of scalars is a scalar with no type the
 * adapter can check a literal against. An `ObjectId`, or an array of them, is `objectId`. Any
 * other stored type (`Buffer`, `Decimal128`, `UUID`, `BigInt`, an array of one) is unrecognised:
 * CEL sees the application's rendering of it, which the adapter cannot reproduce.
 */
const storedAt = (schema: SchemaLike, path: string): Stored => {
  const pathType = schema.pathType(path);

  if (pathType === "nested") return { kind: "one" };

  if (pathType !== "real") return { kind: "absent" };

  const type = schema.path(path);

  if (type?.$isSingleNested) return { kind: "one" };

  if (type?.$isMongooseDocumentArray) return { kind: "many" };

  const instance = type?.instance;

  if (instance === undefined || UNTYPED.has(instance)) return { kind: "scalar" };

  if (instance === "Array") {
    const element = type?.embeddedSchemaType?.instance ?? type?.caster?.instance;

    if (element === "ObjectId") return { kind: "scalar", valueType: "objectId" };

    return element === undefined || UNTYPED_ELEMENTS.has(element)
      ? { kind: "scalar" }
      : { kind: "unrecognised", type: `array of ${element}` };
  }

  const valueType = lookup(SCALAR_TYPES, instance);

  return valueType ? { kind: "scalar", valueType } : { kind: "unrecognised", type: instance };
};

/** The immediate child names under a to-one or to-many document path. */
const childrenOf = (schema: SchemaLike, path: string): string[] => {
  const type = schema.path(path);
  const prefix = `${path}.`;

  const paths = type?.schema
    ? Object.keys(type.schema.paths).map((child) => `${prefix}${child}`)
    : Object.keys(schema.paths).filter((child) => child.startsWith(prefix));

  return [...new Set(paths.map((child) => child.slice(prefix.length).split(".")[0]!))].filter(
    (child) => child !== "_id",
  );
};

/**
 * `config` with what the schema says about `path` filled in wherever `config` declares nothing.
 * `name` is the field the filter reads, which inside a to-many element is relative to the element.
 */
const inferAt = (
  schema: SchemaLike,
  path: string,
  name: string,
  config: MapperConfig,
): ResolvedMapperConfig => {
  const stored = storedAt(schema, path);
  const { field: _field, relation: _relation, ...rest } = config;

  if (stored.kind === "one" || stored.kind === "many") {
    return { ...rest, relation: inferRelation(schema, path, { name, type: stored.kind }) };
  }

  // A caller's valueParser or valueType states how the field compares, which the schema cannot.
  if (stored.kind === "unrecognised" && config.valueParser === undefined && config.valueType === undefined) {
    return { ...rest, field: name, unrecognisedType: stored.type };
  }

  return stored.kind === "scalar" && stored.valueType && config.valueType === undefined
    ? { ...rest, field: name, valueType: stored.valueType }
    : { ...rest, field: name };
};

/**
 * The relation with `type` and the element `fields` it omits filled in from the schema. `path` is
 * where `relation.name` sits in the schema, which inside a to-many element is relative to the
 * element and so differs from the name.
 */
const inferRelation = (
  schema: SchemaLike,
  path: string,
  relation: NonNullable<MapperConfig["relation"]>,
): ResolvedRelation => {
  const stored = storedAt(schema, path);

  const type =
    relation.type ?? (stored.kind === "one" || stored.kind === "many" ? stored.kind : undefined);

  if (!type) {
    throw new Error(
      `Relation ${relation.name} declares no type, and the schema holds no subdocument or document array at ${path}`,
    );
  }

  const declared = relation.fields ?? {};
  const names = [...new Set([...childrenOf(schema, path), ...Object.keys(declared)])];

  const fields = Object.fromEntries(
    names.map((name) => {
      const field = declared[name];
      const elementPath = `${path}.${field?.relation?.name ?? field?.field ?? name}`;

      if (field?.relation) {
        return [name, { ...field, relation: inferRelation(schema, elementPath, field.relation) }];
      }

      return [name, inferAt(schema, elementPath, field?.field ?? name, field ?? {})];
    }),
  );

  return { ...relation, type, fields };
};

/** The relation a reference's longest mapped or inferable prefix resolves to, and what is left. */
const enclosingRelation = (
  reference: string,
  lookup: ScopedMapper["lookup"],
): { relation: ResolvedRelation; rest: string } | undefined => {
  const parts = reference.slice(RESOURCE_ATTR.length).split(".");

  for (let length = parts.length - 1; length > 0; length--) {
    const relation = lookup(`${RESOURCE_ATTR}${parts.slice(0, length).join(".")}`)?.relation;

    if (relation) return { relation, rest: parts.slice(length).join(".") };
  }

  return undefined;
};

/**
 * The caller's lookup with the schema's answers filled in.
 *
 * - A relation that omits `type` takes it from the schema path its `name` names, and its element
 *   `fields` gain every schema path the caller did not declare, typed.
 * - An entry naming a `field` that holds a subdocument or document array becomes that relation; one
 *   that holds a `String`, `Number`, `Boolean`, `Date` or `ObjectId` gains the matching
 *   `valueType`, and one of a type the adapter does not recognise is refused when the plan reads it,
 *   unless the entry declares a `valueType` or a `valueParser` itself.
 * - A resource attribute with no entry resolves to the document path of the same name when the
 *   schema has one, through a to-one relation if a prefix of it is one. A name the schema does not
 *   hold stays unmapped and is refused, so a typo still cannot reach `$ne` as an absent path
 *   (cerbos/query-plan-adapters#492).
 *
 * `nullable` and `requiresParent` are never inferred: a schema default of `null` does not say
 * whether the application sends a stored null as an explicit null or no attribute at all, and a
 * to-one on the `check()` side may be stored as an array.
 */
export const withSchema = (
  lookup: (reference: string) => MapperConfig | undefined,
  source: SchemaSource | undefined,
): ScopedMapper["lookup"] => {
  if (!source) return withDeclaredRelationTypes(lookup);

  const schema = schemaOf(source);
  const cache = new Map<string, ResolvedMapperConfig | undefined>();

  const infer = (reference: string): ResolvedMapperConfig | undefined => {
    const declared = lookup(reference);

    if (declared?.relation) {
      return { ...declared, relation: inferRelation(schema, declared.relation.name, declared.relation) };
    }

    const config = declared && scalarOf(declared);

    if (config?.field) return inferAt(schema, config.field, config.field, config);

    if (!reference.startsWith(RESOURCE_ATTR)) return config;

    const enclosing = enclosingRelation(reference, inferred);

    if (enclosing) {
      if (enclosing.relation.type !== "one") return config;

      const path = `${enclosing.relation.name}.${enclosing.rest}`;
      const stored = storedAt(schema, path);

      return stored.kind === "one" || stored.kind === "many" ? inferAt(schema, path, path, config ?? {}) : config;
    }

    const path = reference.slice(RESOURCE_ATTR.length);

    return storedAt(schema, path).kind === "absent" ? config : inferAt(schema, path, path, config ?? {});
  };

  const inferred = (reference: string): ResolvedMapperConfig | undefined => {
    if (!cache.has(reference)) cache.set(reference, infer(reference));

    return cache.get(reference);
  };

  return inferred;
};

const scalarOf = ({ relation: _relation, ...scalar }: MapperConfig): ResolvedMapperConfig => scalar;

/** Without a schema, a relation must say whether it is to-one or to-many. */
const withDeclaredRelationTypes =
  (lookup: (reference: string) => MapperConfig | undefined): ScopedMapper["lookup"] =>
  (reference) => {
    const config = lookup(reference);

    assertRelationTypes(config);

    return config;
  };

function assertRelationTypes(
  config: MapperConfig | undefined,
): asserts config is ResolvedMapperConfig | undefined {
  const relation = config?.relation;

  if (!relation) return;

  if (!relation.type) {
    throw new Error(
      `Relation ${relation.name} declares no type: declare "one" or "many", or pass the schema so the adapter can read it`,
    );
  }

  Object.values(relation.fields ?? {}).forEach((field) => assertRelationTypes(field));
}
