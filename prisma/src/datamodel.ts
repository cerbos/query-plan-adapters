// Completing the caller's mapper from the Prisma schema: whether a relation is to-one or to-many,
// which model it reaches, and the type and nullability of the scalar columns along the way.

import type { Mapper, MapperConfig } from "./index";
import type { PreparedMapper, PreparedMapperConfig, PreparedRelation } from "./mapping";
import { isFunction } from "./narrowing";

export type PrismaDatamodelField = {
  readonly name: string;
  readonly kind: string;
  readonly type: string;
  readonly isList: boolean;
  readonly isRequired?: boolean;
  readonly isId?: boolean;
  /**
   * The store type behind the Prisma type, as `[name, arguments]` (`["Uuid", []]` for
   * `@db.Uuid`), or `null` for the provider's default. A field without the key comes from a
   * datamodel written before the adapter read it, which says nothing about the column.
   */
  readonly nativeType?: MapperConfig["nativeType"];
};

export type PrismaDatamodelEnum = {
  readonly name: string;
  readonly values: ReadonlyArray<{ readonly name: string }>;
};

/**
 * The part of Prisma's DMMF datamodel the adapter reads: `Prisma.dmmf.datamodel` from a
 * `prisma-client-js` client (Prisma 6), or the module the `cerbos-prisma-datamodel`
 * generator writes (any Prisma version, and the only source under the `prisma-client` generator,
 * whose runtime model carries no list or required flags).
 */
export type PrismaDatamodel = {
  readonly models: ReadonlyArray<{
    readonly name: string;
    readonly fields: ReadonlyArray<PrismaDatamodelField>;
  }>;
  /** The schema's enums, whose member names are the only strings an enum field holds. */
  readonly enums?: ReadonlyArray<PrismaDatamodelEnum>;
};

/** Each model's fields by name, and each enum's member names. */
type Models = ReadonlyMap<string, ReadonlyMap<string, PrismaDatamodelField>> & {
  readonly enums: ReadonlyMap<string, readonly string[]>;
};

type RelationMapping = NonNullable<MapperConfig["relation"]>;

const VALUE_TYPES = new Map<string, MapperConfig["valueType"]>([
  ["String", "string"],
  ["Int", "number"],
  ["Float", "number"],
  ["Boolean", "boolean"],
  ["DateTime", "dateTime"],
]);

/**
 * The store types each Prisma type is translated over, by native type name, with the arguments
 * required where they change the values a row holds. A type the adapter has not been checked
 * against is refused when a plan reads it, rather than compared the way the provider's default
 * would be: `@db.Char(n)` pads, `@db.Citext` folds case, `@db.Real` rounds to single precision,
 * `@db.Date` and a timestamp finer than Prisma's milliseconds hold values the application never
 * sees, and each of those over-grants as a plain string, double or timestamp.
 */
const NATIVE_TYPES = new Map<string, ReadonlyMap<string, readonly string[] | undefined>>([
  [
    "String",
    new Map([
      ["Text", undefined],
      ["VarChar", undefined],
      ["TinyText", undefined],
      ["MediumText", undefined],
      ["LongText", undefined],
      ["Uuid", undefined],
    ]),
  ],
  ["Int", new Map([["Integer", undefined], ["Int", undefined]])],
  ["Float", new Map([["DoublePrecision", undefined], ["Double", undefined]])],
  ["Boolean", new Map([["Boolean", undefined]])],
  [
    "DateTime",
    new Map([
      ["Timestamp", ["3"]],
      ["Timestamptz", ["3"]],
      ["DateTime", ["3"]],
    ]),
  ],
]);

/** Why the adapter refuses to translate over a column of one of `types`, or undefined when it can. */
function unsupportedNative(
  types: readonly string[],
  nativeType: MapperConfig["nativeType"]
): string | undefined {
  const known = types.filter((type) => NATIVE_TYPES.has(type));

  if (known.length === 0) return `a Prisma ${types.join(" or ")} column`;

  if (nativeType === undefined) {
    return (
      "a column whose store type the datamodel does not record; regenerate it with this " +
      "package's `cerbos-prisma-datamodel` generator, or pass `Prisma.dmmf.datamodel`"
    );
  }

  if (nativeType === null) return undefined;
  const [name, args] = nativeType;

  const accepted = known.some((type) => {
    const natives = NATIVE_TYPES.get(type)!;
    const required = natives.get(name);

    return natives.has(name) && (required === undefined || required.join() === args.join());
  });

  return accepted
    ? undefined
    : `a ${known.join(" or ")} @db.${name}${args.length > 0 ? `(${args.join(", ")})` : ""} column`;
}

/** What a column's store type adds to its mapping: a uuid domain, or a refusal. */
function nativeColumn(
  types: readonly string[],
  nativeType: MapperConfig["nativeType"]
): Pick<PreparedMapperConfig, "uuid" | "unsupportedType"> {
  const unsupportedType = unsupportedNative(types, nativeType);

  return {
    ...(nativeType?.[0] === "Uuid" && { uuid: true }),
    ...(unsupportedType !== undefined && { unsupportedType }),
  };
}

/** The Prisma types a declared `valueType` stands for. */
const DECLARED_TYPES: Record<NonNullable<MapperConfig["valueType"]>, readonly string[]> = {
  string: ["String"],
  number: ["Int", "Float"],
  boolean: ["Boolean"],
  dateTime: ["DateTime"],
};

/**
 * A mapping declared without the datamodel: the store type it states is checked as the schema's
 * would be. An undeclared one keeps the untyped behaviour, since nothing says what the column is.
 */
function declaredColumn(config: MapperConfig): Pick<PreparedMapperConfig, "uuid" | "unsupportedType"> {
  if (config.nativeType === undefined) return {};

  return nativeColumn(
    config.valueType === undefined ? [...NATIVE_TYPES.keys()] : DECLARED_TYPES[config.valueType],
    config.nativeType
  );
}

type ElementMappings = Record<string, PreparedMapperConfig>;

function indexModels(datamodel: PrismaDatamodel): Models {
  const models = new Map(
    datamodel.models.map((model) => [
      model.name,
      new Map(model.fields.map((field) => [field.name, field])),
    ])
  );

  const enums = new Map(
    (datamodel.enums ?? []).map((entry) => [entry.name, entry.values.map((value) => value.name)])
  );

  return Object.assign(models, { enums });
}

function isRelationField(models: Models, field: PrismaDatamodelField): boolean {
  return field.kind === "object" && models.has(field.type);
}

function completeRelation(
  models: Models,
  model: string,
  relation: RelationMapping,
  reference: string
): PreparedRelation {
  const field = models.get(model)?.get(relation.name);

  if (!field || !isRelationField(models, field)) {
    throw new Error(
      `"${reference}" declares a relation "${relation.name}", but "${model}.${relation.name}" is not a relation field`
    );
  }

  const type = field.isList ? "many" : "one";

  if (relation.type !== undefined && relation.type !== type) {
    throw new Error(
      `"${reference}" declares relation "${relation.name}" as "${relation.type}", but the Prisma schema makes it "${type}"`
    );
  }

  if (relation.model !== undefined && relation.model !== field.type) {
    throw new Error(
      `"${reference}" declares relation "${relation.name}" on model "${relation.model}", but the Prisma schema relates it to "${field.type}"`
    );
  }

  return {
    ...relation,
    type,
    model: field.type,
    fields: completeFields(models, field.type, relation.fields ?? {}, reference),
  };
}

/**
 * The element mappings of a relation, with every field the mapping leaves out read from the
 * related model by name. A relation reached through an unmapped segment is still a relation, so
 * `parent.inner.x` joins through `inner` without `inner` being declared. Unmapped entries are
 * built on first read, since relations can cycle back to the model they started from.
 */
function completeFields(
  models: Models,
  model: string,
  declared: Record<string, MapperConfig>,
  reference: string
): ElementMappings {
  const completed: ElementMappings = {};

  for (const [key, config] of Object.entries(declared)) {
    completed[key] = completeConfig(models, model, key, config, `${reference}.${key}`);
  }

  return withInferred(completed, (key) =>
    models.get(model)?.has(key)
      ? completeConfig(models, model, key, {}, `${reference}.${key}`)
      : undefined
  );
}

/**
 * `declared` with every other key inferred on first read and remembered, misses included. Only
 * `get` is trapped: `key in mappings` still answers for the declared keys alone, which is the key
 * set `"k" in R.attr.parent` tests.
 */
function withInferred(
  declared: ElementMappings,
  infer: (key: string) => MapperConfig | undefined
) {
  const inferred = new Map<string, MapperConfig | undefined>();

  const lookup = (key: string): MapperConfig | undefined => {
    if (!inferred.has(key)) inferred.set(key, infer(key));

    return inferred.get(key);
  };

  return new Proxy(declared, {
    get: (target, key) => (key in target ? target[String(key)] : lookup(String(key))),
  });
}

/** `config` with what the Prisma schema says about the field it names on `model` filled in. */
function completeConfig(
  models: Models,
  model: string,
  key: string | undefined,
  config: MapperConfig,
  reference: string
): PreparedMapperConfig {
  const { relation, ...scalar } = config;

  if (relation) {
    return { ...scalar, relation: completeRelation(models, model, relation, reference) };
  }

  const name = scalar.field ?? key;
  const field = name === undefined ? undefined : models.get(model)?.get(name);

  if (!field || name === undefined) return scalar;

  if (isRelationField(models, field)) {
    const { field: _relationName, ...rest } = scalar;

    return completeConfig(models, model, key, { ...rest, relation: { name } }, reference);
  }

  if ((field.kind !== "scalar" && field.kind !== "enum") || field.isList) {
    return scalar;
  }

  const nullable =
    config.nullable ?? (field.isRequired === undefined ? undefined : !field.isRequired);

  if (field.kind === "enum") {
    const members = models.enums.get(field.type);

    return {
      ...scalar,
      field: name,
      valueType: "string",
      nullable,
      ...(members === undefined
        ? { unsupportedType: `the enum ${field.type}, whose members the datamodel does not list` }
        : { enumValues: config.enumValues ?? members }),
    };
  }

  return {
    ...scalar,
    field: name,
    valueType: config.valueType ?? VALUE_TYPES.get(field.type),
    int32: config.int32 ?? field.type === "Int",
    nullable,
    // A store type the mapping states is the application's word for what it reads, and wins.
    ...nativeColumn([field.type], config.nativeType !== undefined ? config.nativeType : field.nativeType),
  };
}

function requireRelationTypes(config: MapperConfig, reference: string): PreparedMapperConfig {
  const { relation, ...scalar } = config;

  if (!relation) return { ...scalar, ...declaredColumn(scalar) };

  const { type, fields, ...rest } = relation;

  if (type === undefined) {
    throw new Error(
      `"${reference}" maps relation "${relation.name}" without a \`type\`; declare "one" or "many", or pass the Prisma \`datamodel\` to infer it`
    );
  }

  return {
    ...scalar,
    relation: {
      ...rest,
      type,
      ...(fields && {
        fields: Object.fromEntries(
          Object.entries(fields).map(([key, nested]) => [
            key,
            requireRelationTypes(nested, `${reference}.${key}`),
          ])
        ),
      }),
    },
  };
}

/**
 * The mapper the translation reads. With a datamodel, each mapping is completed from the schema
 * of the model its reference starts from; without one, every relation must declare its type.
 */
export function prepareMapper(
  mapper: Mapper,
  model: string | undefined,
  datamodel: PrismaDatamodel | undefined
): PreparedMapper {
  if (!datamodel) {
    if (isFunction(mapper)) {
      return (key) => {
        const config = mapper(key);

        return config && requireRelationTypes(config, key);
      };
    }

    return Object.fromEntries(
      Object.entries(mapper).map(([key, config]) => [key, requireRelationTypes(config, key)])
    );
  }

  if (model === undefined) {
    throw new Error("The `datamodel` option requires the `model` option to name the root model");
  }

  const models = indexModels(datamodel);

  if (!models.has(model)) {
    throw new Error(`Model "${model}" is not in the Prisma datamodel`);
  }

  const complete = (
    key: string,
    config: MapperConfig | undefined
  ): PreparedMapperConfig | undefined => {
    const name = rootFieldName(models, model, key);

    if (config === undefined && name === undefined) return undefined;

    return completeConfig(models, model, name, config ?? {}, key);
  };

  if (isFunction(mapper)) {
    return (key) => complete(key, mapper(key));
  }

  const completed: ElementMappings = {};

  for (const [key, config] of Object.entries(mapper)) {
    completed[key] = completeConfig(models, model, rootFieldName(models, model, key), config, key);
  }

  return withInferred(completed, (key) => complete(key, undefined));
}

/**
 * The root model's field an unmapped reference names by convention: `request.resource.id` is the
 * model's `@id` field, and `request.resource.attr.<name>` is the field called `<name>`. A deeper
 * reference resolves through its longest mapped prefix instead.
 */
function rootFieldName(models: Models, model: string, key: string): string | undefined {
  const fields = models.get(model);

  if (key === "request.resource.id") {
    return [...(fields?.values() ?? [])].find((field) => field.isId)?.name;
  }

  const prefix = "request.resource.attr.";

  if (!key.startsWith(prefix)) return undefined;
  const name = key.slice(prefix.length);

  return !name.includes(".") && fields?.has(name) ? name : undefined;
}
