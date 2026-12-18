import { beforeAll, describe, expect, test } from "@jest/globals";
import type { JsonValue } from "@bufbuild/protobuf";
import type { PlanResourcesResponse, Value } from "@cerbos/core";
import { eq, ne, sql } from "drizzle-orm";
import type { SQL } from "drizzle-orm";
import { MySqlDialect } from "drizzle-orm/mysql-core/dialect";
import { PgDialect } from "drizzle-orm/pg-core/dialect";
import { bigint, doublePrecision, numeric, pgTable } from "drizzle-orm/pg-core";
import { integer, sqliteTable } from "drizzle-orm/sqlite-core";

import { PlanKind, queryPlanToDrizzle, UnsupportedQueryPlanError } from ".";
import type {
  Mapper,
  MapperEntry,
  NullAttributeRepresentation,
  QueryPlanToDrizzleResult,
  RelationMapping,
} from ".";
import {
  buildMapper,
  mysqlSchema,
  pdpTags,
  planOf,
  postgresSchema,
  readGolden,
  readGoldens,
  sqliteSchema,
} from "./corpus";
import { isNumber, isObject, isTypeofObject } from "./narrowing";
import { isMappingConfig } from "./mapper";

/** `response` with `field` replaced by a value its type rules out: a plan the SDK never decodes. */
const overwritten = (response: PlanResourcesResponse, field: string, value: Value): PlanResourcesResponse =>
  Object.defineProperty({ ...response }, field, { value, enumerable: true });

/**
 * Offline unit tests: what a caller can pass that the conformance corpus cannot vary (mapper forms,
 * `transform`, declared index storage, `subqueryFilter`, `nullAttributeRepresentation`), the
 * refusal type, the timestamp literal contract, and plans the planner cannot produce.
 *
 * Which rows a corpus case returns is the conformance harness's job (`adversarial.test.ts`); nothing
 * here pins the filter emitted for a corpus case. Plans come from the current PDP's golden files,
 * read by case id, rather than being typed by hand.
 */

const CURRENT = pdpTags()[0]!;
const golden = (id: string) => readGolden(CURRENT, id);

type Store = "sqlite" | "postgresql" | "mysql";

const STORES: Store[] = ["sqlite", "postgresql", "mysql"];

const SCHEMAS = {
  sqlite: sqliteSchema(),
  postgresql: postgresSchema(),
  mysql: mysqlSchema(),
};

const MAPPERS: Record<Store, Record<string, MapperEntry>> = {
  sqlite: buildMapper(SCHEMAS.sqlite),
  postgresql: buildMapper(SCHEMAS.postgresql),
  mysql: buildMapper(SCHEMAS.mysql),
};

/** The resource table and `relations()` the mapper's undeclared relation halves are inferred from. */
const ROOTS = {
  sqlite: { table: SCHEMAS.sqlite.resources, schema: SCHEMAS.sqlite.relationsSchema },
  postgresql: { table: SCHEMAS.postgresql.resources, schema: SCHEMAS.postgresql.relationsSchema },
  mysql: { table: SCHEMAS.mysql.resources, schema: SCHEMAS.mysql.relationsSchema },
};

interface Dialect {
  sqlToQuery(sql: SQL): { sql: string; params: unknown[] };
}

/** SQLiteSyncDialect before drizzle 1.0, SQLiteDialect from it. */
function sqliteDialect(): Dialect {
  const dialects: { SQLiteSyncDialect?: new () => Dialect; SQLiteDialect?: new () => Dialect } =
    require("drizzle-orm/sqlite-core/dialect");

  const SqliteDialect = dialects.SQLiteSyncDialect ?? dialects.SQLiteDialect;

  if (SqliteDialect === undefined) throw new Error("drizzle-orm exports no SQLite dialect");

  return new SqliteDialect();
}

const DIALECTS: Record<"postgresql" | "sqlite" | "mysql", Dialect> = {
  postgresql: new PgDialect(),
  sqlite: sqliteDialect(),
  mysql: new MySqlDialect(),
};

/** The shared mapper with every per-attribute null declaration stripped. */
function withoutNullDeclarations(
  mapper: Record<string, MapperEntry>,
): Record<string, MapperEntry> {
  return Object.fromEntries(
    Object.entries(mapper).map(([reference, entry]) => {
      if (!isMappingConfig(entry)) return [reference, entry];

      const { nullAttributeRepresentation: _stripped, ...rest } = entry;

      return [reference, rest];
    }),
  );
}

const UNDECLARED = withoutNullDeclarations(MAPPERS.postgresql);

async function translate(
  store: Store,
  id: string,
  options: {
    mapper?: Mapper;
    nullAttributeRepresentation?: NullAttributeRepresentation;
    now?: string;
  } = {},
): Promise<QueryPlanToDrizzleResult> {
  return queryPlanToDrizzle({
    ...ROOTS[store],
    queryPlan: await planOf(golden(id), options.now),
    mapper: options.mapper ?? MAPPERS[store],
    // Varied explicitly below; the adapter's own default is pinned under "nullAttributeRepresentation".
    nullAttributeRepresentation: options.nullAttributeRepresentation ?? "explicit",
  });
}

async function filterFor(
  store: Store,
  id: string,
  options: Parameters<typeof translate>[2] = {},
): Promise<SQL> {
  const result = await translate(store, id, options);

  if (result.kind !== PlanKind.CONDITIONAL) {
    throw new Error(`${id} translated to ${result.kind}, not a filter`);
  }

  return result.filter;
}

type Rendered = { sql: string; params: unknown[] };

function render(store: Store, filter: SQL): Rendered {
  const query = DIALECTS[store].sqlToQuery(filter);

  return { sql: query.sql, params: query.params };
}

describe("the refusal type", () => {
  test("a mapper misconfiguration is a plain Error, not a refusal", async () => {
    // An unmapped reference is a bug in the caller's mapping; reporting it as "unsupported" would
    // let a harness count a typo as a declared limitation.
    let caught: unknown;

    try {
      // Without `table`, nothing falls back to a column of the same name.
      queryPlanToDrizzle({ queryPlan: await planOf(golden("string/equals/case-sensitive")), mapper: {} });
    } catch (error) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(Error);
    expect(caught).not.toBeInstanceOf(UnsupportedQueryPlanError);
    expect(String(caught)).toMatch(/No mapping/);
  });
});

describe("mapper forms", () => {
  // A deep relation shape, so the equivalence covers references resolved through several hops.
  const DEEP = "collection/exists/nested-three-levels";

  test("a function mapper resolves the same references as a record mapper", async () => {
    const record = MAPPERS.postgresql;
    const asFunction: Mapper = (reference) => record[reference];
    const viaFunction = await filterFor("postgresql", DEEP, { mapper: asFunction });
    expect(render("postgresql", viaFunction)).toEqual(
      render("postgresql", await filterFor("postgresql", DEEP)),
    );
  });

  test("a transform replaces the comparison the adapter would have built", async () => {
    const schema = postgresSchema();

    const lowered: Mapper = {
      ...MAPPERS.postgresql,
      "request.resource.attr.aString": {
        column: schema.resources.aString,
        transform: ({ value }) =>
          eq(sql`lower(${schema.resources.aString})`, String(value).toLowerCase()),
      },
    };

    const id = "string/equals/case-sensitive";
    const plain = render("postgresql", await filterFor("postgresql", id));
    const rendered = render("postgresql", await filterFor("postgresql", id, { mapper: lowered }));

    // The transform owns the whole comparison: its SQL, and the value it binds.
    expect(rendered.sql).toContain("lower(");
    expect(rendered.params).toEqual(plain.params.map((param) => String(param).toLowerCase()));
  });
});

describe("declared index storage", () => {
  const reference = "request.resource.attr.tagNames";
  const INDEX = "collection/index/first-element-of-string-list";

  test("refuses an undeclared storage shape", async () => {
    const entry = MAPPERS.postgresql[reference];

    if (!entry || !isTypeofObject(entry) || !("indexable" in entry)) {
      throw new Error("The shared mapper must declare index storage");
    }

    const { indexable: _indexable, ...undeclared } = entry;
    await expect(
      translate("postgresql", INDEX, { mapper: { ...MAPPERS.postgresql, [reference]: undeclared } }),
    ).rejects.toThrow("Index storage shape is undeclared");
  });

  test("pgArray cannot be declared for a SQLite column", async () => {
    await expect(
      translate("sqlite", INDEX, {
        mapper: { [reference]: { column: sqliteSchema().resources.tagNamesJson, indexable: "pgArray" } },
      }),
    ).rejects.toThrow("requires a PostgreSQL array column");
  });

  test("a column transform cannot silently disappear from indexed access", async () => {
    await expect(
      translate("postgresql", INDEX, {
        mapper: {
          [reference]: {
            column: postgresSchema().resources.tagNamesJson,
            indexable: "json",
            transform: () => sql`false`,
          },
        },
      }),
    ).rejects.toThrow("without a transform");
  });

  const converted = pgTable("converted_arrays", {
    numericString: numeric().array(),
    bigintNumber: bigint({ mode: "number" }).array(),
    doubleNumber: doublePrecision().array(),
  });

  test.each([converted.numericString, converted.bigintNumber, converted.doubleNumber])("refuses array representations that change scalar types or null elements", async (column) => {
    await expect(
      translate("postgresql", INDEX, { mapper: { [reference]: { column, indexable: "pgArray" } } }),
    ).rejects.toThrow("without custom decoding");
  });
});

/**
 * The rows the adapter's subquery sees must equal the rows the application put into the resource
 * attributes. The adapter reads the relation table directly, so a soft-delete flag or tenant column
 * the application applies to its own reads does NOT reach the generated EXISTS unless the caller
 * declares it (README, "Mapping hazards"; cerbos/query-plan-adapters#314).
 */
describe("relation subqueryFilter", () => {
  const schema = postgresSchema();
  const VISIBLE_ONLY = ne(schema.tags.tagId, "hidden");
  const DECLARATION = '"tag_id" <> ';

  const mapperFor = (subqueryFilter?: SQL): Mapper => {
    const relation: RelationMapping = {
      type: "many",
      table: schema.tags,
      sourceColumn: schema.resources.id,
      targetColumn: schema.tags.resourceId,
      field: schema.tags.name,
      fields: { name: schema.tags.name, id: schema.tags.tagId },
    };

    if (subqueryFilter) relation.subqueryFilter = subqueryFilter;

    return { "request.resource.attr.tags": { relation } };
  };

  const sqlFor = async (id: string, subqueryFilter?: SQL): Promise<string> =>
    render("postgresql", await filterFor("postgresql", id, { mapper: mapperFor(subqueryFilter) }))
      .sql;

  const occurrences = (haystack: string, needle: string): number =>
    haystack.split(needle).length - 1;

  test("declared: exists() examines only the records the application serialised", async () => {
    // Two correlated subqueries — the witness and the UNKNOWN probe — and both must be narrowed.
    const declared = await sqlFor("collection/exists/empty-collection", VISIBLE_ONLY);
    expect(occurrences(declared, "exists (select 1")).toEqual(2);
    expect(occurrences(declared, DECLARATION)).toEqual(2);
  });

  test("declared: all() narrows the records examined, not the records required", async () => {
    const declared = await sqlFor("collection/all/empty-collection", VISIBLE_ONLY);
    expect(occurrences(declared, "exists (select 1")).toEqual(2);
    expect(occurrences(declared, DECLARATION)).toEqual(2);
  });

  test("declared: a count sees only the records the application serialised", async () => {
    expect(await sqlFor("size/greater-than/collection-above-one", VISIBLE_ONLY)).toContain(
      DECLARATION,
    );
  });

});

describe("nullAttributeRepresentation", () => {
  test.each(["principal/all/empty-list", "string/equals/case-sensitive"])(
    "rejects an invalid JavaScript option for %s",
    async (id) => {
      const queryPlan = await planOf(golden(id));
      const options = Object.fromEntries(new URLSearchParams("nullAttributeRepresentation=omited"));

      expect(() => queryPlanToDrizzle({ queryPlan, mapper: MAPPERS.sqlite, ...options })).toThrow(TypeError);
    },
  );

  // `aOptionalString == null`: the planner emits the same `eq(attr, null)` whichever convention
  // the caller uses, so the adapter has to be told.
  const NULL_EQ_MISSING = "null/equals/null-literal-on-missing-attribute";

  // A NULL column on the omitted convention sends no attribute, so check() denies on a
  // missing-attribute error — under both polarities — where the explicit filter returns exactly
  // those rows (#302). Omitted is recognisable by that guard: NULL, never a match.
  const OMITTED_GUARD = "is null then null else";

  test("unset: the default is omitted", async () => {
    // The default is the convention whose wrong guess fails closed (ADR 0011).
    const result = queryPlanToDrizzle({
      ...ROOTS.postgresql,
      queryPlan: await planOf(golden(NULL_EQ_MISSING)),
      mapper: UNDECLARED,
    });

    if (result.kind !== PlanKind.CONDITIONAL) throw new Error("expected a filter");
    expect(render("postgresql", result.filter).sql).toContain(OMITTED_GUARD);
  });

  // #308. A per-attribute declaration overrides the call-level option in both directions.
  test("a per-attribute declaration overrides the call-level option", async () => {
    // `owner` declares "explicit", so a call-level "omitted" does not reach it.
    const nullEq = "null/equals/null-literal";
    expect(
      render(
        "postgresql",
        await filterFor("postgresql", nullEq, { nullAttributeRepresentation: "omitted" }),
      ),
    ).toEqual(render("postgresql", await filterFor("postgresql", nullEq)));
    expect(
      render(
        "postgresql",
        await filterFor("postgresql", nullEq, {
          mapper: UNDECLARED,
          nullAttributeRepresentation: "omitted",
        }),
      ).sql,
    ).toContain(OMITTED_GUARD);

    // `aOptionalString` declares "omitted", so a call-level "explicit" does not reach it either.
    expect(
      render(
        "postgresql",
        await filterFor("postgresql", NULL_EQ_MISSING, { nullAttributeRepresentation: "explicit" }),
      ).sql,
    ).toContain(OMITTED_GUARD);
  });

  test.each(["eq", "ne"])("mixed scalar types preserve explicit-null %s", async (operator) => {
    const resources = postgresSchema().resources;

    const mapper: Mapper = {
      ...MAPPERS.postgresql,
      "request.resource.attr.aString": {
        column: resources.aOptionalString,
        nullAttributeRepresentation: "explicit",
      },
      "request.resource.id": { column: resources.aNumber, nullAttributeRepresentation: "explicit" },
    };

    const id =
      operator === "eq" ? "identifier/equals/field-to-field" : "identifier/not-equals/field-to-field";

    const rendered = render("postgresql", await filterFor("postgresql", id, { mapper }));
    expect(rendered.sql).toContain(
      '"adversarial_resources"."a_optional_string" is null and "adversarial_resources"."a_number" is null',
    );
    expect(rendered.sql.includes("not ")).toBe(operator === "ne");
  });

  // An inner call under "explicit" that leaked its representation, or a restore to the default
  // rather than to the outer value, would both turn the outer "omitted" call explicit.
  test("a reentrant mapper preserves the outer representation", async () => {
    const nested = await planOf(golden("comparison/less-or-equal/value-first"));

    const mapper: Mapper = (reference) => {
      queryPlanToDrizzle({
        ...ROOTS.postgresql,
        queryPlan: nested,
        mapper: MAPPERS.postgresql,
        nullAttributeRepresentation: "explicit",
      });

      return UNDECLARED[reference];
    };

    expect(
      await translate("postgresql", NULL_EQ_MISSING, { mapper, nullAttributeRepresentation: "omitted" }),
    ).toEqual(
      await translate("postgresql", NULL_EQ_MISSING, {
        mapper: UNDECLARED,
        nullAttributeRepresentation: "omitted",
      }),
    );
  });

  // #302 completeness: under a call-level "omitted" with no per-attribute declarations, no plan
  // carrying a null literal SELECTS the NULL rows — keyed off the null OPERAND, not a list of
  // operators. Every `IS NULL` left in the SQL sits in a guard that makes the row NULL, never a
  // match, unless it compares an indexed list ELEMENT, which is a value, not a missing attribute.
  test("under omitted, no null literal selects the NULL rows unless it compares an indexed element", async () => {
    const carriesNull = (node: JsonValue | undefined): boolean => {
      if (Array.isArray(node)) return node.some(carriesNull);

      if (!isObject(node)) return false;
      const record = node;

      if ("value" in record) {
        const value = record["value"];

        return value === null || (Array.isArray(value) && value.includes(null));
      }

      return Object.values(record).some(carriesNull);
    };

    const INDEXED_ELEMENT = [
      "collection/index/first-element-of-string-list-equals-null",
      "null/in/null-literal-in-number-list",
      "null/in/negated-null-literal-in-number-list",
    ];

    const nullCarrying = readGoldens(CURRENT)
      .filter((g) => carriesNull(g.plan))
      .map((g) => g.id);

    expect(nullCarrying).toEqual(expect.arrayContaining([NULL_EQ_MISSING, ...INDEXED_ELEMENT]));

    const plans = await Promise.all(nullCarrying.map((id) => planOf(golden(id))));

    const selectingNull = nullCarrying.filter((id, index) => {
      if (INDEXED_ELEMENT.includes(id)) return false;
      let result: QueryPlanToDrizzleResult;

      try {
        result = queryPlanToDrizzle({
          ...ROOTS.postgresql,
          queryPlan: plans[index]!,
          mapper: UNDECLARED,
          nullAttributeRepresentation: "omitted",
        });
      } catch (error) {
        if (error instanceof UnsupportedQueryPlanError) return false;
        throw error;
      }

      if (result.kind !== PlanKind.CONDITIONAL) return false;

      // Two guards exclude rather than select: a CASE arm that makes the row NULL, and the
      // NOT EXISTS that denies a row whose projected relation element is missing.
      const unguarded = render("postgresql", result.filter)
        .sql.replace(/case when (?:(?!then).)*? then null/g, "")
        .replace(/not \(?exists \(select 1 from [^()]* where \((?:\([^()]*\) and \()?[^()]* is null\)\)?\)\)?/g, "");

      return /\bis null\b/.test(unguarded);
    });

    expect(selectingNull).toEqual([]);
  });
});

const timestampPlan = (operator: string, instant: string): PlanResourcesResponse => ({
  kind: PlanKind.CONDITIONAL,
  condition: {
    operator,
    operands: [
      { operator: "timestamp", operands: [{ name: "request.resource.attr.createdAt" }] },
      { operator: "timestamp", operands: [{ value: instant }] },
    ],
  },
  cerbosCallId: "",
  requestId: "",
  validationErrors: [],
  metadata: undefined,
});

describe("timestamp literals", () => {
  // `timestamp/less-than/relative-window` compares against the literal the planner folds
  // `now() - duration("24h")` into, so the instant is the one value a reader chooses: this walks
  // the timestamp literal boundary by substituting it.
  const WINDOW = "timestamp/less-than/relative-window";
  const at = (now: string) => filterFor("postgresql", WINDOW, { now });

  // No seed sits within a grid step of `now()`, so which side of the literal the bound grid point
  // falls on is invisible to the harness: a floor where a ceiling belongs returns the same rows.
  // PostgreSQL's grid is pinned operator by operator below, on a hand-built plan.
  test("a nanosecond instant — what the PDP actually folds — bounds `<` by the next grid point (mysql)", async () => {
    const filter = await filterFor("mysql", WINDOW, { now: "2026-08-11T09:13:39.123456789Z" });
    expect(render("mysql", filter).params).toEqual(["2026-08-11T09:13:39.123457Z"]);
  });

  // A SQLite text column is compared in a fixed-width nanosecond form, so no grid point stands in.
  test("a nanosecond instant is compared exactly against a SQLite text column", async () => {
    const filter = await filterFor("sqlite", WINDOW, { now: "2026-08-11T09:13:39.123456789Z" });
    expect(render("sqlite", filter).params).toEqual(["2026-08-11T09:13:39.123456789Z"]);
  });

  // The column type is caller-supplied schema: the corpus maps one SQLite text column and cannot
  // vary it. SQLite ranks every integer below every string, so an integer-mode column bound against
  // an RFC-3339 literal would be "less than" every instant.
  test.each(["timestamp", "timestamp_ms"] as const)(
    "an integer column in %s mode refuses an ordered timestamp comparison",
    (mode) => {
      const table = sqliteTable("events", { at: integer("at", { mode }) });
      const plan = timestampPlan("lt", "2020-03-15T10:30:00Z");
      expect(() =>
        queryPlanToDrizzle({
          ...ROOTS.postgresql,
          queryPlan: plan,
          mapper: { "request.resource.attr.createdAt": { column: table.at, valueType: "timestamp" } },
        }),
      ).toThrow(UnsupportedQueryPlanError);
    },
  );

  test.each([
    ["lt", "<", "2026-08-11T09:13:39.123457Z"],
    ["le", "<=", "2026-08-11T09:13:39.123456Z"],
    ["gt", ">", "2026-08-11T09:13:39.123456Z"],
    ["ge", ">=", "2026-08-11T09:13:39.123457Z"],
  ])("`%s` against an off-grid instant compares with the grid point on its side", (operator, symbol, bound) => {
    const filter = queryPlanToDrizzle({
      ...ROOTS.postgresql,
      queryPlan: timestampPlan(operator, "2026-08-11T09:13:39.123456789Z"),
      mapper: MAPPERS.postgresql,
    });

    if (filter.kind !== PlanKind.CONDITIONAL) throw new Error("expected a filter");
    const rendered = render("postgresql", filter.filter);
    expect(rendered.sql).toContain(` ${symbol} $1`);
    expect(rendered.params).toEqual([bound]);
  });

  test.each(["eq", "ne"])("`%s` against an off-grid instant binds no instant at all", (operator) => {
    const filter = queryPlanToDrizzle({
      ...ROOTS.postgresql,
      queryPlan: timestampPlan(operator, "2026-08-11T09:13:39.123456789Z"),
      mapper: MAPPERS.postgresql,
    });

    if (filter.kind !== PlanKind.CONDITIONAL) throw new Error("expected a filter");
    expect(render("postgresql", filter.filter).params).toEqual([]);
  });

  // Refused rather than coerced: a Date parsed from a lenient string would compare against the
  // column as some other instant.
  test.each([
    ["a date with no time part", "2024-01-01"],
    ["a year outside CEL's instant range", "0000-01-01T00:00:00Z"],
    ["a day that does not exist", "2024-02-30T00:00:00Z"],
    ["an offset that pushes past the maximum instant", "9999-12-31T23:00:00-02:00"],
  ])("%s fails closed", async (_label, value) => {
    await expect(at(value)).rejects.toThrow(/RFC-3339|millisecond|instant range/);
  });
});

describe("what the stores cannot show", () => {
  // Properties of the rendering that returned rows cannot reveal, checked over every current golden
  // plan this adapter translates.
  const goldens = readGoldens(CURRENT);
  let plans: PlanResourcesResponse[];
  beforeAll(async () => {
    plans = await Promise.all(goldens.map((g) => planOf(g)));
  });

  const translatedBy = (store: Store) =>
    goldens.flatMap((g, index) => {
      try {
        const result = queryPlanToDrizzle({ ...ROOTS[store], queryPlan: plans[index]!, mapper: MAPPERS[store] });

        return result.kind === PlanKind.CONDITIONAL ? [[g.id, result.filter] as const] : [];
      } catch (error) {
        if (error instanceof UnsupportedQueryPlanError) return [];
        throw error;
      }
    });

  // `real` is single precision on PostgreSQL: it would round a CEL double on the way through a
  // division, and whether a seed's value survives that is an accident of the seeds.
  test("casts to 53-bit floating point, never to single precision", () => {
    const rendered = translatedBy("mysql").map(
      ([id, filter]) => [id, render("mysql", filter).sql] as const,
    );

    expect(rendered.filter(([, text]) => text.includes(" as real")).map(([id]) => id)).toEqual([]);
    expect(rendered.some(([, text]) => text.includes("as float(53)"))).toBe(true);
  });

  // PostgreSQL parses 'NaN' and 'Infinity' as double precision inputs and every comparison against
  // them is false — the same rows a folded translation returns, so only the parameters tell.
  test.each(STORES)("binds no non-finite number (%s)", (store) => {
    const offenders = translatedBy(store).filter(([, filter]) =>
      render(store, filter).params.some(
        (param) => isNumber(param) && !Number.isFinite(param),
      ),
    );

    expect(offenders.map(([id]) => id)).toEqual([]);
  });
});

describe("plans the planner cannot produce", () => {
  // Input validation on a public function: malformed by construction, so there is no golden to
  // read. A shape CEL *can* express belongs in the corpus instead.
  const plan = (condition: Value): PlanResourcesResponse =>
    overwritten(
      {
        kind: PlanKind.CONDITIONAL,
        condition: { value: true },
        cerbosCallId: "",
        requestId: "",
        validationErrors: [],
        metadata: undefined,
      },
      "condition",
      condition,
    );

  const lambdaOver = (collection: Value, field: string) =>
    plan({
      operator: "exists",
      operands: [
        collection,
        {
          operator: "lambda",
          operands: [
            { operator: "eq", operands: [{ name: "request.resource.attr.aString" }, { name: field }] },
            { name: "t" },
          ],
        },
      ],
    });

  test.each([
    [
      "an unrecognised plan kind",
      overwritten(
        { kind: PlanKind.ALWAYS_ALLOWED, cerbosCallId: "", requestId: "", validationErrors: [], metadata: undefined },
        "kind",
        "INVALID_KIND",
      ),
      /Invalid plan kind/,
    ],
    ["an unknown operator", plan({ operator: "unsupported", operands: [] }), /Unsupported operator: unsupported/],
    [
      "a collection macro over a value that is not a list",
      lambdaOver({ value: "not-a-list" }, "t"),
      "'exists' over a literal collection requires a list value",
    ],
    [
      "a lambda reading a path no element carries",
      lambdaOver({ value: [{ name: "alpha" }] }, "t.missing"),
      'Cannot resolve "t.missing"',
    ],
  ] as const)("%s is refused", (_label, queryPlan, message) => {
    const run = () => queryPlanToDrizzle({ ...ROOTS.postgresql, queryPlan, mapper: MAPPERS.postgresql });
    expect(run).toThrow(UnsupportedQueryPlanError);
    expect(run).toThrow(message);
  });
});
