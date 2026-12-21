import * as fs from "fs";
import * as path from "path";

import { afterAll, beforeAll, describe, expect, test } from "@jest/globals";
import Database from "better-sqlite3";
import * as drizzleOrm from "drizzle-orm";
import { sql } from "drizzle-orm";
import type { AnyColumn, Query, SQL, Table } from "drizzle-orm";
import { drizzle as drizzleSqlite } from "drizzle-orm/better-sqlite3";
import type { MySql2Database } from "drizzle-orm/mysql2";
import { drizzle as drizzlePostgres } from "drizzle-orm/node-postgres";
import { MySqlContainer } from "@testcontainers/mysql";
import type { StartedMySqlContainer } from "@testcontainers/mysql";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import type { StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import mysql from "mysql2/promise";
import { Pool } from "pg";

import type { PlanResourcesResponse } from "@cerbos/core";
import { PlanKind, queryPlanToDrizzle, UnsupportedQueryPlanError } from ".";
import type { Mapper, QueryPlanToDrizzleArgs } from ".";
import type { RelationsSchema } from "./types";
import {
  assertFuzzVerdict,
  buildMapper,
  FUZZ_DIR,
  fuzzThrown,
  fuzzVerdict,
  mysqlSchema,
  pdpTags,
  planOf,
  postgresSchema,
  readCorpusJson,
  readGoldens,
  readsClock,
  rendered,
  sqliteSchema,
  unrefusedMutants,
  writeFuzzResults,
} from "./corpus";
import type { ConformanceMapper, FuzzVerdict, Golden } from "./corpus";
import { isMappingConfig } from "./mapper";
import { isObject, isString } from "./narrowing";

/** drizzle 1.0 takes only `{ client }`; 0.45 reads only the positional client and `mode`. */
interface MysqlDriver {
  drizzle(config: { client: mysql.Pool }): MySql2Database;
  drizzle(client: mysql.Pool, config: { mode: "default" }): MySql2Database;
}

function mysqlDriver(): MysqlDriver {
  return require("drizzle-orm/mysql2");
}

const IS_DRIZZLE_1 = "defineRelations" in drizzleOrm;

/**
 * The conformance harness (conformance/README.md, "The harness contract"). It loads the corpus
 * dataset into a real store, translates every recorded golden plan for both pinned PDPs, runs the
 * query, and compares the returned ids with the `allowed` ids the PDP's check() recorded. No PDP
 * runs here. Exceptions live in `conformance-ledger.json`.
 *
 * The store is chosen with `ADAPTER_TEST_DB` (`sqlite` by default, `postgres` and `mysql` via
 * testcontainers). Drizzle owns quoting and placeholders, but the adapter still makes
 * dialect-sensitive choices — `float(53)` casts, `substr`/`replace` string matching, boolean CASE
 * arms, timestamp binding, division by zero — so a store this harness does not execute against is
 * a store the adapter does not cover (cerbos/query-plan-adapters#320, #340).
 */

// -- the dataset: conformance/seeds.json + derived-fields.json ----------------------------------

interface Tag {
  id: string;
  name: string | null;
}

interface Seed {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aOptionalString: string | null;
  tags: Tag[];
  subCategoryNames: string[];
  /** The seed whose scalars this row's to-one `parent` carries; null for no parent. */
  parentSeedId: string | null;
  /** The seed whose own resource row is this row's `peer`. */
  peerSeedId?: string | null;
  /** The seed whose scalars this row's `stepParent`, a second relation into the parent table, carries. */
  stepParentSeedId?: string | null;
  aNumberList: (number | null)[];
  aBoolList: (boolean | null)[];
  aStatus?: "published" | "draft" | "archived";
  aUuid?: string;
  anObjectId?: string;
  aFloat?: number;
  aChar?: string;
  aLetter?: string;
  aDate?: string;
  aDecimal?: number;
  /** The store capabilities the row needs (conformance/README.md, "The harness contract"). */
  requires?: string[];
}

interface DerivedEntry {
  createdBy: string;
  aDouble: number | null;
  createdAt: string | null;
  updatedAt: string | null;
  scope: string | null;
  labels: (string | null)[];
}

const STORE_NAMES = ["sqlite", "postgres", "mysql"] as const;

type StoreName = (typeof STORE_NAMES)[number];

function selectedStoreName(): StoreName {
  const requested = process.env["ADAPTER_TEST_DB"] ?? "sqlite";

  // A typo must fail rather than silently fall back to SQLite: a CI leg that believes it is
  // proving PostgreSQL while replaying SQLite is exactly the coverage gap this leg closes.
  const store = STORE_NAMES.find((name) => name === requested);

  if (store === undefined) {
    throw new Error(
      `Unknown ADAPTER_TEST_DB "${requested}": expected one of ${STORE_NAMES.join(", ")}`,
    );
  }

  return store;
}

const STORE_NAME = selectedStoreName();

// A seed requiring a capability the ledger's `lacks` names for this store is a resource it cannot
// hold: it is not loaded, and its id is struck from every allowed set.
const LACKS = Object.entries(
  (
    // SAFETY: validate-corpus.sh checks every conformance-ledger.json against its schema.
    JSON.parse(
      fs.readFileSync(path.join(__dirname, "..", "conformance-ledger.json"), "utf8"),
    ) as { lacks?: Record<string, { reason: string; stores?: string[] }> }
  ).lacks ?? {},
)
  .filter(([, entry]) => entry.stores?.includes(STORE_NAME) ?? true)
  .map(([capability]) => capability);

const ALL_SEEDS = (readCorpusJson<{ seeds: Seed[] }>("seeds.json")).seeds;

const UNHELD = new Set(
  ALL_SEEDS.filter((seed) => seed.requires?.some((capability) => LACKS.includes(capability))).map(
    (seed) => seed.id,
  ),
);

const SEEDS = ALL_SEEDS.filter((seed) => !UNHELD.has(seed.id));

const DERIVED = (
  readCorpusJson<{ derived: Record<string, DerivedEntry> }>("derived-fields.json")
).derived;

function derivedFor(seed: Seed): DerivedEntry {
  const entry = DERIVED[seed.id];

  if (entry === undefined) {
    throw new Error(`derived-fields.json has no entry for seed "${seed.id}"`);
  }

  return entry;
}

// The real to-one relation (conformance/README.md, "The dataset"): every resource owns a FRESH
// parent (and inner) row carrying the named seed's scalars, so no two resources share one.
const SEEDS_BY_ID = new Map(SEEDS.map((seed) => [seed.id, seed]));

function parentSeedOf(seed: Seed | undefined, field: "parentSeedId" | "peerSeedId" | "stepParentSeedId" = "parentSeedId"): Seed | undefined {
  const id = seed?.[field];

  if (id === undefined || id === null) {
    return undefined;
  }

  const parent = SEEDS_BY_ID.get(id);

  if (parent === undefined) {
    throw new Error(`seeds.json: "${seed?.id}" names ${field} "${id}", which is not a seed id`);
  }

  return parent;
}

// -- the seeded rows, derived once and shared by every store ------------------------------------

interface ResourceRow {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aDouble: number | null;
  aOptionalString: string | null;
  createdBy: string;
  scope: string | null;
  createdAt: string | null;
  updatedAt: string | null;
  tagNamesJson: (string | null)[];
  aNumberListJson: (number | null)[];
  aBoolListJson: (boolean | null)[];
  aStatus: "published" | "draft" | "archived" | null;
  aUuid: string | null;
  anObjectId: string | null;
  aFloat: number | null;
  aChar: string | null;
  aLetter: string | null;
  aDate: string | null;
  aDecimal: number | null;
}

interface TagRow {
  tagId: string;
  name: string | null;
  position: number;
  resourceId: string;
}

interface CategoryRow {
  id: string;
  name: string;
  resourceId: string;
}

interface SubCategoryRow {
  id: string;
  name: string;
  categoryId: string;
}

interface LabelRow {
  id: string;
  name: string | null;
  subCategoryId: string;
}

/** One level of the to-one chain. `resourceId`/`parentId` is unique: this is a to-ONE relation. */
interface ParentRow {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aOptionalString: string | null;
  /** NULL on a `stepParent` row, which the resource references through `step_parent_id`. */
  resourceId: string | null;
}

/** The resource table's own foreign keys, set once every row they reference exists. */
interface ResourceLinkRow {
  id: string;
  peerId: string | null;
  stepParentId: string | null;
}

interface InnerRow {
  id: string;
  aBool: boolean | null;
  aString: string | null;
  aNumber: number | null;
  aOptionalString: string | null;
  parentId: string;
}

interface SeedRows {
  resources: ResourceRow[];
  parents: ParentRow[];
  inners: InnerRow[];
  links: ResourceLinkRow[];
  tags: TagRow[];
  categories: CategoryRow[];
  subCategories: SubCategoryRow[];
  labels: LabelRow[];
}

/** Distinct category/sub-category graphs per seed so no rows share relations by accident. */
function seedRows(): SeedRows {
  const rows: SeedRows = {
    resources: [],
    parents: [],
    inners: [],
    links: [],
    tags: [],
    categories: [],
    subCategories: [],
    labels: [],
  };

  for (const seed of SEEDS) {
    rows.resources.push({
      id: seed.id,
      aBool: seed.aBool,
      aString: seed.aString,
      aNumber: seed.aNumber,
      aDouble: derivedFor(seed).aDouble,
      aOptionalString: seed.aOptionalString,
      createdBy: derivedFor(seed).createdBy,
      scope: derivedFor(seed).scope,
      createdAt: derivedFor(seed).createdAt,
      updatedAt: derivedFor(seed).updatedAt,
      tagNamesJson: seed.tags.map((tag) => tag.name),
      aNumberListJson: seed.aNumberList,
      aBoolListJson: seed.aBoolList,
      aStatus: seed.aStatus ?? null,
      aUuid: seed.aUuid ?? null,
      anObjectId: seed.anObjectId ?? null,
      aFloat: seed.aFloat ?? null,
      aChar: seed.aChar ?? null,
      aLetter: seed.aLetter ?? null,
      aDate: seed.aDate ?? null,
      aDecimal: seed.aDecimal ?? null,
    });
    const parentSeed = parentSeedOf(seed);

    if (parentSeed !== undefined) {
      const parentId = `${seed.id}-parent`;
      rows.parents.push({
        id: parentId,
        aBool: parentSeed.aBool,
        aString: parentSeed.aString,
        aNumber: parentSeed.aNumber,
        aOptionalString: parentSeed.aOptionalString,
        resourceId: seed.id,
      });
      const innerSeed = parentSeedOf(parentSeed);

      if (innerSeed !== undefined) {
        rows.inners.push({
          id: `${parentId}-inner`,
          aBool: innerSeed.aBool,
          aString: innerSeed.aString,
          aNumber: innerSeed.aNumber,
          aOptionalString: innerSeed.aOptionalString,
          parentId,
        });
      }
    }

    const stepParentSeed = parentSeedOf(seed, "stepParentSeedId");

    if (stepParentSeed !== undefined) {
      rows.parents.push({
        id: `${seed.id}-step`,
        aBool: stepParentSeed.aBool,
        aString: stepParentSeed.aString,
        aNumber: stepParentSeed.aNumber,
        aOptionalString: stepParentSeed.aOptionalString,
        resourceId: null,
      });
    }

    const peerSeed = parentSeedOf(seed, "peerSeedId");

    if (peerSeed !== undefined || stepParentSeed !== undefined) {
      rows.links.push({
        id: seed.id,
        peerId: peerSeed?.id ?? null,
        stepParentId: stepParentSeed === undefined ? null : `${seed.id}-step`,
      });
    }

    seed.tags.forEach((tag, position) => {
      rows.tags.push({ tagId: tag.id, name: tag.name, position, resourceId: seed.id });
    });
    // One category holding every subcategory name (conformance/README.md, "The dataset").
    const categoryId = `${seed.id}-cat`;

    if (seed.subCategoryNames.length > 0) {
      rows.categories.push({
        id: categoryId,
        name: "business",
        resourceId: seed.id,
      });
    }

    seed.subCategoryNames.forEach((subName, index) => {
      const subCategoryId = `${categoryId}-sub-${index}`;
      rows.subCategories.push({
        id: subCategoryId,
        name: subName,
        categoryId,
      });
      derivedFor(seed).labels.forEach((labelName, labelIndex) => {
        rows.labels.push({
          id: `${subCategoryId}-label-${labelIndex}`,
          name: labelName,
          subCategoryId,
        });
      });
    });
  }

  // A store inserts each list in one statement, and drizzle rejects an empty VALUES list.
  for (const [label, list] of Object.entries(rows)) {
    if (list.length === 0) {
      throw new Error(`seeds.json produced no ${label} rows`);
    }
  }

  return rows;
}

// -- store targets ------------------------------------------------------------------------------

/**
 * The engine each leg must find itself talking to, in the spelling that engine's own banner
 * query produces. Each spelling is rejected by the other two engines, so the anti-vacuity test
 * below fails in both directions rather than only when a container is missing.
 */
const STORE_ENGINES: Record<StoreName, string> = {
  sqlite: "SQLite",
  postgres: "PostgreSQL",
  mysql: "MySQL",
};

/**
 * One database the whole corpus is replayed against. `start` creates the schema and seeds it;
 * `selectIds` runs the translated filter and returns the ids it selects, sorted.
 */
interface AdversarialStore {
  readonly name: StoreName;
  readonly mapper: ConformanceMapper;
  /** The same mapper with every relation spelled out, translated without `root`. */
  readonly declaredMapper: ConformanceMapper;
  /** The resource table and the schema holding the `relations()` the mapper names. */
  readonly root: { table: Table; schema: RelationsSchema };
  readonly indexMappers?: ConformanceMapper[];
  start(): Promise<void>;
  stop(): Promise<void>;
  selectIds(filter: SQL | undefined): Promise<string[]>;
  /** The statement and parameters `selectIds` sends for the filter. */
  render(filter: SQL | undefined): Query;
  /** The engine's own banner, asked of the connection the suite actually queries through. */
  serverBanner(): Promise<string>;
}

function sqliteStore(): AdversarialStore {
  const schema = sqliteSchema();

  const {
    resources,
    parents,
    inners,
    tags,
    categories,
    subCategories,
    labels,
  } = schema;

  // Dedicated file (adversarial.db, gitignored) rather than :memory:, so a failing run leaves
  // the seeded rows behind to inspect.
  const dbPath = path.join(__dirname, "..", "adversarial.db");
  fs.rmSync(dbPath, { force: true });
  const sqlite = new Database(dbPath);
  const db = drizzleSqlite({ client: sqlite });

  return {
    name: "sqlite",
    mapper: buildMapper(schema),
    declaredMapper: buildMapper(schema, "declared"),
    root: { table: schema.resources, schema: schema.relationsSchema },

    async start(): Promise<void> {
      sqlite.exec(`
        CREATE TABLE adversarial_resources (
          id TEXT PRIMARY KEY,
          a_bool INTEGER,
          a_string TEXT,
          a_number INTEGER,
          a_double REAL,
          a_optional_string TEXT,
          obj_a_string TEXT,
          created_by TEXT NOT NULL,
          scope TEXT,
          created_at TEXT,
          updated_at TEXT,
          tag_names_json TEXT,
          a_number_list_json TEXT,
          a_bool_list_json TEXT,
          peer_id TEXT REFERENCES adversarial_resources(id),
          step_parent_id TEXT UNIQUE REFERENCES adversarial_parents(id),
          a_status TEXT,
          a_uuid TEXT,
          an_object_id TEXT,
          a_float REAL,
          a_char TEXT,
          a_letter TEXT,
          a_date TEXT,
          a_decimal REAL
        );
        CREATE TABLE adversarial_parents (
          id TEXT PRIMARY KEY,
          a_bool INTEGER,
          a_string TEXT,
          a_number INTEGER,
          a_optional_string TEXT,
          resource_id TEXT UNIQUE
        );
        CREATE TABLE adversarial_inners (
          id TEXT PRIMARY KEY,
          a_bool INTEGER,
          a_string TEXT,
          a_number INTEGER,
          a_optional_string TEXT,
          parent_id TEXT NOT NULL UNIQUE
        );
        CREATE TABLE adversarial_tags (
          tag_id TEXT PRIMARY KEY,
          name TEXT,
          position INTEGER NOT NULL,
          resource_id TEXT NOT NULL
        );
        CREATE TABLE adversarial_categories (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          resource_id TEXT NOT NULL
        );
        CREATE TABLE adversarial_sub_categories (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          category_id TEXT NOT NULL
        );
        CREATE TABLE adversarial_labels (
          id TEXT PRIMARY KEY,
          name TEXT,
          sub_category_id TEXT NOT NULL
        );
      `);

      const rows = seedRows();
      db.insert(resources).values(rows.resources).run();
      db.insert(parents).values(rows.parents).run();
      db.insert(inners).values(rows.inners).run();

      for (const { id, ...link } of rows.links) {
        db.update(resources).set(link).where(drizzleOrm.eq(resources.id, id)).run();
      }

      db.insert(tags).values(rows.tags).run();
      db.insert(categories).values(rows.categories).run();
      db.insert(subCategories).values(rows.subCategories).run();
      db.insert(labels).values(rows.labels).run();
    },

    async stop(): Promise<void> {
      sqlite.close();
    },

    async selectIds(filter: SQL | undefined): Promise<string[]> {
      const selected = db
        .select({ id: resources.id })
        .from(resources)
        .where(filter)
        .all();

      return selected.map((row) => row.id).sort();
    },

    render(filter: SQL | undefined): Query {
      return db.select({ id: resources.id }).from(resources).where(filter).toSQL();
    },

    async serverBanner(): Promise<string> {
      const row = sqlite.prepare("select sqlite_version() as version").get();

      if (!isObject(row) || !("version" in row) || !isString(row.version)) {
        throw new Error("sqlite_version() returned no version");
      }

      return `SQLite ${row.version}`;
    },
  };
}

/** Mirrors the ent harness's PostgreSQL target so both adapters prove the same server. */
const POSTGRES_IMAGE = "postgres:17-alpine";

/**
 * The PostgreSQL leg runs under ICU's linguistic `en-US` order, as a managed service's default
 * does, so the corpus proves the adapter orders strings by code point itself (#489).
 */
const POSTGRES_INITDB_ARGS =
  process.env["ADAPTER_TEST_POSTGRES_INITDB_ARGS"] ?? "--locale-provider=icu --icu-locale=en-US";

/**
 * The PostgreSQL leg (cerbos/query-plan-adapters#320).
 *
 * The column types are the point: `boolean` and `timestamptz` exercise the typed paths SQLite
 * cannot reach — on SQLite a boolean is an integer and a timestamp is text the adapter rewrites into
 * its own string form, so a CASE arm yielding `1` instead of `true`, or a timestamp bound in a
 * layout PostgreSQL cannot parse, passes there and fails here. PostgreSQL also raises on
 * division by zero where SQLite returns NULL, which is what proves the adapter's IEEE CASE arms
 * guard the division rather than merely reshaping its NULL.
 *
 * The database is initialised under `POSTGRES_INITDB_ARGS`, above: a linguistic collation.
 */
function postgresStore(): AdversarialStore {
  const schema = postgresSchema();

  const {
    resources,
    parents,
    inners,
    tags,
    categories,
    subCategories,
    labels,
  } = schema;

  let container: StartedPostgreSqlContainer | undefined;
  let pool: Pool | undefined;
  let db: ReturnType<typeof drizzlePostgres> | undefined;

  const connected = (): NonNullable<typeof db> => {
    if (!db) {
      throw new Error("PostgreSQL store used before start()");
    }

    return db;
  };

  return {
    name: "postgres",
    mapper: buildMapper(schema),
    declaredMapper: buildMapper(schema, "declared"),
    root: { table: schema.resources, schema: schema.relationsSchema },
    // The same mapper with the three ordered lists stored two other ways: a native array rebased to
    // a zero lower bound, and plain `json`. A caller chooses the storage, so the corpus cannot vary
    // it; the harness replays every case that reads these lists under each one.
    indexMappers: [
      withListColumns(buildMapper(schema), "pgArray", {
        tagNames: resources.tagNamesArray,
        aNumberList: resources.aNumberListArray,
        aBoolList: resources.aBoolListArray,
      }),
      withListColumns(buildMapper(schema), "json", {
        tagNames: resources.tagNamesPlainJson,
        aNumberList: resources.aNumberListPlainJson,
        aBoolList: resources.aBoolListPlainJson,
      }),
    ],

    async start(): Promise<void> {
      container = await new PostgreSqlContainer(POSTGRES_IMAGE)
        .withEnvironment({ POSTGRES_INITDB_ARGS })
        .start();
      pool = new Pool({ connectionString: container.getConnectionUri() });
      db = drizzlePostgres({ client: pool });

      await db.execute(sql`
        CREATE TYPE adversarial_status AS ENUM ('published', 'draft', 'archived');
        CREATE TABLE adversarial_resources (
          id                 text PRIMARY KEY,
          a_bool             boolean,
          a_string           text,
          a_number           integer,
          a_double           double precision,
          a_optional_string  text,
          obj_a_string  text,
          created_by         text NOT NULL,
          scope              text,
          created_at         timestamptz,
          updated_at         timestamptz,
          tag_names_json     jsonb,
          tag_names_plain_json json,
          tag_names_array    text[],
          a_number_list_json jsonb,
          a_number_list_plain_json json,
          a_number_list_array integer[],
          a_bool_list_json   jsonb,
          a_bool_list_plain_json json,
          a_bool_list_array  boolean[],
          peer_id            text REFERENCES adversarial_resources(id),
          a_status           adversarial_status,
          a_uuid             uuid,
          an_object_id       text,
          a_float            real,
          a_char             char(5),
          a_letter           char(1),
          a_date             date,
          a_decimal          numeric(12, 2)
        );
        CREATE TABLE adversarial_parents (
          id                 text PRIMARY KEY,
          a_bool             boolean,
          a_string           text,
          a_number           integer,
          a_optional_string  text,
          resource_id        text UNIQUE REFERENCES adversarial_resources(id)
        );
        ALTER TABLE adversarial_resources
          ADD COLUMN step_parent_id text UNIQUE REFERENCES adversarial_parents(id);
        CREATE TABLE adversarial_inners (
          id                 text PRIMARY KEY,
          a_bool             boolean,
          a_string           text,
          a_number           integer,
          a_optional_string  text,
          parent_id          text NOT NULL UNIQUE REFERENCES adversarial_parents(id)
        );
        CREATE TABLE adversarial_tags (
          tag_id       text PRIMARY KEY,
          name         text,
          position     integer NOT NULL,
          resource_id  text NOT NULL REFERENCES adversarial_resources(id)
        );
        CREATE TABLE adversarial_categories (
          id           text PRIMARY KEY,
          name         text NOT NULL,
          resource_id  text NOT NULL REFERENCES adversarial_resources(id)
        );
        CREATE TABLE adversarial_sub_categories (
          id           text PRIMARY KEY,
          name         text NOT NULL,
          category_id  text NOT NULL REFERENCES adversarial_categories(id)
        );
        CREATE TABLE adversarial_labels (
          id               text PRIMARY KEY,
          name             text,
          sub_category_id  text NOT NULL REFERENCES adversarial_sub_categories(id)
        );
      `);

      const rows = seedRows();
      await db.insert(resources).values(rows.resources);
      // The same list three ways: jsonb (the shared mapper), plain json, and a native array
      // rebased to a ZERO lower bound, so a raw `[index + 1]` would read the wrong element and
      // only the positional JSON conversion the adapter emits reads the right one. A JSON null
      // element becomes a SQL NULL element, which `to_jsonb` turns back into a JSON null. A NULL
      // list stays NULL rather than becoming an empty array, so it keeps its null semantics (#549).
      await db.execute(sql`update adversarial_resources set
        tag_names_plain_json = tag_names_json::json,
        tag_names_array = case when jsonb_array_length(tag_names_json) > 0 then
          ('[0:' || (jsonb_array_length(tag_names_json) - 1) || ']=' ||
            array(select jsonb_array_elements_text(tag_names_json))::text)::text[]
          when tag_names_json is not null then array[]::text[] end,
        a_number_list_plain_json = a_number_list_json::json,
        a_number_list_array = case when jsonb_array_length(a_number_list_json) > 0 then
          ('[0:' || (jsonb_array_length(a_number_list_json) - 1) || ']=' ||
            array(select jsonb_array_elements_text(a_number_list_json))::text)::integer[]
          when a_number_list_json is not null then array[]::integer[] end,
        a_bool_list_plain_json = a_bool_list_json::json,
        a_bool_list_array = case when jsonb_array_length(a_bool_list_json) > 0 then
          ('[0:' || (jsonb_array_length(a_bool_list_json) - 1) || ']=' ||
            array(select jsonb_array_elements_text(a_bool_list_json))::text)::boolean[]
          when a_bool_list_json is not null then array[]::boolean[] end`);
      await db.insert(parents).values(rows.parents);
      await db.insert(inners).values(rows.inners);

      for (const { id, ...link } of rows.links) {
        await db.update(resources).set(link).where(drizzleOrm.eq(resources.id, id));
      }

      await db.insert(tags).values(rows.tags);
      await db.insert(categories).values(rows.categories);
      await db.insert(subCategories).values(rows.subCategories);
      await db.insert(labels).values(rows.labels);
    },

    async stop(): Promise<void> {
      await pool?.end();
      await container?.stop();
    },

    async selectIds(filter: SQL | undefined): Promise<string[]> {
      const selected = await connected()
        .select({ id: resources.id })
        .from(resources)
        .where(filter);

      return selected.map((row) => row.id).sort();
    },

    render(filter: SQL | undefined): Query {
      return connected().select({ id: resources.id }).from(resources).where(filter).toSQL();
    },

    async serverBanner(): Promise<string> {
      const result = await connected().execute<{ version: string }>(
        sql`select version() as version`,
      );

      return result.rows[0]?.version ?? "";
    },
  };
}

/**
 * Mirrors the ent and spring-data harnesses' MySQL target so all three adapters prove the same
 * server.
 */
const MYSQL_IMAGE = "mysql:8.4";

/**
 * The MySQL leg runs under the server's default collation, `utf8mb4_0900_ai_ci`, which folds case
 * and accents, so the corpus proves the adapter compares strings byte for byte itself (#474).
 */
const MYSQL_COLLATION =
  process.env["ADAPTER_TEST_MYSQL_COLLATION"] ?? "utf8mb4_0900_ai_ci";

/**
 * The MySQL leg (cerbos/query-plan-adapters#340).
 *
 * What it discriminates that neither other store can:
 *
 * - **Collation.** See `MYSQL_COLLATION` above: only MySQL ships a default under which `=` itself
 *   folds case.
 * - **Division.** MySQL returns NULL for `x / 0` where PostgreSQL raises, and `5 / 2` is `2.5`
 *   where PostgreSQL's integer division truncates to `2`. The adapter's guarded CASE arms and its
 *   `float(53)` cast on the numerator are what make the two agree; a translation that leaned on
 *   either engine's behaviour shows up here as a divergence rather than as a passing leg.
 * - **`CAST(… AS FLOAT(53))`.** Supported only from MySQL 8.0.17. Every other rendering the
 *   adapter emits is portable by construction; this one is the single version-gated construct in
 *   it, and nothing but executing it says whether the server accepts it.
 * - **`CAST(… AS TEXT)`.** Which is not a MySQL cast target at all — the divergence this leg
 *   actually found, and the reason `string()` is refused over every column but a boolean
 *   (`UNSUPPORTED_CONVERSIONS` in `values.ts`). Both other stores accept it. A boolean is lowered
 *   through a CASE instead, and its two literals are the one place the adapter names a MySQL
 *   collation: a literal compares in the CONNECTION's, which is mysql2's `utf8mb4_unicode_ci`
 *   here, not the server's `MYSQL_COLLATION` (`buildBooleanString` in `values.ts`).
 *
 * The DDL is written here rather than derived from the drizzle schema because a store owns its own
 * schema in this harness. It names no collation per column, so every table inherits the server's.
 */
function mysqlStore(): AdversarialStore {
  const schema = mysqlSchema();

  const {
    resources,
    parents,
    inners,
    tags,
    categories,
    subCategories,
    labels,
  } = schema;

  let container: StartedMySqlContainer | undefined;
  let pool: mysql.Pool | undefined;
  // The promise-flavoured `mysql2/promise` pool, which is what `await`ing a query needs; the
  // driver's default generic names the callback-flavoured one, so the type is spelled out here.
  let db: MySql2Database | undefined;

  const connected = (): NonNullable<typeof db> => {
    if (!db) {
      throw new Error("MySQL store used before start()");
    }

    return db;
  };

  // MySQL rejects several statements in one `execute()`, so the schema is a list rather than a
  // script. `int` and `datetime(6)` mirror the drizzle column types in `mysqlSchema()`, which is
  // where the reasoning for each choice lives.
  const DDL = [
    `CREATE TABLE adversarial_resources (
       id                 varchar(64) PRIMARY KEY,
       a_bool             boolean,
       a_string           varchar(255),
       a_number           int,
       a_double           double,
       a_optional_string  varchar(255),
       obj_a_string  varchar(255),
       created_by         varchar(64) NOT NULL,
       scope              varchar(255),
       created_at         datetime(6),
       updated_at         datetime(6),
       tag_names_json     json,
       a_number_list_json json,
       a_bool_list_json   json,
       peer_id            varchar(64) REFERENCES adversarial_resources(id),
       a_status           enum('published', 'draft', 'archived'),
       a_uuid             varchar(36),
       an_object_id       varchar(24),
       a_float            float,
       a_char             char(5),
       a_letter           char(1),
       a_date             date,
       a_decimal          decimal(12, 2)
     )`,
    `CREATE TABLE adversarial_parents (
       id                 varchar(64) PRIMARY KEY,
       a_bool             boolean,
       a_string           varchar(255),
       a_number           int,
       a_optional_string  varchar(255),
       resource_id        varchar(64) UNIQUE REFERENCES adversarial_resources(id)
     )`,
    `ALTER TABLE adversarial_resources
       ADD COLUMN step_parent_id varchar(64) UNIQUE REFERENCES adversarial_parents(id)`,
    `CREATE TABLE adversarial_inners (
       id                 varchar(64) PRIMARY KEY,
       a_bool             boolean,
       a_string           varchar(255),
       a_number           int,
       a_optional_string  varchar(255),
       parent_id          varchar(64) NOT NULL UNIQUE REFERENCES adversarial_parents(id)
     )`,
    `CREATE TABLE adversarial_tags (
       tag_id       varchar(64) PRIMARY KEY,
       name         varchar(255),
       position     int NOT NULL,
       resource_id  varchar(64) NOT NULL REFERENCES adversarial_resources(id)
     )`,
    `CREATE TABLE adversarial_categories (
       id           varchar(64) PRIMARY KEY,
       name         varchar(255) NOT NULL,
       resource_id  varchar(64) NOT NULL REFERENCES adversarial_resources(id)
     )`,
    `CREATE TABLE adversarial_sub_categories (
       id           varchar(64) PRIMARY KEY,
       name         varchar(255) NOT NULL,
       category_id  varchar(64) NOT NULL REFERENCES adversarial_categories(id)
     )`,
    `CREATE TABLE adversarial_labels (
       id               varchar(64) PRIMARY KEY,
       name             varchar(255),
       sub_category_id  varchar(64) NOT NULL REFERENCES adversarial_sub_categories(id)
     )`,
  ];

  return {
    name: "mysql",
    mapper: buildMapper(schema),
    declaredMapper: buildMapper(schema, "declared"),
    root: { table: schema.resources, schema: schema.relationsSchema },

    async start(): Promise<void> {
      // The image's entrypoint prepends `mysqld` to arguments that begin with a dash, which is
      // how spring-data's MySQL leg passes the same two flags.
      container = await new MySqlContainer(MYSQL_IMAGE)
        .withCommand([
          "--character-set-server=utf8mb4",
          `--collation-server=${MYSQL_COLLATION}`,
        ])
        .start();
      pool = mysql.createPool({
        uri: container.getConnectionUri(),
        // mysql2 3.26 no longer fetches the server's RSA key for caching_sha2_password unasked.
        allowPublicKeyRetrieval: true,
        // The corpus's instants are UTC and `datetime` stores what it is handed, so nothing here
        // should be converting between zones. Saying so is what keeps a runner's local time zone
        // out of the comparison.
        timezone: "Z",
      });

      db = IS_DRIZZLE_1 ? mysqlDriver().drizzle({ client: pool }) : mysqlDriver().drizzle(pool, { mode: "default" });

      for (const statement of DDL) {
        await db.execute(sql.raw(statement));
      }

      const rows = seedRows();
      await db.insert(resources).values(rows.resources.map(toMysqlResourceRow));
      await db.insert(parents).values(rows.parents);
      await db.insert(inners).values(rows.inners);

      for (const { id, ...link } of rows.links) {
        await db.update(resources).set(link).where(drizzleOrm.eq(resources.id, id));
      }

      await db.insert(tags).values(rows.tags);
      await db.insert(categories).values(rows.categories);
      await db.insert(subCategories).values(rows.subCategories);
      await db.insert(labels).values(rows.labels);
    },

    async stop(): Promise<void> {
      await pool?.end();
      await container?.stop();
    },

    async selectIds(filter: SQL | undefined): Promise<string[]> {
      const selected = await connected()
        .select({ id: resources.id })
        .from(resources)
        .where(filter);

      return selected.map((row) => row.id).sort();
    },

    render(filter: SQL | undefined): Query {
      return connected().select({ id: resources.id }).from(resources).where(filter).toSQL();
    },

    // `@@version_comment` rather than `version()`: the latter answers `8.4.x` on MySQL and would
    // make the banner assertion a version check, while this one names the engine and is a syntax
    // error on both other stores.
    async serverBanner(): Promise<string> {
      // drizzle types every mysql2 `execute` as an INSERT-style result header; a SELECT hands
      // back `[rows, fields]`, which is what this reads.
      const [rows] = await connected().execute(sql`select @@version_comment as version`);
      const first = Array.isArray(rows) ? rows[0] : undefined;

      const version = isObject(first) && "version" in first ? first["version"] : undefined;

      return isString(version) ? version : "";
    },
  };
}

/**
 * The one row shape MySQL will not take as the other two stores hand it over.
 *
 * `created_at` is a real `DATETIME`, and the corpus's instants are RFC-3339 (`2024-06-01T00:00:00Z`
 * — the same strings PostgreSQL's `timestamptz` and SQLite's `text` column store verbatim).
 * MySQL's strict mode REJECTS that spelling on INSERT, so the instant is rewritten into MySQL's
 * own `YYYY-MM-DD HH:MM:SS.ffffff` here, preserving every digit including the a5 seed's
 * microseconds.
 *
 * Only the INSERT is rewritten. What the adapter BINDS in a filter is still the RFC-3339 string,
 * which MySQL parses leniently on comparison (warning 1292, and it lands on the right instant) —
 * and whether it does land there is not taken on trust: the `timestamp/*` cases are replayed on
 * this leg like every other case.
 */
function toMysqlResourceRow(row: ResourceRow): ResourceRow {
  function timestamp(value: string | null): string | null {
    if (value === null) return null;

    const match = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2}(?:\.\d+)?)Z$/.exec(
      value,
    );

    if (!match) {
      throw new Error(
        `derived-fields.json timestamp "${value}" is not the RFC-3339 UTC instant this store rewrites`,
      );
    }

    return `${match[1]} ${match[2]}`;
  }

  return {
    ...row,
    createdAt: timestamp(row.createdAt),
    updatedAt: timestamp(row.updatedAt),
  };
}

/** Container start dominates the PostgreSQL and MySQL legs' setup; SQLite finishes instantly. */
const STORE_STARTUP_TIMEOUT_MS = 180_000;

const STORE_FACTORIES: Record<StoreName, () => AdversarialStore> = {
  sqlite: sqliteStore,
  postgres: postgresStore,
  mysql: mysqlStore,
};

const store: AdversarialStore = STORE_FACTORIES[STORE_NAME]();

/** Every case is replayed with the relations inferred from the schema and with them declared. */
const MAPPERS: ConformanceMapper[] = [store.mapper, store.declaredMapper];

/** `base` with the three ordered lists moved to other columns, every other declaration kept. */
function withListColumns(
  base: ConformanceMapper,
  indexable: "pgArray" | "json",
  columns: Record<"tagNames" | "aNumberList" | "aBoolList", AnyColumn>,
): ConformanceMapper {
  const mapper = { ...base };

  for (const [name, column] of Object.entries(columns)) {
    const reference = `request.resource.attr.${name}`;
    const entry = base[reference];

    if (entry === undefined || !isMappingConfig(entry)) {
      throw new Error(`${reference} is not a column mapping`);
    }

    mapper[reference] = { ...entry, column, indexable };
  }

  return mapper;
}

// -- the ledger -----------------------------------------------------------------------------------

interface LedgerEntry {
  status: "unsupported" | "divergent";
  reason: string;
  issue?: string;
  pdp?: string[];
}

const LEDGER = (
  // SAFETY: validate-corpus.sh checks every conformance-ledger.json against its schema.
  JSON.parse(
    fs.readFileSync(path.join(__dirname, "..", "conformance-ledger.json"), "utf8"),
  ) as { cases: Record<string, LedgerEntry> }
).cases;

function ledgerEntry(golden: Golden, tag: string): LedgerEntry | undefined {
  const entry = LEDGER[golden.id];

  return entry && (entry.pdp === undefined || entry.pdp.includes(tag)) ? entry : undefined;
}

// -- the replay -----------------------------------------------------------------------------------

// Every column the dataset omits when NULL is declared `omitted` in the mapping. The call-level
// option covers what is left, list elements and principal-side literals, which the dataset sends as
// values; the adapter's own default is pinned in translator.test.ts.
const translatePlan = (queryPlan: PlanResourcesResponse, mapper: Mapper) => {
  const args: QueryPlanToDrizzleArgs = { queryPlan, mapper, nullAttributeRepresentation: "explicit" };

  if (mapper !== store.declaredMapper) Object.assign(args, store.root);

  return queryPlanToDrizzle(args);
};

const PLAIN_MACRO_CASE = "collection/exists/object-field-in-literal-list";

// Two properties "refuse, never best-effort" rests on, checked without running a query
// (conformance/README.md, "The harness contract").
function assertFitness(id: string, queryPlan: PlanResourcesResponse, mapper: Mapper): void {
  const render = () => {
    const result = translatePlan(queryPlan, mapper);

    return result.kind === PlanKind.CONDITIONAL ? store.render(result.filter) : result;
  };

  if (!readsClock(queryPlan)) expect(rendered(render)).toEqual(rendered(render));

  // The outer query and the macro's one subquery.
  if (id === PLAIN_MACRO_CASE) {
    expect(JSON.stringify(render()).match(/\bselect\b/gi)).toHaveLength(2);
  }

  expect(
    unrefusedMutants(queryPlan, (mutant) => translatePlan(mutant, mapper), UnsupportedQueryPlanError),
  ).toEqual([]);
}

async function selectAllowed(golden: Golden, mapper: Mapper): Promise<string[]> {
  const result = translatePlan(await planOf(golden), mapper);

  if (result.kind === PlanKind.ALWAYS_DENIED) return [];

  return store.selectIds(result.kind === PlanKind.CONDITIONAL ? result.filter : undefined);
}

/** Cases whose plan reads one of the ordered lists, replayed under every storage on PostgreSQL. */
const LIST_REFERENCE = /"request\.resource\.attr\.(tagNames|aNumberList|aBoolList)"/;

/** A fuzz case replayed under every mapper a corpus case would be; the first failure is its verdict. */
async function fuzzReplay(golden: Golden): Promise<FuzzVerdict> {
  const mappers = LIST_REFERENCE.test(JSON.stringify(golden.plan))
    ? [...MAPPERS, ...(store.indexMappers ?? [])]
    : MAPPERS;

  const verdicts: FuzzVerdict[] = [];

  for (const mapper of mappers) {
    try {
      verdicts.push(fuzzVerdict(golden, golden.allowed, await selectAllowed(golden, mapper)));
    } catch (error) {
      verdicts.push(fuzzThrown(golden, error, UnsupportedQueryPlanError));
    }
  }

  return verdicts.find((v) => v.verdict !== "match" && v.verdict !== "refused") ?? verdicts[0]!;
}

const TAGS = pdpTags();

const GOLDENS = new Map(
  TAGS.map((tag) => [
    tag,
    readGoldens(tag).map((golden) => ({
      ...golden,
      allowed: golden.allowed.filter((id) => !UNHELD.has(id)),
    })),
  ]),
);

const passed: Record<string, Record<string, number>> = {};
const totals: Record<string, Record<string, number>> = {};
const skipped: Record<string, number> = {};
const fuzzResults: FuzzVerdict[] = [];

beforeAll(() => store.start(), STORE_STARTUP_TIMEOUT_MS);

afterAll(async () => {
  await store.stop();
  writeFuzzResults("drizzle", STORE_NAME, fuzzResults);

  const lines = TAGS.map((tag) => {
    const tiers = Object.keys(totals[tag] ?? {}).sort();

    return `${tag}: ${tiers.map((tier) => `${tier} ${passed[tag]?.[tier] ?? 0}/${totals[tag]?.[tier]}`).join(", ")} (${skipped[tag] ?? 0} planner divergence skipped)`;
  });

  console.log(`conformance (${STORE_NAME}) passed per tier\n${lines.join("\n")}`);
}, STORE_STARTUP_TIMEOUT_MS);

describe(`conformance (${STORE_NAME})`, () => {
  // Every assertion below is identical on every leg, so a PostgreSQL leg that silently fell back to
  // SQLite would pass while proving nothing about PostgreSQL. Ask the connection which engine it is.
  test("executes against the store ADAPTER_TEST_DB selects", async () => {
    const banner = await store.serverBanner();
    expect(banner.split(" ")[0]).toBe(STORE_ENGINES[STORE_NAME]);
  });

  (STORE_NAME === "mysql" ? test : test.skip)(
    "the MySQL leg runs under a case-folding collation",
    async () => {
      expect((await store.selectIds(sql`a_string = ${"one"}`)).length).toBeGreaterThan(1);
    },
  );

  (FUZZ_DIR ? test.skip : test)("the ledger names no case without a golden file", () => {
    const ids = new Set(TAGS.flatMap((tag) => GOLDENS.get(tag)!.map((golden) => golden.id)));
    expect(Object.keys(LEDGER).filter((id) => !ids.has(id))).toEqual([]);
  });

  for (const tag of TAGS) {
    // A plannerDivergence is a PDP bug no adapter can pass. The generator writes it only into the
    // goldens of the tags it applies to, so a non-null value on this tag's golden is the whole test.
    const cases = GOLDENS.get(tag)!.filter((golden) => golden.plannerDivergence === null);

    test.each(cases.map((golden) => [golden.id, golden] as const))(
      `${tag} %s`,
      async (_id, golden) => {
        // A golden filed under the wrong tag directory would be replayed against the wrong ledger scope.
        expect(golden.pdp).toBe(tag);

        if (FUZZ_DIR) {
          const verdict = await fuzzReplay(golden);
          fuzzResults.push(verdict);
          assertFuzzVerdict(verdict);

          return;
        }

        const entry = ledgerEntry(golden, tag);

        for (const mapper of MAPPERS) {
          assertFitness(golden.id, await planOf(golden), mapper);

          if (entry?.status === "unsupported") {
            const queryPlan = await planOf(golden);
            expect(() => translatePlan(queryPlan, mapper)).toThrow(UnsupportedQueryPlanError);
          } else if (entry?.status === "divergent") {
            expect(await selectAllowed(golden, mapper)).not.toEqual(golden.allowed);
          } else {
            expect(await selectAllowed(golden, mapper)).toEqual(golden.allowed);
          }
        }

        if (entry !== undefined) return;

        if (LIST_REFERENCE.test(JSON.stringify(golden.plan))) {
          for (const mapper of store.indexMappers ?? []) {
            expect(await selectAllowed(golden, mapper)).toEqual(golden.allowed);
          }
        }

        (passed[tag] ??= {})[golden.tier] = (passed[tag]?.[golden.tier] ?? 0) + 1;
      },
    );

    // The denominator is every golden in the tier, skipped planner divergences included.
    for (const golden of GOLDENS.get(tag)!) {
      (totals[tag] ??= {})[golden.tier] = (totals[tag]?.[golden.tier] ?? 0) + 1;
    }

    skipped[tag] = GOLDENS.get(tag)!.length - cases.length;
  }
});
