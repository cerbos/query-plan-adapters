import type { Value } from "@cerbos/core";
import { sql } from "drizzle-orm";
import type { AnyColumn, SQL } from "drizzle-orm";
import type { Param } from "drizzle-orm/sql";

import { isNumber, isString } from "./narrowing";

const MYSQL_TEXT = new Set([
  "MySqlVarChar",
  "MySqlChar",
  "MySqlText",
  "MySqlEnumColumn",
  "MySqlEnumObjectColumn",
  "MySqlDateString",
]);

const PG_AS_TEXT = new Set(["PgUUID", "PgEnumColumn", "PgEnumObjectColumn", "PgDateString"]);
const PG_TEXT = new Set(["PgVarchar", "PgChar", "PgText", ...PG_AS_TEXT]);

/**
 * A column read as the value the driver hands the application, which is what `check()` sees,
 * rather than compared in the column's own type.
 */
const driverValue = (column: AnyColumn, expr: SQL): SQL => {
  if (PG_AS_TEXT.has(column.columnType)) return sql`(${expr})::text`;

  switch (column.columnType) {
    case "PgChar":
      return sql`rpad((${expr})::text, ${sql.raw(String(charLength(column)))})`;
    case "PgReal":
      return sql`((${expr})::text)::double precision`;
    case "MySqlFloat":
      return sql`cast(cast(${expr} as char) as double)`;
    case "MySqlDateString":
      return sql`cast(${expr} as char)`;
    case "PgNumericNumber":
      return sql`(${expr})::double precision`;
    case "MySqlDecimalNumber":
      return sql`cast(${expr} as double)`;
    default:
      return expr;
  }
};

/** A `char` column's declared length: PostgreSQL reads a bare `char` as `char(1)`. */
const charLength = (column: AnyColumn): number =>
  "length" in column && isNumber(column.length) ? column.length : 1;

/**
 * A string column read the way CEL compares strings: byte for byte. MySQL's default collation,
 * `utf8mb4_0900_ai_ci`, folds case and accents, so every MySQL string column is compared under
 * `utf8mb4_0900_bin`, which is byte-exact and NO PAD; an explicit COLLATE on one operand decides
 * the comparison whatever the other operand's collation. PostgreSQL equality is exact under any
 * deterministic collation, but a linguistic collation orders strings out of code-point order, so
 * an ordering reads a PostgreSQL string column under `"C"`. Other column types (a datetime in
 * string mode, say) are left as they are.
 */
export const exactString = (column: AnyColumn, expr: SQL = sql`${column}`): SQL =>
  MYSQL_TEXT.has(column.columnType)
    ? sql`(${driverValue(column, expr)} collate utf8mb4_0900_bin)`
    : driverValue(column, expr);

/** A constant as `bindAgainstColumn` binds it. */
type Bound = SQL | Param;

/**
 * A string literal compared with `column` under the byte-exact collation, where `exactString`
 * would collate the column: MySQL then still reads the column through its own index.
 */
const exactLiteral = (column: AnyColumn, bound: Bound): SQL =>
  MYSQL_TEXT.has(column.columnType)
    ? sql`(convert(${bound} using utf8mb4) collate utf8mb4_0900_bin)`
    : sql`${bound}`;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;

const isIsoDate = (value: string): boolean => {
  if (!ISO_DATE.test(value)) return false;

  const parsed = new Date(`${value}T00:00:00Z`);

  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().startsWith(value);
};

const castEach = (column: AnyColumn, members: readonly string[], type: string): SQL =>
  sql`${column} in (${sql.join(
    members.map((member) => sql`cast(${member} as ${sql.raw(type)})`),
    sql`, `,
  )})`;

/**
 * The same test as a view's `IN` over `values`, on the column in its own type: every row the view
 * keeps also passes it, and an index on the column serves it. Undefined where the view needs no
 * prefilter, or a literal could be read back from a row this prefilter would not keep.
 */
const prefilter = (column: AnyColumn, values: readonly Value[]): SQL | undefined => {
  const strings = values.filter(isString);

  if (strings.length !== values.length || strings.length === 0) return undefined;

  switch (column.columnType) {
    case "PgUUID": {
      // uuid::text is always lower-case and hyphenated: no other literal can equal it.
      const members = strings.filter((value) => UUID.test(value));

      return members.length === 0 ? undefined : castEach(column, members, "uuid");
    }

    case "PgChar": {
      // rpad() returns exactly n characters, and bpchar equality ignores trailing spaces.
      const width = charLength(column);
      const members = strings.filter((value) => [...value].length === width);

      return members.length === 0 ? undefined : castEach(column, members, "bpchar");
    }

    case "PgDateString":
    case "MySqlDateString":
      // A BC date, a year past 9999 and infinity are read back in other spellings.
      return strings.every(isIsoDate) ? castEach(column, strings, "date") : undefined;
    default:
      return undefined;
  }
};

const prefiltered = (column: AnyColumn, values: readonly Value[], exact: SQL): SQL => {
  const indexed = prefilter(column, values);

  return indexed === undefined ? exact : sql`(${indexed} and ${exact})`;
};

/** `column = value` as CEL reads it, written so an index on the column can serve it. */
export const exactEquals = (column: AnyColumn, value: Value, bound: Bound): SQL =>
  prefiltered(
    column,
    [value],
    sql`${driverValue(column, sql`${column}`)} = ${exactLiteral(column, bound)}`,
  );

/** `column IN (values)` as CEL reads it, likewise. */
export const exactIn = (
  column: AnyColumn,
  values: readonly Value[],
  bound: readonly Bound[],
): SQL =>
  prefiltered(
    column,
    values,
    sql`${driverValue(column, sql`${column}`)} in (${sql.join(
      bound.map((each) => exactLiteral(column, each)),
      sql`, `,
    )})`,
  );

/** `column <> value` as CEL reads it. */
export const exactNotEquals = (column: AnyColumn, bound: Bound): SQL =>
  sql`${driverValue(column, sql`${column}`)} <> ${exactLiteral(column, bound)}`;

export const exactOrdering = (column: AnyColumn, expr: SQL = sql`${column}`): SQL =>
  PG_TEXT.has(column.columnType)
    ? sql`(${driverValue(column, expr)} collate "C")`
    : exactString(column, expr);

/** Both sides of an ordering under `"C"`, when either is a PostgreSQL string column. */
export const exactPgOrdering = (
  columns: readonly (AnyColumn | undefined)[],
  left: SQL,
  right: SQL,
): [SQL, SQL] =>
  columns.some((column) => column !== undefined && PG_TEXT.has(column.columnType))
    ? [sql`(${left} collate "C")`, sql`(${right} collate "C")`]
    : [left, right];
